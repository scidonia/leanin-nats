# The public LeanIn client over direct TLS

Fifteen contracts drive `Nats.Transport.LeanIn.Connection.startOn e config`
from the application caller's side. One starts and closes the accepted
direct-TLS route against a real loopback `nats-server` 2.15.3; one holds the
handshake `PONG` behind a controlled direct-TLS peer and binds the peer's
parsed `CONNECT` to the public return; one gives a listener that accepts and
never sends its plaintext `INFO` preface so the configured connect deadline has
to return the TLS layer's timeout and close the hidden socket; one confirms
that a real broker's deliveries over direct TLS reach the subscription whose
`next` the caller holds; one drives two public requests over direct TLS
through a real broker with a second public client as responder, binding each
caller result to the reply inbox the broker delivered for that request; one
asks a real JetStream pull consumer for its short stored message through public
`Client.request`, binding the returned subject and bytes to the seeded message
under the default 65,536-byte endpoint read size; one drives a 174,947-byte
reply through direct TLS at the 65,536- and 32,768-byte read bounds, binding
the settled result to the request's exact inbox; and five state the direct-TLS
refusal and termination surface carried by this selector: an untrusted chain,
a certificate naming another address, a plaintext suffix after `INFO`, a
pending flush when the broker is killed, and an idle client's passive close.
One more drives the public client TLS configuration surface over direct TLS:
mTLS accepted with an absent-certificate control, a server-name override
accepted with its host-mismatch control, the insecure-skip-verify switch
refused before any listen with its default-verification controls, and the
preserved custom-root and untrusted-chain controls. The remaining two state
the public client's attached carrier facts across `tls://`, `wss://`, `tcp://`
and `ws://` (C24), and the preserved plaintext `tcp://` refusal against a
`tls_required` broker with its direct-TLS control (C23).

A direct-TLS NATS listener sends its `INFO` greeting in plaintext on the
accepted connection and only then begins the TLS handshake on that same
connection. The accepted route therefore binds the broker's own `TLS handshake
complete` trace row to the same accepted connection that carries the caller's
parsed `CONNECT`. The controlled gated peer sends its own plaintext greeting,
relays that socket to a pinned `openssl s_server` child, reads the child's
decrypted command stream, and withholds the acknowledgement until released.

Every action is a public `Connection` or `Client` operation. The real server is one process per
success contract with a temporary configuration, OS-chosen loopback ports and a
debug/trace log; the controlled peers are loopback listeners that serve only
this process and record an ordered event log at the site each event was
learned. No scenario reaches a network outside loopback.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `tls` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|tls` or
`CLIENT|result|FAIL|tls`. It exits `0` when every relation holds, `1` when a
relation fails, and `2` when the run could not reach its observations — a
missing or non-2.15.3 broker, a certificate, a child process or a peer event.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client tls'
```

The `client-tls-config` selector runs the C25 direct-TLS configurations:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client client-tls-config'
```

The `connection-tls-facts` selector runs the C24 public client TLS facts
contract:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client connection-tls-facts'
```

The `tls-required` selector runs the C23 plain `tcp://` refusal against a
`tls_required` broker:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client tls-required'
```

The non-default `worker-carriers` selector runs the WC8 contracts below, which
drive the direct-TLS and secure-WebSocket carriers over the worker's own
connection and check the additive generic `Tls` entry surface:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client && lake env ./.lake/build/bin/nats-transport-leanin-contract-client worker-carriers'
```

The direct-TLS category notes: an untrusted chain (`TLS2`) and a certificate
naming another address (`TLS3`) are `ConnectionError.tls (.connect message)` with
the exact refusal wording, and each has a trusted or matching-address control
in the same run; a plaintext suffix after `INFO` (`TLS5`) is
`ConnectionError.tls (.connect _)` rather than the removed TCP carrier's
`.transport message`; and post-establishment failures (`TLS8`, `TLS9`) are
`ConnectionError.transport (.transport (.io _))` with a non-empty diagnostic,
not the removed TCP carrier's `.tls (.io _)`.

## C1 — the accepted direct-TLS route starts and closes

- **Actor:** an application caller supplying `Nats.Transport.LeanIn.Connection.Config` to
  public `Nats.Transport.LeanIn.Connection.startOn e config`, then calling public
  `Connection.close` on the returned connection.
- **Boundary:** public `Connection.startOn e config` with
  `endpoint = .tls "127.0.0.1" <port> { caFile := … } 65536` and
  `connectTimeoutMs = 5000` against one real loopback TLS-enabled
  `nats-server` 2.15.3, audited through the server's own debug/trace log.
- **Given:** a broker whose TLS listener presents a leaf signed by a temporary
  test authority the caller's configuration trusts; the server's ports file
  names the direct-TLS endpoint and its trace log names every accepted
  connection, its completed TLS handshake and every parsed command.
- **When:** the caller invokes `Connection.startOn e config` once and, on success, closes the
  returned client.
- **Then:** the start result and the release result are both `Except.ok`
  (`start-succeeds`); the broker parsed the caller's `CONNECT` on an accepted
  connection (`connect-parsed`); and on that same accepted connection the
  broker's `TLS handshake complete` row precedes the parsed `CONNECT`
  (`tls-handshake-before-connect`).

**Why:** the direct-TLS route is only exercised by the preface-then-upgrade
sequence if the greeting belongs to the socket that is then verified. Binding
the handshake and the parsed `CONNECT` to one connection id, in that order, is
what distinguishes a real upgrade from a caller that skipped verification or
reconnected between the greeting and `CONNECT`. The accepted start and release
are the same-run control for the deadline contract.

## C2 — the peer has parsed `CONNECT` before `start` returns

- **Actor:** an application caller invoking public `Connection.startOn e config` once with
  `.tls "127.0.0.1" <port> { caFile := … } 65536` and
  `connectTimeoutMs = 5000`.
- **Boundary:** that one public start call, observed against a controlled
  loopback direct-TLS peer that sends the plaintext `INFO` on the accepted
  socket, relays the socket to a pinned `openssl s_server` child, reads the
  child's decrypted command stream, and withholds the `PONG` until released.
- **Given:** the peer appends `TLS complete` when the child reports the
  handshake, `CONNECT parsed` and `PING parsed` when it reads the decrypted
  commands, and `PONG forwarded` only after the relay's send of the child's
  response bytes to the front socket returned; the same log receives
  `start returned` from the start call's own result callback.
- **When:** the caller's start is driven behind the held acknowledgement; after
  the peer has parsed the `PING`, the run waits 100 ms with the acknowledgement
  still withheld, records whether the start had returned, then releases the
  gate and lets the same start call finish.
- **Then:** throughout the 100 ms with the `PONG` withheld the same start task
  is still pending and neither `start returned` nor `start failed` appears
  (`start-pending-while-pong-held`); the released start returns successfully
  (`c2-start-succeeds`); and the shared log carries exactly the token set
  `TLS complete`, `CONNECT parsed`, `PING parsed`, `PONG forwarded` and
  `start returned`, with `TLS complete` before `CONNECT parsed` before
  `PING parsed` before `start returned` — the first three recorded on the
  peer's command-reading thread and `start returned` after them through the
  `PONG`-write, client-receive and `awaitPong` chain — and with the peer's
  `PONG forwarded` acknowledgement recorded only after its send completed and
  present within the existing connection-hold wait, with no ordering constraint
  against the client-side `start returned` because the peer-side record and the
  client-side start return share no happens-before (`c2-ordered-sequence`).

**Why:** on a direct-TLS socket the greeting, the verified handshake and the
caller's commands all belong to one accepted connection, and a successful start
must mean the peer has the handshake, not merely that the bytes reached the
relay. The handshake and command parse must precede the confirmed start, and the
forwarded acknowledgement must be observed before the hold ends only after its
send completed; the peer's post-send acknowledgement and the client's start
return run on separate executors with no happens-before, so the relation binds
their presence and the causal chain rather than asserting an order between
them.

## C3 — a preface that never arrives is closed at the connect deadline

- **Actor:** an application caller invoking public `Connection.startOn e config` once with
  `.tls "127.0.0.1" <port> {} 65536` and `connectTimeoutMs = 1000`.
- **Boundary:** public `Connection.startOn e config` against a controlled loopback peer that
  accepts one socket and sends no plaintext `INFO` preface, so the direct-TLS
  handshake never begins.
- **Given:** the peer counts every accepted connection and resolves an event
  cell when an accepted socket ends; the run measures monotonic time from
  immediately before the start call and bounds the peer's close observation by
  the same absolute instant, 1250 ms after the call's start.
- **When:** the caller starts against the silent peer.
- **Then:** start returns `ConnectionError.tls .timeout` — the TLS stage's timeout,
  not the plaintext route's `connectTimeout` — (`no-greeting-deadline`); its
  return is observed no later than 1250 ms from the call's start
  (`deadline-bounds-start`); and the peer's accepted socket has ended by that
  same absolute instant, with exactly one connection accepted and one seen
  ended (`deadline-closes-socket`).

**Why:** the preface is read on a TCP socket that the channel keeps hidden until
the upgrade begins, so an unbounded preface read would leave both the caller and
that socket parked forever. The deadline must therefore preserve the TLS
layer's own `.timeout` constructor and close the socket the preface was admitted
on, and the peer's own end event proves the hidden socket was released rather
than silently abandoned.

## C5 — a real direct-TLS broker's deliveries reach their own mailboxes

- **Actor:** an application subscriber using public `Client.subscribe` and the
  returned handle's public `Subscription.next`, and an application publisher
  using a separate public `Client` and its `Client.publish`.
- **Boundary:** two public clients over
  `Endpoint.tls "127.0.0.1" <port> { caFile := … } 65536` against one real
  loopback TLS-enabled `nats-server` 2.15.3, audited through the server's own
  debug/trace log; the subscriber's target and decoy subscriptions on subjects
  `l2.s2.c5.target` and `l2.s2.c5.decoy`.
- **Given:** the broker presents a leaf signed by the temporary test authority
  the caller's configuration trusts; its trace carries the accepted
  connections, their completed handshakes and the parsed commands; the
  subscriber's `SUB` rows record each handle's exact caller subject and
  allocated sid on that one connection; the publisher is a distinct accepted
  connection.
- **When:** the publisher sends two distinct bodies to each exact subject in
  interleaved order — target, decoy, target, decoy — and the run waits until
  the broker's `MSG` rows record all four deliveries before it reads.
- **Then:** each `MSG` row is bound to the subscriber's connection id and the
  sid of the subscription on whose subject it was published, with its declared
  body size, and the four rows appear in the publish order
  (`c5-delivery-trace`); two `next` calls on the target handle return exactly
  subject `l2.s2.c5.target` with `target-first` then `target-second`, and two
  calls on the decoy handle return exactly subject `l2.s2.c5.decoy` with
  `decoy-first` then `decoy-second` (`c5-own-mailbox-fifo`), oldest first on
  each handle with no message from the other subject.

**Why:** direct TLS is a different establishment path, but the delivery
boundary after it is the same public one: the broker must deliver each message
to the sid it names, and the client must hand it to the handle that owns that
sid. Binding the trace's `SUB` and `MSG` rows to one accepted connection and
then reading each handle's exact subject and payloads in publish order fails if
either the TLS path or the mailbox routing collapses the two subscriptions.

## C7 — a request's answer is bound to the inbox parsed for that call

- **Actor:** an application caller that starts two public `Client.request`
  calls to one service subject with distinct payloads, and a second application
  client that subscribes as responder and answers through public
  `Subscription.next` and `Client.publish`.
- **Boundary:** two public clients over
  `Endpoint.tls "127.0.0.1" <port> { caFile := … } 65536` against one real
  loopback TLS-enabled `nats-server` 2.15.3: the caller's two `Client.request`
  calls, and the responder's public `Client.subscribe`, `Subscription.next` and
  `Client.publish`. The broker's own debug/trace log names the responder's
  accepted connection, its completed TLS handshake and its parsed `SUB`, so the
  requests are issued only after the broker holds the interest on that
  connection.
- **Given:** the broker has recorded the responder's subscription and completed
  its TLS handshake before the caller starts either request; the two request
  payloads are distinct (`c7-a`, `c7-b`); the responder parses each delivered
  message's `reply` field, which is the inbox the caller's session allocated
  for that request.
- **When:** the caller starts both public requests concurrently to the service
  subject; the responder reads both requests and then publishes each answer to
  the reply inbox it parsed for that request, in reverse receive order; the
  caller awaits both request results.
- **Then:** the request whose payload was `c7-a` returns `.ok` with subject
  exactly the reply inbox the responder parsed for that payload and body
  exactly `answer-for-c7-a`; the request whose payload was `c7-b` returns `.ok`
  with its own parsed inbox and `answer-for-c7-b`
  (`c7-reply-inbox-binds-caller`). The relation binds the caller's payload to
  the parsed inbox and to the result, so reversing the reply order cannot swap
  the outcomes without failing it.

**Why:** the direct-TLS route changes only how the socket is established; the
request correlation after it is the same public boundary. Binding the caller's
payload to the inbox the responder parsed and then to the returned message's
subject and body catches a settlement routed to a sibling request even when
both calls succeed over TLS and the responder answers in the opposite order.

## C21 — a real pull consumer's short stored message settles under its stored subject

- **Actor:** an application consumer caller invoking public
  `Nats.Transport.LeanIn.Client.request` once.
- **Boundary:** public `Connection.startOn e config` and `Client.request` with
  `endpoint = .tls "127.0.0.1" <port> { caFile := … } 65536` — the default
  65,536-byte endpoint read size — and `connectTimeoutMs = 5000` against one
  real loopback TLS-enabled `nats-server` 2.15.3 with JetStream enabled and a
  temporary store; the stream, the seeded message and the pull consumer are
  created through the public client's request operations on the server's
  JetStream administration subjects.
- **Given:** a broker whose TLS listener presents a leaf signed by a temporary
  test authority the caller's configuration trusts; a fresh stream capturing
  one stored subject distinct from the reply inbox the caller's session
  allocates for the request, one short deterministic ASCII message stored under
  that subject, and a fresh pull consumer over the stream that still has the
  message to deliver.
- **When:** the caller issues one public request to
  `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with body `{"batch":1}`.
- **Then:** the request result is `.ok`; its returned `Msg.subject` equals the
  seeded message's exact stored subject, and its returned payload equals the
  seeded ASCII bytes byte for byte (`c21-msg-next-aliased-message`). The
  relation binds both returned fields to the seeded message rather than to the
  reply inbox or to a token in the answer.

**Why:** the broker delivers the stored message on the request inbox's
subscription while preserving the message's stored subject. A caller that
identifies the answer by the delivered subject leaves its own pending request
unanswered, so binding the returned subject and bytes to the seeded message is
what distinguishes settling from the delivered message from settling under the
request's inbox. The short payload is far inside the default 65,536-byte
endpoint read size, so a failed result cannot be attributed to the read bound:
this contract isolates request correlation.

## C22 — a large reply is read in chunks and settles under its exact inbox

- **Actor:** an application caller invoking public `Client.request` once, and an
  application responder on a distinct public client.
- **Boundary:** two public clients against one real direct-TLS loopback
  `nats-server` 2.15.3 whose leaf is signed by a temporary test authority the
  caller trusts; the caller's endpoint read size is 65,536 in one run and
  32,768 in the other; the responder answers on the reply inbox the caller's
  request names; the request's bounded wait uses the driver's live clock, and
  the assertion compares the settled reply and its bytes, not elapsed time.
- **Given:** the responder's `SUB` on `l2.c2.service` has been parsed by the
  broker before the request starts, and the responder holds a 174,947-byte
  deterministic answer.
- **When:** the caller issues one public request to `l2.c2.service`; the
  responder reads the request and publishes the answer on that request's exact
  reply inbox.
- **Then:** the caller's request settles `.ok` with the answer's subject equal to
  the reply inbox and its payload byte-for-byte the 174,947-byte answer
  (`c2-large-reply-settles`), at both read sizes. The answer is at least three
  reads wide at 65,536 and six at 32,768: `readSize` is a maximum and a read
  may return fewer bytes, so the actual read count is not asserted. A carrier
  that hands back a zero-length follow-on chunk fails here rather than in a
  later read.

**Why:** the transport's cancelable read is size-owned by the carrier, so a
carrier that returns a zero-length follow-on buffer closes the connection on
the first multi-chunk frame. This contract binds the settled result to the
answer the responder published and to the request's own inbox, and runs it at
two read bounds over direct TLS, so the chunk reassembly and the settlement are
observable together.

## TLS2 — an unrelated authority's chain is refused at the TLS stage

- **Actor:** an application caller invoking public `Connection.startOn e config` with
  `endpoint = .tls "127.0.0.1" <port> { caFile := some otherCa } 65536` and
  `connectTimeoutMs = 5000`.
- **Boundary:** public `Connection.startOn e config` and `Connection.close` against a real
  loopback TLS-required `nats-server` 2.15.3 whose leaf a run-generated
  authority signed, audited through the server's debug/trace log.
- **Given:** a listener certificate signed by the run's first authority; a
  second run-generated authority that signed nothing the listener presents; and
  the same run's parsed trace, whose trusted control must first carry a parsed
  `CONNECT`.
- **When:** the caller attempts a start with the unrelated authority, then a
  trusted start/publish/flush/close control with the signing authority.
- **Then:** the refused start is `ConnectionError.tls (.connect message)` with a
  non-empty message (`tls-untrusted-chain-is-tls`) containing exactly
  `the server's certificate chain did not verify`
  (`tls-untrusted-chain-exact-text`); before the control the broker's trace
  carries no parsed `CONNECT`, and after the control it carries exactly one
  (`tls-untrusted-no-connect`); and the trusted control succeeds
  (`tls-trusted-control-succeeds`).

**Why:** the refusal must be observable before any NATS protocol byte, and the
same-run trusted control proves the listener, trust file and trace detector
work when the unrelated authority is removed.

## TLS3 — a trusted certificate naming another address is refused with the host wording

- **Actor:** an application caller invoking public `Connection.startOn e config` for host
  `127.0.0.1` with the signing authority, and a control caller for the address
  the leaf does name.
- **Boundary:** public `Connection.startOn e config` against a real loopback TLS-required
  `nats-server` 2.15.3 bound on all loopback addresses whose leaf carries only
  `IP:127.0.0.2`, audited through the server's debug/trace log.
- **Given:** a run-generated authority and a leaf whose only subject
  alternative name is `IP:127.0.0.2`; the listener reachable at `127.0.0.1` and
  `127.0.0.2`; and the same run's parsed trace.
- **When:** the caller attempts a start for `127.0.0.1`, then a
  start/publish/flush/close control for `127.0.0.2`.
- **Then:** the refused start is `ConnectionError.tls (.connect message)` with a
  non-empty message (`tls-host-mismatch-is-tls`) containing exactly
  `the server's certificate does not match 127.0.0.1`
  (`tls-host-mismatch-exact-text`); before the control the broker's trace
  carries no parsed `CONNECT`, and after it carries exactly one
  (`tls-host-mismatch-no-connect`); and the matching-address control succeeds
  (`tls-matching-address-control-succeeds`).

**Why:** trusting a chain is not enough when the certificate does not name the
host; the matching-address control on the same listener shows the refusal comes
from the leaf's name rather than from reachability or trust configuration.

## TLS5 — a plaintext suffix after INFO is refused before TLS

- **Actor:** an application caller invoking public `Connection.startOn e config` with
  `endpoint = .tls "127.0.0.1" <port> {} 65536`.
- **Boundary:** public `Connection.startOn e config` against a controlled loopback peer that
  sends one plaintext `INFO {"max_payload":1048576,"tls_required":false}` line
  followed by the plaintext suffix `PUB tls.tail 4\r\nabcd\r\n` in one send and
  starts no TLS child.
- **Given:** the peer records each accepted connection and whether its combined
  send completed.
- **When:** the caller starts once against the peer.
- **Then:** the start is `ConnectionError.tls (.connect message)` with a non-empty
  message (`tls-plaintext-tail-is-tls`); the peer accepted exactly one
  connection and sent its combined greeting-and-tail buffer
  (`tls-plaintext-tail-peer-observed`). The removed TCP carrier reported
  `.transport message` for this case; the LeanIn category is
  `ConnectionError.tls (.connect _)`.

**Why:** bytes after the greeting on the same read are neither greeting nor
TLS; reinterpreting them as ciphertext would feed plaintext chosen by the peer
into the session, and the peer's own send record establishes the input the
refusal came from.

## TLS8 — a pending direct-TLS flush reports the nested transport failure when the broker is killed

- **Actor:** an application caller that starts public `Connection.startOn e config` with
  `endpoint = .tls "127.0.0.1" <relay-port> { caFile := some ca } 65536`,
  `connectTimeoutMs = 5000` and `allowReconnect := false`, then calls public
  `Connection.flush` with a 30,000 ms deadline.
- **Boundary:** public `Connection.startOn e config`, `Connection.flush` and `Connection.close` through
  a loopback byte relay in front of a real TLS-required `nats-server` 2.15.3,
  audited through the server's debug/trace log.
- **Given:** a verified start through the relay; the relay set to withhold every
  byte the listener sends, so the flush's `PONG` cannot arrive; the broker's
  trace must record the flush `PING` before termination.
- **When:** the flush is pending, the broker log shows its `PING`, the fixture
  terminates the broker with `SIGKILL` without a TLS `close_notify`, and the
  relay cuts the client's connection; the driver awaits the flush for at most
  5,000 ms.
- **Then:** the start succeeded (`tls-flush-start-succeeds`); the broker trace
  recorded the flush `PING` before termination (`tls-flush-broker-parsed-ping`);
  and the flush settled as `ConnectionError.transport (.transport (.io message))`
  with a non-empty diagnostic (`tls-flush-truncation-is-transport-io`). A
  successful flush, a clean end, any other category, the bound expiring, or a
  raised exception fails this relation. This is the direct-TLS analogue of the
  `wss` selector's nested transport cut; the removed TCP carrier's
  `.tls (.io _)` category has no LeanIn equivalent, and the mapping records
  that rename.

**Why:** a caller must distinguish an abruptly cut verified stream from an
orderly close and from a TLS establishment refusal. Holding the `PONG` and
watching the broker's own `PING` trace makes the failure the pending flush's
outcome rather than a race against an answered flush.

## TLS9 — an idle verified client reports an abrupt passive close within five seconds

- **Actor:** an application caller holding one idle verified direct-TLS client
  started with `allowReconnect := false`, and calling public
  `Connection.waitClosedDetailed`.
- **Boundary:** public `Connection.startOn e config` and `Connection.waitClosedDetailed` against a
  real loopback TLS-required `nats-server` 2.15.3.
- **Given:** a verified start with no command issued and none pending after
  `start`; the fixture then kills the broker with `SIGKILL`, so the TLS stream
  ends without a `close_notify`.
- **When:** the application calls `waitClosedDetailed` once with a 5,000 ms
  bound.
- **Then:** the start succeeded (`tls-idle-start-succeeds`); within 5,000 ms
  the call returns `some (ConnectionError.transport (.transport (.io message)))`
  with a non-empty diagnostic (`tls-idle-passive-close-is-transport-io`). A
  clean `none`, any other typed cause, a raised exception, or the bound
  expiring fails this relation. This is the LeanIn port of the removed TCP
  contract's TLS9; the `.tls (.io _)` category becomes `.transport` with the
  nested operation cause, and the abrupt death of an idle verified carrier
  stays observed rather than retired.

**Why:** an idle verified connection that the peer kills must report the loss
as a typed non-clean end; a client that reports `none` would hide a truncated
TLS stream behind an orderly-close shape.

## C25 — public client TLS configuration over direct TLS

- **Actor:** an application caller invoking public
  `Connection.startOn e config` with direct-TLS endpoints carrying the client
  TLS configuration fields, and calling `Client.publish` and
  `Connection.flush` on accepted connections.
- **Boundary:** loopback `nats-server` 2.15.3 direct-TLS listeners with
  run-generated certificates: one requiring and verifying a client certificate
  from a client authority, one presenting a leaf carrying only
  `DNS:nats.test.invalid`, and one presenting the trusted listener leaf; plus a
  counting loopback listener that records accepted TCP connections.
- **Given:** run-generated server and client authorities, a server leaf
  carrying `IP:127.0.0.1`, a server leaf carrying only
  `DNS:nats.test.invalid`, a client leaf signed by the client authority, and an
  unrelated authority; configurations supplying the client certificate/key,
  the `nats.test.invalid` server-name override, `insecureSkipVerify := true`,
  and `insecureSkipVerify := false` with the trusted authority.
- **When:** the caller attempts `Connection.startOn` with the client-verifying
  listener without a client identity and then with the client certificate/key,
  attempts the SAN-only listener without an override and then with the
  `nats.test.invalid` override, attempts `insecureSkipVerify := true` against
  the counting listener and then makes a public TCP connection to that listener,
  and attempts the trusted listener with an unrelated trust anchor and then
  with the trusted authority and `insecureSkipVerify := false`; each accepted
  caller publishes and flushes a fixed body before closing.
- **Then:** the absent-client-identity start returns a typed start failure
  rather than a live connection (`c25-mtls-absent-refused`), and the broker
  trace records no parsed `CONNECT` or sent `PONG` for that attempt
  (`c25-mtls-absent-no-exchange`, `c25-mtls-only-accepted-connect`); because
  the TLS 1.3 client handshake completes locally before the server's
  `certificate_required` alert, the typed failure is the first-operation
  transport cause (for example the ciphertext write refusal) or the certificate
  alert wording, and the contract pins the typed failure plus the absence of
  any broker command rather than one string. The client-certificate start
  succeeds and its publication and sent `PONG` are bound to the one accepted
  connection whose broker trace records `TLS handshake complete` before
  `CONNECT` (`c25-mtls-accepted`, `c25-mtls-handshake-before-connect`,
  `c25-mtls-publish-flush`); the
  SAN-only endpoint without an override fails with the exact `127.0.0.1` host
  mismatch wording while the override start succeeds with its publication,
  `PONG` and handshake-before-`CONNECT` bound to the sole accepted connection
  (`c25-server-name-mismatch-refused`, `c25-server-name-accepted`,
  `c25-server-name-handshake-before-connect`,
  `c25-server-name-publish-flush`, `c25-server-name-only-accepted-connect`);
  `insecureSkipVerify := true` returns
  `ConnectionError.tls .insecureSkipVerify` with the exact insecure-switch
  wording and zero accepted connections at the counting listener, which then
  counts the public TCP control (`c25-insecure-refused`,
  `c25-insecure-message`, `c25-insecure-zero-accepts`,
  `c25-counting-listener-control`); and the untouched controls hold: the custom
  root with `insecureSkipVerify := false` succeeds with its handshake-before-
  `CONNECT` and publish/flush on the sole accepted connection, while the
  unrelated authority is refused with the exact chain wording
  (`c25-untrusted-chain-refused`, `c25-default-false-accepted`,
  `c25-custom-root-accepted`, `c25-custom-root-handshake-before-connect`,
  `c25-custom-root-publish-flush`, `c25-custom-root-only-accepted-connect`).

**Why:** the client-level configuration must be observable through the public
`Connection.startOn` boundary on direct TLS: a client identity is accepted
only with both certificate and key, a server-name override changes the verified
name without changing the dialled address, the insecure switch is refused
before any socket is accepted, and the existing custom-root and untrusted-chain
behaviour stays green in the same run.

## C23 — plain `tcp://` against a `tls_required` broker is refused

Selector: `tls-required`.

- **Actor:** an application caller invoking public `Connection.startOn e config`
  with a plain `Endpoint.tcp` against a direct-TLS listener, and a direct-TLS
  control caller invoking `Connection.startOn` with `Endpoint.tls` on the same
  listener.
- **Boundary:** a loopback `nats-server` 2.15.3 direct-TLS listener whose
  greeting announces `tls_required`, audited through its debug/trace log; the
  plaintext caller starts with `.tcp "127.0.0.1" <tls-port> 65536` and the
  control caller with `.tls "127.0.0.1" <tls-port> { caFile := <CA> } 65536`.
- **Given:** a run-generated server authority signing a leaf carrying
  `IP:127.0.0.1`; the direct-TLS listener configured with that leaf and key.
- **When:** the caller starts a plaintext TCP connection to the TLS listener and
  closes any connection that returns; then a direct-TLS control caller starts,
  publishes a fixed body, flushes and closes on the same broker and listener.
- **Then:** the plaintext start returns `ConnectionError.handshake .tlsRequired`
  (`tls-required-refusal`) whose message is exactly `the server requires TLS,
  but the endpoint did not establish it` (`tls-required-exact-message`); the
  broker trace records the accepted plaintext connection
  (`tls-required-plaintext-accepted`), and on that connection it carries no
  parsed `CONNECT`, no sent `PONG` and no completed TLS handshake
  (`tls-required-no-connect`); the direct-TLS control succeeds, with the broker
  trace recording `TLS handshake complete` before the parsed `CONNECT` on its
  own accepted connection, distinct from the plaintext one
  (`tls-required-control-succeeds`,
  `tls-required-control-handshake-before-connect`).

**Why:** a plaintext carrier cannot answer a broker that demands TLS, so the
refusal must be typed with its exact wording and leave the accepted connection
with no NATS command or handshake completed, while the direct-TLS control proves
the same broker and listener do complete the handshake and session when the
endpoint establishes TLS.

## C24 — the public client states its attached carrier's TLS facts

Selector: `connection-tls-facts`.

- **Actor:** an application caller invoking public `Connection.startOn e config`
  over direct TLS, secure WebSocket, plaintext TCP and plaintext WebSocket, and
  reading the lane-free `Connection.tlsFacts? : IO (Option Tls.Facts)` while
  connected and after closing.
- **Boundary:** loopback `nats-server` 2.15.3 listeners for direct TLS and
  secure WebSocket, each presenting either a leaf carrying `IP:127.0.0.1` or an
  SAN-only leaf carrying `DNS:nats.test.invalid`, and plaintext TCP and
  plaintext WebSocket listeners; public `Connection.startOn` and
  `Connection.close`.
- **Given:** a run-generated authority signing both server leaves and an
  unrelated authority; configurations naming the authority, the same with
  `serverName := some "nats.test.invalid"`, plaintext endpoints, and a direct-TLS
  endpoint with the unrelated authority.
- **When:** for each accepted route the caller starts the connection, reads
  `Connection.tlsFacts?`, closes the connection, and reads it again; the
  unrelated-authority endpoint is started as the failed-start case.
- **Then:** while connected, direct TLS and secure WebSocket report
  `some { serverName := "127.0.0.1", verified := true }` (`c24-tls-facts`,
  `c24-wss-facts`) and the override variants report
  `some { serverName := "nats.test.invalid", verified := true }`
  (`c24-tls-override-facts`, `c24-wss-override-facts`), while plaintext TCP
  and plaintext WebSocket report `none` (`c24-tcp-facts`, `c24-ws-facts`); after
  `Connection.close` returns, every route reports `none`
  (`c24-tls-after-close-none`, `c24-wss-after-close-none`,
  `c24-tls-override-after-close-none`, `c24-wss-override-after-close-none`,
  `c24-tcp-after-close-none`, `c24-ws-after-close-none`); the broker trace
  records an accepted connection for each secure route with parsed `CONNECT`,
  plus a completed TLS handshake on direct TLS (`c24-tls-broker-accepted`,
  `c24-wss-broker-accepted`, `c24-tls-override-broker-accepted`,
  `c24-wss-override-broker-accepted`); and the unrelated trust anchor returns
  `ConnectionError.tls (.connect …)` with the exact chain wording and no
  connection value (`c24-failed-start-no-connection`).

**Why:** the public connection reports the facts of the carrier currently
attached — the effective server name, including an override, and `verified` —
and clears them at the terminal end, so a caller can distinguish a verified
`tls://`/`wss://` carrier from a plaintext one and cannot read stale facts after
close.

## WC8 — `tls://` and `wss://` carriers stay on the worker's own connection

The `worker-carriers` selector runs the three WC8 sub-scenarios on one worker
lane with its own executor and carrier loop on its own dedicated OS thread. The
actor evaluates the public client's `tls://` route (WC8a), its `wss://` route
(WC8b), and the additive generic `Tls` surface (WC8c). The behavioral boundary
is public `Connection.startOn e config`, `Client.subscribe`, `Client.publish`,
`Connection.flush` and `Connection.close` against a controlled loopback TLS or
TLS+WebSocket peer that accepts the connection, sends the plaintext `INFO`
preface (direct TLS) or completes TLS and the HTTP Upgrade before its NATS
greeting (secure WebSocket), relays to a pinned `openssl s_server` child with a
run-generated certificate the client trusts, withholds a replacement's greeting
behind a driver gate, parses the connection-tagged decrypted NATS commands, and
can drop the established front connection without `close_notify`. The source
boundary is the owned production text of `Tls.lean`, `Dispatch.lean` and
`Client.lean` relative to the package directory. No case reaches a broker or a
network outside loopback, and every generated certificate and child lives only
for the run.

### WC8a — `tls://` carrier on the worker's own connection

- **Actor:** an application on one worker lane W that starts its public
  `tls://` connection with `Connection.startOn eW config` against the controlled
  direct-TLS peer.
- **Boundary:** public `Connection.startOn`, `Client.subscribe`, `Client.publish`,
  `Connection.flush` and `Connection.close`; the peer's accepted-connection count,
  connection-tagged parsed command log, TLS-completion and greeting records,
  and client-end record; and the owned source text of `Tls.lean`, `Dispatch.lean`
  and `Client.lean`.
- **Given:** W's direct-TLS client completed the initial handshake; W holds a
  retained subscription and completed an initial publish-and-flush exchange;
  the peer accepted the initial connection, recorded TLS completion and its
  parsed `CONNECT` and `SUB`; the source reader can read the three owned files.
- **When:** W runs another flush whose `PING` the peer withholds before
  dropping the established connection; W's recovery re-dials through the worker
  connection and the peer accepts the replacement but withholds its greeting
  until the offline publication and the final public flush are queued; the
  driver releases that greeting and the peer parses the replay; W completes the
  final flush and closes.
- **Then:** the peer accepted exactly two connections, the initial and the
  replacement, both carrying `CONNECT` and TLS completion
  (`wc8a-one-connection-per-episode`); on the replacement the retained `SUB`
  names the initial exact subject and sid and precedes the buffered `PUB` of
  the exact replay subject and payload, with the trace carrying exactly one
  `PUB` for that subject and the final flush succeeding
  (`wc8a-retained-replay`); `Connection.close` returns `ok` and the peer records
  the client end (`wc8a-close-observed`); `Client.lean` and `Dispatch.lean`
  contain zero `Channel.connect` (`wc8a-no-channel-connect`); and
  `Dispatch.lean` contains `Tls.readPrefaceOn bridgeTransport bridge`,
  `Tls.startOn bridgeTransport bridge` and `LeanIn.Runtime.connectPinned`
  (`wc8a-tls-bridge`). Same-detector controls find the existing anchors
  `namespace Nats.Transport.LeanIn` and `def publish` in `Client.lean`,
  `namespace Nats.Transport.LeanIn.Dispatch` and `structure Config` in
  `Dispatch.lean`, and `def start (pc : LeanIn.Net.Tcp.PinnedClient)` and
  `def readPreface (pc : LeanIn.Net.Tcp.PinnedClient)` in `Tls.lean` on both
  base and final source.
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  the behavior controls pass under the old `Channel.connect` route, while
  `wc8a-no-channel-connect` fails at its own assertion because base
  `Client.lean` contains `Channel.connect` (base `Client.lean:1787`), and
  `wc8a-tls-bridge` fails at its own assertion because base `Dispatch.lean`
  has no bridge `Tls.readPrefaceOn`/`Tls.startOn` or
  `LeanIn.Runtime.connectPinned` anchor. The behavior controls are preservation
  relations; the source-conformance relations are red at base.

**Why:** the direct-TLS carrier must use the worker's one born-pinned
connection and the generic TLS entry over its bridge, not the old per-client
`Channel.connect` dial. Binding the accepted connections and replay to the
worker's connection while pinning the bridge anchors and the absence of
`Channel.connect` makes both the runtime path and its source route observable.

### WC8b — `wss://` carrier on the worker's own connection

- **Actor:** an application on one worker lane W that starts its public
  `wss://` connection with `Connection.startOn eW config` against the controlled
  TLS+WebSocket peer.
- **Boundary:** public `Connection.startOn`, `Client.subscribe`, `Client.publish`,
  `Connection.flush` and `Connection.close`; the peer's accepted-connection count,
  TLS/Upgrade completion, connection-tagged parsed command log, greeting and
  client-end records; and the owned source text of `Tls.lean`, `Dispatch.lean`
  and `Client.lean`.
- **Given:** W's `wss://` client completed TLS, the WebSocket Upgrade and the
  initial handshake; W holds a retained subscription and completed an initial
  publish-and-flush exchange; the peer recorded TLS completion and the parsed
  `CONNECT` and `SUB`; the source reader can read the three owned files.
- **When:** W runs another flush whose `PING` the peer withholds before
  dropping the established connection; W's recovery re-dials through the worker
  connection and the peer accepts the replacement, completes TLS and the
  Upgrade, and withholds its greeting until the offline publication and final
  public flush are queued; the driver releases that greeting and the peer
  parses the replayed frames; W completes the final flush and closes.
- **Then:** the peer accepted exactly two connections, the initial and the
  replacement, both carrying `CONNECT` and TLS completion
  (`wc8b-one-connection-per-episode`); on the replacement the retained `SUB`
  names the initial exact subject and sid and precedes the buffered `PUB` of
  the exact replay subject and payload, with the trace carrying exactly one
  `PUB` for that subject and the final flush succeeding
  (`wc8b-retained-replay`); `Connection.close` returns `ok` and the peer records
  the client end (`wc8b-close-observed`); `Client.lean` and `Dispatch.lean`
  contain zero `Channel.connect` (`wc8b-no-channel-connect`); and
  `Dispatch.lean` contains `setupWebSocketChannel`, `WebSocket.connect`,
  `WebSocket.Config`, `wsConnectionBody`, `wsConnectionReader` and
  `LeanIn.Task.Async.spawn` while containing neither
  `WebSocket.connect (Tls.Stream.transport stream)` nor
  `WebSocket.connect bridgeTransport` (`wc8b-wss-bridge`), with the same
  same-detector source controls as WC8a.
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  the behavior controls pass under the old route, while
  `wc8b-no-channel-connect` fails at its own assertion because base
  `Client.lean` contains `Channel.connect` and `wc8b-wss-bridge` fails at its
  own assertion because base `Dispatch.lean` lacks the non-`PinnedConn`
  ws/wss owner/reader and `setupWebSocketChannel` adapter-config anchors and
  carries the old bridge setup strings. The behavior controls are preservation
  relations; the source-conformance relations are red at base. At the C4 base
  `7b79e9dc89ee9ce2567dbcae76f575fb602884a0` the updated `wc8b-wss-bridge`
  relation fails at its own Then on those same missing new anchors/old bridge
  strings while the public WC8b behavior controls and the same-detector
  controls hold.

**Why:** the verified WebSocket carrier is established as a non-`PinnedConn`
compiled owner/reader pair spawned on the worker lane whose
`setupWebSocketChannel` dials `WebSocketLeanin` through `WebSocket.connect`
with the adapter config (the adapter maps it with `clientKind := .pinned`), not
by a second client dial or a `Tls.Stream.transport` bridge inside
`setupEpisodeChannel`. The accepted-connection count and replayed commands bind
the runtime behavior, and the owner/reader/adapter anchors, the old bridge
string absences and `Channel.connect` absence bind the source path.

### WC8c — additive generic `Tls.startOn`/`readPrefaceOn` entry surface

- **Actor:** a reader of the public TLS adapter source
  `NatsTransport/LeanIn/Tls.lean`.
- **Boundary:** source declarations in `Tls.lean` read relative to the package
  directory.
- **Given:** the TLS adapter source as it stands in the tree.
- **When:** the selector checks the generic entries, the unchanged
  `PinnedClient` wrappers and the public types.
- **Then:** `Tls.lean` exposes `readPrefaceOn {α : Type} (transport :
  LeanIn.Net.Transport α) (handle : α) (limit : UInt64 := 65536)` and
  `startOn {α : Type} (transport : LeanIn.Net.Transport α) (handle : α) (host :
  String) (config : Config := {}) (timeout : Std.Time.Millisecond.Offset :=
  10000)` (`wc8c-generic-tls-entry`); `readPreface`, `readPrefaceUntil`,
  `start` and `Testing.startWithClock` remain unchanged `PinnedClient`
  wrappers that delegate through `LeanIn.Net.Tcp.PinnedClient.transport`
  (`wc8c-pinnedclient-wrappers`); and the non-generic `Stream`, `Config` and
  `Error` types plus `Stream.transport` and `Stream.connectedStream` stay
  unchanged (`wc8c-public-types-preserved`).
- **Base and reachability:** this is a new public surface (new surface), not a
  behavioral red run. At base `3f69edd758174f200203a3a1977a2c51feb79821`, a
  literal source search for `startOn|readPrefaceOn` over base `Tls.lean` has no
  matches (exit 1), while a separate detector-validity control with the same
  search over the same base file for `^def start |^def readPreface ` finds the
  existing `Tls.start` (base `Tls.lean:981`) and `Tls.readPreface` (base
  `Tls.lean:848`) declarations (exit 0). Equivalent-exposure check: base
  `Tls.start`, `Tls.readPreface` and `Tls.readPrefaceUntil` take
  `LeanIn.Net.Tcp.PinnedClient` only (base `Tls.lean:131-135` stores
  `PinnedClient` and its `PinnedClient.transport`), no generic
  `LeanIn.Net.Transport α` entry exists under any name, and base `Stream` is
  non-generic.

**Why:** the carrier-parametric entry is additive: the worker connection needs
to upgrade its own bridge handle and read the direct-TLS preface over that same
handle, while every existing `PinnedClient` caller and public type stays
unchanged.
