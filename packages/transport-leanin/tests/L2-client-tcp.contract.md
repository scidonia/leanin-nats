# The public LeanIn client over plaintext TCP

The contracts drive `Nats.Transport.LeanIn.Connection.startOn e config` over `Endpoint.tcp`
from the application caller's side. One starts and closes the accepted
plaintext route against a real loopback `nats-server` 2.15.3 and records the
independent plaintext control the transport suite is read against; one asks the
public caller for the two WebSocket routes and requires each to be refused
before a socket exists; one holds the handshake `PONG` and binds the peer's
parsed `CONNECT` to the public return; one gives a listener that accepts and
never greets so the configured connect deadline has to close it; one holds a
two-input session transition open and starts a public publish from that pause;
one confirms that a real broker's deliveries reach the subscription whose
`next` the caller holds; one drives two public requests through a real broker
with a second public client as responder, binding each caller result to the
reply inbox the broker delivered for that request; one publishes with a
caller header block and binds both the broker's parsed `HPUB` and the
subscriber's delivered headers to that block; one asks a real JetStream pull
consumer for its short stored message through public `Client.request`, binding
the returned subject and bytes to the seeded message under the default
65,536-byte endpoint read size; four drive public `Client.fetch` against a
controlled loopback peer: one binds the consumer-next request to its `FETCH`
inbox and returns the ordered bounded batch, one binds a second fetch's
terminal status to its own inbox, one observes the local deadline's partial
prefix and inbox withdrawal on a caller-supplied harness clock, and one ends
the connection after a single reply so the ended branch has to re-read the
local deadline and return the partial batch instead of the client-end error; one
drives a 174,947-byte reply through the 65,536- and 32,768-byte read bounds,
binding the settled result to the request's exact inbox; and two drive a client
whose owning carrier loop was released, binding the public publish's and the
public close's typed closed causes to that release.

Every action is a public `Connection` or `Client` operation. The real server is one process per
success contract, with a temporary configuration, OS-chosen loopback ports and
a debug/trace log; the controlled peers are loopback listeners in
`NatsTransportLeanInTest.ClientPeers` that serve only this process and record
an ordered event log at the site each event was learned.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `fetch` selector
uses one controlled loopback peer per scenario and reaches no broker, so it
names no server version. The `released-loop` selector starts each client on an
owning `Runtime.withCarrierLoop` loop, releases that loop, and then runs the
public publish or the public close on the same client from a fresh loop; its
controlled loopback peers also reach no broker. The `worker-local` selector
drives the worker-identity contracts WC2a-WC2e: two distinct worker lanes, each
with its own executor and carrier loop on its own dedicated OS thread, against a
controlled loopback peer that accepts several concurrent connections and
records each accepted connection and parsed command with the connection it
belongs to. It reaches no broker. The `tcp` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|tcp` or
`CLIENT|result|FAIL|tcp`; `worker-local` uses the same line shape and ends with
`CLIENT|result|PASS|worker-local` or `CLIENT|result|FAIL|worker-local`. A
selector exits `0` when every relation holds, `1` when a
relation fails, and `2` when the run could not reach its observations — a
missing or non-2.15.3 broker, a certificate, a child process or a peer event.
No scenario reaches a network outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client tcp'
nix develop -c bash -c 'cd packages/transport-leanin && lake exe nats-transport-leanin-contract-client fetch'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client released-loop'
nix develop -c bash -c 'unset NATS_LEANIN_C4_TEST_MODE; cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client worker-local'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client client-handle'
```

The `client-handle` selector drives the CH1 handle-defaults, merge, binding and
independence contracts below, together with the CH2 and CH3 worker-binding and
close-isolation contracts in `L2-client-lifecycle.contract.md`. It prints the
same `CLIENT|<relation>|PASS|…`/`CLIENT|<relation>|FAIL|…` rows and ends with
`CLIENT|result|PASS|client-handle` or
`CLIENT|result|FAIL|client-handle`, exiting `0` when every relation holds, `1`
when a relation fails, and `2` when the run could not reach its observations. Its
focused run is the `client-handle` command above.

The C4 scenario uses the test-only seam `NATS_LEANIN_C4_TEST_MODE`, which is
unset in every ordinary run. Capture the selector's standard error when running
it: the seam must print exactly one
`NATS_LEANIN_C4_SEAM|feed|pings=2|bytes=12` line. That line is what shows both
`PING` frames entered one transition; without it the wire order does not
establish this contract. The driver clears the variable before it returns.

## C1 — the accepted plaintext route starts and closes

- **Actor:** an application caller supplying `Nats.Transport.LeanIn.Connection.Config` to
  public `Nats.Transport.LeanIn.Connection.startOn e config`, then calling public
  `Connection.close` on the returned connection.
- **Boundary:** public `Connection.startOn e config` with `endpoint = .tcp "127.0.0.1" <port>`
  and `connectTimeoutMs = 5000` against one real loopback `nats-server` 2.15.3,
  audited through the server's own debug/trace log.
- **Given:** a broker whose listener the OS bound on loopback; the server's
  ports file names its endpoint and its trace log names every accepted
  connection and parsed command.
- **When:** the caller invokes `Connection.startOn e config` once and, on success, closes the
  returned connection.
- **Then:** the start result is `Except.ok` and the release result is
  `Except.ok` (`start-succeeds` reports success only when both succeeded), the
  broker's trace for an accepted connection carries the caller's parsed
  `CONNECT` (`connect-parsed`), and an independent public start and release of
  the plaintext route against its own broker also succeeds
  (`tcp-control-succeeds`).

**Why:** the accepted route is the control the rest of this file is read
against. A client that refused everything would still satisfy a deadline
contract, so the same public boundary must start and release a real client
against a real server, and the server's own parsed `CONNECT` binds that success
to a connection it accepted rather than to the caller's belief. The independent
control relation records the same plaintext success through a second broker, so
the suite keeps a plaintext control when it is read on its own.

## C2 — the peer has parsed `CONNECT` before `Connection.startOn` returns

- **Actor:** an application caller invoking public `Connection.startOn e config` once with
  `.tcp "127.0.0.1" <port>` and `connectTimeoutMs = 5000`.
- **Boundary:** that one public start call, observed against a controlled
  loopback peer that sends the `INFO` greeting, parses the caller's `CONNECT`
  and `PING`, and withholds the `PONG` until released.
- **Given:** the peer appends `CONNECT parsed` and `PING parsed` to its ordered
  event log when it has parsed each command; the same log receives
  `start returned` from the start call's own result callback and
  `PONG send completed` only after the peer's transport send of the `PONG`
  returned.
- **When:** the caller's start is driven behind the held `PONG`; after the peer
  has parsed the `PING`, the run waits 100 ms with the acknowledgement still
  withheld, records whether the start had returned, then releases the gate and
  lets the same start call finish.
- **Then:** throughout the 100 ms with the `PONG` withheld the same start task
  is still pending and neither `start returned` nor `start failed` appears
  (`start-pending-while-pong-held`); the released start returns successfully
  (`c2-start-succeeds`); and the shared log carries exactly the token set
  `CONNECT parsed`, `PING parsed`, `PONG send completed` and `start returned`,
  with `CONNECT parsed` before `PING parsed` before `start returned` — the
  first two recorded on the peer's command-reading thread and `start returned`
  after them through the pong-receive, `awaitPong` and return chain — and with
  the peer's `PONG send completed` acknowledgement recorded only after its
  transport send returned and present within the existing connection-hold wait,
  with no ordering constraint against the client-side `start returned` because
  the peer-side record and the client-side start return share no happens-before
  (`c2-ordered-sequence`).

**Why:** successful establishment means the peer has the handshake and has
forwarded the pong before the confirmed start, not that the bytes were accepted
by a socket. The parsed `CONNECT` and `PING` must precede the return of the same
public start task, the acknowledgement must be observed before the hold ends
only after its send completed, and start must not return while the
acknowledgement is held; the peer's post-send acknowledgement and the client's
start return run on separate executors with no happens-before, so the relation
binds their presence and the causal chain rather than asserting an order
between them. The 100 ms window is the observation gate, not a deadline the
implementation may race.

## C3 — a listener that never greets is closed at the connect deadline

- **Actor:** an application caller invoking public `Connection.startOn e config` once with
  `.tcp "127.0.0.1" <port>` and `connectTimeoutMs = 1000`.
- **Boundary:** public `Connection.startOn e config` against a controlled loopback peer that
  accepts one socket and sends no bytes.
- **Given:** the peer counts every accepted connection and resolves an event
  cell when an accepted socket ends; the run measures monotonic time from
  immediately before the start call and bounds the peer's close observation by
  the same absolute instant, 1250 ms after the call's start.
- **When:** the caller starts against the silent peer.
- **Then:** start returns `ConnectionError.connectTimeout 1000`
  (`no-greeting-deadline`); its return is observed no later than 1250 ms from
  the call's start (`deadline-bounds-start`); and the peer's accepted socket has
  ended by that same absolute instant, with exactly one connection accepted and
  one seen ended (`deadline-closes-socket`).

**Why:** a listener that accepts and never speaks must not park the caller or
leave a half-open connection behind. The typed deadline value names the
configured budget, the 250 ms grace is the scheduling bound on the same
absolute instant rather than an extra timeout, and the peer's own end event
proves the accepted socket was released rather than merely abandoned.

## C4 — a concurrent publish does not appear between a transition's effects

- **Actor:** an application caller that has started public `Connection.startOn e config` with
  `.tcp "127.0.0.1" <port>` and then calls public `Client.publish` while one
  session transition is still executing.
- **Boundary:** public `Connection.startOn e config` and public `Client.publish` against a
  controlled loopback peer that greets, completes the handshake, sends exactly
  two `PING` frames on request, and parses the caller's later commands.
- **Given:** the peer has answered the accepted connection's `CONNECT`, `PING`
  and `PONG`; the test-only seam `NATS_LEANIN_C4_TEST_MODE=batch-and-hold` is
  set only after the public start returned, so the startup exchange is outside
  it; the peer then sends the twelve bytes `PING\r\nPING\r\n`.
- **When:** the client's reader accumulates both complete `PING` frames across
  its raw reads and gives them to exactly one session transition; after the
  first `PONG` of that transition has been sent and its second send is held, the
  caller invokes `Client.publish "l2.s2.c4.concurrent" "caller-marker"`; the
  run then releases the held send and waits for the publish to return.
- **Then:** the peer's parsed command log is exactly
  `PONG`, `PONG`, `PUB l2.s2.c4.concurrent caller-marker`
  (`c4-no-interleave`), and the seam's standard-error line for that feed is
  exactly `NATS_LEANIN_C4_SEAM|feed|pings=2|bytes=12`. Both operands of the
  final `PUB` entry are the caller's subject and payload, and the command
  sequence is compared as parsed values, not as concatenated text.

**Why:** the serialized engine exists so one transition's effects are written
whole before any caller's bytes can appear, including between two effects the
session produced together. Holding the second send makes that promise
observable: a publish that slips into the pause is parsed between the two
`PONG`s and fails the exact sequence. The seam's own feed line establishes that
the two `PING`s really were one transition rather than two separately fed
frames, because two separate feeds would not exercise the held multi-effect
walk at all.

## C5 — a real broker's deliveries reach their own subscription mailboxes

- **Actor:** an application subscriber using public `Client.subscribe` and the
  returned handle's public `Subscription.next`, and an application publisher
  using a separate public `Client` and its `Client.publish`.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3, audited through the server's own debug/trace log; the subscriber's
  target and decoy subscriptions on subjects `l2.s2.c5.target` and
  `l2.s2.c5.decoy`.
- **Given:** the broker's trace carries the accepted connections and the
  parsed commands; the subscriber's `SUB` rows record each handle's exact
  caller subject and allocated sid on that one connection; the publisher is a
  distinct accepted connection.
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

**Why:** a subscriber that receives the union of every delivery would pass a
single-subscription test while delivering the wrong message to the wrong
handle. Two subscriptions on one connection whose subjects and sids are bound
in the broker's own trace, with interleaved publishes, fail if a delivery is
routed by subject name, by arrival order, or into one shared mailbox. Comparing
each returned message's subject and payload with the caller's inputs makes the
assertion relational rather than a token check.

## C7 — a request's answer is bound to the inbox parsed for that call

- **Actor:** an application caller that starts two public `Client.request`
  calls to one service subject with distinct payloads, and a second application
  client that subscribes as responder and answers through public
  `Subscription.next` and `Client.publish`.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3: the caller's two `Client.request` calls, and the responder's public
  `Client.subscribe`, `Subscription.next` and `Client.publish`. The broker's
  own debug/trace log names the responder's accepted connection and parsed
  `SUB`, so the requests are issued only after the broker holds the interest.
- **Given:** the broker has recorded the responder's subscription before the
  caller starts either request; the two request payloads are distinct
  (`c7-a`, `c7-b`); the responder parses each delivered message's `reply`
  field, which is the inbox the caller's session allocated for that request.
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

**Why:** an answer is identified by the reply inbox the session allocated for
that request, not by the order in which answers arrive. Binding the caller's
payload to the inbox the responder parsed and then to the returned message's
subject and body catches a settlement routed to a sibling request even when
both calls succeed and the responder answers in the opposite order.

## C21 — a real pull consumer's short stored message settles under its stored subject

- **Actor:** an application consumer caller invoking public
  `Nats.Transport.LeanIn.Client.request` once.
- **Boundary:** public `Connection.startOn e config` and `Client.request` with
  `endpoint = .tcp "127.0.0.1" <port> 65536` — the default 65,536-byte endpoint
  read size — and `connectTimeoutMs = 5000` against one real loopback
  `nats-server` 2.15.3 with JetStream enabled and a temporary store; the
  stream, the seeded message and the pull consumer are created through the
  public client's request operations on the server's JetStream administration
  subjects.
- **Given:** a fresh stream capturing one stored subject distinct from the
  reply inbox the caller's session allocates for the request, one short
  deterministic ASCII message stored under that subject, and a fresh pull
  consumer over the stream that still has the message to deliver.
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

## C16 — a publish's header block reaches the broker and the subscriber

- **Actor:** an application subscriber using public `Client.subscribe` and the
  returned handle's public `Subscription.next` on one client, and an
  application publisher using a distinct public `Client` and its public
  `Client.publish`.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3, audited through the server's own debug/trace log; the publisher's
  `Client.publish` carries `some Nats.Headers.HeaderBlock` beside the payload,
  and the server's parsed frame is the observation of what crossed the wire.
- **Given:** the subscriber's `SUB` on `l2.s2.c16.headers` has been parsed by
  the broker — its accepted connection and allocated sid appear in the trace
  before the publish starts — and the publisher is a second accepted
  connection. The caller's subject is `l2.s2.c16.headers`, its payload is
  `c16-header-payload`, and its block is
  `{ status := none, fields := [("X-Leanin-C16", "header-value")] }`, so the
  expected declared header size is that block's own `encodedSize` and the
  expected declared total is that size plus the payload's byte count.
- **When:** the publisher calls `Client.publish "l2.s2.c16.headers"
  "c16-header-payload" (some c16Headers)` once; the subscriber reads the
  delivered message with one public `Subscription.next` bounded by the run's
  own clock; both clients are then closed.
- **Then:** the broker's trace contains an inbound `HPUB` on a connection
  distinct from the subscriber's, for exactly the published subject, whose
  declared header-block size equals the caller block's `encodedSize` and whose
  declared total equals that size plus the payload's byte count
  (`c16-header-publish-wire`); and the subscriber's `next` returns a message
  whose subject is exactly the published subject, whose payload is
  byte-for-byte the published payload, and whose parsed headers equal
  `some c16Headers` (`c16-header-publish-received`). The wire relation binds
  both operands to the caller's own block and body, and the delivery relation
  binds both operands to the caller's inputs and the returned message.

**Why:** a header block is optional and travels beside the payload, so a
client that silently publishes the body as a plain `PUB` still delivers the
same subject and payload. A delivery-only assertion would stay green while the
block was dropped, and a wire-only assertion would not show what the
subscriber actually parsed. Binding the broker's declared block and total
sizes to the caller's block's own encoding and payload, on a connection
distinct from the subscriber's, together with the subscriber's exact subject,
payload and headers, makes both halves of the promise observable at once.

## C8 — a fetch's reply inbox binds one bounded batch

- **Actor:** an application caller invoking public `Client.fetch` once for two
  messages.
- **Boundary:** that one public call against a controlled loopback peer; the
  peer parses the `SUB` and the consumer-next `PUB` and answers on the reply
  inbox the request names.
- **Given:** the peer has answered the handshake; the caller's configured
  `inboxId` is `fetchcontracts`; the peer scripts the request with a delivery
  `first delivery`, a status-100 idle heartbeat and a second delivery.
- **When:** the caller asks for a batch of two.
- **Then:** the peer's parsed `SUB` subject is exactly
  `FETCH.fetchcontracts.0`, and the consumer-next `PUB` names that exact inbox
  as its reply on `$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS`
  (`c5-fetch-inbox-binding`); the fetch returns exactly the two deliveries in
  arrival order, each with its acknowledged reply and body, at the requested
  bound of two and with no status (`c5-fetch-ordered-bounded`); the status-100
  idle heartbeat between the two deliveries of that one bounded fetch
  contributes no message and no terminal status
  (`c5-fetch-idle-heartbeat-ignored`); and the peer parses `UNSUB` for that
  `SUB` sid (`c5-fetch-inbox-withdrawn`). A message is compared as its parsed
  subject, reply and body, not as concatenated text.

**Why:** a fetch that published to a shared inbox, or one that counted the
idle heartbeat as a delivery, would still return messages while binding the
wrong stream of replies. Deriving the inbox from the configured `inboxId` and
the client's own fetch counter, then binding the consumer-next `PUB` reply to
the `SUB` that received it, fails if the request and the batch are not one
inbox. The heartbeat sits between the two deliveries of the one bounded fetch;
counting it would change the retained messages or end the batch early.

## C10 — a second fetch's terminal status is bound to its own inbox

- **Actor:** an application caller invoking public `Client.fetch` once for three
  messages on a client whose Given fetch of one message has already completed.
- **Boundary:** that terminal public call against a controlled loopback peer;
  the peer parses the second `SUB` and consumer-next `PUB` and answers on that
  reply inbox.
- **Given:** the peer has answered the handshake; the caller's client has
  completed a one-message fetch whose `FETCH.fetchcontracts.0` inbox was
  withdrawn; the peer scripts the second request with one delivery and a
  terminal 404 `No Messages`.
- **When:** the caller asks for a batch of three.
- **Then:** the peer's parsed `SUB` subjects are `FETCH.fetchcontracts.0` and
  `FETCH.fetchcontracts.1`, and the second consumer-next `PUB` names
  `FETCH.fetchcontracts.1` as its reply (`c10-fetch-terminal-binding`); the
  terminal fetch returns its one delivery and the 404 `No Messages` on that
  second inbox (`c10-fetch-terminal-status`); and the peer parses `UNSUB` for
  the second `SUB` sid (`c10-fetch-terminal-withdrawn`).

**Why:** the second fetch must advance the client's fetch counter and bind its
terminal status to the inbox it allocated, not to the first fetch's inbox or to
the delivery's arrival order. Establishing the one-message completed fetch in
the Given makes the second inbox and its withdrawn state observable against a
real completed use of the same client.

## C9 — a fetch's local deadline keeps the partial prefix and withdraws the inbox

- **Actor:** an application caller invoking public `Client.fetch` once for three
  messages on a client whose fetch deadline is measured on the caller's harness
  clock.
- **Boundary:** that one public call against a controlled loopback peer that
  sends one delivery after a probe `PING`/`PONG` and withholds the remainder
  until it parses the caller's `UNSUB`.
- **Given:** the peer has answered the handshake and records the exact `SUB`
  and `PUB`; its one delivery is sent on the fetch inbox and is followed by a
  second `PING`, whose `PONG` shows the delivery was routed. The caller's client
  measures its fetch deadline on a harness clock the fixture controls and
  advances manually at the deadline.
- **When:** the caller asks for a batch of three with a 5 ms local deadline.
- **Then:** before the deadline the fetch result is still pending
  (`c5-fetch-deadline-pending-before-advance`); after the deadline the call
  returns one `paced delivery` in the `FETCH.fetchcontracts.0` inbox with
  `none` status, so the partial prefix is preserved, and the return is observed
  at or after the 5 ms deadline (`c5-fetch-deadline-partial`); the peer's parsed
  `SUB` and `PUB` bind that inbox to the request
  (`c5-fetch-deadline-binding`); and the peer parses `UNSUB` for that exact
  `SUB` sid at or after the deadline and records that it withheld the remainder
  until that withdrawal (`c5-fetch-deadline-withdraws-inbox`).

**Why:** the deadline is the client's own budget, distinct from the server's
408, and a batch that discarded its partial prefix on expiry would look the
same as a poll that arrived too late. The caller's 5 ms deadline fixes the
instant; the controlled harness clock makes that instant reachable without a
wall-clock sleep, so the pending observation is made before any advance and the
return and withdrawal are compared with the same deadline. Comparing the
retained delivery's inbox, reply and body with the caller's inputs binds the
partial batch to the call that asked for it and to the cleanup that ended it.

## C11 — an ended fetch inbox at the deadline returns its partial batch

- **Actor:** an application caller invoking public `Client.fetch` once for two
  messages on a client whose fetch deadline is measured on the caller's harness
  clock.
- **Boundary:** that one public call and its one controlled loopback
  connection. The peer sends one reply on the fetch inbox, observes the
  matching `PONG` that shows the reply was routed, and ends its write side; its
  `UNSUB` is not part of the observation because the connection ends first.
- **Given:** the peer has answered the handshake and records the exact `SUB`
  and consumer-next `PUB`; the caller asks for two messages with a 20 ms local
  deadline. The fixture releases the one reply (with its probe `PING`) only
  after the receive poll is armed, so the reply is queued while the fetch
  sleeps. It waits for the client's own end under the peer's EOF, then fires the
  armed poll. A one-shot clock reading returns the pre-deadline instant while it
  advances the harness clock to 20 ms, so the ended branch's re-read sees the
  deadline. No wall clock is consulted.
- **When:** the caller performs the single fetch.
- **Then:** `c11-fetch-partial-batch` returns the one-message partial batch
  with `none` status rather than the client-end error, and its message carries
  the expected payload with the acknowledgement reply; `c11-fetch-exact-inbox`
  binds the peer's parsed `SUB` and the consumer-next `PUB` reply to
  `FETCH.fetchcontracts.0`, so the partial batch belongs to the inbox that
  received it.

**Why:** a mailbox that ends with values still queued reports the queued prefix
before the end, and a fetch whose deadline is already due at that end must
return the prefix it holds rather than the terminal error. The fixture fixes the
poll and the deadline instant so the ended branch and the deadline meet on the
same read; the exact inbox relation fails a batch that preserved messages from
another request while reporting the wrong end.

## C22 — a large reply is read in chunks and settles under its exact inbox

- **Actor:** an application caller invoking public `Client.request` once, and an
  application responder on a distinct public client.
- **Boundary:** two public clients against one real loopback `nats-server`
  2.15.3; the caller's endpoint read size is 65,536 in one run and 32,768 in
  the other; the responder answers on the reply inbox the caller's request
  names; the request's bounded wait uses the driver's live clock, and the
  assertion compares the settled reply and its bytes, not elapsed time.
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
two read bounds, so the chunk reassembly and the settlement are observable
together.

## C23 — a publish on a released owning loop reports the typed closed cause

- **Actor:** an application caller that starts public `Connection.startOn e config` with
  `endpoint = .tcp "127.0.0.1" <port>` inside the owning
  `Runtime.withCarrierLoop` loop, lets that loop return, and then calls public
  `Client.publish` on the returned connection's client handle.
- **Boundary:** that one public `Client.publish` after the owning carrier loop
  has been released. The controlled loopback peer runs its listener and its
  connection body on a carrier loop of its own, and the post-release publish
  runs under `Runtime.runFresh`, so the caller has a loop of its own while the
  client's recorded owning loop has none.
- **Given:** the peer greeted the caller, parsed the caller's `CONNECT` and
  handshake `PING`, and answered the `PONG` before the public start returned;
  the peer's serving loop is independent of the caller's, so the release of the
  caller's loop is the only loop state the post-release call sees.
- **When:** the caller invokes `Client.publish "l4.released-loop.publish"
  "released-loop-marker"` once on that client.
- **Then:** that call's own result is the typed transport closed cause,
  `ConnectionError.transport (OperationError.transport LeanIn.Net.Error.closed)`
  (`released-publish-closed`). The relation names the exact constructors, so a
  session phase refusal after a peer close, or a transport io failure, does not
  satisfy it.

**Why:** a client records the carrier loop its connection was established on,
and a `Runtime.withCarrierLoop` loop lives only as long as its continuation, so
a public write issued after that loop returns has no loop to submit on. The
typed `.closed` tells the caller the handle is gone rather than that the write
failed at the socket; the legacy io failure names the runtime's internal
message, and a scenario that accepted any failure would not distinguish the
two. The peer completes the handshake before the release, so the client is an
established one, and the released handle refuses the write before it reaches
the socket; that is what makes the result the handle's state rather than the
peer's absence.

## C24 — a close on a released owning loop reports the typed closed cause

- **Actor:** an application caller that starts public `Connection.startOn e config` with
  `endpoint = .tcp "127.0.0.1" <port>` inside the owning
  `Runtime.withCarrierLoop` loop, lets that loop return, and then calls public
  `Connection.close` on the returned connection.
- **Boundary:** that one public `Connection.close` after the owning carrier loop has
  been released. The controlled loopback peer runs its listener and its
  connection body on a carrier loop of its own, and the post-release close runs
  under `Runtime.runFresh`, so the caller has a loop of its own while the
  client's recorded owning loop has none.
- **Given:** the peer greeted the caller, parsed the caller's `CONNECT` and
  handshake `PING`, and answered the `PONG` before the public start returned;
  the peer's serving loop is independent of the caller's, so the release of the
  caller's loop is the only loop state the post-release call sees.
- **When:** the caller invokes `Connection.close` once on that connection.
- **Then:** that call's own result is the typed transport closed cause,
  `ConnectionError.transport (OperationError.transport LeanIn.Net.Error.closed)`
  (`released-close-closed`). The relation names the exact constructors, so a
  session phase refusal after a peer close, or a transport io failure, does not
  satisfy it.

**Why:** close is the operation that releases the client's channel, so it is
where a released owning loop must be reported as the handle's own state. The
typed `.closed` says the handle is gone; the legacy io failure names the
runtime's internal message, and a scenario that accepted any failure would not
distinguish the two. The peer completes the handshake before the release, so
the client is an established one, and the released handle refuses the release
before it reaches the socket.

## WC2 — worker identity, one connection per worker, handle pinning and refusals

The `worker-local` selector runs the five WC2 sub-scenarios. Its actor is a
NATS application with two distinct worker lanes, worker A and worker B: each
lane has its own executor and its own `Runtime.withCarrierLoop` loop driven by
`Runtime.runOn` on its own dedicated OS thread, together with a harness task
context that has no owner lane. The boundary is public `Connection.startOn` with an
executor, the public `Connection` operations (`flush`, `close`) and public
`Client` operations (`publish`, `subscribe`, `request`), public
`Subscription.next`/`tryNext`, the worker lane
on which a step runs, and a controlled loopback peer's accepted-connection and
parsed-command log. The peer binds an OS-selected loopback port, accepts
several concurrent connections, sends the greeting, parses `CONNECT`, `PING`,
`PUB`, `SUB` and `UNSUB`, answers `PING` with `PONG`, sends scripted `MSG`
frames when requested, and records an ordered `(connection id, event)` log.
No scenario reaches an external network or uses a wall-clock assertion.

### WC2a — one connection per worker, second live start refused

- **Actor:** a NATS application on worker A and worker B; each lane starts one
  public connection and client handle with `Connection.startOn e config`, and worker A attempts a second
  live start on its own executor.
- **Boundary:** public `Connection.startOn` with an executor and public
  `Connection.flush`; the controlled loopback peer records accepted connections
  and parsed commands against their connection ids.
- **Given:** the peer is listening; worker A and worker B each have an executor
  and carrier loop on their own OS thread.
- **When:** worker A starts a connection, then calls `Connection.startOn` on worker A a
  second time while the first connection is live and not closed; worker B starts
  its client; each accepted worker issues one public `flush`.
- **Then:** the peer accepted exactly two connections in total, one per worker
  (`wc2a-one-connection-per-worker`), with worker A's flush `PING` parsed on
  the same connection id as worker A's handshake `CONNECT` and `PING` and
  worker B's flush `PING` parsed on worker B's distinct connection id; worker
  A's second start returns `.error .connectionExists` and the peer log contains
  no third accept or handshake (`wc2a-second-start-refused`).
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  the existing start and flush boundary has no worker table or duplicate-start
  refusal: both worker A starts succeed and the peer accepts three connections,
  so both relations fail at their own assertion. The relation is therefore red
  at base.

**Why:** one live connection per worker is what lets a handle be pinned to the
worker that started it. A second start on the same live worker must be refused
as a typed error and must not open a wire connection, while the two valid
starts remain a same-run positive control that the peer observes both worker
flushes on their own connections.

### WC2b — off-worker client operation refused

- **Actor:** a NATS application with worker A owning a started client and
  worker B issuing a public client operation on that handle from worker B's
  lane.
- **Boundary:** public `Client.publish` and `Connection.flush` on worker A's
  connection, and the peer's ordered parsed-command log.
- **Given:** worker A has started its client and completed the handshake;
  worker A issues an on-worker control `publish` to a unique subject and a
  `flush`, and the peer log barrier shows that control `PUB` parsed on worker
  A's connection before the off-worker attempt is judged.
- **When:** worker B invokes `Client.publish` with a distinct unique subject
  and payload on worker A's client handle from worker B's lane.
- **Then:** the off-worker publish returns `.error .wrongWorker`; the peer's
  parsed log contains zero `PUB` rows for the off-worker subject and payload;
  the same-run on-worker control and second control `PUB`s are each parsed
  exactly once on worker A's connection (connection 0); the peer accepted one
  connection; and worker A's connection remains open with its on-worker
  operations succeeding (`wc2b-off-worker-publish-refused`).
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  public `Client.publish` has no lane check: the off-worker publish returns
  `ok`, the peer parses the off-worker `PUB`, and the relation fails at its own
  assertion. The relation is therefore red at base.

**Why:** a handle belongs to the worker lane that started its client, so a
legal public publish issued from another worker lane must be refused before it
reaches the wire. Binding the positive control's parsed `PUB` rows to worker
A's own connection proves the detector is live in the same run before judging
the off-worker absence.

### WC2c — off-worker subscription read refused without consuming the mailbox

- **Actor:** a NATS application with worker A owning a subscription and worker
  B issuing a public subscription read on that handle from worker B's lane.
- **Boundary:** public `Client.subscribe`, public `Subscription.tryNext` and
  `Subscription.next`, and the controlled peer's parsed `SUB`, scripted `MSG`
  and `UNSUB` log.
- **Given:** worker A starts its connection and client handle and subscribes to a subject through
  public `Client.subscribe`; the peer parses the `SUB` with the returned sid,
  sends one `MSG` for that subject and payload, and answers a worker A
  `Connection.flush` with `PONG` so the delivery is in the subscription mailbox.
- **When:** worker B calls public `Subscription.tryNext` on worker A's
  subscription handle from worker B's lane.
- **Then:** the off-worker `tryNext` returns `.error .wrongWorker`; worker A's
  immediately following on-worker `Subscription.next` returns exactly that
  subject and payload, showing the refused read did not consume the mailbox;
  and the peer records no `UNSUB` for that sid
  (`wc2c-off-worker-subscription-read-refused`). If the off-worker read is not
  the typed refusal, the relation fails immediately and the on-worker read is
  not awaited.
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  public `Subscription.tryNext` has no lane check: the off-worker read returns
  the queued message instead of a refusal, and the relation fails at its own
  assertion. The relation is therefore red at base.

**Why:** refusing an off-worker read must not remove the message from the
owner's mailbox. Evaluating the typed refusal before the on-worker `next`
keeps the base run from blocking on a consumed mailbox, and the exact
subject/payload read plus the absence of `UNSUB` bind the refusal to the
mailbox's preservation.

### WC2d — unbound context refused with no wire effect

- **Actor:** a NATS application with worker A owning a started client and a
  harness task context with no owner lane created through public
  `Task.Ctx.unbound`.
- **Boundary:** public `Client.publish` stepped as a `Task.Async` under the
  unbound context, and the controlled peer's parsed-command log.
- **Given:** worker A has started its client and completed the handshake; the
  harness steps the operation under `Task.Ctx.unbound` and drives its resumed
  steps until settlement.
- **When:** the harness steps a public `Client.publish` on worker A's client
  for a unique unbound subject and payload under the unbound context.
- **Then:** the operation returns `.error .workerUnbound`; the peer log
  contains zero `PUB` rows for the unbound subject; and the same-run on-worker
  control `Client.publish` of a distinct subject succeeds and is parsed on
  worker A's connection (`wc2d-unbound-context-refused`).
- **Base and reachability:** at base `3f69edd758174f200203a3a1977a2c51feb79821`
  public `Client.publish` has no owner-lane requirement: the stepped operation
  succeeds and the peer parses the unbound `PUB`, so the relation fails at its
  own assertion. The relation is therefore red at base.

**Why:** a context with no owner lane carries no worker identity, so a public
operation cannot be attributed to a worker connection and must be refused with
the typed unbound-context error without writing to the wire. The same-run
on-worker control shows the publish path is live on worker A's connection.

### WC2e — executor-taking start and typed worker-refusal vocabulary

- **Actor:** a NATS application checking the public surface of the connection
  source that WC2a-WC2d use.
- **Boundary:** the public declarations in `NatsTransport/LeanIn/Connection.lean`:
  `Connection.startOn` taking a `LeanIn.Runtime.Executor cap`,
  `Connection.Testing.startWithFetchClock` and `startWithRecoveryClock` taking that
  executor, and the `ConnectionError` constructors `workerUnbound`, `wrongWorker`
  and `connectionExists`.
- **Given:** the connection source under the package directory.
- **When:** the selector checks the declarations and confirms no old-signature
  `def start (` remains.
- **Then:** `Connection.startOn` with an executor and both executor-taking testing
  starts exist, no old-signature start remains
  (`wc2e-executor-start-surface`), and the three worker-refusal constructors
  are declared (`wc2e-typed-refusal-vocabulary`).
- **Base and reachability:** this is a new public surface (new surface), not a
  behavioral red run. At base `3f69edd758174f200203a3a1977a2c51feb79821`, a
  literal source search for `startOn|workerUnbound|wrongWorker|connectionExists`
  over base `Client.lean` and `Dispatch.lean` has no matches (exit 1); a
  separate detector-validity control using the same search on base
  `Client.lean` for `^def start|unsupportedScheme` finds the existing base
  declarations (`Client.start`, `ClientError.unsupportedScheme`, exit 0).
  Equivalent-exposure check: the earlier start takes only `Config` and an
  optional greeting clock with no executor argument, and `ClientError` has no
  worker-refusal constructors, so no base name exposes this surface.

**Why:** the worker-lane behavior is expressed through one executor-taking
start and three typed refusals; pinning their presence on the public source
separates the new vocabulary from the existing start boundary that carries the
red behavioral relations of WC2a-WC2d.

## CH1 — Client handle defaults layer over each call and stay independent

- **Actor:** a NATS application on dedicated worker lanes that creates public
  `Client` handles with `Connection.client connection config` and uses their
  `Client.publish`, `Client.request`, `Client.subscribe`, `Subscription.next`,
  `Subscription.tryNext` and `Connection.flush` operations against one real
  loopback `nats-server` 2.15.3 or one controlled loopback peer.
- **Boundary:** public `Connection.startOn`, `Connection.client`, `Client.config`,
  `Client.publish`, `Client.request`, `Client.subscribe`, `Subscription.subject`,
  `Subscription.next`, `Subscription.tryNext` and `Connection.flush`; the
  broker's own debug/trace log names the parsed `SUB`, `PUB` and `HPUB` rows,
  and the controlled loopback peer records every parsed command, connection end
  and scripted `MSG` with its connection id.
- **Given:** the broker or peer is reachable on loopback. For the header merge
  checks, a publisher and a caller handle carry default headers with fields
  `(A,1)`, `(B,2)`, `(A,3)`, `(c,4)` and the calls pass header block `(A,9)`,
  `(b,8)`, `(A,7)`; the request is delivered to a responder subscribed on the
  service subject. For the timeout check, one handle has
  `defaultRequestTimeoutMs := 0`, the controlled peer receives a request and
  never answers, and a request with `timeoutMs := some 5000` is answered by a
  scripted `MSG` on the reply inbox the peer parsed. For the subscription-options
  check, one handle has `defaultSubscriptionOptions := { queueCapacity := 1,
  queuePolicy := .dropNewest }` and subscribes with no options, a second handle
  subscribes with `options := some { queueCapacity := 4 }`, and the peer sends
  two scripted `MSG` frames to each subscription's subject and returned sid. For
  the subject-prefix check, a handle has `subjectPrefix := some "pre"` and a
  responder subscribes on `pre.svc`. For the independence check, two handles
  over one connection carry distinct default headers (`X: A` with prefix `a`,
  `X: B` with prefix `b`) while a subscriber on another connection is
  subscribed to `a.x` and `b.x`.
- **When:** the application publishes `x` through each configured handle,
  issues the request through the default-header caller handle and a responder
  publishes its answer on the request's reply subject, issues the timeout
  default request and its override request, subscribes with the configured
  default and override option sets and flushes the connection, publishes and
  subscribes and requests through the prefixed handle, and publishes `x`
  through each independent handle; it then reads each subscriber's deliveries
  and try-next result and the broker or peer records for the exact subjects and
  sids.
- **Then:** the publisher's delivered `Nats.Msg.headers` equals the structured
  statusless block with ordered fields `(B,2)`, `(c,4)`, `(A,9)`, `(b,8)`,
  `(A,7)` with subject and payload bound to the publish
  (`ch1-publish-default-header-merge`); the responder's delivered request
  carries the same merged structured block and the responder's reply on the
  parsed reply subject settles the caller's request with the reply bytes and
  that same inbox (`ch1-request-default-header-merge`); the default timeout 0
  request settles as `.ok (.error .timeout)` while the peer has parsed its
  subject and payload, and the `timeoutMs := some 5000` request settles as
  `.ok (.ok msg)` with the scripted reply bound to its parsed inbox
  (`ch1-default-request-timeout`); the cap-1 `.dropNewest` subscription returns
  the first scripted message and then `.empty` from `tryNext` while the override
  subscription returns both messages in order, with peer `SUB`/`MSG` rows bound
  to each subject and sid (`ch1-subscription-options-default`); the prefixed
  subscription reports subject `pre.y` and the broker parses that `SUB`, the
  publish is parsed on `pre.x`, and the request is parsed on `pre.svc` on the
  same connection, delivered to the `pre.svc` responder and settled with the
  reply bytes on the reply inbox (`ch1-subject-prefix-application-subjects`);
  and each handle's delivery has its own subject and exact default header block
  with no cross-bleed, both handles' `Client.config` fields match their own
  defaults, and both subscriptions remain bound on the subscriber connection
  (`ch1-independent-client-defaults`).

**Why:** a handle's immutable defaults are what let one connection serve many
short-lived callers without each call restating its headers, timeout, options
or subject scope. Binding the delivered structured header block to the exact
merge order, the timeout to its own call, the queue bound to the option set,
the wire subjects to the prefix, and each delivery to its own handle's defaults
distinguishes a shared mutable configuration or a case-folded merge from
per-handle defaults that layer over each call and stay independent.
