# The public LeanIn JetStream runtime over Flow, Pull and Push

The runtime contracts drive the public
`Nats.Transport.LeanIn.JetStreamRuntime` entrypoints and the public
nonblocking `Subscription.tryNext` read. The `flow`, `try-next`, `pull` and
`push` selectors drive a controlled loopback peer; the `broker` selector drives
a real loopback `nats-server` 2.15.3 with JetStream. Each application `When`
invokes one public operation exactly once, so the contract is that invocation
and the frames one client connection carries, not a private operation or a core
function. The `flow` selector carries two scenarios: the ordered Flow relation
and a deterministic heartbeat-timeout recovery on a test clock. The
`try-next` selector carries the three nonblocking read outcomes; the fetch
deadline contract lives in `tests/L2-client-tcp.contract.md`.

The controlled peer completes `INFO`/`CONNECT`/`PING`/`PONG`, parses complete
NATS commands and messages, and sends only the frames the contract scripts: a
work delivery after the matching `SUB`, a second push delivery only after the
first delivery's exact `-NAK`, and, for a pull fetch, the delivery on the reply
inbox the consumer-next request named. It models no broker storage, consumer,
redelivery policy or server state, and no real broker is used for those three
contracts. It keeps one ordered event record per connection, and each record
carries a monotone ordinal, the connection, the direction, the parsed command,
subject, reply subject, sid, status field, complete payload, the parsed
acknowledgement address when the subject is one, and a fetch request's parsed
`batch`. Every relational assertion binds both operands from those parsed
records and compares ordinals on the same connection; no assertion searches
concatenated event text.

The peer shuts its write side down after the settlement the contract names, so
a run that reaches its settlement ends through the client's own end instead of
waiting out a heartbeat. A wait for an expected adapter command after the
handshake is bounded: its absence is recorded and the scenario continues to
its `Then`, never to a setup error.

The broker-backed contract starts one loopback `nats-server` 2.15.3 with
JetStream and a temporary store, config and debug/trace log per invocation,
creates stream `SERVICE` and its three durable consumers through the public
client's request operation, and runs the three public adapter entrypoints
sequentially in one runtime. It reads the server's own parsed trace, which
names each accepted connection and every command and payload the server parsed,
and it reads `CONSUMER.INFO` for the configured consumers and, after Flow's
settlement, for the broker-owned acknowledgement floor. It does not reuse a
controlled peer for these observations and makes no claim beyond the loopback
`nats-server` 2.15.3 with JetStream enabled.

The driver is `NatsTransportLeanInTest.ContractJetStreamRuntime`, the root of
the non-default `nats-transport-leanin-contract-jetstream` target. Its `flow`,
`try-next`, `pull`, `push` and `broker` selectors run these contracts; every
existing `c1` … `c9` argument is delegated unchanged to
`NatsTransportLeanInTest.ContractJetStream`. A selector prints one
`JETSTREAM|<relation>|PASS|…` or `JETSTREAM|<relation>|FAIL|…` line per relation
and ends with `JETSTREAM|result|PASS|<selector>` or
`JETSTREAM|result|FAIL|<selector>`. It exits `0` when every relation holds, `1`
when a relation fails, and `2` only when the run cannot establish setup — for
the `broker` selector, a missing or unpinned server, a process, port or client
start failure, or a stream or consumer creation failure. For that selector a
missing event, timeout, configuration mismatch, acknowledgement-floor mismatch
or any false relation after setup exits `1`. No scenario reaches a network
outside loopback.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake exe nats-transport-leanin-contract-jetstream flow'
nix develop -c bash -c 'cd packages/transport-leanin && lake exe nats-transport-leanin-contract-jetstream try-next'
nix develop -c bash -c 'cd packages/transport-leanin && lake exe nats-transport-leanin-contract-jetstream broker'
```

The `broker` selector runs the broker-backed contract; `try-next`, `pull` or
`push` replaces `flow` in the first selector line.

## C1 — a Flow handler's result precedes the settlement of its delivery

- **Actor:** one application caller that starts the public LeanIn client and
  invokes public `Flow.run` once with the caller-owned runtime handle and
  blocking pool.
- **Boundary:** that public adapter invocation and its one client connection to
  one local controlled peer that parses `SUB`, the work `MSG`, the result
  `PUB`, and the settlement `PUB`.
- **Given:** a completed `INFO`/`CONNECT`/`PING`/`PONG` handshake;
  `Flow.Config.push.delivery.ackPolicy := .explicit`,
  `Flow.Config.push.subject := "service.deliver.push"`,
  `orderedFrom := none`, and a positive `heartbeatTimeoutMs := some 5000`. The
  peer sends one work message after the matching `SUB`. Its JSON body parses to
  distinct `reply` and `body` fields, and its raw message reply parses as a
  `SERVICE`/`push-worker` acknowledgement address whose stream sequence is 41.
- **When:** the caller invokes `Flow.run` once. Its handler publishes `push:`
  followed by the parsed work `body` on that work record's parsed `reply` and
  then returns `.ack`.
- **Then:** `flow-result-before-ack` binds the work `MSG`'s parsed JSON `reply`
  and `body` to exactly one result `PUB` on that reply whose body is `push:`
  plus that same body, after the work `MSG` and before the settlement. On the
  same connection the order is `SUB < work MSG < result PUB < +ACK PUB`.
  `flow-ack-binding` binds that work `MSG`'s exact raw acknowledgement reply —
  parsed as stream `SERVICE`, consumer `push-worker`, stream sequence 41 — to a
  complete `+ACK` `PUB` on that same exact subject.

**Why:** the public Flow adapter must carry the result-before-settlement
relation and the exact acknowledgement address the core runtime decides, not a
reconstruction and not a settlement that overtakes the handler's publication.
This carries the push-operation relation through the public Flow entrypoint; it
does not claim a broker acknowledgement floor, broker redelivery, or storage
behavior.

## C1d — a Flow heartbeat timeout does not discard queued work

- **Actor:** one application caller that starts the public LeanIn client and
  invokes the Flow implementation once through the test-only
  `JetStreamRuntime.Testing.runFlowWithClock` seam, which delegates to the same
  private runner public `Flow.run` uses.
- **Boundary:** that invocation and its one client connection to a local
  controlled peer that parses `SUB`, the work `MSG`, the result `PUB`, and the
  settlement `PUB`.
- **Given:** a completed `INFO`/`CONNECT`/`PING`/`PONG` handshake;
  `Flow.Config.push.delivery.ackPolicy := .explicit`,
  `Flow.Config.push.subject := "service.deliver.push"`,
  `orderedFrom := none`, and `heartbeatTimeoutMs := some 5000`. The peer sends
  one work `MSG` after the matching `SUB` and answers the core flush's `PING`
  with `PONG`, so the delivery is queued before the first bounded read. The
  supplied `Runtime.Clock` fires its first `schedule` synchronously, and
  `nowMs` is the fixed reading `pure 0`; no live clock is consulted for the
  heartbeat timeout. Connection start, flush and the runtime polling are fixture
  setup only, and no relation depends on their elapsed time.
- **When:** the caller invokes the Flow implementation once.
- **Then:** `c1d-flow-timeout-recovered` reports a clean return rather than a
  `.stalled` failure; `c1d-flow-result-before-ack` binds the work `MSG`'s
  parsed `reply` and `body` to exactly one result `PUB` whose body is `push:`
  plus that same body, after the work `MSG` and before the settlement;
  `c1d-flow-ack-binding` binds that work `MSG`'s exact raw acknowledgement
  reply to a complete `+ACK` `PUB` on the same connection and subject.

**Why:** `withTimeout` enqueues the take before it arms the clock, so a
synchronous first schedule cancels the take while the message stays in the
mailbox. A transport that maps that timeout straight to silence discards
delivery work the core runtime already owes; the read must recheck the
subscription before reporting a stall. The scenario fixes the timeout instant
rather than waiting on a wall clock, so the same queued message reaches the
handler and the acknowledgement relation of C1 is preserved.

## C1a — an open empty subscription reads empty

- **Actor:** one application caller that starts a public LeanIn client,
  subscribes to `service.read.trynext`, and invokes public
  `Subscription.tryNext` once.
- **Boundary:** that public read and its one connection to a controlled
  loopback peer that parses the `SUB` and holds a later `MSG` until after the
  read.
- **Given:** the handshake is complete, the `SUB` is accepted, and the
  subscription's mailbox is open and empty.
- **When:** the caller invokes `tryNext` once.
- **Then:** `c1a-try-next-empty` reports `.empty`; the peer's later control
  `MSG` on the same subject and sid is emitted only after that read, and no
  second read happens.

**Why:** the read must distinguish an open mailbox with no value from one that
has ended. The later message is the positive control that the empty observation
was not an end, and sending it after the read keeps the observation's order
visible in the peer's record.

## C1b — a queued delivery reads as its bound message

- **Actor:** one application caller that starts a public LeanIn client,
  subscribes to `service.read.trynext`, and invokes public
  `Subscription.tryNext` once.
- **Boundary:** that public read and one controlled loopback peer that has
  already sent a parsed `MSG` on the subscribed subject and sid, and answers the
  probe `PING` with `PONG`.
- **Given:** the handshake is complete; the peer has delivered the `MSG` and
  the probe `PONG` shows the client routed it to the subscription.
- **When:** the caller invokes `tryNext` once.
- **Then:** `c1b-try-next-message` reports `.message` whose subject and payload
  equal the peer `MSG`'s parsed subject and payload, and the subscription's sid
  equals that `MSG`'s parsed sid.

**Why:** the nonblocking read must return the queued delivery itself, bound to
the subscription that received it, rather than an empty or ended sentinel. The
read's subscription sid and the peer's parsed sid are the same identifier, so a
read that loses the delivery or answers from another subscription fails the
relation.

## C1c — an ended subscription reads ended on every later read

- **Actor:** one application caller that starts a public LeanIn client,
  subscribes to `service.read.trynext`, withdraws it with public
  `Client.unsubscribe`, and invokes public `Subscription.tryNext` twice.
- **Boundary:** those two public reads and one controlled loopback peer that
  parsed the matching `UNSUB`.
- **Given:** the handshake is complete; the caller's successful `unsubscribe`
  ended the subscription after its queued prefix was drained, the peer parsed
  `UNSUB` for the same sid, and the caller's first `tryNext` returned `.ended`.
- **When:** the caller invokes `tryNext` once more.
- **Then:** `c1c-try-next-ended` reports `.ended` again, not `.empty`, for that
  subscription, and the peer's `UNSUB` carries the same sid on the same
  connection.

**Why:** after a withdrawal the mailbox is closed, and its ended state must be
stable: a read that consumes the close signal and reports emptiness on the next
call would invite a polling caller to retry a dead subscription. The second
read is the contract's action; the first is the Given that the ended state was
observed once. Binding both reads and the exact withdrawn sid fails a read that
reported emptiness after the end.

## C2 — a Pull run fetches one delivery at a time and binds each fetch and settlement

- **Actor:** one application caller that invokes public `Pull.run` once with
  the approved arguments `(handle) (pool) (client) (stream) (consumer)
  (coreConfig) (handler)`.
- **Boundary:** that public adapter call, its public `Client.fetch`
  operations, and the parsed request, delivery, result and settlement events on
  one controlled-peer connection.
- **Given:** the handshake is complete; `Connection.startOn e config` uses
  `inboxId := "l6pull"`; `Pull.Config` has explicit acknowledgements,
  `window := 1`, and an absolute deadline 5000 ms in the future; the adapter
  arguments are stream `SERVICE` and consumer `pull-worker`. The peer has two
  distinct work messages scripted and answers each observed fetch on that
  fetch's parsed reply inbox.
- **When:** the caller invokes `Pull.run` once. The first handler records its
  entry and waits on a local release gate; after the peer sends a probe `PING`
  and parses its matching `PONG`, the driver releases it. Each handler
  publishes `pull:` plus its own parsed body on its own parsed reply and
  returns `.ack`.
- **Then:**
  - `pull-fetch-binding` binds `SUB FETCH.l6pull.0` and `FETCH.l6pull.1` to
    their respective consumer-next `PUB` reply subjects, parses each request's
    `batch` as exactly 1, and binds each returned `MSG` subject and sid to that
    request's inbox and `SUB`.
  - `pull-window-order` uses the later second request as the same-run positive
    control for its fetch detector; if that control is absent the relation is
    false. It asserts the second request follows the first delivery's exact
    `+ACK` and that no second fetch `PUB` precedes that settlement.
  - `pull-result-settlement-order` binds each delivery's parsed payload
    `reply` and `body` to exactly one result `PUB` on that reply with `pull:`
    plus that same body, and its raw acknowledgement reply to a complete
    `+ACK`; the required same-connection order is first `SUB`, first fetch,
    first delivery, first result, first `+ACK`, second fetch, second delivery,
    second result, second `+ACK`.

**Why:** the pull loop's batch-one request, one-at-a-time window, payload-inbox
result and exact delivery settlement must survive the LeanIn adapter. Consumer
`max_waiting`, `deliver_subject`, broker descriptions and caller stdout are
outside this controlled-peer contract and are not inferred from it.

## C3 — a Push retry publishes one result and settles after it

- **Actor:** one application caller that invokes public `Push.run` once.
- **Boundary:** that public adapter call and one loopback peer's parsed
  delivery, result and settlement events; the peer sends the second scripted
  delivery only after the first delivery's exact settlement is parsed.
- **Given:** the handshake is complete; the push config uses explicit
  acknowledgements on `service.deliver.push`. The peer has one work message and
  its same-payload retry scripted, with raw acknowledgement subjects decoding
  to `SERVICE`/`push-worker`, stream sequence 51, and delivery 1 and 2
  respectively. It sends delivery 1 after the matching `SUB` and delivery 2
  only after the exact first `-NAK`.
- **When:** the caller invokes `Push.run` once. The handler uses a local
  one-shot result-publisher fake whose first call returns the typed
  `.error (.command (.connection …))` without writing a `PUB`, so the handler
  returns `.nak`; on the retry it delegates to public `Client.publish` and
  returns `.ack` only after that publication succeeds.
- **Then:**
  - `push-first-nak` binds delivery 1 to a complete `-NAK` on that delivery's
    exact raw acknowledgement reply.
  - `push-redelivery-binding` binds the later delivery 2 to the same parsed
    stream sequence 51 and orders it after that `-NAK`.
  - `push-retry-result-before-ack` binds the retry's parsed payload `reply` and
    `body` to exactly one result `PUB` on that reply with `push:` plus that
    same body, after delivery 2 and before a complete `+ACK` on delivery 2's
    exact raw acknowledgement reply.
  - `push-no-result-before-retry` uses the same exact predicate as the retry
    result above — the retry delivery's parsed `reply` and `push:` plus its
    parsed `body` — as its same-run positive control: exactly one matching
    result `PUB`, on the retry delivery's connection and after delivery 2, must
    exist, and no event matching that same reply and payload may precede
    delivery 2; without the positive control the relation is false rather than
    a successful absence claim.

**Why:** the retry must be a real second delivery of the same stream sequence,
the refused first attempt must not publish anything, and the retry's result
must precede its settlement. The controlled peer supplies the retry, so this
scenario does not claim broker redelivery or storage behavior.

## C4 — the broker-backed runs carry the Flow, Pull and Push relations

- **Actor:** one application caller that starts one driver client for the
  administration exchanges and work publications, and one fresh public LeanIn
  client per adapter run, invoking public `Flow.run`, `Pull.run` and `Push.run`
  once each in sequence.
- **Boundary:** those public adapter invocations, the driver's public
  `Client.request`, `Client.publish` and `Connection.flush` calls, and the loopback
  `nats-server` 2.15.3 JetStream broker's parsed debug/trace log and
  `CONSUMER.INFO` responses.
- **Given:** one loopback server with JetStream, a temporary store, config and
  log, and its OS-assigned port; stream `SERVICE` for `service.work.>`; three
  explicit-ack durable consumers — `flow-worker` filtered to
  `service.work.flow` and delivering on `service.deliver.flow`, `pull-worker`
  filtered to `service.work.pull` with no delivery subject and `max_waiting` 1,
  and `push-worker` filtered to `service.work.push` and delivering on
  `service.deliver.push`. The version check, stream creation, consumer
  creation and their `CONSUMER.INFO` exchanges succeed; the driver has
  published one Flow work message, two distinct Pull work messages and one
  Push work message, each a JSON object with distinct `reply` and `body`
  members.
- **When:** the driver invokes `Flow.run` once with explicit acknowledgements,
  subject `service.deliver.flow`, `heartbeatTimeoutMs := some 5000` and
  `orderedFrom := none`; then `Pull.run` once for `SERVICE`/`pull-worker` with
  explicit acknowledgements, `window := 1` and a deadline 5000 ms ahead; then
  `Push.run` once with explicit acknowledgements and subject
  `service.deliver.push`. The Flow handler publishes `flow:` plus its parsed
  body on its parsed reply and returns `.ack`; each Pull handler publishes
  `pull:` plus its own parsed body and returns `.ack`; the Push handler's local
  one-shot result publisher refuses the first attempt without writing a `PUB`,
  so that handler returns `.nak`, and on the broker's redelivery it publishes
  `push:` plus the same parsed body and returns `.ack`.
- **Then:** the pinned line
  `JETSTREAM|c4-broker-pinned|PASS|nats-server: v2.15.3; STREAM.CREATE and
  CONSUMER.INFO succeeded` is emitted only after the exact version check and
  the setup exchanges. `c4-consumer-config` binds each parsed `CONSUMER.INFO`
  configuration to its durable name, explicit acknowledgement policy, filter,
  applicable delivery subject and Pull's `max_waiting`. `c4-flow-result-before-ack`
  binds the Flow delivery's exact raw acknowledgement reply and parsed JSON
  reply/body to exactly one result `PUB` on that reply and a complete `+ACK`
  on the exact raw reply, in `MSG < result < +ACK` order on one connection,
  with the address parsed as `SERVICE`/`flow-worker`. `c4-flow-ack-floor`
  binds the delivery's parsed stream sequence to the post-settlement
  `CONSUMER.INFO` `ack_floor.stream_seq` at or past it. `c4-pull-fetch-binding`
  binds each `SUB FETCH.c4pull.0`/`.1` to the consumer-next `PUB` reply subject
  and parsed `batch` 1, and the returned delivery's sid to that `SUB` on the
  same connection. `c4-pull-window-order` requires the second request after
  the first delivery's exact `+ACK`, using that second request as its positive
  control, and no second request before that settlement.
  `c4-pull-result-settlement-order` binds each delivery's parsed payload
  reply/body to exactly one result `PUB` and its exact raw acknowledgement to
  a complete `+ACK`, in the full first-fetch, first-delivery, first-result,
  first-`+ACK`, second-fetch, second-delivery, second-result, second-`+ACK`
  order on one connection. `c4-push-first-nak` binds the first delivery to one
  exact `-NAK` on its raw acknowledgement. `c4-push-redelivery-binding` binds
  the broker's later delivery to the same parsed stream sequence and orders it
  after that `-NAK`. `c4-push-retry-result-before-ack` binds the retry's parsed
  reply/body to exactly one result `PUB` after the retry and before a complete
  `+ACK` on the retry's exact raw acknowledgement.
  `c4-push-no-result-before-retry` first requires that post-retry result as its
  same-run positive control, then asserts no matching result `PUB` precedes the
  retry delivery. A JetStream delivery is bound through the sid of the
  subscription that asked for it: the server preserves the stored message's
  subject in the delivered frame and routes it to the deliver-subject or
  fetch-inbox subscription.
- **Why:** the broker decides delivery identity, ordering, redelivery and the
  acknowledgement floor, which a scripted peer cannot establish. The observation
  is scoped to the loopback `nats-server` 2.15.3 with JetStream enabled and
  makes no claim for other versions, clusters, accounts, TLS or performance.
  The driver closes each adapter client once its relations can be read, bounds
  the run-handle wait, shuts the pool and the runtime loop down, and the
  fixture stops and reaps the server (including its verified forced-kill path)
  and removes the temporary directory on every path.
