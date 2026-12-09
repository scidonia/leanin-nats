# TCP pull-fetch scenarios

Each scenario below drives one `Client.fetch` call through the public TCP batch
API against a deterministic loopback peer, and states the observable result and
the peer-parsed frames. Every scenario starts its own peer and client (or
clients) inside its own run, and a scenario whose Given needs a valid control
establishes that control inside the same run, so no scenario reads another's
counters or side effects. The peer, the manual clock and the scenario driver are
described under **Fixture** and **Running** at the end.

## TCP8 — valid one-message batch control

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP `SUB`/`PUB`/`UNSUB`
  frames.
- **Given:** a started client connected to the loopback peer; the peer answers
  a one-message request with the terminal `404 No Messages` status.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.noMessages ...)` whose description is `No Messages`; the peer
  parses exactly one new `SUB` on `FETCH.contracts.fetch.batch.0` and exactly one
  new `PUB` on `$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS` whose reply field is
  exactly that `SUB` subject; after a subsequent flush succeeds, the
  peer's parsed-frame record holds exactly one `UNSUB` whose sid is that fetch's
  parsed `SUB` sid.

## TCP8 — two-message batch

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP `SUB`/`PUB`/`UNSUB`
  frames.
- **Given:** a fresh client against the scenario's own loopback peer first runs
  its own valid one-message control: the call returns the terminal 404, the
  peer parses one `SUB` on `FETCH.contracts.fetch.batch.0`, one `PUB` on
  `$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS` whose reply field is that `SUB`
  subject, and after a flush one `UNSUB` whose sid is that `SUB` sid. The peer
  then answers the two-message request with two distinct deliveries on the
  request's inbox, carrying their own subjects, reply fields and bodies.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 2 }`
  once.
- **Then:** the peer parses exactly one new `SUB` on
  `FETCH.contracts.fetch.batch.1` and exactly one new `PUB` on
  `$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS` whose reply field is exactly that
  `.1` `SUB` subject; the call returns `Except.ok` with both deliveries in
  arrival order, each retained with its parsed subject, reply field and payload,
  and `status = none`; after a subsequent flush succeeds, the
  peer's parsed-frame record holds exactly one `UNSUB` whose sid is that fetch's
  parsed `.1` `SUB` sid.

## TCP8a — zero-batch outgoing refusal

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP `PUB` frames.
- **Given:** a fresh client against the scenario's own loopback peer first runs
  its own valid batch-1 control, whose parsed request `PUB` and matching
  `UNSUB` affirm the publication counter.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 0 }`
  once.
- **Then:** the call returns `ClientError.fetchRequest`; after a successful
  flush, the peer's publication count has not increased.

## TCP8b — invalid stream name refusal

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP `SUB`/`PUB`
  frames.
- **Given:** a fresh client against the scenario's own loopback peer first runs
  its own valid batch-1 control, whose parsed `SUB`, request `PUB` and matching
  `UNSUB` affirm the subscription and publication counters.
- **When:** the caller calls `Client.fetch "ORDERS.BAD" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `ClientError.fetchRequest`; after a successful
  flush, neither the peer's `SUB` nor its `PUB` count has increased.

## TCP8c — invalid consumer name refusal

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP `SUB`/`PUB`
  frames.
- **Given:** a fresh client against the scenario's own loopback peer first runs
  its own valid batch-1 control, whose parsed `SUB`, request `PUB` and matching
  `UNSUB` affirm the subscription and publication counters.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS.BAD" { batch := 1 }`
  once.
- **Then:** the call returns `ClientError.fetchRequest`; after a successful
  flush, neither the peer's `SUB` nor its `PUB` count has increased.

## TCP8d — locally expired partial batch

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result, the manual clock's armed deadlines,
  and the peer-parsed `SUB`/`UNSUB` frames after a flush.
- **Given:** a client started with `Client.Testing.startWithFetchClock` on a
  manual fetch clock whose virtual time starts at zero; the peer delivers one
  distinct message on the request's inbox and then stays silent; the
  server-timeout behavior is exercised by its own scenario.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 2 }`
  once with `timeoutMs := 1000`, and the driver advances the client's clock to
  the armed deadline after the delivery is accepted and the fetch has armed its
  next wait.
- **Then:** the fetch armed the absolute deadline `1000` for both waits; the
  call returns `Except.ok` with exactly the one received message, its parsed
  subject, reply field and payload intact, and `status = none`; after a
  subsequent flush succeeds, the peer's parsed-frame record holds exactly one
  `UNSUB` whose sid is the deadline call's parsed `SUB` sid.

## TCP8e — server 408 control

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a fresh client started with `Client.Testing.startWithFetchClock` on
  a manual fetch clock whose virtual time starts at zero, and a peer that
  answers with `408 Request Timeout`.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once with `timeoutMs := 1000`, with no clock advance.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.requestTimeout ...)` whose description is `Request Timeout`.

## TCP8f — pending fetch ended by client close

- **Actor:** a NATS application caller using the public batch-fetch API.
- **Boundary:** the public `Client.close` result, the peer-observed client
  session-close signal, and the pending `Client.fetch` typed transport result.
- **Given:** a client started with `Client.Testing.startWithFetchClock` on a
  manual fetch clock whose virtual time starts at zero, and a peer that
  withholds every reply; the caller has started exactly one public
  `Client.fetch "ORDERS" "WORKERS" { batch := 1 }` task with `timeoutMs := 1000`,
  its request has been published, and the fetch has armed the absolute deadline
  `1000`.
- **When:** the caller closes the client with the public `Client.close` action.
- **Then:** `Client.close` returns `Except.ok ()`; the peer observes the client
  connection ending (its count of closed client sessions rises); and the pending
  fetch returns `Except.error (.transport ...)` before the local deadline
  elapses — the fetch's armed deadline was `1000` and the clock is never
  advanced. No wire `UNSUB` is asserted for this case, since connection teardown
  releases the subscription.

## TCP8g — a live inbox-withdrawal refusal is returned to the caller

- **Actor:** a NATS application caller using the public TCP `Client.fetch` API.
- **Boundary:** the `Client.fetch` result and the peer-parsed TCP
  `SUB`/`PUB`/`UNSUB` frames.
- **Given:** the scenario starts its own loopback peer and a fresh control
  client; one valid batch-1 fetch on that client returns the terminal 404 and
  the peer parses one `SUB` on `FETCH.contracts.fetch.batch.0`, one request
  `PUB` whose reply field is that `SUB` subject, and after a flush one `UNSUB`
  whose sid is that `SUB` sid, so the same detector has observed a successful
  withdrawal. The control client is closed. A second fresh client is then
  started through
  `Client.Testing.startWithFetchClockAndUnsubscribeFailure`, which arms exactly
  one `ClientError.command (.subscription "injected-fetch-sid")` for its next
  fetch-inbox withdrawal, and the peer answers that client's one-message request
  with the terminal `404 No Messages` status.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once on that fresh client.
- **Then:** the call returns exactly
  `Except.error (.command (.subscription "injected-fetch-sid"))`, not a
  successful 404 batch; the peer parses exactly one new `SUB` and exactly one
  new `PUB` on `$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKERS` whose reply field is
  that `SUB` subject; and the peer records no new `UNSUB` at all, because the
  withdrawn inbox's `UNSUB` was refused.

## Fixture

`NatsTransportTest/ContractFetchBatch.lean` contains the loopback peer inline.
It binds loopback and an OS-chosen port, speaks one `INFO` greeting, answers
`PING` with `PONG`, and reads the client's binary NATS commands. It records every
`SUB` and `PUB` it parses, including a `PUB` body taken by the declared length,
maintains the live subscription table that `SUB` inserts into and `UNSUB`
removes from, records the sid of every `UNSUB` it parses, and answers a request
publication on the inbox the publication names. A request for two messages is answered with two `MSG` frames carrying
distinct subjects, reply fields and bodies; any other request is answered with
the `HMSG` header frame a server uses for `404 No Messages`, unless the run
overrides the answer with a status or a single paced delivery.

The same file carries the manual `FetchClock` the deadline scenarios receive:
virtual time starting at zero, an `armed` channel announcing each wait's
absolute deadline while the fetch arms it, a queue of the waiters a `waitUntil`
registers, an explicit `advanceTo` that stores the new virtual time and resolves
the waits it reaches, and a per-wait `Selector` whose try, register and
unregister hooks implement the selectable wait. The manual-clock scenarios start
their client with `Client.Testing.startWithFetchClock`, so `Client.fetch` reads
that client's clock rather than taking one as an argument. Every scenario starts
its own peer and client (or clients) and registers each for shutdown at the end
of the run; a scenario that needs a valid control runs it first on its own fresh
client, so neither a counter nor a subscription from another scenario is read.
The cleanup-refusal scenario first runs its own positive control on a fresh
client — a valid batch-1 fetch with a parsed `UNSUB` for its own `SUB` — then
closes that client and starts a second client through
`Client.Testing.startWithFetchClockAndUnsubscribeFailure`, which arms one
refused fetch-inbox withdrawal before that client's first fetch. It reaches no
broker process and no other host.

## Running

From `packages/transport-tcp`:

    timeout 60 nix develop -c lake build NatsTransportTest.Checks NatsTransportTest.ContractFetchBatch && timeout 60 nix develop -c lake env lean --run NatsTransportTest/ContractFetchBatch.lean

With no argument every scenario runs. Passing `TCP8g` runs only the
cleanup-refusal scenario:

    timeout 60 nix develop -c lake build NatsTransportTest.Checks NatsTransportTest.ContractFetchBatch && timeout 60 nix develop -c lake env lean --run NatsTransportTest/ContractFetchBatch.lean TCP8g

Any other argument prints the accepted command shape and exits `2`.

A passing run prints one `PASS` line per scenario and exits `0`. A valid request
that does not return its deliveries, a retained message whose parsed fields
differ, a refusal that is not `ClientError.fetchRequest`, a refusal that left a
`SUB`/`PUB` on the wire, a deadline that drops the received message, a completed
fetch whose parsed `SUB` sid has no matching parsed `UNSUB`, a pending fetch
that does not end with its typed transport error, or a fetch that reports a
successful batch although its live inbox withdrawal was refused prints `FAIL`
with the observed result and exits `1`.
