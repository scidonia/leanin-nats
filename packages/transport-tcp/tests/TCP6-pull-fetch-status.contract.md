# TCP pull-fetch status scenarios

Each scenario below drives one `Client.fetch` call through the public TCP batch
API and states the typed outcome the peer's status frame produces. The peer is
described under **Fixture** and **Running** at the end.

## TCP6 — 404 no messages

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a started client connected to the loopback peer; the peer answers
  the request's inbox with a `404 No Messages` header frame and no delivery.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.noMessages ...)` whose description is exactly `No Messages`.

## TCP6 — 408 request timeout

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a started client connected to the loopback peer; the peer answers
  the request's inbox with a `408 Request Timeout` header frame and no delivery.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.requestTimeout ...)` whose description is exactly
  `Request Timeout`.

## TCP6 — 409 consumer deleted

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a started client connected to the loopback peer; the peer answers
  the request's inbox with a `409 Consumer Deleted` header frame and no
  delivery.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.consumerDeleted ...)` whose description is exactly
  `Consumer Deleted`.

## TCP6 — 100 idle heartbeat

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a started client connected to the loopback peer; the peer answers
  the request's inbox with a `100 Idle Heartbeat` header frame followed by one
  distinct delivery.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the heartbeat neither ends the batch nor consumes a batch slot, so
  the call returns `Except.ok` with exactly the one delivery that followed it,
  its parsed subject, reply field and payload intact, and `status = none`.

## TCP6 — unrecognized status

- **Actor:** a NATS application caller using the public TCP batch-fetch API.
- **Boundary:** the `Client.fetch` result.
- **Given:** a started client connected to the loopback peer; the peer answers
  the request's inbox with a `499 Unrecognized Status` header frame and no
  delivery.
- **When:** the caller calls `Client.fetch "ORDERS" "WORKERS" { batch := 1 }`
  once.
- **Then:** the call returns `Except.ok` with no messages and
  `status = some (.unknown 499 ...)`, preserving the code `499` and the exact
  description `Unrecognized Status`.

## Fixture

`NatsTransportTest/ContractFetchStatus.lean` contains the loopback peer inline.
It binds loopback and an OS-chosen port, speaks one `INFO` greeting, answers
`PING` with `PONG`, and reads the client's binary NATS commands. It answers a
request publication on the inbox the publication names with the scripted reply
frames: an `HMSG` header frame for a status or a `MSG` frame for a delivery, both
carrying the exact bytes of the scenario. It reaches no broker process and no
other host.

## Running

From `packages/transport-tcp`:

    timeout 60 nix develop -c lake build NatsTransportTest.Checks NatsTransportTest.ContractFetchStatus && timeout 60 nix develop -c lake env lean --run NatsTransportTest/ContractFetchStatus.lean

A passing run prints one `PASS` line per status and exits `0`. A status that is
not reported as its typed outcome, a terminal status that retains a delivery, a
heartbeat that ends the batch or consumes a slot, or an unrecognized status whose
code or description differs prints `FAIL` with the observed batch and exits `1`.
