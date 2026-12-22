/-
# `NatsTransportLeanIn`

The LeanIn-backed NATS transport. `NatsTransport.LeanIn.Tls` upgrades a
connected carrier handle to a verified TLS stream (`Tls.startOn`) and reads the
direct-TLS plaintext preface (`Tls.readPrefaceOn`), both over any handle's
`LeanIn.Net.Transport` dictionary and the shared `sc_tls` session;
`Tls.start`, `Tls.readPreface` and `Tls.readPrefaceUntil` stay `PinnedClient`
wrappers. `NatsTransport.LeanIn.WebSocket` is the thin adapter over
`WebSocketLeanin`'s pinned client and Socket view, mapping its typed failures,
serializing writes and close, and keeping the NATS binary-route text refusal.
`NatsTransport.LeanIn.Channel` connects `tcp://`, `tls://`, `ws://` and
`wss://` endpoints and carries bytes over the resulting carrier. The core's `Nats.Headers.Builder` module (imported
by `Nats.lean`) supplies the checked `HeaderBlock.fromPairs` constructor and
the exact-byte merge helpers `HeaderBlock.mergeFields` and
`Nats.Headers.mergeHeaders` that the client handle's default headers use.

`NatsTransport.LeanIn.Dispatch` holds the worker connection engine — one
born-pinned connection per NATS-using worker, with per-worker session state,
reconnect through the typed episode exit and durable handler registrations:
`tcp://` and `tls://` episodes dial and run through `Runtime.connectPinned`
and its `PinnedConn` machines, while `ws://` and `wss://` episodes dial
`WebSocketLeanin`'s pinned client from a non-PinnedConn compiled owner machine
and reader spawned on the worker lane — beside the retained bounded `Handoff`
primitive and the `Episode`/`PullSubscription` facade over the engine.
`NatsTransport.LeanIn.Connection` is the public worker connection owner:
`Connection.startOn` takes the worker's executor, `Connection.config`, `flush`,
`close`, `drain`, terminal waits, events and `verifyWorker` carry the connection
lifecycle, and the program registry's `Connection.closeAll`/`Connection.drainAll`
end every live connection on its own worker lane. `NatsTransport.LeanIn.Client`
is the cheap short-lived worker-bound handle created by `Connection.client` with
per-handle defaults (default headers, request timeout, subscription options and
subject prefix); every handle operation checks the calling worker lane and open
state, and `Client.close` releases only that handle's subscriptions,
registrations and in-flight callers. `ConnectionError` is the shared typed error
of connection, client handle, service handle and JetStream operations.
`NatsTransport.LeanIn.Handler` and `NatsTransport.LeanIn.Service` carry the
service responder and handler path: `Connection.service` creates a short-lived
worker-bound `Service` handle whose five routes register durable subscriptions
on its worker connection using the handle's subscription options and
queue-group default (all four carriers — `tcp`, `tls`, `ws` and `wss` — are
served through the per-worker connection engine and its socket view), and
`Service.drain` and
`Service.close` release only that service handle's registrations and in-flight
work.
`NatsTransport.LeanIn.JetStream` and `NatsTransport.LeanIn.JetStreamRuntime`
carry publish-with-acknowledgement, batch pulls, and the JetStream runtime
flows. `NatsTransport.S3Gate` is the internal in-process gate the service drain
and publication-fault fixtures arm.
-/
import NatsTransport.S3Gate
import NatsTransport.LeanIn.Tls
import NatsTransport.LeanIn.WebSocket
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.Dispatch
import NatsTransport.LeanIn.Connection
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Handler
import NatsTransport.LeanIn.Service
import NatsTransport.LeanIn.JetStream
import NatsTransport.LeanIn.JetStreamRuntime
