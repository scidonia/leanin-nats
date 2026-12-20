/-
# `NatsTransportLeanIn`

The LeanIn-backed NATS transport. `NatsTransport.LeanIn.Tls` upgrades a
connected carrier handle to a verified TLS stream (`Tls.startOn`) and reads the
direct-TLS plaintext preface (`Tls.readPrefaceOn`), both over any handle's
`LeanIn.Net.Transport` dictionary and the shared `sc_tls` session;
`Tls.start`, `Tls.readPreface` and `Tls.readPrefaceUntil` stay `PinnedClient`
wrappers. `NatsTransport.LeanIn.WebSocket` is the RFC 6455 client over the
shared `Http.WebSocket` and `Http.Wire` codecs. `NatsTransport.LeanIn.Channel`
connects `tcp://`, `tls://`, `ws://` and `wss://` endpoints and carries bytes
over the resulting carrier.

`NatsTransport.LeanIn.Dispatch` holds the worker connection engine — one
born-pinned connection per NATS-using worker, dialled by a long-lived
`Runtime.connectPinned` body on that worker's executor with per-worker session
state, reconnect through the typed episode exit and durable handler
registrations — beside the retained bounded `Handoff` primitive and the
`Episode`/`PullSubscription` facade over the engine.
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
service responder and handler path: each service route registers durable
subscriptions on the supplied client's worker connection (`tcp` and `tls` are
served; `ws` and `wss` are refused and deferred).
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
