/-
# `NatsTransportLeanIn`

The LeanIn-backed NATS transport. `NatsTransport.LeanIn.Tls` upgrades a pinned
TCP handle to a verified TLS stream over the shared `sc_tls` session and reads
the direct-TLS plaintext preface; `NatsTransport.LeanIn.WebSocket` is the RFC
6455 client over the shared `Http.WebSocket` and `Http.Wire` codecs; and
`NatsTransport.LeanIn.Channel` connects `tcp://`, `tls://`, `ws://` and
`wss://` endpoints and carries bytes over the resulting carrier.

`NatsTransport.LeanIn.Client` runs the NATS session over that channel,
`NatsTransport.LeanIn.Handler` and `NatsTransport.LeanIn.Service` carry the
service responder and handler path, and `NatsTransport.LeanIn.JetStream` and
`NatsTransport.LeanIn.JetStreamRuntime` carry publish-with-acknowledgement,
batch pulls, and the JetStream runtime flows. `NatsTransport.S3Gate` is the
internal in-process gate the service drain and publication-fault fixtures arm.
-/
import NatsTransport.S3Gate
import NatsTransport.LeanIn.Tls
import NatsTransport.LeanIn.WebSocket
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.Dispatch
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Handler
import NatsTransport.LeanIn.Service
import NatsTransport.LeanIn.JetStream
import NatsTransport.LeanIn.JetStreamRuntime
