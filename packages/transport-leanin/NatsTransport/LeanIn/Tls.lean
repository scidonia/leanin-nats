module

public import LeanIn.Net.Tls

/-!
# The package's verified TLS boundary

The package's TLS routes go through `LeanIn.Net.Tls`, and this module is their
only TLS import.

The verified session is inherited trusted native code: `sc_tls` v0.6.0 owns the
OpenSSL session over a pair of memory BIOs and exposes it as `Tls.Session`,
which neither reads nor writes a socket. `LeanIn.Net.Tls` is the adapter over
that session — it keeps the `LeanIn.Net.Tcp.Client` socket on LeanIn's runtime
and pumps the session, feeding it ciphertext from the socket and writing its
output back. The two are different surfaces: a transport-owned pump over
`Tls.Session` would have to rebuild the socket pairing, the direct-TLS preface,
the read/write/close behaviour and the error mapping that the adapter already
supplies, and the package has no TLS outcome that asks for a second
implementation.

Re-exporting the adapter unchanged keeps `LeanIn.Net.Tls.Config`, `.Error` and
`.Stream` exactly the types the endpoint, connect and established-stream
surfaces name, and the adapter's own `Config` remains the whole trust decision.
This module declares nothing of its own and adds no bridge: `sc_tls` v0.6.0 is
the single OpenSSL bridge on this path.
-/
