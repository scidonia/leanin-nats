# transport-tls

The verified TLS stream for the TCP transport. This package is the
repository's own OpenSSL TLS implementation: a transport supplies an
already-connected socket and the host name its peer's certificate must carry,
and this package performs the handshake, verifies the peer, and returns a
plaintext stream over the session. `transport-tcp` uses it for direct `tls://`
after the server's plaintext `INFO`.

The WebSocket package does not depend on it: `wss://` uses the `sc_tls` session
from `sc-tls-lean` at commit `744136320667e42c7c56a9bcede3f82c7f756555`,
reached through the pinned `sc-http-lean` client, and the WSS contracts belong
to `packages/transport-ws`. This package has no dependency on the NATS core. It
never imports a transport, a client model, or a WebSocket library, and its
library target is `NatsTransportTls` so it stays distinct from a consumer's own
`NatsTransport` library.

## Files

| file | what it is |
|---|---|
| `NatsTransportTls/TLS.lean` | the public module: `Config`, `Error`, `Stream`, the pump, the close path, and `establish` over a caller-owned socket |
| `NatsTransportTls/OpenSSL.c` | the native bridge: an OpenSSL session driven over memory buffers, with no socket of its own |
| `lakefile.lean` | the package: the C target, the archive and `-lssl -lcrypto`, and the library |
| `NatsTransportTls.lean` | the library root module, re-exporting the public module |

## The trust boundary

Verification is not optional and has no switch. `Nats.Transport.TLS.establish`
loads the system's default trust paths, adds the locations named by
`SSL_CERT_FILE` and `SSL_CERT_DIR` when the environment sets them, and adds the
caller's `Config.caFile` on top when one is given. If the system paths cannot be
loaded, a supplied file is used on its own as the trust anchor; with no such
file, setup fails before the handshake. The session requires a peer certificate,
requires TLS 1.2 or later, and pins the caller's host name as the verification
name — an IP literal is compared as an address, a name is also sent as SNI. A
handshake that reports success is therefore the only way `establish` returns a
`Stream`, and a refusal names the check that refused it: the chain, the name,
or the handshake itself.

The stream's lifecycle rules are the existing verified-TLS ones:

- one TLS session is used by one reader and one writer task, every OpenSSL call
  is made under the connection's state lock, and none of those calls blocks;
- the socket is read by one pump task that decrypts into a bounded channel, so a
  selector that loses a race cannot swallow bytes;
- ciphertext is written in the order the session produced it, under one write
  lock, with the state lock taken only inside it;
- the peer's `close_notify` is the only clean end; a transport that stops without
  one is reported as a truncated stream;
- bounded waits bound the handshake, the close, and a socket shutdown, so a peer
  that never answers cannot hold a caller forever.

`Stream` is an interface, not a handle: a caller reads, writes, selects and
closes it, and the `Std.Http.Transport` instance is the same operations under
the names an HTTP or WebSocket client uses. The OpenSSL handle never leaves this
package.

## Trusted, not proven

This package adds no theorem and no proof of the OpenSSL decisions. What it
trusts is OpenSSL for the peer's trust, chain and host-name decisions, and Lean's
standard-library asynchronous IO and the libuv underneath it for the socket,
timers and shutdown. The direct-`tls://` contracts observe the
accepted connections and the chain, name, deadline and stream failures through
the TCP client boundary; they do not prove that a verify call is
correct, and they say nothing about a server version, trust store or interleaving
the run did not reach. The direct-`tls://` observations are nine contracts
against a loopback `nats-server` 2.15.3 TLS listener and two test-controlled
peers, in `packages/transport-tcp/tests/`, run by `scripts/check-slow.sh`.

## Limits

- No client certificate (mTLS) and no way to skip verification.
- No TLS-first handshake: the caller owns the connection and the protocol that
  precedes the TLS step.
- A session that needs to read before it can write (a TLS 1.3 `KeyUpdate`) is
  reported rather than retried behind the pump's read side.
- No reconnect, no session resumption, and no address discovery.
