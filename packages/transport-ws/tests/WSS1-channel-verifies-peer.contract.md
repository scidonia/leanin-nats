# Connecting over `wss://` verifies the peer's certificate and name

- **Actor:** a NATS application using the public `Nats.Transport.WS.Channel.connect`.
- **Boundary:** `Channel.connect`, the connection API.
- **Given:** a loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary certificate authority generated for the
  run and carries only `subjectAltName=IP:127.0.0.1`, beside a second temporary
  authority that has signed nothing the listener presents.
- **When:** the application connects with a `wss://` URI naming the listener —
  `127.0.0.1` when the certificate must match, and an address its subject
  alternative name does not carry when it must not. Every case sets
  `SSL_CERT_FILE` explicitly — the fixture authority, the unrelated authority,
  or a nonexistent file — sets `SSL_CERT_DIR` as well where the case makes both
  default paths unusable, and restores the previous environment afterwards.
- **Then:** one structured vector of six outcomes holds:

  1. a certificate trusted through the default path, matching the configured
     subject alternative name, connects;
  2. a distinct authority supplied by `caFile` connects while `SSL_CERT_FILE`
     names an authority that does not vouch for the listener;
  3. with no `caFile`, and with both `SSL_CERT_FILE` and `SSL_CERT_DIR` naming
     nonexistent fixture paths, the refusal is `ConnectError.connect` whose
     diagnostic contains `the server's certificate chain did not verify`;
  4. with exactly the same two environment paths as the preceding case, but a
     valid `caFile`, the connection connects;
  5. a certificate from an issuer the trust store does not know is refused with
     `ConnectError.connect` whose diagnostic contains `the server's certificate
     chain did not verify`;
  6. a certificate the trust store does know, but whose subject alternative
     name does not carry the connected address, is refused with
     `ConnectError.connect` whose diagnostic contains `the server's certificate
     does not match`.

  Cases 3 and 4 differ only in whether `caFile` is supplied: with both default
  paths naming nothing, case 3 shows that the fixture chain is not trusted
  through them and is refused by the chain check, and case 4 then exercises the
  explicit file alone as the anchor. Case 3 does not assert that loading the
  default paths reported failure — a default-path loader can report success
  while loading nothing — so the observable is the handshake's chain refusal.
  A successful connection is closed. A refusal is the typed connect error
  naming the certificate check that refused; a timeout, a different typed
  error, and a raised exception are not accepted in its place.

**Why:** a caller's `wss://` connection is a network security boundary: it must
succeed only against a peer whose chain is trusted through the configured
anchors and whose certificate names the host that was asked for. A connection
that succeeds against an unknown issuer, or against a trusted certificate for a
different host, would make every later command a conversation with an
unverified peer; one that crashes instead of returning its typed error leaves
the caller unable to report the refusal.

## Fixture

`NatsTransportWsTest/ContractWssPeer.lean` — a temporary directory holding two
self-signed certificate authorities and one server certificate, generated with
the shell's `openssl`, and a loopback `nats-server` 2.15.3 whose WebSocket
listener speaks TLS with that certificate. The certificate's only subject
alternative name is `IP:127.0.0.1`. The server's ports file names the
`wss://127.0.0.1:<port>` listener; the server is stopped and the directory
removed however the run ends. It reaches no public certificate authority, no
other host, and no network outside loopback. The directory also names the two
nonexistent paths the default-trust cases use: a certificate-authority file and
a certificate-authority directory.

The mismatch case connects through `0.0.0.0`, not `localhost`: a client
resolving `localhost` takes `::1` first on a dual-stack host, while this
listener binds `127.0.0.1`, so a `localhost` attempt can be refused by the
socket before any certificate is seen. The unspecified IPv4 address is approved
for this Linux-only loopback fixture only: it reaches the same loopback listener
and is an address the certificate's `IP:127.0.0.1` subject alternative name does
not match.

The default-path cases set `SSL_CERT_FILE` explicitly: the fixture authority for
the accept case (a) and the hostname-mismatch case (f), the unrelated authority
for the additional-CA case (b) and the unknown-issuer case (e), and a
nonexistent file for the fallback cases (c) and (d). Those two fallback cases
also set `SSL_CERT_DIR` to a nonexistent fixture directory and vary only
`caFile`.

## Running

From `packages/transport-ws`:

    nix develop -c lake build nats-transport-ws-contract-wss-channel
    nix develop -c .lake/build/bin/nats-transport-ws-contract-wss-channel

A passing run prints one `PASS` line and exits `0`. A vector entry that does
not hold prints `FAIL` with that entry's label and the outcome the connection
reported instead, and the run exits `1`.
