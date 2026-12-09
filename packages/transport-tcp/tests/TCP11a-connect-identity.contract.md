# The CONNECT of each accepted connection declares the caller's configured identity

### TCP11a-nats — the plaintext connection's parsed CONNECT carries the configured name

- **Actor:** a NATS application caller using only the public
  `Nats.Transport.TCP.start` and `Config`, configured with
  `clientName := "caller"` and an NKey credential whose signer answers the
  server's nonce.
- **Boundary:** the CONNECT line the peer receives on the connection the
  public `start` established, parsed as a JSON object by the peer and paired
  with the INFO nonce the peer itself sent on that same connection.
- **Given:** the loopback peer accepts the caller's connection, sends one
  `INFO` carrying the nonce `nonce-<id>` on that connection, and parses the
  client's `CONNECT` line into its members. The caller's `Config` selects the
  plaintext carrier (`tls := none`), so the CONNECT is expected to declare
  `tls_required:false`; the credential is `.nkey "UABC" seed`, and the
  configured signer returns `signature-for-<nonce>`.
- **When:** the caller invokes the public `start` once and the peer receives
  and parses the resulting CONNECT.
- **Then:** the parsed CONNECT declares `name` exactly equal to
  `Config.clientName`, and on the same connection `lang` is `Lean`,
  `tls_required` is `(Config.tls.isSome) = false`, `nkey` is the public key
  inside `Config.credential`, and `sig` is the configured signer's result for
  that connection's own INFO nonce. After these relations hold, the peer drops
  the established connection; the replacement connection's parsed CONNECT
  declares the same configured name and the configured signer's result for the
  replacement's own distinct INFO nonce, so a signature replayed from the
  first connection fails the relation.
- **Why:** the identity the caller configured is what each accepted connection
  announces, and it is bound to that connection's greeting rather than replayed
  from an earlier one.

### TCP11a-tls — the verified-TLS connection's parsed CONNECT carries the configured name

- **Actor:** the same caller, configured with `clientName := "caller"` and the
  same NKey credential and signer.
- **Boundary:** the CONNECT line parsed by the peer's decrypted backend,
  paired with the INFO nonce the peer sent on that front connection.
- **Given:** the peer writes the plaintext `INFO` carrying that connection's
  nonce, then serves a locally generated server certificate through a loopback
  `socat OPENSSL-LISTEN` terminator in front of its plaintext backend; the
  caller's `Config.tls` trusts the per-run local certificate authority and
  names `127.0.0.1`, which the certificate carries as its subject alternative
  name. The CONNECT is expected to declare `tls_required:true`.
- **When:** the caller invokes the public `start` once, the verified TLS
  handshake completes, and the peer's backend receives and parses the CONNECT
  sent over the decrypted stream.
- **Then:** the parsed CONNECT declares `name` exactly equal to
  `Config.clientName`, and on the same connection `lang` is `Lean`,
  `tls_required` is `(Config.tls.isSome) = true`, `nkey` is the public key
  inside `Config.credential`, and `sig` is the configured signer's result for
  that connection's own INFO nonce. After these relations hold, the peer drops
  the established connection; the replacement verified-TLS connection's parsed
  CONNECT declares the same configured name and the configured signer's result
  for that connection's own distinct INFO nonce.
- **Why:** the secure carrier carries the same configured identity as the
  plaintext one, verified against a local authority, rather than omitting it.

## Fixture

`NatsTransportTest/ContractReconnectIdentity.lean` contains the private
scripted peer inline. It binds a loopback listener on an OS-chosen port,
accepts any number of connections with a per-connection id, and scripts the
`INFO` line it sends on each accept with that connection's nonce. It parses
each received `CONNECT` line's options object with `Nats.Info.members`, so the
scenario reads a structured member map rather than matching the line's text;
one member map is recorded per connection id together with the nonce the peer
sent on that same socket. Scripted `INFO` data is always the peer's own sent
bytes; the asserted fields always come from the client's parsed `CONNECT`.

For `TCP11a-tls` the peer writes the plaintext `INFO` first, starts one
`socat OPENSSL-LISTEN` terminator per front connection for a certificate and
key generated with `openssl` into the run's temporary directory, and relays
only that front connection's bytes to its plaintext backend listener, where the
decrypted CONNECT is parsed. `socat`, `openssl` and the Lean toolchain come
from the package's dev shell; no host binary, live broker, external host or
network service is used. The listener, terminator processes, certificate
material and temporary directory exist only for the run.

## Running

From the repository root, once per selector:

```sh
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-identity && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-identity TCP11a-nats'
nix develop path:$PWD# -c bash -c 'cd packages/transport-tcp && lake build nats-transport-tcp-contract-reconnect-identity && timeout 180 lake env ./.lake/build/bin/nats-transport-tcp-contract-reconnect-identity TCP11a-tls'
```

The native executable is used because the TLS bridge's extern symbols are not
resolved by the interpreter. Each selector configures its own carrier and runs
independently; no aggregate selector exists.

Exit `0` means every relation held. Exit `1` is an assertion failure: the
parsed `CONNECT.name = Config.clientName` relation did not hold on the
established connection, or, only after it held, a replacement-connection
relation named above did not hold. Exit `2` is a setup or positive-control
failure — the peer did not accept the connection, the CONNECT line did not
parse, the local TLS handshake or certificate verification failed, or one of
the same-connection control relations (`lang`, `tls_required`, `nkey`, `sig`
against that connection's nonce) did not hold; it is never an assertion
failure. Exit `3` is an invalid or missing selector.
