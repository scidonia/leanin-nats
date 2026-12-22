# Typed establishment failures on the verified WebSocket route

Four contracts drive `Nats.Transport.LeanIn.Connection.startOn e config` over `Endpoint.wss`
and require each establishment fault to keep its typed layer: an untrusted
certificate chain, a certificate that does not name the configured address, an
invalid TLS handshake, and a WebSocket Upgrade refusal after a valid TLS
handshake. Each fault is read at the public boundary, and each is paired with a
same-run accepted control on the same listener or on a fresh listener.

Every action is a public `Connection.startOn e config`, `Client.publish`, `Connection.flush` and
`Connection.close`. The local fixtures are a loopback `nats-server` 2.15.3 TLS
WebSocket listener with a certificate signed by a run-generated authority and
carrying only `IP:127.0.0.1`, an unrelated run-generated authority, a
controlled loopback TCP peer that answers the client's TLS record header with a
fatal alert, and a controlled secure peer that relays its accepted socket to a
pinned `openssl s_server` child and refuses the decrypted Upgrade. No fixture
reaches a network outside loopback, and no certificate or process outlives the
run.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `wss` selector
prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…` line per
relation and ends with `CLIENT|result|PASS|wss` or `CLIENT|result|FAIL|wss`. It
exits `0` when every relation holds, `1` when a relation fails, and `2` when the
run could not reach its observations.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client wss'
```

## WSS2 — an untrusted chain is a TLS establishment failure

- **Actor:** an application caller using public `Connection.startOn e config` with `.wss`
  `{ caFile := some <unrelated CA> }`, and a second caller using the authority
  that signed the listener's certificate.
- **Boundary:** two public starts against the same loopback TLS WebSocket
  broker: the first trusts an authority that does not vouch for the listener,
  the second trusts the authority that signed it.
- **Given:** the listener's certificate is signed by one run-generated
  authority; the failing caller trusts a second, unrelated run-generated
  authority.
- **When:** the failing caller starts, and then the matching-trust caller starts,
  publishes and flushes with a 2000 ms timeout, and closes.
- **Then:** the failing result is `ConnectionError.tls (.connect message)` with a
  non-empty diagnostic (`wss-untrusted-chain-is-tls`), and the matching-trust
  control starts, publishes, flushes and releases successfully
  (`wss-trusted-control-succeeds`).

**Why:** a chain that does not verify is a TLS establishment failure, not a
generic connect or protocol failure. The same-run accepted control shows the
listener was reachable and valid when the failing caller was refused, so the
refusal is the trust decision rather than a dead endpoint.

## WSS3 — a certificate that does not name the address is a TLS failure

- **Actor:** an application caller using public `Connection.startOn e config` with `.wss` at
  address `0.0.0.0`, and a second caller using the same authority at
  `127.0.0.1`.
- **Boundary:** two public starts against the same loopback TLS WebSocket
  broker, whose certificate carries only `IP:127.0.0.1`.
- **Given:** the listener binds `127.0.0.1`; the failing endpoint names
  `0.0.0.0`, which reaches the listener while remaining an address the
  certificate does not carry; both callers trust the signing authority.
- **When:** the failing caller starts, and then the matching-address caller
  starts, publishes and flushes with a 2000 ms timeout, and closes.
- **Then:** the failing result is `ConnectionError.tls (.connect message)` with a
  non-empty diagnostic (`wss-name-mismatch-is-tls`), and the matching-address
  control starts, publishes, flushes and releases successfully
  (`wss-matching-host-control-succeeds`).

**Why:** the host name decision is made by the TLS layer against the
certificate. Using a second loopback address keeps the TCP and TLS stages
reachable, so a route that skipped verification, or reported a name refusal as
a connect error, fails without depending on a DNS resolution outside the
machine.

## WSS4 — an invalid TLS handshake is an immediate typed failure

- **Actor:** an application caller using public `Connection.startOn e config` with `.wss`
  against a controlled loopback peer.
- **Boundary:** public `Connection.startOn e config` against a peer that accepts one TCP
  connection, reads the client's TLS record header, and answers one fatal
  alert.
- **Given:** the peer starts with no certificate and records the TLS record
  header it read; a fresh loopback broker with a run-generated certificate and
  the same authority serves the control.
- **When:** the control caller starts, publishes and flushes; then the caller
  starts against the alert peer.
- **Then:** the failing result is `ConnectionError.tls (.connect message)` with a
  non-empty diagnostic (`wss-invalid-handshake-is-tls`); the peer recorded a
  TLS handshake record from the client
  (`wss-invalid-handshake-peer-observed`); the peer recorded that its fatal
  alert was sent (`wss-invalid-handshake-alert-sent`); and the accepted control
  completed (`wss-accepted-control-succeeds`). No elapsed-time claim is made:
  the alert is immediate rather than a stall.

**Why:** an invalid handshake is establishment failure in the TLS layer. The
record header is the control that the client really began TLS on this
connection, so the typed refusal is not a connect failure caused by a peer that
never accepted. The same-run accepted control shows a valid listener still
serves the public route.

## WSS5 — a refused Upgrade after TLS is a TLS establishment failure

- **Actor:** an application caller using public `Connection.startOn e config` with `.wss`
  `{ caFile := some <run CA> }`.
- **Boundary:** public `Connection.startOn e config` against a controlled secure peer that
  completes TLS with the run-generated certificate and then answers the
  decrypted WebSocket Upgrade with a deterministic non-101 status.
- **Given:** the peer relays its accepted socket to a pinned `openssl s_server`
  child, records the Upgrade request and its refusal; a fresh broker serves the
  same-run accepted control with the same authority.
- **When:** the control caller starts, publishes and flushes; then the caller
  starts against the refusing peer.
- **Then:** the failing result is `ConnectionError.tls (.connect message)` whose
  description names the refused HTTP status (`wss-upgrade-refusal-is-tls`); the
  peer recorded the refusal (`wss-upgrade-refused-observed`); and the accepted
  control completed (`wss-accepted-control-succeeds`).

**Why:** on the secure route the Upgrade is establishment that follows a
verified TLS handshake, so its refusal belongs to the typed TLS category
alongside chain, name and handshake failures. The controlled peer's own refusal
record and the same-run accepted control show the failure came from the peer's
answer rather than from an unreachable endpoint.

## The plaintext Upgrade refusal is a different category

The plaintext `ws://` Upgrade refusal is `ConnectionError.connect`, and the
plaintext route's success and frame behavior are stated in
`L3-ws-client.contract.md`. The distinction is the selected layering: on
`ws://` there is no TLS stage, so the WebSocket establishment failure is the
channel's plaintext connect category; on `wss://` the verification has already
succeeded, so the same stage is reported through the TLS category.
