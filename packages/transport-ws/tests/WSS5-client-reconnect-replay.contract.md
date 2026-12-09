# An established `wss://` client retries after a TLS stream failure and replays its retained state

- **Actor:** a NATS application caller using the public `Nats.Transport.WS`
  client configured for `wss` — `start`, `subscribe`, `flush`, and `publish`.
- **Boundary:** the public results of those calls, plus the local peer's parsed
  NATS command stream.
- **Given:** a local TLS/WebSocket listener whose certificate and temporary
  authority are generated for the run under the test's temporary directory and
  whose only subject alternative name is `IP:127.0.0.1`; no broker or external
  service is used. The caller establishes a retained subscription and completes
  a first public `flush`. The peer then reads the in-flight second `flush`'s
  `PING` on that secure session, withholds its `PONG`, and ends the underlying
  TLS stream without `close_notify`, so the in-flight flush settles as an error
  on both the base and the recovered client. On the first replacement the peer
  completes the TLS and WebSocket setup and ends the underlying TLS stream
  without `close_notify` while the client awaits `INFO`, so the failure is a
  retry-eligible carrier TLS I/O failure rather than a WebSocket
  protocol/text/bounds refusal. On the later replacement it sends `INFO` and
  answers the final flush. The test-only `Client.Testing.startWithRecoveryClock`
  seam supplies test time: the fake clock records each retry arm and releases
  exactly one target at a time, sampling zero jitter.
- **When:** after that in-flight flush settles, the caller's very next public
  action is `Client.publish` with one subject and one byte payload.
- **Then:** the publish is accepted — its `.ok` is the first outcome
  assertion. Once the fake recovery clock releases the two retry waits in
  sequence, the peer observes exactly one parsed `PUB` across the run, naming
  the caller's exact subject and carrying the caller's exact payload bytes; on
  the successful replacement connection the parsed retained `SUB` has a lower
  command index than that `PUB` and names the caller's own subscription id; the
  trace shows a first replacement whose TLS stream ended before its `INFO`, so
  it carried no commands, followed by a later successful attempt; and the final
  flush is acknowledged. A publish refusal, a successful TLS handshake on the
  aborted first replacement's `INFO` path, a publication on an earlier
  connection, a missing or reordered retained `SUB`, a second `PUB`, a different
  subject or payload, or a different number of retry waits is a failure of this
  scenario, not accepted in its place.

**Why:** a caller whose established verified-TLS connection drops must be able
to keep publishing while the client retries, and the replacement must restore
the retained interest before it sends the buffered publication, so the server
cannot drop it for lack of a subscription.

## Fixture

`NatsTransportWsTest/ContractWssReplay.lean` — a package test helper that
generates a temporary certificate authority and listener certificate with
`openssl`, then runs a local `openssl s_server` TLS terminator over a pipe pair:
the helper writes the RFC 6455 upgrade response and NATS frames as plaintext to
the child's standard input, and reads the client's frames from its standard
output. Ending the child ends the TLS stream without `close_notify`, and a fresh
child on the same loopback port serves each later attempt. The helper numbers
each attempt in order and records every parsed `CONNECT`/`SUB`/`PUB` with that
number and a per-attempt command index; a `PUB` body is taken by its declared
byte count. The fake clock is the same seam `ContractReconnectReplay.lean`
uses, duplicated inside this helper so the two drivers do not depend on each
other's private definitions.

`NatsTransportWsTest/ContractWssClient.lean` is the existing direct-WSS
executable driver, extended with the `wss5` selector and a no-argument run that
keeps WSS2 and includes WSS5 for the slow gate.

The check reaches no broker process, no other host, and no filesystem beyond
the temporary directory. The terminator child is ended and reaped in a
`finally` path and the client is closed in its own.

## Running

From the repository root:

    nix develop -c bash -c 'cd packages/transport-ws && lake build nats-transport-ws-contract-wss-direct && timeout 180 ./.lake/build/bin/nats-transport-ws-contract-wss-direct wss5'

A passing run prints one `PASS` line and exits `0`; a publish the client
refuses, a missing or duplicated publication, a reordered retained `SUB`, or a
missing retry prints `FAIL` with the relation it observed and exits `1`. Run the
executable without a selector to run WSS2 and WSS5.
