# An unoffered WebSocket extension is refused before the session starts

One contract drives `Nats.Transport.LeanIn.Channel` over `Endpoint.ws`. A
controlled loopback peer parses the caller's Upgrade request and answers it with
a cryptographically valid `101` that selects `permessage-deflate`, an extension
the request did not offer. The caller is a package user; every action is a
public `Channel.connect`.

The contract reads the parsed request's offered extensions and the parsed
response's selected extensions with the same header-value extractor, so the
comparison is between the two parsed fields rather than between tokens found in
the run's text. The response selection is the affirmative control: the same
extractor must see exactly `permessage-deflate` in the response this run
produced, while the parsed request offers nothing.

The driver is `NatsTransportLeanInTest.ContractChannel`, built as the
non-default `nats-transport-leanin-contract-channel` target. The selector is
`ws5`. It prints one `WS5|<relation>|PASS|…` or `WS5|<relation>|FAIL|…` line per
relation and then `WS5|result|…`, and exits `0` when every relation holds, `1`
when a relation fails, and `2` when the controlled peer could not parse the
request or send its response.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel ws5'
```

## WS5 — a selected extension that was not offered is a typed refusal

- **Actor:** a package caller using public `Channel.connect`.
- **Boundary:** `Channel.connect` with `Endpoint.ws "127.0.0.1" <port> "/"`
  against a controlled loopback peer that parses the Upgrade request, derives
  `Sec-WebSocket-Accept` from the caller's own `Sec-WebSocket-Key`, and answers
  with `HTTP/1.1 101 Switching Protocols` carrying
  `Sec-WebSocket-Extensions: permessage-deflate`.
- **Given:** the peer recorded the raw request head and the exact `101` bytes
  it sent; the parsed request's `Sec-WebSocket-Extensions` values are empty; the
  parsed response's `Sec-WebSocket-Extensions` values are exactly
  `permessage-deflate`.
- **When:** the caller connects.
- **Then:** the parsed response selection is not among the parsed request
  offers; `Channel.connect` returns `Error.websocket (.protocol message)` — a
  WebSocket protocol refusal — and does not return a channel.

**Why:** an extension the client did not offer changes the framing the peer
will use, so a session accepted under it would misinterpret the bytes that
follow. The refusal must happen at establishment, before a channel exists, and
it must be visible as the WebSocket protocol stage rather than as a transport
failure. Binding the parsed offer list against the parsed selection list makes
the relation depend on the negotiated fields, not on the header appearing
anywhere in the exchange.
