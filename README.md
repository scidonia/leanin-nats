# nats-lean

A NATS client written in Lean 4.

## Status

The NATS client protocol's wire format is implemented and checked: `Nats.Wire`
encodes the commands a client sends and decodes the frames a server sends,
incrementally, from a byte buffer. `Nats.Info` reads the options object a server
sends first: the fields a client has to respect, with unknown members skipped
whole rather than searched for.

**There is no transport yet.** Nothing in this repository opens a socket, so
there is no `connect`, no subscription bookkeeping, no reconnection, no TLS and
no JetStream. See [Roadmap](#roadmap).

## Building and testing

The toolchain comes from the flake. `lean-toolchain` names the same Lean version
the flake's `leanPackages.lean4` carries — the two move together, because a
mismatch gives a `lake` that tries to fetch a toolchain of its own.

```bash
nix develop -c lake build                          # library, test library and test executable
nix develop -c .lake/build/bin/nats-test           # run the checks
nix flake check                                    # same build and run in a sandbox
```

`lake build` covers the tests too: `NatsTest` and `nats-test` are default
targets, so a change that breaks a check fails the build rather than waiting for
someone to run the suite by hand.

## Layout

| Path | Contents |
| --- | --- |
| `flake.nix`, `flake.lock` | Lean 4.35.0 from nixpkgs, a C compiler for linking, `nats-server` and `natscli` for later transport tests |
| `lakefile.toml` | package `nats`: library `Nats`, test library `NatsTest`, executable `nats-test` |
| `Nats/Wire.lean` | the protocol's byte format: `ClientCommand` encoding, `ServerMessage` decoding |
| `Nats/Info.lean` | the `INFO` options object: nonce, payload limit, protocol generation, and the flags a client refuses to ignore |
| `NatsTest/` | the checks and their harness; `NatsTest/Main.lean` is the executable's entry point |

## Protocol coverage

| Client command | Encoded | Server frame | Decoded |
| --- | --- | --- | --- |
| `CONNECT` | yes | `INFO` | yes |
| `PUB` | yes | `MSG` | yes |
| `HPUB` | yes | `HMSG` | yes |
| `SUB` | yes | `+OK` | yes |
| `UNSUB` | yes | `-ERR` | yes |
| `PING` | yes | `PING` | yes |
| `PONG` | yes | `PONG` | yes |

The format is the one documented at
<https://docs.nats.io/reference/reference-protocols/nats-protocol>.

## Design notes

- **Payload lengths are byte counts.** A payload may contain `\r\n`, so a body is
  taken by its declared length and only then checked for its terminating `\r\n`.
  A decoder that scanned for the delimiter inside the body would corrupt any
  message whose payload contains one.
- **Decoding has three outcomes, not two.** `decode` returns `some (frame, rest)`
  for a whole frame, `none` when the buffer may still become one once more bytes
  arrive, and an error when the front of the buffer cannot be a frame at all.
  Retrying an error cannot help; the transport must fail loudly rather than
  re-read.
- **No maximum body size.** The declared length comes from the peer, so bounding
  the buffer belongs to the transport that reads it, not to the codec.
- **`CONNECT` and `INFO` carry JSON as text**, and `Nats.Info` is a reader of
  that one object rather than a JSON parser. A member the client does not know
  is skipped whole — `connect_urls` is an array, and a nested object is legal —
  so a search for `"max_payload"` cannot read another member's number. A known
  member with the wrong type is an error rather than a default: putting a wrong
  limit in `CONNECT` is worse than refusing the server.

## Roadmap

Not implemented, in the order they are expected to be needed:

1. A transport over `Std.Async.TCP`, Lean 4.35's own libuv-backed sockets: the
   toolchain's shared library carries the `lean_uv_tcp_*` externs, so a plain
   `lake build` links it with no extra flags and no dependency.
2. Subscription bookkeeping: scheduler ids, queue groups, and dispatching `MSG`
   and `HMSG` to the subscription that owns the sid.
3. Reconnection driven by `INFO`'s options, with replay of subscriptions.
4. A LeanIn adapter: run the same client under LeanIn's executor, bridging its
   suspensions with `LeanIn.Runtime.awaitAsyncE`. LeanIn keeps its own client
   half on `Std.Async` for the same reason, so the client stays usable by any
   Lean program and the adapter is thin.
5. TLS, if the transport does not delegate it to a TLS library.
6. JetStream.

Another transport remains possible: Lean bindings to `libnats-c`, which nixpkgs
carries. It would trade the protocol in Lean, where it is checkable, for
`nats.c`'s reconnection and TLS.
