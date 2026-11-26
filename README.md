# nats-lean

A NATS client written in Lean 4.

## Status

The client protocol is implemented as pure data, and checked against byte
strings:

- `Nats.Wire` encodes the commands a client sends and decodes the frames a
  server sends, incrementally, from a byte buffer.
- `Nats.Info` reads the options object a server sends first: the fields a client
  has to respect, with unknown members skipped whole rather than searched for.
- `Nats.Auth` reads a credentials file's JWT and user NKey seed, validates the
  seed's base32 encoding and its CRC16 checksum, extracts the JWT's user
  subject, and binds a token, a user and password, an NKey or a JWT to the
  authentication fields `CONNECT` carries. The signature over the server's
  nonce comes from an injected signer; this module has no cryptography.
- `Nats.Connection` is the protocol machine: it consumes scripted server bytes
  and caller commands and returns the next state together with the effects a
  transport would carry out — bytes to send, a message to deliver, a flush
  acknowledged, a recoverable server error reported, the connection closed —
  with the subscription table, the flush correlation, the payload limit and the
  phase itself held as data.

**There is no transport yet.** Nothing in this repository opens a socket, so
there is no client that reaches a server, no reconnection, no TLS, no WebSocket
transport and no JetStream. `Nats.Connection`'s `connect` takes an `INFO` the
caller has already read, and its `feed` applies bytes the caller hands it;
neither reads from a socket. See [Roadmap](#roadmap).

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
| `Nats/Auth.lean` | a credentials file: the JWT, the user NKey seed, their validation, and the `CONNECT` authentication fields |
| `Nats/Connection.lean` | the protocol machine: phases, subscription table, flush correlation, payload limit, error classification |
| `NatsTest/` | the checks and their harness; `NatsTest/Main.lean` is the executable's entry point |
| `docs/architecture.md` | the layering: pure protocol core, connection machine, one package per dependency boundary |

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
- **The machine is data, not a loop over a socket.** `Nats.Connection` takes a
  state and either server bytes or a caller command and returns the next state
  and the effects a transport would carry out. Only a transport blocks, which
  is why every ordering rule — `CONNECT` before any other command, one `PONG`
  per flush, a message delivered only to a live sid — is checked from byte
  literals.
- **`CONNECT` states what the client can do, not what it would like to.**
  `verbose:false` because the machine asks for no `+OK`; `pedantic:false`;
  `tls_required:false` because it speaks no TLS; `echo:false` only when the
  server speaks protocol 1, because the option does not exist before that; and
  `headers:true` only when the server announced headers, which is safe because
  an `HMSG` is routed to the subscription its sid names. `no_responders` is left
  out: it is a request/reply affordance, and this client has no request.
- **A later `INFO` is normal traffic.** The protocol lets a server re-send it
  whenever something changes, so the machine applies the payload limit it
  carries instead of failing. It never follows an advertised address: the URL
  members are not read at all.
- **A close waits for the flushes it is owed.** With a flush outstanding,
  `close` enters `draining` rather than tearing down: the machine keeps
  answering the server and delivering to live sids, refuses new commands, and
  closes when the last correlated `PONG` arrives. With none outstanding it
  closes at once. Nothing is sent either way, because the protocol has no close
  command.
- **A recoverable server error is reported, not fatal.** `Invalid Subject` and
  the subscription and publish permission violations reach the caller as a
  `Report` effect with the connection still usable; every other `-ERR` text ends
  the connection carrying the server's own wording, and an error this client
  does not classify is treated as fatal rather than guessed at.

## Roadmap

`docs/architecture.md` fixes the layering — a pure protocol core, a connection state
machine over a three-operation transport, one package per dependency boundary — and the
four phases. They are a capability order: each phase is something a client has to be
able to do, and the later ones build on the earlier ones.

1. **The protocol, with no socket** — the byte format, the `INFO` options, the
   credential data (creds file, seed decoding, JWT subject) and `CONNECT`'s
   authentication fields, then `Nats.Connection` as data. This is the phase the
   repository is in: the modules above are pure, and the checks drive them from
   scripted bytes. The phase closes when every transition and rejection is
   exercised that way, no check opens a socket, and the invariants of this code
   are proved — about this code only, never about a server — with their complete
   axiom sets audited against `{propext, Classical.choice, Quot.sound}`. Proven so
   far: the wire's byte accounting, the decoder's read and slice bounds, frame
   completeness for the covered shapes, and the machine's C15–C19 at the
   transition boundary. Also proven at the code level: every successful decode
   strictly consumes bytes, which makes the frame splitter total (C32–C33); and
   `feed` applies exactly the frames a decoding trace takes, so a decoder error
   reaches `feed`'s failure branch after the frames before it, with no `Send`
   after it (C34). The splitter stays private, which is an implementation choice
   rather than a gap in that proof. What none of the theorems establish is
   anything about a server: malformed-input detection is proven against this
   client's own decoder and splitter, not against what a server sends.
2. **Plain TCP, unauthenticated** — the pump, the `Std.Async.TCP` carrier and the
   client API: publish, subscribe, unsubscribe, flush, request and close, with
   reconnect and subscription replay as a machine transition. Its `CONNECT`
   carries no credential fields at all. Scenarios run against a real
   `nats-server`, and what they establish is an observation of that server:
   delivery, a loud protocol failure, a subscription resumed after a drop. They
   are not a proof of a delivery guarantee, and this client claims none.
3. **Authentication** — authentication actually happening: the signer
   `Nats.Auth` leaves as a seam, implemented with Ed25519 over `INFO`'s nonce,
   and then token, user/password, NKey and JWT/creds each exercised end to end
   against a `nats-server` configured for that mode. Reading the credentials and
   binding their `CONNECT` fields is already done, in phase 1.
4. **Transports beyond plain TCP** — `ws://` then `wss://` over LeanHttp's
   WebSocket binary messages, each supplying only a carrier. `tls://` follows
   only if a client must speak NATS TLS directly.

JetStream is a target after these four phases, not a replacement for them: it is
built on plain NATS, so a client has to carry ordinary messages first. It remains a
non-goal for the first release. The leafnode protocol is not on this list at all —
it is a server-to-server link, where a leaf dials its hub on the hub's leafnode port,
and a local client always speaks the ordinary client protocol to the server nearest
to it.

Reasoning about JetStream delivery belongs to that later phase, and it will be
conditional: a claim about messages is made under hypotheses named at the use site —
a `Structure` of facts or explicit `Prop` hypotheses — never assumed as an axiom. The
register of falsifiable assumptions comes with that phase.

Another transport remains possible: Lean bindings to `libnats-c`, which nixpkgs
carries. It would trade the protocol in Lean, where it is checkable, for
`nats.c`'s reconnection and TLS.
