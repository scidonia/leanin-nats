# Code map

This directory maps the phase-one code: where each layer lives, which declaration
carries each invariant, and where the proof boundary sits. It is a reading aid, not a
specification. `README.md` says what the client does, `docs/architecture.md` fixes the
layering and the four phases, and the pages here point at the code that implements
them.

Everything described here is pure data and functions. No module in the library names
`IO`, and no module reads a clock, spawns a thread, opens a socket or touches a file
(`Nats/Wire.lean:1-22`, `Nats/Auth.lean:1-35`, `Nats/Connection.lean:1-50`). The only
`IO` in the repository is in the checks under `NatsTest/`.

## Pages

| page | what it answers |
| --- | --- |
| [Module map](modules.md) | What each module holds, its public surface, and what it deliberately does not do. |
| [Proof map](proofs.md) | Which declaration carries each invariant C11–C36, where its witness is, and how the axiom gate works. |
| [Boundaries](boundaries.md) | What is proven, what is checked, what is deferred, and what is not in phase 1 at all. |

## The layers

| module | role | entry points |
| --- | --- | --- |
| [Nats/Wire.lean](../Nats/Wire.lean) | the protocol's byte format | `encode` (`Nats/Wire.lean:149`), `decode` (`Nats/Wire.lean:378`) |
| [Nats/Info.lean](../Nats/Info.lean) | the `INFO` options object | `Nats.Info.parse` (`Nats/Info.lean:407`) |
| [Nats/Auth.lean](../Nats/Auth.lean) | credentials and `CONNECT` auth fields | `Nats.Auth.parseCreds` (`Nats/Auth.lean:334`), `Nats.Auth.jwtAuth` (`Nats/Auth.lean:444`) |
| [Nats/Connection.lean](../Nats/Connection.lean) | the protocol machine | `Nats.Connection.start` (`:301`), `connect` (`:639`), `feed` (`:517`), `publish` (`:556`) |
| [Nats/Connection/Invariants/Wire.lean](../Nats/Connection/Invariants/Wire.lean) | theorems about the codec | `decode_success_strictly_consumes` (`:324`), the frame theorems (`:786-1054`) |
| [Nats/Connection/Invariants/Machine.lean](../Nats/Connection/Invariants/Machine.lean) | theorems about the machine | `Step` (`:61`), the C15–C19 results (`:318-2040`) |
| [Nats/Connection/Invariants.lean](../Nats/Connection/Invariants.lean) | the axiom gate | `#assert_core_axioms` (`:40`), its four registrations (`:77-146`) |
| [NatsTest/](../NatsTest/Harness.lean) | the checks | `NatsTest.check` (`NatsTest/Harness.lean:18`), one `run` per module, `main` (`NatsTest/Main.lean:14`) |

The import edges are one-directional except one: `Nats.Info` imports `Nats.Wire`,
`Nats.Auth` imports `Nats.Info`, `Nats.Connection` imports `Nats.Auth`, the machine
invariants import `Nats.Connection`, and `Nats.lean` imports all five
(`Nats/Info.lean:23`, `Nats/Auth.lean:36`, `Nats/Connection.lean:48-49`,
`Nats/Connection/Invariants/Machine.lean:28`, `Nats.lean:10-14`).

The exception is `Nats/Connection.lean:49`, which imports the wire invariants. The
frame splitter's termination proof cites `decode_success_strictly_consumes`, so the
concrete module depends on the bundle instead of the other way round. That edge is
deliberate: apart from the library root's import, it is the only dependency from a
library module into a proof bundle, and it is what lets a production definition's
termination be discharged by a proved bound rather than an assumption. `Nats.lean:14`
also imports a bundle, as the library root that runs the gate.

## One exchange

1. **Bytes to frames.** A read's bytes reach `Nats.Wire.decode`. It answers with a
   frame and the bytes after it, `none` when the buffer may still become a frame, or
   an error when its front can never be one (`Nats/Wire.lean:372-421`).
2. **Frames to effects.** `Nats.Connection.feed` splits a read into frames with the
   private `takeFrames` and applies each through `step`, which returns the next
   `State` and the ordered `Effect`s (`Nats/Connection.lean:460-538`).
3. **Effects.** An `Effect` is `send` (bytes for a transport), `deliver` (a message for
   the subscription its sid names), `flushAcked` (a settled flush, by number),
   `report` (a recoverable server error) or `closed` (the end, with a cause)
   (`Nats/Connection.lean:117-141`).
4. **Commands.** A caller command is a function from a `State` to
   `Except String Outcome`. A refusal is an error and emits nothing, so a caller's
   mistake never becomes bytes on the wire (`Nats/Connection.lean:540-637`).
5. **The greeting.** The first `INFO` reaches `handshake` through `greet`: the
   options object is read by `Nats.Info.parse`, refused when it requires TLS or
   authentication the caller cannot supply, and otherwise answered with `CONNECT`
   built by `connectOptions` (`Nats/Connection.lean:325-340,427-438`). A later
   `INFO` goes through `update`, which applies the payload limit it carries and
   rebuilds nothing (`Nats/Connection.lean:414-425`).
6. **Credentials.** Credential text → `Nats.Auth.parseCreds` → a `Creds` value; a
   chosen `Nats.Connection.Credential` becomes `CONNECT` auth fields through
   `Nats.Auth`'s four constructors (`Nats/Auth.lean:334-351,353-364`,
   `Nats/Connection.lean:147-165,248-262`).

## Invariant identifiers

The identifiers `C11`–`C36` are the ones `README.md` and `docs/architecture.md` use, and
the ones the theorem bundles group themselves by. `C11`–`C34` are the proved and gated
results; within them, `C26` and `C30` carry proved theorems whose concrete witnesses are
deferred. `C35` and `C36` are open support criteria with no declaration. The
[proof map](proofs.md) resolves each identifier to declarations. `C1`–`C9` are
behavioural requirements (`C8` structural): their evidence is the modules and the
checks described in the [module map](modules.md). `C10` is this directory.

## Building and checking

The toolchain comes from the flake. Both commands are the ones `AGENTS.md:5-11` gives:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-test
```

`lake build` is enough to run the axiom gate: `Nats.lean:14` imports
`Nats.Connection.Invariants`, and the gate is an elaborator command in that module, so
it runs whenever the module is elaborated (`Nats/Connection/Invariants.lean:19-25`).
`NatsTest` and `nats-test` are default targets (`lakefile.toml:5`), so a broken check
fails the build rather than waiting for someone to run the suite.

## Conventions

- Citations are `path:line` against the working tree, using repository-relative
  paths. Line numbers move with edits; a named declaration is the durable pointer.
- A claim in these pages is about this repository's code unless it names a document
  or a check as its source.
- Nothing here describes a server, a transport or a later phase except to say it is
  absent; see [Boundaries](boundaries.md).
