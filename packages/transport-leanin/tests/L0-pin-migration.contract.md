# Dependency pin declarations, package build and selector accounting

The package pins LeanIn v0.36.0 at commit
`02b5feb520ee03e2a33eef7cb38591c84be6e70a` and `sc-http-lean` v0.36.0 at
annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`, peeled commit
`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, and requires the shared `sc_tls`
v0.9.0 directly because LeanIn v0.36.0 declares no `sc_tls` dependency of its
own. Eight contracts (M1–M8) cover those declarations, the package build and
driver load, the example packages' builds against the pinned declarations, the
contract drivers' selector accounting, two client-driver behaviors the pinned
runtime and HTTP codecs must preserve, the pinned sub-package and LeanIn-core
staging declarations, and the current-pin documentation, accounting and
source-comment read-back.

The package's manifest and the root flake inputs and lock are read as files.
The six non-default contract drivers are `nats-transport-leanin-contract-channel`,
`nats-transport-leanin-contract-client`, `nats-transport-leanin-contract-service`,
`nats-transport-leanin-contract-jetstream`,
`nats-transport-leanin-contract-dispatch` and
`nats-transport-leanin-contract-cluster`, each built by its own target
name. A named selector prints one observation row per relation and ends with a
final `result` row naming the selector; a row carries `|PASS|` or `|FAIL|`. The
drivers exit `0` when every relation holds, `1` when a relation fails, and `2`
when the run could not reach its observations. The standalone cluster driver
takes `cluster` (CD1–CD5 in order) and focused `cluster cd1`–`cluster cd5`
selectors, rejects an unknown selector with exit `3`, and its `cluster` selector
runs in the slow set.

Focused runs, from the repository root, use the repository dev shell:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel <selector>'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client <selector>'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service <selector>'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-jetstream <selector>'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch <selector>'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster'
```

## M1 — the manifest and root flake pin LeanIn v0.36.0, sc-http v0.36.0 and a direct sc_tls v0.9.0

- **Actor:** a package maintainer reading the package's dependency declarations.
- **Boundary:** the package manifest
  `packages/transport-leanin/lake-manifest.json`, the root `flake.nix` input
  declarations and the root `flake.lock` nodes, read from the checkout.
- **Given:** a checkout whose package manifest, root flake inputs and root flake
  lock are present.
- **When:** the maintainer runs a read-back over the manifest, root flake inputs
  and root flake lock:

  ```sh
  jq -e '
    ([.packages[] | select(.name == "leanin")] |
       length == 1 and
       .[0].rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
    ([.packages[] | select(.name == "http")] |
       length == 1 and
       .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
    ([.packages[] | select(.name == "sc_tls")] |
       length == 1 and
       .[0].rev == "d6496a88f9a08288b9fb418a40144095175deb86" and
       .[0].inputRev == "v0.9.0" and
       .[0].inherited == false)
  ' packages/transport-leanin/lake-manifest.json

  grep -q 'url = "github:scidonia/leanin/02b5feb520ee03e2a33eef7cb38591c84be6e70a";' flake.nix &&
  grep -q 'url = "github:scidonia/sc-http-lean/fa1034d25435b1f7f0cae1ead1d8fc0f149908b0";' flake.nix &&
  grep -q 'url = "github:scidonia/sc-tls-lean/d6496a88f9a08288b9fb418a40144095175deb86";' flake.nix &&
  grep -q 'sc-tls-lean-v09 = {' flake.nix &&
  ! grep -q 'sc-tls-lean-v08' flake.nix &&

  jq -e '
    (.nodes.leanin.original.rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
    (.nodes.leanin.locked.rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
    (.nodes.leanin.locked.narHash == "sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=") and
    (.nodes.leanin.locked.lastModified == 1798479674) and
    (.nodes["sc-http-lean"].original.rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
    (.nodes["sc-http-lean"].locked.rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
    (.nodes["sc-http-lean"].locked.narHash == "sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=") and
    (.nodes["sc-http-lean"].locked.lastModified == 1798588924) and
    (.nodes["sc-tls-lean-v09"].original.rev == "d6496a88f9a08288b9fb418a40144095175deb86") and
    (.nodes["sc-tls-lean-v09"].locked.rev == "d6496a88f9a08288b9fb418a40144095175deb86") and
    (.nodes["sc-tls-lean-v09"].locked.narHash == "sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=") and
    (.nodes["sc-tls-lean-v09"].locked.lastModified == 1798128037) and
    (.nodes["sc-tls-lean-v08"] == null) and
    (.nodes.root.inputs["sc-tls-lean-v09"] == "sc-tls-lean-v09") and
    (.nodes.root.inputs["sc-tls-lean-v08"] == null)
  ' flake.lock
  ```

- **Then:** the manifest contains exactly one `leanin` package at rev
  `02b5feb520ee03e2a33eef7cb38591c84be6e70a`, exactly one `http` package at
  `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, and exactly one `sc_tls` at rev
  `d6496a88f9a08288b9fb418a40144095175deb86` with `inputRev` `v0.9.0` and
  `inherited: false`; root `flake.nix` URLs carry the new revs, declares
  `sc-tls-lean-v09` and carries no `sc-tls-lean-v08`; root `flake.lock` nodes
  `leanin`, `sc-http-lean`, and `sc-tls-lean-v09` carry matching original and
  locked revs and the regenerated `narHash`/`lastModified`
  (`sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`/`1798479674` for
  `leanin`, `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`/`1798588924`
  for `sc-http-lean`, `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`/`1798128037`
  for `sc-tls-lean-v09`), the root node's `inputs` names `sc-tls-lean-v09`, and
  there is no `sc-tls-lean-v08` node or input.
- **Reachability:** `red` at base
  `9a03ebb6b53f9208dde100b549c06894ae55a31b`.
- **Base observation:** at base `9a03ebb` the transport package manifest, root
  `flake.nix` and root `flake.lock` carry the unchanged LeanIn v0.36.0 rev
  `02b5feb520ee03e2a33eef7cb38591c84be6e70a` with lock read-backs
  `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`/`1798479674` and the
  replaced sc-http-lean v0.34.3 rev
  `e51a749c06958cfa45f1b640d670bad9dcec1b6e` with lock read-backs
  `sha256-DUKaRIW7UBQyCzyPygL1xWczxQN1SiN6HTexwVjgV40=`/`1798480421`; the
  updated `http` manifest `jq`, sc-http flake URL `grep` and sc-http lock `jq`
  assertions therefore fail at base as the scenario's own `Then`. The
  unchanged LeanIn v0.36.0 and sc_tls v0.9.0 declarations still match at base.
- **Expected failure:** the `http` manifest `jq` rev assertion, the `flake.nix`
  sc-http URL `grep` assertion and the `flake.lock` sc-http
  rev/`narHash`/`lastModified` `jq` assertions fail against the base copy; no
  setup failure is involved.
- **Focused command:** the read-back block above against an isolated
  `git archive 9a03ebb6b53f9208dde100b549c06894ae55a31b` copy (red) and
  against the worktree root (green). Light read-back; no
  heavy lock needed.
- **Why:** the manifest is what Lake resolves and the flake inputs and lock are
  what the dev shell and offline check stage. A manifest that kept a transitive
  `sc_tls` entry, or a flake input or lock node that lagged one rev behind the
  manifest, would build against a different LeanIn, HTTP codec or TLS session
  than the declarations name.

## M2 — the package builds, the six drivers build, and the shared libraries export their initializers

- **Actor:** a package maintainer invoking the repository dev shell's Lake and
  symbol read-back commands, then one contract-driver execution.
- **Boundary:** the dev-shell `lake build` invocation for the package and each
  contract-driver target, the resulting shared libraries under
  `packages/transport-leanin/.lake/build/lib/` and `.lake/build/lib/`, and one
  contract-driver process invocation.
- **Given:** the repository checkout with the pinned LeanIn, `http` and `sc_tls`
  packages available to the package's Lake workspace, and the dev shell
  providing the Lean toolchain and system libraries.
- **When:** the maintainer builds the package and the six contract drivers,
  reads the exported library initializers from the three shared libraries, and
  runs one contract selector from M3. The initializer read-back uses:

  ```sh
  nix develop -c bash -c 'nm -D --defined-only packages/transport-leanin/.lake/build/lib/libleanin_x2dnats_x2dtransport_NatsTransportLeanIn.so | grep -q " initialize_leanin_x2dnats_x2dtransport_NatsTransportLeanIn$"'
  nix develop -c bash -c 'nm -D --defined-only packages/transport-leanin/.lake/build/lib/libleanin_x2dnats_x2dtransport_NatsTransportLeanInTest.so | grep -q " initialize_leanin_x2dnats_x2dtransport_NatsTransportLeanInTest$"'
  nix develop -c bash -c 'nm -D --defined-only .lake/build/lib/libleanin_x2dnats_Nats.so | grep -q " initialize_leanin_x2dnats_Nats_JetStream_Fetch_Json$"'
  ```

- **Then:** `nix develop -c bash -c 'cd packages/transport-leanin && lake build'`
  exits `0`; each of the six contract-driver build commands exits `0` and
  produces its executable under `packages/transport-leanin/.lake/build/bin/`;
  `libleanin_x2dnats_x2dtransport_NatsTransportLeanIn.so` exports
  `initialize_leanin_x2dnats_x2dtransport_NatsTransportLeanIn` together with
  its module initializers under the same prefix;
  `libleanin_x2dnats_x2dtransport_NatsTransportLeanInTest.so` exports
  `initialize_leanin_x2dnats_x2dtransport_NatsTransportLeanInTest` together
  with its module initializers; the root `libleanin_x2dnats_Nats.so` exports
  `initialize_leanin_x2dnats_Nats_JetStream_Fetch_Json`; and one contract-driver
  selector execution exits `0`. The root `Nats` `lean_lib` carries
  `globs = ["Nats.*"]`, so its shared library holds every core module, and the
  package's libraries have `precompileModules := true` because LeanIn v0.36.0
  module files carry `@[extern]` opaques that resolve only through
  precompilation.
- **Why:** the package and its drivers load their Lean libraries as native
  plugins, and a library initializer exists only when the library's module set
  includes its root module and the library is precompiled. Building all six
  targets and running one selector confirms the pinned LeanIn and `http`
  packages elaborate, link and load at runtime rather than only resolving in
  the manifest.

## M3 — every contract selector exits zero with its reference PASS row count

- **Actor:** a package maintainer invoking one contract-driver selector.
- **Boundary:** the external process invocation of each contract-driver
  executable with one named selector, reading its exit status and its stdout
  observation rows.
- **Given:** the six contract-driver executables built; every selector's
  loopback broker, peer or certificate fixture is local to the run, and no
  selector reaches a network outside loopback.
- **When:** for each row of the reference table, the maintainer runs
  `lake build <driver-target>` and then
  `lake env ./.lake/build/bin/<driver-executable> <selector>` from
  `packages/transport-leanin` through the repository dev shell:

  ```sh
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel <selector>'
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client <selector>'
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-service'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-service <selector>'
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-jetstream'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-jetstream <selector>'
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-dispatch'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch <selector>'
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-cluster'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster'
  ```

- **Then:** every selector exits `0`, prints no row carrying `|FAIL|`, and the
  number of stdout lines carrying `|PASS|` — including the selector's final
  `result` row — equals its reference count:

  | Driver | Selector | PASS rows |
  | --- | --- | --- |
  | channel | `can5` | 5 |
  | channel | `l1c1` | 20 |
  | channel | `l1c2` | 40 |
  | channel | `l1c3` | 17 |
  | channel | `l1c4` | 18 |
  | channel | `lbc1tcp` | 4 |
  | channel | `lbc1ws` | 4 |
  | channel | `lbc2tcp` | 4 |
  | channel | `lbc2ws` | 4 |
  | channel | `lbc4ws` | 5 |
  | channel | `tcp1` | 6 |
  | channel | `tcp2` | 7 |
  | channel | `ws1` | 6 |
  | channel | `ws2` | 9 |
  | client | `tcp` | 21 |
  | client | `ws` | 26 |
  | client | `lifecycle` | 22 |
  | client | `errors` | 57 |
  | client | `cross-call` | 3 |
  | client | `released-loop` | 6 |
  | client | `fetch` | 14 |
  | service | `service` | 51 |
  | service | `machine` | 13 |
  | service | `drain` | 27 |
  | service | `failure` | 25 |
  | service | `wildcard` | 9 |
  | service | `overlap` | 9 |
  | jetstream | `c1` | 3 |
  | jetstream | `c2` | 3 |
  | jetstream | `c3` | 6 |
  | jetstream | `c4` | 3 |
  | jetstream | `c5` | 4 |
  | jetstream | `c6` | 4 |
  | jetstream | `c7a` | 4 |
  | jetstream | `c7b` | 5 |
  | jetstream | `c8` | 5 |
  | jetstream | `c9` | 6 |
  | jetstream | `kv` | 5 |
  | jetstream | `object` | 3 |
  | jetstream | `flow` | 6 |
  | jetstream | `try-next` | 4 |
  | jetstream | `pull` | 4 |
  | jetstream | `push` | 5 |
  | jetstream | `broker` | 12 |
  | dispatch | `ar` | 6 |
  | dispatch | `ha` | 5 |
  | dispatch | `hc` | 2 |
  | dispatch | `hb` | 3 |
  | dispatch | `hw` | 4 |
  | dispatch | `hf` | 5 |
  | dispatch | `hq` | 4 |
  | dispatch | `hd` | 3 |
  | dispatch | `ec` | 4 |

- **Why:** the pin changes the LeanIn runtime, the HTTP codecs and the direct
  `sc_tls` declaration beneath every driver. A selector that silently loses a
  relation, gains an unaccounted one, or stops a relation from holding would
  otherwise pass by having no failing row, or fail only by a count mismatch;
  the fixed per-selector totals pin both the six service selectors'
  `51`/`13`/`27`/`25`/`9`/`9` accounting, the nine dispatch default selectors'
  `6`/`5`/`2`/`3`/`4`/`5`/`4`/`3`/`4` accounting, and every channel, client and
  JetStream selector's covered relations.

## M4 — the client driver's released-loop selector reports its six baseline rows

- **Actor:** a package maintainer invoking the
  `nats-transport-leanin-contract-client` executable with selector
  `released-loop`.
- **Boundary:** the external process invocation of the client contract driver
  with selector `released-loop`, reading its exit status and its stdout
  `CLIENT|` rows against controlled loopback peers with no broker.
- **Given:** the client driver built and its released-loop peers bound only to
  loopback; each peer runs its serving loop on a dedicated carrier loop
  independent of the caller's loop, and its greeting, handshake and `PONG`
  complete before the public start returns.
- **When:** the maintainer runs:

  ```sh
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client released-loop'
  ```

- **Then:** the process exits `0` and its stdout carries six `|PASS|` rows and
  no `|FAIL|` row, in exactly this order and byte-identical to the recorded
  baseline:

  ```text
  CLIENT|released-publish-closed|PASS|the publish reported the transport's typed closed cause; the peer recorded ["INFO sent", "CONNECT parsed", "PING parsed", "PONG sent", "EOF observed"]
  CLIENT|released-close-closed|PASS|the close reported the transport's typed closed cause; the peer recorded ["INFO sent", "CONNECT parsed", "PING parsed", "PONG sent", "EOF observed"]
  CLIENT|released-startup-failure-context|PASS|the startup wait reported ClientPeers: the released-loop peer stopped before its port was ready: released-loop startup sentinel 3f7c1d92
  CLIENT|released-startup-executor-stopped|PASS|the startup executor was stopping after the failure: true
  CLIENT|released-startup-task-settled|PASS|the serving task had settled when the failure was reported: true
  CLIENT|result|PASS|released-loop
  ```

- **Why:** a released owning carrier loop must end its client handle with the
  transport's typed closed cause, and the released-loop peer's own serving loop
  must stop and settle so the startup-failure path still reports its bounded
  failure context. Six exact rows bind both the publish and close typed causes,
  the peer's observed EOF, and the startup-failure settlement in one selector
  run.

## M5 — the client driver's errors selector retains the c15 connect control

- **Actor:** a package maintainer invoking the
  `nats-transport-leanin-contract-client` executable with selector `errors`.
- **Boundary:** the external process invocation of the client contract driver
  with selector `errors`, reading its exit status and its stdout `CLIENT|` rows
  against controlled loopback peers and temporary certificates.
- **Given:** the client driver built; each controlled peer, certificate and
  pinned `openssl` child is local to the invocation, and no scenario reaches a
  network outside loopback.
- **When:** the maintainer runs:

  ```sh
  nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
  nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client errors'
  ```

- **Then:** the process exits `0`, its stdout carries `57` rows with `|PASS|`
  and no row with `|FAIL|`, and it carries the row
  `CLIENT|c15-connect-control|PASS|the connection started and released`. The c15
  relation defines release as reset-seen or eof-seen; the exact close semantics
  belong to the runtime.
- **Why:** the c15 connect control is the same-run affirmative witness beside
  the refused connect and the post-open channel-release relations. A healthy
  start and release must still complete after the pin, and the release
  observation accepts either a peer-observed reset or endpoint EOF rather than
  binding one close mechanism.

## M6 — every example package builds against the pinned declarations

- **Actor:** a package maintainer invoking the repository dev shell's Lake for
  each example package.
- **Boundary:** the twelve example packages' `examples/<name>/lake-manifest.json`
  dependency declarations and their `lake build` invocations.
- **Given:** the repository checkout with the twelve example packages —
  `auth-nkey`, `echo`, `jetstream-admin`, `jetstream-dlq`, `jetstream-echo`,
  `jetstream-kv`, `jetstream-object`, `jetstream-push-window`,
  `jetstream-queue`, `jetstream-service`, `service-micro` and `sys-plane` —
  each with its manifest and lakefile, and the dev shell providing the Lean
  toolchain and system libraries.
- **When:** for each of the twelve example packages, the maintainer reads back
  its manifest dependency declarations and then builds the example through the
  repository dev shell:

  ```sh
  for name in auth-nkey echo jetstream-admin jetstream-dlq jetstream-echo jetstream-kv jetstream-object jetstream-push-window jetstream-queue jetstream-service service-micro sys-plane; do
    jq -e '
      ([.packages[] | select(.name == "leanin")] |
         length == 1 and
         .[0].rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
      ([.packages[] | select(.name == "http")] |
         length == 1 and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
      ([.packages[] | select(.name == "«transport-leanin»")] |
         length == 1 and
         .[0].subDir == "packages/transport-leanin" and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
      ([.packages[] | select(.name == "«websocket-leanin»")] |
         length == 1 and
         .[0].subDir == "packages/websocket-leanin" and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
      ([.packages[] | select(.name == "sc_tls")] |
         length == 1 and
         .[0].rev == "d6496a88f9a08288b9fb418a40144095175deb86" and
         .[0].inputRev == "v0.9.0") and
      ([.packages[] | select(.name == "«leanin-core»")] |
         length == 1 and
         .[0].type == "path" and
         .[0].dir == ".lake/packages/leanin/leanin-core" and
         .[0].inherited == true)
    ' "examples/$name/lake-manifest.json"
  done

  for name in auth-nkey echo jetstream-admin jetstream-dlq jetstream-echo jetstream-kv jetstream-object jetstream-push-window jetstream-queue jetstream-service service-micro sys-plane; do
    nix develop -c bash -c "cd examples/$name && lake build"
  done
  ```

- **Then:** each example `lake build` exits `0`; each manifest resolves exactly
  one `leanin` (rev `02b5feb520ee03e2a33eef7cb38591c84be6e70a`), one `http` and
  the two sc-http sub-packages (rev
  `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, matching `subDir`s), one
  `sc_tls` (rev `d6496a88f9a08288b9fb418a40144095175deb86`, `inputRev`
  `v0.9.0`), and one inherited `«leanin-core»` path entry with dir
  `.lake/packages/leanin/leanin-core`.
- **Reachability:** `red` at base
  `9a03ebb6b53f9208dde100b549c06894ae55a31b`.
- **Base observation:** at base `9a03ebb` the eleven example manifests carry
  the unchanged LeanIn v0.36.0 rev
  `02b5feb520ee03e2a33eef7cb38591c84be6e70a` and the replaced sc-http-lean
  v0.34.3 rev `e51a749c06958cfa45f1b640d670bad9dcec1b6e` for `http`,
  `«transport-leanin»` and `«websocket-leanin»`, so the updated sc-http
  manifest read-back `jq` assertions fail at base as the scenario's own `Then`
  before any example build is attempted; the unchanged `leanin` and `sc_tls`
  entries still match.
- **Expected failure:** the eleven-manifest read-back `jq` assertions fail on
  the old sc-http `http`/sub-package revs against the base copy; no setup
  failure is involved.
- **Focused command:** the manifest read-back loop above against an isolated
  `git archive 9a03ebb6b53f9208dde100b549c06894ae55a31b` copy (red) and
  against the worktree root (green); the twelve example
  builds run after the compile cone on final bytes. Light read-back; no heavy
  lock needed.
- **Why:** the example packages are downstream consumers of the pinned
  transport, HTTP codec and TLS packages, so their manifests must resolve the
  new pins and every example must still elaborate and link against them.

## M7 — pinned sc-http-lean sub-packages and LeanIn core are declared, materialized and staged

- **Actor:** a package maintainer (or sandbox packager) reading the package's
  dependency declarations, materialized manifests and offline staging
  declarations from the checkout.
- **Boundary:** the repository files `packages/transport-leanin/lakefile.lean`,
  `packages/transport-leanin/lake-manifest.json`, the twelve
  `examples/<name>/lake-manifest.json` manifests, and the offline staging and
  `package-overrides.json` blocks in `flake.nix`, with the `flake.lock` pinned
  nodes read back as a control. No Lake build, network, broker, clock or
  runtime service is driven; the read-back only parses the checked-out files
  and JSON.
- **Given:** a checkout containing the package lakefile and manifest, the
  twelve example manifests (`auth-nkey`, `echo`, `jetstream-admin`,
  `jetstream-dlq`, `jetstream-echo`, `jetstream-kv`, `jetstream-object`,
  `jetstream-push-window`, `jetstream-queue`, `jetstream-service`,
  `service-micro` and `sys-plane`), `flake.nix` and `flake.lock`.
- **When:** the maintainer runs a read-back over the declarations, manifests,
  staging blocks and lock nodes:

  ```sh
  set -euo pipefail

  jq -e '
    ([.packages[] | select(.name == "leanin")] |
       length == 1 and
       .[0].url == "https://github.com/scidonia/leanin" and
       .[0].rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a" and
       .[0].inputRev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a" and
       .[0].inherited == false) and
    ([.packages[] | select(.name == "http")] |
       length == 1 and
       .[0].type == "git" and
       .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
       .[0].subDir == null and
       .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inherited == false) and
    ([.packages[] | select(.name == "sc_tls")] |
       length == 1 and
       .[0].type == "git" and
       .[0].url == "https://github.com/scidonia/sc-tls-lean.git" and
       .[0].subDir == null and
       .[0].rev == "d6496a88f9a08288b9fb418a40144095175deb86" and
       .[0].inputRev == "v0.9.0" and
       .[0].inherited == false) and
    ([.packages[] | select(.name == "«transport-leanin»")] |
       length == 1 and
       .[0].type == "git" and
       .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
       .[0].subDir == "packages/transport-leanin" and
       .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inherited == false) and
    ([.packages[] | select(.name == "«websocket-leanin»")] |
       length == 1 and
       .[0].type == "git" and
       .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
       .[0].subDir == "packages/websocket-leanin" and
       .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
       .[0].inherited == false) and
    ([.packages[] | select(.name == "«leanin-core»")] |
       length == 1 and
       .[0].type == "path" and
       .[0].dir == ".lake/packages/leanin/leanin-core" and
       .[0].inherited == true)
  ' packages/transport-leanin/lake-manifest.json

  for name in auth-nkey echo jetstream-admin jetstream-dlq jetstream-echo jetstream-kv jetstream-object jetstream-push-window jetstream-queue jetstream-service service-micro sys-plane; do
    jq -e '
      ([.packages[] | select(.name == "leanin")] |
         length == 1 and
         .[0].url == "https://github.com/scidonia/leanin" and
         .[0].rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a" and
         .[0].inputRev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a" and
         .[0].inherited == true) and
      ([.packages[] | select(.name == "http")] |
         length == 1 and
         .[0].type == "git" and
         .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
         .[0].subDir == null and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inherited == true) and
      ([.packages[] | select(.name == "sc_tls")] |
         length == 1 and
         .[0].type == "git" and
         .[0].url == "https://github.com/scidonia/sc-tls-lean.git" and
         .[0].subDir == null and
         .[0].rev == "d6496a88f9a08288b9fb418a40144095175deb86" and
         .[0].inputRev == "v0.9.0" and
         .[0].inherited == true) and
      ([.packages[] | select(.name == "«transport-leanin»")] |
         length == 1 and
         .[0].type == "git" and
         .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
         .[0].subDir == "packages/transport-leanin" and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inherited == true) and
      ([.packages[] | select(.name == "«websocket-leanin»")] |
         length == 1 and
         .[0].type == "git" and
         .[0].url == "https://github.com/scidonia/sc-http-lean.git" and
         .[0].subDir == "packages/websocket-leanin" and
         .[0].rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inputRev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" and
         .[0].inherited == true) and
      ([.packages[] | select(.name == "«leanin-core»")] |
         length == 1 and
         .[0].type == "path" and
         .[0].dir == ".lake/packages/leanin/leanin-core" and
         .[0].inherited == true)
    ' "examples/$name/lake-manifest.json"
  done

  override_block() {
    awk -v n="$1" '
      /cat >/ && /package-overrides\.json/ { count++; inblock = (count == n); next }
      inblock && /^[[:space:]]*EOF[[:space:]]*$/ { exit }
      inblock { print }
    ' flake.nix
  }

  override_jq='
    ([.packages[].name] | sort) ==
      (["http", "«transport-leanin»", "«websocket-leanin»", "leanin", "sc_tls"] | sort) and
    ([.packages[] | {key: .name, value: .dir}] | from_entries) ==
      {"http": ".lake/packages/sc-http-lean",
       "«transport-leanin»": ".lake/packages/sc-http-lean/packages/transport-leanin",
       "«websocket-leanin»": ".lake/packages/sc-http-lean/packages/websocket-leanin",
       "leanin": ".lake/packages/leanin",
       "sc_tls": ".lake/packages/sc_tls"}
  '

  override_block 1 | jq -e "$override_jq"
  override_block 2 | jq -e "$override_jq"

  grep -Eq '^[[:space:]]*leanin_packages=src/packages/transport-leanin/\.lake/packages$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{sc-http-lean\} "\$leanin_packages/sc-http-lean"$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{leanin\} "\$leanin_packages/leanin"$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{sc-tls-lean-v09\} "\$leanin_packages/sc_tls"$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{sc-http-lean\} "\$root/\.lake/packages/sc-http-lean"$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{leanin\} "\$root/\.lake/packages/leanin"$' flake.nix
  grep -Eq '^[[:space:]]*cp -r \$\{sc-tls-lean-v09\} "\$root/\.lake/packages/sc_tls"$' flake.nix
  grep -Eq '^[[:space:]]*cat > src/packages/transport-leanin/\.lake/package-overrides\.json <<' flake.nix
  grep -Eq '^[[:space:]]*cat > "\$root/\.lake/package-overrides\.json" <<' flake.nix

  expected_examples=$(printf '%s\n' auth-nkey echo jetstream-admin jetstream-dlq \
    jetstream-echo jetstream-kv jetstream-object jetstream-push-window \
    jetstream-queue jetstream-service service-micro sys-plane | sort | tr '\n' ' ')
  example_loop=$(awk '
    /^[[:space:]]*for example in / { inloop = 1 }
    inloop { print }
    inloop && /^[[:space:]]*done[[:space:]]*$/ { exit }
  ' flake.nix)
  actual_examples=$(printf '%s\n' "$example_loop" | sed -n '/for example in /,/; do/{s/\\//g; s/^[[:space:]]*for example in //; s/;.*//; p;}' | tr -s '[:space:]' '\n' | sed '/^$/d' | sort | tr '\n' ' ')
  [ "$actual_examples" = "$expected_examples" ]
  printf '%s\n' "$example_loop" | grep -Eq '^[[:space:]]*stage_leanin_deps "src/examples/\$example"$'
  grep -Eq '^[[:space:]]*stage_leanin_deps\(\) \{$' flake.nix

  grep -Fxq 'require http from git "https://github.com/scidonia/sc-http-lean.git" @ "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0"' packages/transport-leanin/lakefile.lean
  grep -Fxq 'require «transport-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" / "packages/transport-leanin"' packages/transport-leanin/lakefile.lean
  grep -Fxq 'require «websocket-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0" / "packages/websocket-leanin"' packages/transport-leanin/lakefile.lean
  grep -Fxq 'require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.9.0"' packages/transport-leanin/lakefile.lean
  grep -Fxq 'require leanin from git "https://github.com/scidonia/leanin" @ "02b5feb520ee03e2a33eef7cb38591c84be6e70a"' packages/transport-leanin/lakefile.lean

  jq -e '
    (.nodes.leanin.original.rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
    (.nodes.leanin.locked.rev == "02b5feb520ee03e2a33eef7cb38591c84be6e70a") and
    (.nodes.leanin.locked.narHash == "sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=") and
    (.nodes.leanin.locked.lastModified == 1798479674) and
    (.nodes["sc-http-lean"].original.rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
    (.nodes["sc-http-lean"].locked.rev == "fa1034d25435b1f7f0cae1ead1d8fc0f149908b0") and
    (.nodes["sc-http-lean"].locked.narHash == "sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=") and
    (.nodes["sc-http-lean"].locked.lastModified == 1798588924) and
    (.nodes["sc-tls-lean-v09"].original.rev == "d6496a88f9a08288b9fb418a40144095175deb86") and
    (.nodes["sc-tls-lean-v09"].locked.rev == "d6496a88f9a08288b9fb418a40144095175deb86") and
    (.nodes["sc-tls-lean-v09"].locked.narHash == "sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=") and
    (.nodes["sc-tls-lean-v09"].locked.lastModified == 1798128037) and
    (.nodes["sc-tls-lean-v08"] == null) and
    (.nodes.root.inputs["sc-tls-lean-v09"] == "sc-tls-lean-v09") and
    (.nodes.root.inputs["sc-tls-lean-v08"] == null)
  ' flake.lock

  ```

- **Then:** the package manifest carries the new leanin/http/subpackage/sc_tls
  entries with the stated `rev`/`inputRev`/`subDir`/`inherited: false`, plus
  one `«leanin-core»` path entry dir `.lake/packages/leanin/leanin-core` with
  `inherited: true` (transitively required by LeanIn, not declared directly);
  each of the twelve example manifests carries the same
  git entries with `inherited: true` and one inherited `«leanin-core»` path
  entry dir `.lake/packages/leanin/leanin-core`; both `flake.nix` override
  blocks parse to the five-entry name→dir mapping and stage
  `${sc-tls-lean-v09}` into package and example roots; `flake.nix` copies all
  three source inputs to both package and example roots; the example loop
  names exactly the twelve examples and calls `stage_leanin_deps`;
  `lakefile.lean` declares the five exact git requirements (with
  `require leanin` last, so LeanIn's own manifest entry supplies the inherited
  `«leanin-core»` path resolution; order itself is not otherwise asserted); and
  `flake.lock` has `leanin`, `sc-http-lean`,
  `sc-tls-lean-v09` original/locked revs matching the new pins and the
  regenerated `narHash`/`lastModified`
  (`sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`/`1798479674` for
  `leanin`, `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`/`1798588924`
  for `sc-http-lean`, `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`/`1798128037`
  for `sc-tls-lean-v09`), the root node's `inputs` naming `sc-tls-lean-v09`,
  and no `sc-tls-lean-v08` node or input.
- **Reachability:** `red` at base
  `9a03ebb6b53f9208dde100b549c06894ae55a31b`.
- **Base observation:** at base `9a03ebb` the transport package lakefile
  requires `http`, `«transport-leanin»`, `«websocket-leanin»` at the replaced
  sc-http-lean v0.34.3 rev
  `e51a749c06958cfa45f1b640d670bad9dcec1b6e` and `leanin` at the unchanged
  LeanIn v0.36.0 rev `02b5feb520ee03e2a33eef7cb38591c84be6e70a`; the package
  and eleven example manifests carry the same old sc-http revs; `flake.lock`
  carries the replaced sc-http-lean lock read-backs
  `sha256-DUKaRIW7UBQyCzyPygL1xWczxQN1SiN6HTexwVjgV40=`/`1798480421`; the
  staging and override assertions still hold, while the updated rev and lock
  assertions fail at base as the scenario's own `Then`.
- **Expected failure:** the package `/` example manifest `jq` rev assertions,
  the `lakefile.lean` exact `require` `grep` assertions and the `flake.lock`
  `jq` rev/`narHash`/`lastModified` assertions fail against the base copy; no
  setup failure is involved.
- **Focused command:** the read-back block above against an isolated
  `git archive 9a03ebb6b53f9208dde100b549c06894ae55a31b` copy (red) and
  against the worktree root (green). Light read-back; no
  heavy lock needed.
- **Why:** the offline sandbox builds without network by staging the pinned
  `sc-http-lean` tree once per Lake root and pointing overrides at each
  sub-package's directory, while outside Nix Lake resolves the same sub-package
  pins from the manifests and the lakefile. A declaration, manifest or staging
  override that names the wrong rev, subdir, destination or inheritance would
  silently build the WebSocket layer from a different tree or fail the
  offline check.

## M8 — current-pin documentation, accounting and source-comment read-back

- **Actor:** a package maintainer reading current-state documentation and
  source pin comments from the checkout.
- **Boundary:** the files `AGENTS.md`, `README.md`, `packages/README.md`,
  `packages/transport-leanin/README.md`, `docs/architecture.md`,
  `code_map/boundaries.md`, `code_map/overview.md`, `code_map/modules.md`,
  `code_map/proofs.md`, `examples/jetstream-object/README.md`, and the three
  source pin comments in
  `packages/transport-leanin/NatsTransport/LeanIn/{Channel,Tls,WebSocket}.lean`,
  read as file text only; `ROADMAP.leanin-022.md` and the whole unchanged
  `docs/leanin-transport-roadmap.md` file are read only as preserved historical
  controls proving the stale-literal detector still matches earlier pins.
- **Given:** a checkout containing the current-state documentation files, the
  preserved historical pages `ROADMAP.leanin-022.md` and
  `docs/leanin-transport-roadmap.md`, `examples/jetstream-object/README.md`,
  and the three source comment files.
- **When:** the maintainer runs a read-back over the current-state inventory,
  source pin comments and preserved historical controls under `bash`:

  ```sh
  set -euo pipefail
  files="AGENTS.md README.md packages/README.md packages/transport-leanin/README.md docs/architecture.md code_map/boundaries.md code_map/overview.md code_map/modules.md code_map/proofs.md"
  stale='fba6003f499a8cd7fc6deeeb9bb158f2c369b27b|v0\.27\.0|8e75510b|efa698e8|bc212243|sc-tls-lean-v07|bf55551a|766d720d|v0\.28\.0|v0\.8\.0|sc-tls-lean-v08|4GKDoPuUzmyiqP5mpG/qNJYfFQETGcMAftVpjo8JNWI=|1798102434|v0\.29\.0|v0\.34\.0|b3e08795|49e73fd50da0d53ab2f9dbf07b659b24ef84397d|sha256-7aCe5oUtkRWTzvbo6P0Ay10dWgZiLVqSNXF4OmvgKgM=|1798153503|sha256-CW258p6joQioptfeRRP3yaMI3TZLhhHc6sniKUS5wGg=|1798042941|tracks a first-class|server-name resolver|resolver wrapper|resolver mapping (it|back)|wrapped resolver reaches|#248 supersedes|2c387ef72e4edad454ca9ac283a18b0969accacd|2c387ef7|v0\.31\.0|1f2e99df|sha256-zd9/Z8m30lGJrMY8h6JBAy2CffTxtBJGkYEEYeAZzb8=|1798275045|ac867fa99faa709a466ba97af05382996452fc81|ac867fa9|v0\.32\.0|0ced561b|sha256-WvhvduMEPD3xqCY33W9I3EF\+MQAKdq7JpT\+WRRlL\+nc=|1798302689|v0\.34\.1|v0\.33\.0|8fd028ee|55ecb905|f680641b|sha256-Go2Qe1KkQKuOBHPaiAEJlDq9B4lELp1zirGMiSCu04A=|1798196047|sha256-UKSwv6rpAK\+ZBDtdcJ6GNps/GROZ7rf8K\+RsXfnvWGg=|1798332344|#325|owner-lane first-step fix|v0\.35\.0|v0\.34\.2|919801f4|705c54b8|38defa33|sha256-Qn4\+zgBz56M0Ar8zc4JT4MIf5zKGG1MrbLoGdgwWL98=|1798389182|sha256-2YV\+Ev76AR/0RMLeVyFVsSF7d2UgkcZDL5aHNbuxrkI=|1798403005|#327|#328|#329|#319|#332|__asyncLocal|metered task-lifecycle counters|owner-close wait-slot|v0\.34\.3|e51a749c|4797719f|sha256-DUKaRIW7UBQyCzyPygL1xWczxQN1SiN6HTexwVjgV40=|1798480421|additive API-only|no public HTTP/client API change|Adopt LeanIn v0\.36\.0|M1[–-]M6'
  folded_contains() {
    grep -qF "$2" <(tr -s '[:space:]' ' ' < "$1")
  }
  folded_matches() {
    grep -qE "$2" <(tr -s '[:space:]' ' ' < "$1")
  }
  new_pins() {
    grep -qF 'v0.36.0' "$1"
    grep -qF 'v0.9.0' "$1"
    grep -qF '02b5feb520ee03e2a33eef7cb38591c84be6e70a' "$1"
    grep -qE 'fa1034d25435b1f7f0cae1ead1d8fc0f149908b0|fa1034d2…' "$1"
    grep -qF 'd6496a88f9a08288b9fb418a40144095175deb86' "$1"
  }
  lock_readbacks() {
    grep -qF 'sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=' "$1"
    grep -qF '1798479674' "$1"
    grep -qF 'sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=' "$1"
    grep -qF '1798588924' "$1"
    grep -qF 'sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=' "$1"
    grep -qF '1798128037' "$1"
    grep -qF 'sc-tls-lean-v09' "$1"
  }
  accounting() {
    grep -qF '#248' "$1"
    grep -qF 'tlsServerName' "$1"
    grep -qF '#242' "$1"
    grep -qF '100-continue' "$1"
    grep -qF '#249' "$1"
    grep -qF 'HTTP/3' "$1"
    grep -qF '#240' "$1"
    grep -qF '#241' "$1"
    grep -qF '#238' "$1"
    grep -qF 'retainBody := false' "$1"
    grep -qF '.negotiate' "$1"
    grep -qF 'server-side TLS' "$1"
    grep -qF 'Tls.Server' "$1"
    grep -qF 'deferred migrations' "$1"
    grep -qF 'not adopted' "$1"
    grep -qF '#334' "$1"
    grep -qF 'Pinned.local' "$1"
    grep -qF 'Pinned.withLocal' "$1"
    folded_contains "$1" 'lexical restore'
    folded_contains "$1" 'entry seeding'
    grep -qF 'Task.Ctx.local' "$1"
    folded_matches "$1" 'propagation through `?Pinned`?'
    grep -qF 'Task.EAsync' "$1"
    folded_contains "$1" 'per-request keep-alive'
    folded_contains "$1" 'awaitability unchanged'
    grep -qF 'LeanIn/Runtime/Net.lean' "$1"
    folded_contains "$1" 'additive public API'
    folded_contains "$1" 'no production source adaptation'
    grep -qF '#260' "$1"
    grep -qF 'HttpOtel.ServerH2StartAdapter' "$1"
    grep -qF '#261' "$1"
    grep -qF 'CallOptions' "$1"
    grep -qF '#262' "$1"
    folded_contains "$1" 'opt-in/inert'
    folded_contains "$1" 'client-facade'
    folded_contains "$1" 'no feature adoption'
    grep -qE 'Http\.H2\.ReceiveWindowSettings|h2ReceiveWindow' "$1"
    grep -qF 'maxBodyBytes' "$1"
    grep -qF 'Client.runOn' "$1"
    grep -qF 'openStreamOn' "$1"
    grep -qF 'closeAsync' "$1"
    grep -qF 'Standalone.newOn' "$1"
    grep -qF 'StreamHandle' "$1"
    grep -qF 'Error.streamProtocol' "$1"
    grep -qE 'Error\.unprocessedFor\??' "$1"
    grep -qF 'unprocessed?' "$1"
    folded_contains "$1" 'non-retaining HTTPS H2'
    folded_contains "$1" 'mixed H2/H1 benchmark'
    folded_contains "$1" 'runWithAbort'
    folded_contains "$1" 'unchanged'
    grep -qF '#251' "$1"
    grep -qF '#252' "$1"
    grep -qF '#254' "$1"
    grep -qF '#253' "$1"
    grep -qF 'TransportStd' "$1"
    grep -qF 'BodySource' "$1"
    folded_contains "$1" 'protocol policy'
    folded_contains "$1" 'auto negotiation never selects'
    folded_contains "$1" 'benchmark'
    folded_contains "$1" 'fixes #253'
    folded_matches "$1" 'congestion[- ](write|refusal)[- ]retry'
    folded_contains "$1" 'no nats-relevant API change'
  }
  for f in $files; do
    if grep -Eq "$stale" "$f"; then exit 1; fi
    if grep -Eq 'M1[–-]M6' <(tr -s '[:space:]' ' ' < "$f"); then exit 1; fi
  done

  # The same stale detector still finds earlier pins on the preserved historical pages.
  grep -Eq "$stale" ROADMAP.leanin-022.md
  grep -Eq "$stale" docs/leanin-transport-roadmap.md

  for f in $files; do
    new_pins "$f"
    accounting "$f"
    folded_contains "$f" 'compile-cone source-compatible'
  done
  for f in AGENTS.md README.md packages/README.md packages/transport-leanin/README.md docs/architecture.md; do
    lock_readbacks "$f"
  done
  for f in AGENTS.md README.md packages/README.md packages/transport-leanin/README.md docs/architecture.md code_map/overview.md code_map/modules.md code_map/proofs.md; do
    grep -qF '2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c' "$f"
  done

  folded_contains AGENTS.md 'M2–M5 retain their selector accounting'
  grep -qF 'Tls.Handshake' AGENTS.md
  grep -q 'ws23' AGENTS.md && grep -q 'ws24' AGENTS.md && grep -q 'ws25' AGENTS.md
  grep -qF '816' AGENTS.md
  if grep -qF '779' AGENTS.md; then exit 1; fi
  folded_contains README.md 'M2–M5 retain their selector accounting'
  grep -qF '`failure` 25' README.md
  for t in '`ar` 6' '`ha` 5' '`hc` 2' '`hb` 3' '`hw` 4' '`hf` 5' '`hq` 4' '`hd` 3' '`ec` 4'; do grep -qF "$t" README.md; done
  grep -q 'ws23' README.md && grep -q 'ws24' README.md && grep -q 'ws25' README.md
  grep -qF 'Tls.Handshake' README.md
  grep -qF '355' README.md
  if grep -qF '318' README.md; then exit 1; fi
  grep -qF 'Tls.Handshake' packages/README.md
  grep -qF '(with M2–M5 retained)' packages/README.md
  grep -qF 'Tls.Handshake' packages/transport-leanin/README.md
  grep -qF 'public import Tls.Server' packages/transport-leanin/README.md
  folded_contains packages/transport-leanin/README.md 'M2–M5 remain unchanged'
  for t in openMailbox writeQueue outboundFragmentBytes maxOutboundMessageBytes socketWriteChunkBytes closeTimeout flushMailbox writtenSeq 'SendMailbox.offer' 'FlushResult.writtenSeq' RetainedBuffer ByteView 'takeView?' writeLock closeLock startPump 'Socket.readView?' 'readWithView?' ws23 ws24 ws25; do grep -qF "$t" packages/transport-leanin/README.md; done
  grep -qF 'Tls.Handshake' docs/architecture.md
  folded_contains docs/architecture.md 'M2–M5 retain their selector accounting'
  grep -q 'ws23' docs/architecture.md && grep -q 'ws24' docs/architecture.md && grep -q 'ws25' docs/architecture.md
  folded_contains docs/architecture.md '`service` (51), `machine` (13), `drain` (27), `failure` (25), `wildcard` (9), `overlap` (9)'
  folded_contains docs/architecture.md '`ar` (6), `ha` (5), `hc` (2), `hb` (3), `hw` (4), `hf` (5), `hq` (4), `hd` (3) and `ec` (4)'
  folded_contains docs/architecture.md '(selector counts are PASS rows, relations plus the result row)'
  folded_contains code_map/boundaries.md '`ws18`–`ws25`'
  grep -q 'openMailbox' code_map/boundaries.md && grep -q 'RetainedBuffer' code_map/boundaries.md
  folded_contains code_map/boundaries.md '`service` (51), `machine` (13), `drain` (27), `failure` (25), `wildcard` (9), `overlap` (9)'
  folded_contains code_map/boundaries.md '`ar` (6), `ha` (5), `hc` (2), `hb` (3), `hw` (4), `hf` (5), `hq` (4), `hd` (3) and `ec` (4)'
  folded_contains code_map/boundaries.md '(selector counts are PASS rows, relations plus the result row)'

  for f in AGENTS.md README.md packages/README.md code_map/overview.md docs/architecture.md; do
    grep -qF 'scripts/check.sh:86-137,384-416' "$f"
    if grep -qF 'scripts/check.sh:86-137,376-408' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:86-137,355-387' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:86-137,335-367' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:85-136,324-351' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:86-137,325-357' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:85-136,314-345' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:79-130,307-330' "$f"; then exit 1; fi
  done
  grep -qF 'scripts/check.sh:187-382' code_map/overview.md
  if grep -qF 'scripts/check.sh:187-374' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:187-353' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:187-333' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:186-322' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:187-323' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:186-312' code_map/overview.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:179-305' code_map/overview.md; then exit 1; fi
  grep -qF 'scripts/check.sh:215-241' examples/jetstream-object/README.md
  grep -qF 'scripts/check.sh:187-213' examples/jetstream-object/README.md
  if grep -qF 'scripts/check.sh:212-236' examples/jetstream-object/README.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:186-210' examples/jetstream-object/README.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:205-229' examples/jetstream-object/README.md; then exit 1; fi
  if grep -qF 'scripts/check.sh:179-203' examples/jetstream-object/README.md; then exit 1; fi
  for f in code_map/boundaries.md code_map/modules.md packages/transport-leanin/README.md; do
    grep -qF 'scripts/check.sh:94' "$f"
    if grep -qF 'scripts/check.sh:93' "$f"; then exit 1; fi
    grep -qF 'scripts/check.sh:404' "$f"
    if grep -qF 'scripts/check.sh:396' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:375' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:355' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:344' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:345' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:334' "$f"; then exit 1; fi
    if grep -qF 'scripts/check.sh:331' "$f"; then exit 1; fi
  done

  if grep -Eq "$stale" packages/transport-leanin/NatsTransport/LeanIn/Channel.lean packages/transport-leanin/NatsTransport/LeanIn/Tls.lean packages/transport-leanin/NatsTransport/LeanIn/WebSocket.lean; then exit 1; fi
  grep -qF 'over `sc_tls` v0.9.0' packages/transport-leanin/NatsTransport/LeanIn/Channel.lean
  grep -qF 'drives `sc_tls` v0.9.0 directly' packages/transport-leanin/NatsTransport/LeanIn/Tls.lean
  grep -qF 'over `WebSocketLeanin` v0.36.0' packages/transport-leanin/NatsTransport/LeanIn/WebSocket.lean
  ```

- **Then:** the read-back exits `0` with every loop and grep assertion
  holding: the stale detector covers the prior-generation literals
  (`fba6003f499a8cd7fc6deeeb9bb158f2c369b27b`, `v0.27.0`, `8e75510b`,
  `efa698e8`, `bc212243`, `sc-tls-lean-v07`, `bf55551a`, `766d720d`, `v0.28.0`,
  `v0.8.0`, `sc-tls-lean-v08`,
  `sha256-4GKDoPuUzmyiqP5mpG/qNJYfFQETGcMAftVpjo8JNWI=`, `1798102434`) and this
  bump's replaced literals (`v0.29.0`, `v0.34.0`, `b3e08795`,
  `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`,
  `sha256-7aCe5oUtkRWTzvbo6P0Ay10dWgZiLVqSNXF4OmvgKgM=`, `1798153503`,
  `sha256-CW258p6joQioptfeRRP3yaMI3TZLhhHc6sniKUS5wGg=`, `1798042941`) plus the
  stale interim resolver phrases (`tracks a first-class`, `server-name resolver`,
  `resolver wrapper`, `resolver mapping (it|back)`, `wrapped resolver reaches`,
  `#248 supersedes`) and the replaced sc-http v0.31.0 literals
  (`2c387ef72e4edad454ca9ac283a18b0969accacd`, `2c387ef7`, `v0.31.0`,
  `1f2e99df`, `sha256-zd9/Z8m30lGJrMY8h6JBAy2CffTxtBJGkYEEYeAZzb8=`,
  `1798275045`) and the superseded sc-http v0.32.0 literals
  (`ac867fa99faa709a466ba97af05382996452fc81`, `ac867fa9`, `v0.32.0`,
  `0ced561b`, `sha256-WvhvduMEPD3xqCY33W9I3EF+MQAKdq7JpT+WRRlL+nc=`,
  `1798302689`) and this bump's replaced literals (`v0.34.1`, `v0.33.0`,
  `8fd028ee`, `55ecb905`, `f680641b`,
  `sha256-Go2Qe1KkQKuOBHPaiAEJlDq9B4lELp1zirGMiSCu04A=`, `1798196047`,
  `sha256-UKSwv6rpAK+ZBDtdcJ6GNps/GROZ7rf8K+RsXfnvWGg=`, `1798332344`, `#325`,
  `owner-lane first-step fix`), plus the replaced v0.35.0/v0.34.2 literals
  (`v0.35.0`, `919801f4`,
  `sha256-Qn4+zgBz56M0Ar8zc4JT4MIf5zKGG1MrbLoGdgwWL98=`, `1798389182`,
  `v0.34.2`, `705c54b8`, `38defa33`,
  `sha256-2YV+Ev76AR/0RMLeVyFVsSF7d2UgkcZDL5aHNbuxrkI=`, `1798403005`) and
  replaced LeanIn v0.35.0-only release accounting tokens (`#327`, `#328`,
  `#329`, `#319`, `#332`, `__asyncLocal`, `metered task-lifecycle counters`,
  `owner-close wait-slot`) and this bump's replaced sc-http-lean v0.34.3
  literals (`v0.34.3`, `e51a749c`, `4797719f`,
  `sha256-DUKaRIW7UBQyCzyPygL1xWczxQN1SiN6HTexwVjgV40=`, `1798480421`) and
  replaced v0.34.3-only accounting claims (`additive API-only`,
  `no public HTTP/client API change`, `Adopt LeanIn v0.36.0`); none of the
  nine current-state docs matches it or
  the stale `M1–M6` wording, while the whole preserved `ROADMAP.leanin-022.md` and
  the whole preserved `docs/leanin-transport-roadmap.md` still match the
  detector (affirmative controls, so absence is not vacuous); all nine
  current-state docs name LeanIn
  v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a`, sc-http-lean v0.36.0
  at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` or the abbreviated `fa1034d2…`
  form, sc_tls v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86`, the
  carried accounting tokens `#248`, `tlsServerName`, `#242`, `100-continue`,
  `#249`, `HTTP/3`, `#240`, `#241`, `#238`, `retainBody := false`, `.negotiate`,
  `server-side TLS`, `Tls.Server`, `deferred migrations`, `not adopted`,
  the LeanIn v0.36.0 #334 additive public API tokens `#334`, `Pinned.local`,
  `Pinned.withLocal`, `lexical restore` (folded), `entry seeding` (folded),
  `Task.Ctx.local`, `propagation through Pinned` (folded, optional backticks), `Task.EAsync`,
  `per-request keep-alive` (folded), `awaitability unchanged` (folded),
  `LeanIn/Runtime/Net.lean` and `additive public API` (folded), the
  sc-http-lean v0.36.0 accounting tokens `#260`, `#261`, `#262`,
  `HttpOtel.ServerH2StartAdapter`, `CallOptions`, `opt-in/inert` (folded),
  `client-facade` (folded), `no feature adoption` (folded) and
  `no production source adaptation` (folded), and the sc-http-lean v0.36.0
  carried
  HTTP-client/H2 tokens `Http.H2.ReceiveWindowSettings` or `h2ReceiveWindow`,
  `maxBodyBytes`, `Client.runOn`, `openStreamOn`, `closeAsync`,
  `Standalone.newOn`, `StreamHandle`, `Error.streamProtocol`,
  `Error.unprocessedFor` (optional `?`), `unprocessed?`,
  `non-retaining HTTPS H2` (folded), `mixed H2/H1 benchmark` (folded),
  `runWithAbort` (folded) and `unchanged` (folded for the unchanged sc_tls
  v0.9.0 pin), plus the carried v0.32.0 release tokens
  `#251`, `#252`, `#254`, `#253`, `TransportStd`, `BodySource`,
  `protocol policy` (folded), `auto negotiation never selects` (folded),
  `benchmark` (folded), `congestion[- ](write|refusal)[- ]retry` (folded
  regex), `fixes #253` (folded, for the `TransportStd` HTTPS `BodySource`
  upload across TLS records carried from an earlier sc-http-lean release and
  not adopted here) and `no nats-relevant API change` (folded), and state
  `compile-cone source-compatible` (folded whitespace allowed); the five files
  that carry lock read-backs (`AGENTS.md`, `README.md`, `packages/README.md`,
  `packages/transport-leanin/README.md`, `docs/architecture.md`) contain the
  new `narHash`/`lastModified` pairs
  (`sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`/`1798479674`,
  `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`/`1798588924` and
  `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`/`1798128037`),
  `sc-tls-lean-v09`, and the eight files carrying dependency-pin headers
  (`AGENTS.md`, `README.md`, `packages/README.md`,
  `packages/transport-leanin/README.md`, `docs/architecture.md`,
  `code_map/overview.md`, `code_map/modules.md`, `code_map/proofs.md`)
  contain the annotated tag object
  `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; the retained selector accounting holds: `AGENTS.md` keeps
  `Tls.Handshake`, `M2–M5 retain their selector accounting`, the focused
  `ws23`/`ws24`/`ws25` selectors and the `816` check count; `README.md` keeps
  `M2–M5 retain their selector accounting`, `` `failure` 25 ``, the dispatch
  counts `ar` 6 / `ha` 5 / `hc` 2 / `hb` 3 / `hw` 4 / `hf` 5 / `hq` 4 / `hd` 3
  / `ec` 4, `ws23`/`ws24`/`ws25`, `Tls.Handshake` and the `355` figure;
  `packages/README.md` keeps `Tls.Handshake` and `(with M2–M5 retained)`;
  `packages/transport-leanin/README.md` keeps `public import Tls.Server`,
  `M2–M5 remain unchanged` and its W3/adapter tokens; `docs/architecture.md`
  and `code_map/boundaries.md` keep their service and dispatch selector counts
  and tokens, with the `code_map/boundaries.md` `ws18`–`ws25`,
  `openMailbox` and `RetainedBuffer` tokens; the line-range reconciliation
  assertions hold: `AGENTS.md`, `README.md`, `packages/README.md`,
  `code_map/overview.md` and `docs/architecture.md` carry
  `scripts/check.sh:86-137,384-416` and not `scripts/check.sh:86-137,376-408`,
  `scripts/check.sh:86-137,355-387`, `scripts/check.sh:86-137,335-367`,
  `scripts/check.sh:85-136,324-351`, `scripts/check.sh:86-137,325-357`,
  `scripts/check.sh:85-136,314-345` or `scripts/check.sh:79-130,307-330`;
  `code_map/overview.md` carries `scripts/check.sh:187-382` and not
  `scripts/check.sh:187-374`, `scripts/check.sh:187-353`, `scripts/check.sh:187-333`,
  `scripts/check.sh:186-322`, `scripts/check.sh:187-323`,
  `scripts/check.sh:186-312` or `scripts/check.sh:179-305`;
  `examples/jetstream-object/README.md` carries
  `scripts/check.sh:215-241` and `scripts/check.sh:187-213` and not
  `scripts/check.sh:212-236`, `scripts/check.sh:186-210`,
  `scripts/check.sh:205-229` or `scripts/check.sh:179-203`;
  `code_map/boundaries.md`, `code_map/modules.md` and
  `packages/transport-leanin/README.md` carry `scripts/check.sh:94` and not
  `scripts/check.sh:93`, and `scripts/check.sh:404` and not
  `scripts/check.sh:396`, `scripts/check.sh:375`, `scripts/check.sh:355`,
  `scripts/check.sh:344`, `scripts/check.sh:345`, `scripts/check.sh:334` or
  `scripts/check.sh:331` (the `:94` build line remains valid); and the three
  source comments carry no stale literal: `Channel.lean` states `sc_tls` v0.9.0
  in its `over` comment, `Tls.lean` states it drives `sc_tls` v0.9.0 directly,
  and `WebSocket.lean` states `WebSocketLeanin` v0.36.0 in its `over` comment.
  The preserved historical pages (`ROADMAP.leanin-022.md` and the whole
  unchanged `docs/leanin-transport-roadmap.md`, including its dated body and
  embedded JSON) stay unchanged and are excluded from the current-state
  absence assertions; both match the stale detector affirmatively.
- **Observable outcome:** the maintainer's current-state docs and source pin
  comments consistently name LeanIn v0.36.0, sc-http-lean v0.36.0 (annotated
  tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`), sc_tls v0.9.0, the
  `sc-tls-lean-v09` input, the regenerated `flake.lock` read-backs, the
  adopted-vs-preserved accounting (`#248` `tlsServerName` adopted;
  `#242`/`#249` not adopted; `#240`/`#241`/`#238` and `Tls.Server` deferred
  migrations), the LeanIn v0.36.0 accounting (`#334` additive public API
  `Pinned.local`/`Pinned.withLocal` with lexical restore, entry seeding from
  firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts
  and compiled/hand-written `Task.EAsync` wrappers, per-request keep-alive
  installation via `withLocal`, existing `Pinned` signatures/awaitability
  unchanged and only source change `LeanIn/Runtime/Net.lean`), the sc-http-lean
  v0.36.0 accounting (carrying the earlier HTTP-client/H2 and W3/adapter
  surfaces, no production source adaptation, sc_tls v0.9.0 unchanged, no
  feature adoption, and the new #260 server H2 start/complete telemetry
  `HttpOtel.ServerH2StartAdapter`, #261 client `CallOptions`/parenting/
  lifecycle token/destination-role redaction and #262 unified H1/h2c + TLS
  H1/H2 streaming-sink routes as opt-in/inert or client-facade surfaces not
  adopted here, and the carried HTTP-client/H2 surface
  `Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental
  `maxBodyBytes`, async `Client.runOn`/`openStreamOn`/`closeAsync`,
  `Standalone.newOn`, `StreamHandle`, `Error.streamProtocol`,
  `Error.unprocessedFor?`, non-retaining HTTPS H2 and the mixed H2/H1
  benchmark, `runWithAbort` wrapper adaptation and no nats-relevant API
  change), the carried earlier release accounting (`#251` loopback HTTP/3
  client benchmark; `#252` explicit client protocol policy with auto
  negotiation never selecting H3; `#254` `TransportQuic`
  congestion-write/congestion-refusal retry; `#253` `TransportStd` HTTPS
  `BodySource` upload across TLS records fixed upstream and not adopted here),
  the retained W3/selector accounting, the reconciled `scripts/check.sh` line
  ranges and no stale old-pin or `M1–M6` claim, while the preserved historical
  pages `ROADMAP.leanin-022.md` and the unchanged
  `docs/leanin-transport-roadmap.md` keep earlier pins and remain affirmative
  stale-detector controls.
- **Reachability:** `red` at base
  `9a03ebb6b53f9208dde100b549c06894ae55a31b`.
- **Base observation:** at base `9a03ebb` the current-state docs carry LeanIn
  v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (unchanged) with lock
  read-backs
  (`sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`/`1798479674` for
  `leanin`), carry sc-http-lean v0.34.3 at
  `e51a749c06958cfa45f1b640d670bad9dcec1b6e` with tag object
  `4797719f7087b36223473b8bc3f15ea368e286a1` and lock read-backs
  (`sha256-DUKaRIW7UBQyCzyPygL1xWczxQN1SiN6HTexwVjgV40=`/`1798480421` for
  `sc-http-lean`), carry the v0.34.3 accounting (`additive API-only`,
  `single commit Adopt LeanIn v0.36.0`, `no public HTTP/client API change`)
  and the earlier release accounting while lacking the v0.36.0 #260/#261/#262
  accounting tokens, and `WebSocket.lean` says `WebSocketLeanin` v0.34.3; the
  stale-literal `exit 1` branch (v0.34.3/e51a749c/4797719f/old-hash/time and
  old v0.34.3 accounting literals) and/or positive new-pin/accounting/
  source-comment greps fail at base as the scenario's own `Then`. The whole
  preserved historical controls `ROADMAP.leanin-022.md` and
  `docs/leanin-transport-roadmap.md` still match old literals at base.
- **Expected failure:** M8's own explicit stale-literal `exit 1` on a match in
  the current-state docs (the replaced v0.34.3/e51a749c/4797719f/old-hash/
  time literals and v0.34.3-only accounting claims) and/or positive new-pin,
  lock-read-back, tag-object, accounting, line-range or source-comment grep
  assertions failing at base; the `M1–M6` wording check is also covered. No
  setup failure is involved.
- **Focused command:** the read-back block above against an isolated
  `git archive 9a03ebb6b53f9208dde100b549c06894ae55a31b` copy (red) and
  against the worktree root (green). Light read-back, no heavy lock needed.
- **Why:** the current-state documentation and source pin comments must name
  the declarations the manifest and lock actually carry, the `flake.lock`
  read-backs, the `sc-tls-lean-v09` input, the adopted-versus-preserved
  accounting for the LeanIn v0.36.0 and sc-http v0.36.0 moves
  (`#248` `tlsServerName` adopted; `#242` `100-continue` and `#249` standalone
  HTTP/3 not adopted; `#240`/`#241`/`#238` and `Tls.Server` deferred migrations;
  the v0.36.0 additive public API `#334` `Pinned.local`/`Pinned.withLocal` with
  lexical restore, entry seeding from firing `Task.Ctx.local`, propagation
  through `Pinned` ops/derived contexts and compiled/hand-written
  `Task.EAsync` wrappers, per-request keep-alive installation via `withLocal`,
  existing `Pinned` signatures/awaitability unchanged and only source change
  `LeanIn/Runtime/Net.lean`; the sc-http-lean v0.36.0 accounting carrying the
  earlier HTTP-client/H2 and W3/adapter surfaces, no production source
  adaptation, sc_tls v0.9.0 unchanged, no feature adoption and the new #260
  server H2 start/complete telemetry `HttpOtel.ServerH2StartAdapter`, #261
  client `CallOptions`/parenting/lifecycle token/destination-role redaction
  and #262 unified H1/h2c + TLS H1/H2 streaming-sink routes as opt-in/inert
  or client-facade surfaces not adopted here, and the carried
  HTTP-client/H2 surface and `runWithAbort` wrapper adaptation; `#251`
  benchmark, `#252` explicit
  protocol policy and `#254` congestion retry carried from earlier releases;
  `#253` `TransportStd` HTTPS `BodySource` upload across TLS records fixed
  upstream and not adopted here; no nats-relevant API change), the reconciled
  `scripts/check.sh` line ranges and counts, and the retained selector
  accounting without stale old-pin or `M1–M6` claims, while the preserved
  historical pages (`ROADMAP.leanin-022.md` and the unchanged
  `docs/leanin-transport-roadmap.md`) remain a record of earlier pins and act
  as the stale-detector affirmative controls.
