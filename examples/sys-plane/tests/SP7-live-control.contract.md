# Live server control reloads, drains and kicks a discovered connection against a loopback nats-server v2.15.3 broker

### SP7 — Live server control reloads, drains and kicks a discovered connection against a loopback nats-server v2.15.3 broker

- **Actor:** a Lean application using the public `Nats.Sys.Server` control
  helpers (`reload`, `ldm`, `kick`) over the example's LeanIn transport host.
- **Boundary:** the public `Nats.Sys.Server` control API invoked through
  `SysPlaneSupport.host` over a real nats-server v2.15.3 broker listening on a
  loopback address. The broker is started by `examples/sys-plane/scripts/test.sh`
  from a temporary config file: no `listen` member, so the harness's `-p -1`
  selects a kernel-chosen loopback port; a JetStream store under the temporary
  directory; `system_account: SYS`; accounts `SYS` (user `sys`, password
  `syspass`) and `APP` (JetStream enabled, user `app`, password `apppass`).
  The config file is written before the broker starts, so `RELOAD` re-reads
  the same file without moving the listener. The broker port is passed to the
  driver as its first argument and in `NATS_SYS_PLANE_PORT`; the driver runs
  under a 120-second bound and the exit trap stops the broker and removes the
  temporary directory. No external network is used.
- **Given:** the live config-file loopback broker; one system connection
  declared as `.systemAccount "SYS"`; one APP connection declared as
  `.unspecified`; an APP-declared client (`.account "APP"`) and an
  APP-unspecified client derived from the APP connection; and one dedicated
  APP victim connection started through `TransportBridge.start` with
  `allowReconnect := false` so its disconnection after `KICK` is terminal.
- **When:** `SysPlaneSP7Contract.exercise` runs once against the live broker:
  discovering the server id from an `IDZ` broadcast; reloading the server's
  configuration; querying APP's `CONNZ` before the victim starts; starting the
  victim connection; querying APP's `CONNZ` again to discover the victim's
  connection id; sending `LDM` and `KICK` to the victim id; performing the
  victim's next `flush`; querying APP's `CONNZ` after the kick; sending `KICK`
  and `LDM` for an unknown client id; sending `RELOAD` for an unknown server
  id and for an invalid server id `"a.b"`; and calling `reload`, `kick` and
  `ldm` from the APP connection with a declared account context and an
  unspecified context.
- **Then:** the observable results are bound to the parsed typed records and
  typed errors, not to printed text:

  - **RELOAD success.** The `RELOAD` helper returns a `ControlResult` whose
    `server.id` equals the `IDZ` server id, proving the config-file broker
    accepted the reload and named the answering server.
  - **Connection discovery and victim lifecycle.** Before the victim starts,
    APP's `CONNZ` (sorted by `cid`, limit 10) binds `server_id == serverId`,
    exactly one connection, and a `Client` kind; its `cid` is bound as
    `mainCid`. With the victim started, APP's `CONNZ` binds exactly two
    connections; the connection whose `cid != mainCid` is bound as
    `victimCid`, with `victimCid != mainCid` and `kind == some "Client"`.
    `LDM` and `KICK` on `victimCid` each decode a `ControlResult` whose
    `server.id == serverId`. The victim's next `flush` (1000 ms) returns a
    typed `.error` with a nonempty message (the transport-level closed
    observation; the exact transport error variant is not pinned because the
    close and flush ordering is a race, and the authoritative proof is the
    following `CONNZ` absence). After the kick, APP's `CONNZ` binds
    `server_id == serverId`, `num_connections == 1`, exactly one connection
    whose `cid == mainCid`, and no entry whose `cid == victimCid`.
  - **Typed client-id errors.** `KICK` for cid `999999` decodes as exactly
    `.serverError` with `code == 500` and
    `description == some "no such client or leafnode id"`. `LDM` for cid
    `999999` decodes as exactly `.serverError` with `code == 500` and
    `description == some "no such client id"`.
  - **Typed subject and context failures.** `RELOAD` for `"NOSUCHSERVERID"`
    fails with exactly `.noResponders`. `RELOAD` for `"a.b"` fails with
    exactly `.invalidRequest` whose message names `server id` and `a.b`. The
    APP-declared client is refused as exactly `.permissionDenied` whose
    message names `APP` on `reload`, `kick` and `ldm`. The APP-unspecified
    client reaches the server and fails with exactly `.noResponders` on
    `reload`, `kick` and `ldm`, because the APP account has no interest in the
    system server-control subjects. `.serverError`, `.noResponders`,
    `.invalidRequest` and `.permissionDenied` are distinct constructors, each
    asserted as such; message-contains checks only confirm the refusal names
    the server-id label/value or the account value beside the typed
    constructor.
- **Live versus pure-only coverage:** this scenario exercises live `RELOAD`
  success on a config-file broker, `LDM` success on the ready victim, `KICK`
  success with the victim's failed flush and absence from `CONNZ`, the typed
  unknown-cid errors for both `KICK` and `LDM`, the unknown/invalid server-id
  and declared/unspecified context failures. Pure checks in `SP4` cover the
  control request JSON encoders (`KickRequest`/`LdmRequest` numeric `cid`, empty
  and filtered `ReloadRequest`), the success envelope accepting absent `data`,
  error-first classification over malformed `server`/`data`, malformed
  envelope refusal with controls, every helper's exchange subject/body/
  deadline binding over a fake host, and the context guards. Not live-exercised
  here: a filtered `RELOAD` body (the live call uses the default `{}`), the
  `LDM` error for a client that does not support Lame Duck Mode (the live
  victim is a ready protocol-1 client, so it accepts `LDM`), and a config
  mutation observed across `RELOAD` (the fixture re-reads the same config file
  and asserts the server's acceptance envelope).
- **Why:** server control is how an operator reloads a running configuration,
  starts Lame Duck Mode on a chosen connection and disconnects one client. A
  kick that reported success without the victim actually leaving would fail
  to disconnect an operator's target; a `RELOAD` or `LDM` that decoded the
  answering server's identity incorrectly would hide which server acted; a
  wrong client-id error shape or a mistyped `noResponders`/`invalidRequest`/
  `permissionDenied` classification would make a failed control look like a
  transport fault or a different refusal; and a declared non-system context
  must be refused before any exchange while an unspecified context must
  observe the server's own no-responders refusal. Binding the typed records,
  the discovered connection id, its absence after the kick and the whole
  typed errors prevents a token-presence check from passing while those
  relations are wrong.
- **Base state (new surface):** at commit `22a05f5` the repository has no
  `Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
  `$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git ls-tree
  -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is
  empty, `git cat-file -e 22a05f5:Nats/Sys/Server/Control.lean` and
  `22a05f5:examples/sys-plane` fail, and `git grep -nE 'Nats\.Sys|\$SYS\.REQ'
  22a05f5 -- Nats packages NatsTest examples` exits 1 with no matches. The
  same grep detector at `22a05f5` finds the existing analogues
  `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
  (`inductive Error`), `:146` (`private def request`) and `:171` (`private def
  requestJson`), and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462`
  (`def request`) and `:533` (`def fetch`). The live path also depends on the
  LeanIn transport's bounded collect boundary (`IDZ` discovery), absent at
  `22a05f5` under any name: `git grep -nE 'COLLECT\.|Client\.collect|Internal\.collect'
  22a05f5 -- packages/transport-leanin` exits 1, while the same detector finds
  `Client.lean:533` (`def fetch`) and the `FETCH.` inbox namespace; existing
  `request`/`fetch` are single-answer and JetStream batch primitives, not a
  broadcast collection boundary. The equivalent-exposure check `git grep -nE
  'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system account|Sys\.Client|SysPlane'
  22a05f5 -- Nats packages NatsTest examples` exits 0 with only
  `system_account`/`system account` prose in example scripts and recorded
  contracts (`examples/auth-nkey/scripts/test.sh:162`,
  `examples/auth-nkey/scripts/test.sh:178`,
  `examples/jetstream-admin/JetStreamAdminAD14Contract.lean:10`,
  `examples/jetstream-admin/scripts/test.sh:92`,
  `examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`,
  `packages/auth-nkey/README.md:116`) and no typed server-control or
  system-account request surface under another name. This contract pins a new
  surface rather than a changed behavior; no staged cut is used.
- **Fixture:** `examples/sys-plane/scripts/test.sh` selects `SP7`, builds the
  `sys-plane-sp7-contract` native executable from `SysPlaneSP7Contract.lean`,
  writes the temporary static broker config, starts nats-server v2.15.3 on a
  loopback port, awaits the port, requires the driver file and built binary,
  and runs the driver under `harness_run_bounded 120`; the exit trap stops
  broker children and removes the temporary directory. The driver's checks
  compare parsed typed records and whole `Error` constructors; it starts no
  external network target and uses no mocks on the live path.
- **Running:** from the repository root:

      nix develop -c bash examples/sys-plane/scripts/test.sh SP7

  The command builds the driver target, starts the loopback broker and runs
  the scenario; a passing run prints
  `PASS  sys-plane server control: live RELOAD, LDM and KICK report the server and disconnect a discovered client with typed failures`
  and exits 0; a failed relation prints `FAIL` with the observation and exits
  non-zero. The pure system-plane suite runs alongside:

      nix develop -c ./.lake/build/bin/nats-test

  The `Sys` group contains the 115 pure checks (23 shared, 44 server
  monitoring, 28 account monitoring, 20 control/claims/user); a passing run
  prints each check and exits 0 with 816 checks in total (701 existing + 115).
  Both commands are expected green on the final bytes with nats-server v2.15.3.
