# Live server monitoring decodes typed replies from a loopback nats-server v2.15.3 broker and bounds failures

### SP5 — Live server monitoring decodes typed replies from a loopback nats-server v2.15.3 broker and bounds failures

- **Actor:** a Lean application using the public `Nats.Sys.Server`
  broadcast and targeted helpers, and the public raw `targetEnvelope`
  helper, over the example's LeanIn transport host.
- **Boundary:** the public `Nats.Sys.Server` surface — `serverBroadcastIdz`,
  `serverBroadcastVarz`, `serverBroadcastStatsz`,
  `serverBroadcastLegacyStatsz`, `serverTargetStatsz`, `serverTargetHealthz`,
  `serverTargetJsz`, `serverTargetConnz`, `serverTargetSubsz`,
  `serverTargetAccountz`, `serverTargetExpvarz`, `serverTargetIpqueuesz`,
  `serverTargetRaftz`, `serverTargetProfilez`, `serverTargetVarz` and
  `targetEnvelope` — invoked through `SysPlaneSupport.host` over a real
  nats-server v2.15.3 broker listening on a loopback address. The broker is
  started by `examples/sys-plane/scripts/test.sh` from a temporary config file:
  no `listen` member, so the harness's `-p -1` selects a kernel-chosen
  loopback port; a JetStream store under the temporary directory;
  `system_account: SYS`; accounts `SYS` (user `sys`, password `syspass`) and
  `APP` (JetStream enabled, user `app`, password `apppass`). The broker port is
  passed to the driver as its first argument and in `NATS_SYS_PLANE_PORT`; the
  driver runs under a 120-second bound and the exit trap stops the broker and
  removes the temporary directory. No external network is used.
- **Given:** the live loopback broker; one system connection declared as
  `.systemAccount "SYS"`; one APP connection declared as `.unspecified`; an
  APP-declared client (`.account "APP"`) and an APP-unspecified client derived
  from the APP connection; a client override whose collection window is
  `250` ms for the filter-mismatch case. The driver connects both connections
  through `SysPlane.withClients` and closes them when the action ends.
- **When:** `SysPlaneSP5Contract.exercise` runs once against the live broker:
  broadcasting `IDZ`, `VARZ`, `STATSZ` and the legacy `$SYS.REQ.SERVER.PING`
  subject; targeting the discovered server id's `STATSZ`, `HEALTHZ` (with
  `details := true`), `JSZ`, `CONNZ` (`sort := some .cid`, `limit := some 10`),
  `SUBSZ` (`subscriptions := true`), `ACCOUNTZ` (`account := "APP"`),
  `EXPVARZ`, `IPQUEUESZ` (`all := true`), `RAFTZ` and `PROFILEZ` (default empty
  name); broadcasting `VARZ` with an exact-match filter matching the server and
  then with a filter excluding it; sending an invalid `CONNZ` sort
  (`{"sort":"bogus"}`) through the public raw `targetEnvelope` on
  `$SYS.REQ.SERVER.<id>.CONNZ`; targeting an unknown server id; and calling
  server helpers from the APP connection with a declared account context and an
  unspecified context.
- **Then:** the observable results are bound to the parsed typed records and
  typed errors, not to printed text:

  - **Broadcast identity and version.** The `IDZ` broadcast returns exactly one
    responder whose `response.id` equals the responder's own `serverId`, whose
    `host == "127.0.0.1"` and whose `name` is nonempty; that `id` is bound as
    `serverId`. The `VARZ` broadcast returns exactly one responder whose
    `serverId` and `response.server_id` equal `serverId`, whose
    `server_name` equals the `IDZ` `name`, whose `version == "2.15.3"`, whose
    `system_account == some "SYS"`, and whose `jetstream` is present
    (`isSome`). The `STATSZ` broadcast and the legacy `PING` broadcast each
    return exactly one responder whose `response.server.id` equals `serverId`.
  - **Filtered broadcast and bounded failure.** A `VARZ` broadcast filtered by
    `{ server_name := idz.name, exact_match := true }` returns exactly one
    responder with `response.server_id == serverId`. A `VARZ` broadcast filtered
    by `{ server_name := "no-such-server", exact_match := true }` on the
    250-ms-window client fails with exactly `.collectionTimeout 250`, having
    waited at least 200 ms and less than 10000 ms (the collection ends inside a
    bounded wait rather than hanging).
  - **Targeted endpoints.** `serverTargetStatsz` decodes a bare
    `ServerStatsMsg` whose `server.id == serverId`, `server.ver == "2.15.3"`,
    `server.jetstream == true`, and whose `statsz` reports `connections >= 1`,
    `total_connections >= 1`, `active_accounts >= 1` and `subscriptions >= 1`.
    `serverTargetHealthz { details := true }` decodes `status == "ok"` and
    `status_code == some 200`. `serverTargetJsz` decodes
    `server_id == serverId`, `disabled != some true`, `accounts >= 1` and
    `api.level >= 1`. `serverTargetConnz { sort := some .cid, limit := some 10 }`
    decodes `server_id == serverId`, `num_connections >= 1`,
    `total >= num_connections`, a nonempty `connections` array whose first
    entry has `kind == some "Client"` and `subscriptions >= 1`.
    `serverTargetSubsz { subscriptions := true }` decodes
    `server_id == serverId`, `num_subscriptions >= 1`, `total >= 1` and a
    present `subscriptions_list`. `serverTargetAccountz { account := "APP" }`
    decodes `server_id == serverId`, `system_account == some "SYS"`, a present
    `account_detail` whose `account_name == "APP"` and `jetstream_enabled ==
    true`. `serverTargetExpvarz` decodes a `memstats` JSON object and a
    `cmdline` JSON array. `serverTargetIpqueuesz { all := true }` returns at
    least one queue entry. `serverTargetRaftz` returns an empty entry map for a
    single unclustered server. `serverTargetProfilez` with the default empty
    name decodes the instant server status `profile == none` and
    `error == "Profile name not specified"`.
  - **Typed server error and typed transport failures.** The invalid `CONNZ`
    sort reaches the server through `targetEnvelope` and decodes as exactly
    `.serverError` with `code == 500` and
    `description == some "invalid sorting option: bogus"`; the closed
    `ConnSort` type cannot express the invalid value through the typed helper.
    Targeting an unknown server id with `serverTargetStatsz
    "NOSUCHSERVERID"` fails with exactly `.noResponders`. The APP-declared
    client (`.account "APP"`) is refused by `serverBroadcastVarz` and
    `serverTargetVarz` as exactly `.permissionDenied` whose message names
    `APP`, with no broker exchange. The APP-unspecified client reaches the
    server and fails with exactly `.noResponders` on `serverBroadcastVarz` and
    `serverTargetStatsz`, because the APP account has no interest in the system
    server subjects. `.collectionTimeout`, `.serverError`, `.noResponders` and
    `.permissionDenied` are distinct constructors, each asserted as such; the
    message-contains check is used only to confirm the refusal names the
    account value beside the typed constructor.
- **Live versus pure-only coverage:** this scenario exercises live the
  broadcasts `IDZ`, `VARZ`, `STATSZ` and legacy `PING`, and the targeted
  endpoints `STATSZ`, `HEALTHZ`, `JSZ`, `CONNZ`, `SUBSZ`, `ACCOUNTZ`,
  `EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and `PROFILEZ` (the instant empty-name error
  reply only; a CPU profile of nonzero duration can block the server for
  seconds and is not requested). `PROFILEZ` profile generation, the targeted
  `ROUTEZ`, `GATEWAYZ` and `LEAFZ` endpoints, and the enveloped broadcasts
  other than `VARZ` remain pure-decode and option/routing checks in `SP2`: a
  single unclustered loopback broker has no routes, gateways or leaf
  connections, so its empty route/gateway/leaf replies carry empty or
  nil-slice shapes that are decoder fixtures rather than a live claim, and
  every enveloped broadcast helper shares the same bounded collection path
  already exercised live by `IDZ`/`VARZ`/`STATSZ`.
- **Why:** server monitoring is how an operator reads a running server's
  identity, version, health, JetStream state, connections and subscriptions.
  A helper that used the wrong broadcast or targeted subject, decoded the bare
  `IDZ`/`STATSZ` replies as envelopes, required absent optional members or
  defaulted a missing required member would misread a live server; a broadcast
  whose filter excluded the only server must end in a bounded
  `collectionTimeout` with the requested window rather than hanging; an
  unknown server id must be a typed `noResponders` rather than an untyped
  string; a server-refused option must surface the typed `ServerError` with its
  code and description; and a declared non-system context must be refused
  before any exchange while an unspecified context must observe the server's
  own refusal. Binding the parsed typed records, the exact responder ids and
  the whole typed errors prevents a token-presence check from passing while
  those relations are wrong.
- **Base state (new surface):** at commit `22a05f5` the repository has no
  `Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
  `$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git ls-tree
  -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is
  empty, `git cat-file -e 22a05f5:examples/sys-plane` and
  `22a05f5:Nats/Sys/Server/Monitor.lean` fail, and `git grep -nE
  'Nats\.Sys|\$SYS\.REQ' 22a05f5 -- Nats packages NatsTest examples` exits 1
  with no matches. The same grep detector at `22a05f5` finds the existing
  analogues `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
  (`inductive Error`), `:146` (`private def request`) and `:171` (`private def
  requestJson`), and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462`
  (`def request`) and `:533` (`def fetch`). The live path also depends on the
  LeanIn transport's bounded collect boundary, which is absent at `22a05f5`
  under any name: `git grep -nE 'COLLECT\.|Client\.collect|Internal\.collect'
  22a05f5 -- packages/transport-leanin` exits 1, while the same detector finds
  `Client.lean:533` (`def fetch`) and the `FETCH.` inbox namespace, and the
  existing `request`/`fetch` operations are single-answer and JetStream batch
  primitives rather than a broadcast collection boundary; incidental prose
  containing the word "collected" is not an operation. The equivalent-exposure
  check `git grep -nE 'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system
  account|Sys\.Client|SysPlane' 22a05f5 -- Nats packages NatsTest examples`
  finds only `system_account`/`system account` prose in example scripts and
  recorded contracts (`examples/auth-nkey/scripts/test.sh:162`,
  `examples/auth-nkey/scripts/test.sh:178`,
  `examples/jetstream-admin/JetStreamAdminAD14Contract.lean:10`,
  `examples/jetstream-admin/scripts/test.sh:92`,
  `examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`)
  and no typed system-account request surface under another name. This contract
  therefore pins a new surface rather than a changed behavior; no staged cut is
  used.
- **Fixture:** `examples/sys-plane/scripts/test.sh` selects `SP5`, builds the
  `sys-plane-sp5-contract` native executable from
  `SysPlaneSP5Contract.lean`, writes the temporary broker config, starts
  nats-server v2.15.3 on a loopback port, awaits the port from the broker log,
  requires both the driver file and the built binary, and runs the driver under
  `harness_run_bounded 120`; the exit trap stops broker children and removes
  the temporary directory. The driver's checks compare parsed typed records,
  the closed endpoint/option types, responder ids and `Error` constructors; it
  starts no external network target and uses no mocks on the live path.
- **Running:** from the repository root:

      nix develop -c bash examples/sys-plane/scripts/test.sh SP5

  The command builds the driver target, starts the loopback broker and runs
  the scenario; a passing run prints
  `PASS  sys-plane server monitoring: live broadcasts and targeted endpoints decode typed server data and bounded failures`
  and exits 0; a failed relation prints `FAIL` with the observation and exits
  non-zero. The pure system-plane suite runs alongside:

      nix develop -c ./.lake/build/bin/nats-test

  The `Sys` group contains the 115 pure checks (23 shared, 44 server
  monitoring, 28 account monitoring, 20 control/claims/user); a passing run
  prints each check and exits 0 with 779 checks in total (664 existing + 115).
  Both commands are expected green on the final bytes with nats-server v2.15.3.
