# Live account monitoring decodes typed account replies, service-imported PING results and raw NSUBS counts from a loopback broker

### SP6 — Live account monitoring decodes typed account replies, service-imported PING results and raw NSUBS counts from a loopback broker

- **Actor:** a Lean application using the public `Nats.Sys.Account`
  direct, `PING` and `NSUBS` helpers over the example's LeanIn transport
  host.
- **Boundary:** the public `Nats.Sys.Account` surface — `accountInfo`,
  `accountStatz`, `accountConnz`, `accountSubsz`, `accountLeafz`,
  `accountJsz`, `accountPingStatz`, `accountPingConnz` and `accountNsubs` —
  invoked through `SysPlaneSupport.host` over a real nats-server v2.15.3
  broker listening on a loopback address. The broker is started by
  `examples/sys-plane/scripts/test.sh` from a temporary config file: no
  `listen` member, so the harness's `-p -1` selects a kernel-chosen loopback
  port; a JetStream store under the temporary directory;
  `system_account: SYS`; accounts `SYS` (user `sys`, password `syspass`) and
  `APP` (JetStream enabled, user `app`, password `apppass`). The broker port is
  passed to the driver as its first argument and in `NATS_SYS_PLANE_PORT`; the
  driver runs under a 120-second bound and the exit trap stops the broker and
  removes the temporary directory. No external network is used.
- **Given:** the live loopback broker; one system connection declared as
  `.systemAccount "SYS"`; one APP connection declared as `.unspecified`; an
  APP account on which the driver holds one live subscription to
  `sp6.nsubs.demo` and flushes it before querying; an APP-declared client
  (`.account "APP"`) and an APP-unspecified client derived from the APP
  connection; a system-client override with request deadline `500` ms for the
  unknown-account `NSUBS` case. The driver connects both connections through
  `SysPlane.withClients` and closes them when the action ends.
- **When:** `SysPlaneSP6Contract.exercise` runs once against the live broker:
  subscribing the APP connection to `sp6.nsubs.demo` and flushing; learning the
  server id from the `IDZ` broadcast; requesting APP's `INFO`, `STATZ`
  (`include_unused := true`), `CONNZ`, `SUBSZ`, `LEAFZ` and `JSZ`;
  broadcasting `PING.STATZ` (`include_unused := true`) from the system and
  APP-declared connections and `PING.CONNZ` from the APP-declared connection;
  asking `NSUBS` for APP's literal subject `sp6.nsubs.demo`, the wildcard
  `sp6.nsubs.*`, the unrelated `sp6.unrelated` and the unknown account
  `NOSUCH`; sending an invalid account token `a.b` and invalid subject `a..b`;
  and calling direct helpers from the APP connection with a declared account
  context and an unspecified context.
- **Then:** the observable results are bound to the parsed typed records and
  typed errors, not to printed text:

  - **Direct account endpoints.** `accountInfo "APP"` decodes
    `account_name == "APP"`, `expired == false`, `complete == true`,
    `jetstream_enabled == true`, `client_connections == 1`,
    `subscriptions >= 1` and `is_system != some true`. `accountStatz "APP"
    { include_unused := true }` decodes `server_id == serverId`, exactly one
    `account_statz` entry whose `acc == "APP"`, `conns == 1`,
    `total_conns >= 1` and `num_subscriptions >= 1`. `accountConnz "APP"`
    decodes `server_id == serverId`, `num_connections == 1`, a one-element
    `connections` array whose entry has `kind == some "Client"`, `ip ==
    "127.0.0.1"`, `cid > 0` and `subscriptions >= 1`. `accountSubsz "APP"`
    decodes `server_id == serverId`, `num_subscriptions >= 1` and a present
    `subscriptions_list` containing an entry with `subject ==
    "sp6.nsubs.demo"`, `account == some "APP"` and `cid > 0`.
    `accountLeafz "APP"` decodes `server_id == serverId`,
    `leafnodes == 0` and an empty `leafs` array. `accountJsz "APP"` decodes
    the account detail — `name == "APP"`, `id == "APP"`, `memory == 0`,
    `storage == 0`, `api.level == 0` and `api.total == 0` — not a `JSInfo`
    envelope.
  - **Account-imported PING forms.** `accountPingStatz` from the system
    client (`{ include_unused := true }`) returns exactly one responder whose
    `serverId == serverId` and whose `account_statz` contains an `APP` entry
    with `conns >= 1` and `num_subscriptions >= 1`. `accountPingStatz` from
    the APP-declared client returns exactly one responder with
    `serverId == serverId`, and every `account_statz` entry names `APP`, with
    the `APP` entry reporting `conns >= 1`; the non-system caller is
    service-imported to its own account's statz. `accountPingConnz` from the
    APP-declared client returns exactly one responder whose `serverId ==
    serverId` and whose `Connz` has `server_id == serverId`,
    `num_connections == 1` and a one-element `connections` array.
  - **NSUBS raw counts and typed failures.** `accountNsubs { acc := "APP",
    subject := "sp6.nsubs.demo" }` returns `1`; the wildcard
    `"sp6.nsubs.*"` returns `1`; the unrelated `"sp6.unrelated"` returns `0`.
    For the unknown account `NOSUCH`, the server sends no reply and the
    500-ms client ends with exactly `.timeout`. `accountInfo "a.b"` and
    `accountNsubs { acc := "a.b", ... }` fail with exactly `.invalidRequest`
    whose message names `a.b`, and `accountNsubs { acc := "APP", subject :=
    "a..b" }` fails with exactly `.invalidRequest` whose message names
    `a..b`, all before any broker exchange. The APP-declared client is
    refused by `accountInfo "APP"` and `accountNsubs { acc := "APP", subject
    := "sp6.nsubs.demo" }` as exactly `.permissionDenied` whose message names
    `APP`, before any exchange. The APP-unspecified client reaches the server
    and fails with exactly `.noResponders` on `accountInfo "APP"` and
    `accountStatz "APP"`, because the APP account has no direct interest in
    the system account-subject endpoints. `.timeout`, `.invalidRequest`,
    `.permissionDenied` and `.noResponders` are distinct constructors, each
    asserted as such; the message-contains check is used only to confirm the
    refusal names the offending value beside the typed constructor.
  - **Empty `Connz` limitation (nats-server v2.15.3).** The strict `Connz`
    decoder requires `connections` to be a JSON array and refuses a present
    `null` (pinned by the server-monitoring decoder checks). In nats-server
    v2.15.3 an account with no local connections — including the
    system-account `$SYS.REQ.ACCOUNT.PING.CONNZ` path, which directly matches
    the `<acc>.CONNZ` handler with `acc = "PING"`, and an unknown account
    subject such as `$SYS.REQ.ACCOUNT.NOSUCH.CONNZ` — returns a `Connz`
    envelope whose Go nil slice marshals as `connections: null`, which that
    strict decoder refuses as malformed. This scenario therefore exercises
    `PING.CONNZ` only from the connected APP account, where the
    service-imported `$SYS.REQ.ACCOUNT.APP.CONNZ` reply carries a populated
    `connections` array. Empty `Connz` replies with `connections: []` remain
    pure decoder fixtures only and are not claimed to decode live. The
    limitation is recorded here and in `examples/sys-plane/README.md`.
- **Live versus pure-only coverage:** all six direct account endpoints
  (`INFO`, `STATZ`, `CONNZ`, `SUBSZ`, `LEAFZ`, `JSZ`), both `PING` forms from
  their supported callers (`PING.STATZ` from system and APP; `PING.CONNZ`
  only from the connected APP account), `NSUBS` (literal, wildcard, unrelated,
  unknown account), invalid-token refusals and declared/unspecified context
  refusals are exercised live here. The system-account and unknown-account
  empty `PING.CONNZ` replies are not live-exercised because of the
  `connections: null` limitation above; their `Connz` strictness and empty
  `connections: []` fixtures are covered by the pure monitoring checks.
- **Why:** account monitoring tells an operator which connections,
  subscriptions and JetStream state an account holds, and `NSUBS` counts the
  local subscriptions matching a subject. A helper that addressed an account
  subject with the wrong token, decoded `<acc>.JSZ` as a `JSInfo`, accepted a
  string or fractional `NSUBS` reply, sent `PING` from the wrong context or
  returned `some` where the server sent no reply would misreport account
  state; a declared non-system context must be refused before any exchange
  while an unspecified context must observe the server's own no-responders
  refusal. Binding the parsed typed records, the exact server id, counts and
  the whole typed errors prevents a token-presence check from passing while
  those relations are wrong.
- **Base state (new surface):** at commit `22a05f5` the repository has no
  `Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
  `$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git ls-tree
  -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is
  empty, `git cat-file -e 22a05f5:examples/sys-plane` and
  `22a05f5:Nats/Sys/Account/Monitor.lean` fail, and `git grep -nE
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
  `examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`,
  `packages/auth-nkey/README.md:116`) and no typed account monitoring or
  system-account request surface under another name. This contract therefore
  pins a new surface rather than a changed behavior; no staged cut is used.
- **Fixture:** `examples/sys-plane/scripts/test.sh` selects `SP6`, builds the
  `sys-plane-sp6-contract` native executable from
  `SysPlaneSP6Contract.lean`, writes the temporary broker config, starts
  nats-server v2.15.3 on a loopback port, awaits the port from the broker log,
  requires both the driver file and the built binary, and runs the driver under
  `harness_run_bounded 120`; the exit trap stops broker children and removes
  the temporary directory. The driver's checks compare parsed typed records,
  raw `NSUBS` counts, responder ids and `Error` constructors; it starts no
  external network target and uses no mocks on the live path.
- **Running:** from the repository root:

      nix develop -c bash examples/sys-plane/scripts/test.sh SP6

  The command builds the driver target, starts the loopback broker and runs
  the scenario; a passing run prints
  `PASS  sys-plane account monitoring: live account endpoints, PING forms and NSUBS report APP's connection and subscription data with typed refusals`
  and exits 0; a failed relation prints `FAIL` with the observation and exits
  non-zero. The pure system-plane suite runs alongside:

      nix develop -c ./.lake/build/bin/nats-test

  The `Sys` group contains the 115 pure checks (23 shared, 44 server
  monitoring, 28 account monitoring, 20 control/claims/user); a passing run
  prints each check and exits 0 with 816 checks in total (701 existing + 115).
  Both commands are expected green on the final bytes with nats-server v2.15.3.
