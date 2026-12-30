# Live user info reports the requesting connection's identity and the targeted form's v2.15.3 limitation with typed refusals

### SP9 — Live user info reports the requesting connection's identity and the targeted form's v2.15.3 limitation with typed refusals

- **Actor:** a Lean application using the public `Nats.Sys.User` helpers
  (`userInfo`, `userInfoFor`) over the example's LeanIn transport host.
- **Boundary:** the public `Nats.Sys.User` API invoked through
  `SysPlaneSupport.host` over a real nats-server v2.15.3 broker listening on a
  loopback address. The broker is started by `examples/sys-plane/scripts/test.sh`
  from a temporary static config file: no `listen` member, so the harness's
  `-p -1` selects a kernel-chosen loopback port; a JetStream store under the
  temporary directory; `system_account: SYS`; accounts `SYS` (user `sys`,
  password `syspass`) and `APP` (JetStream enabled, user `app`, password
  `apppass`). The broker port is passed to the driver as its first argument
  and in `NATS_SYS_PLANE_PORT`; the driver runs under a 120-second bound and
  the exit trap stops the broker and removes the temporary directory. No
  external network is used.
- **Given:** the live loopback broker; one system connection declared as
  `.systemAccount "SYS"`; one APP connection declared as `.unspecified`; and
  an APP-declared client (`.account "APP"`) derived from the APP connection.
- **When:** `SysPlaneSP9Contract.exercise` runs once against the live broker:
  requesting `$SYS.REQ.USER.INFO` from the system connection, the APP
  connection and the APP-declared client; requesting the targeted
  `$SYS.REQ.USER.<user>.INFO` form from the system connection for `"APP"` and
  `"sys"` and from the APP connection for `"APP"`; and sending an invalid
  targeted user token `"a.b"`.
- **Then:** the observable results are bound to the parsed typed records and
  typed errors, not to printed text:

  - **Requesting identity on `$SYS.REQ.USER.INFO`.** `userInfo` from the
    system connection decodes the exact record
    `{user := "sys", account := "SYS", account_name := some "SYS"}` with
    `user_name`, `permissions` and `expires` all `none`. `userInfo` from the
    APP connection decodes the exact record
    `{user := "app", account := "APP", account_name := some "APP"}` with the
    same absent optionals; the APP-declared client is allowed and decodes the
    same exact APP record (the helper is allowed from every declared account
    context because the server answers for the requesting connection itself).
  - **Targeted form from the system connection.** `userInfoFor "APP"` and
    `userInfoFor "sys"` both decode the exact `UserInfo`
    `{user := "", account := ""}` with `account_name`, `user_name`,
    `permissions` and `expires` all `none`. The helper returns only
    `UserInfo`, so no envelope server id is asserted through it. This is the
    observed nats-server v2.15.3 behavior: the server subscribes internally on
    `$SYS.REQ.USER.*.INFO`, but the identity comes from the
    `Nats-Request-Info` header injected by the account service import
    `$SYS.REQ.USER.INFO` → `$SYS.REQ.USER.<account>.INFO`; a direct publish to
    the wildcard-internal subject bypasses that import, so the handler answers
    a typed record with empty identity rather than the named or requesting
    user. The targeted subject form is still a valid publishable subject and
    does not impersonate a user; use `userInfo` for the connection's own
    identity.
  - **Targeted form from the APP connection.** `userInfoFor "APP"` from the
    APP connection fails with exactly `.noResponders`: APP imports only the
    exact `$SYS.REQ.USER.INFO` subject, not the wildcard targeted form.
  - **Invalid token and refusal distinctions.** `userInfoFor "a.b"` fails with
    exactly `.invalidRequest` whose message names `user` and `a.b`, before
    any exchange. `.noResponders` and `.invalidRequest` are distinct
    constructors, each asserted as such; message-contains checks only confirm
    the refusal names the label/value beside the typed constructor.
- **Live versus pure-only coverage:** live are `$SYS.REQ.USER.INFO` identity
  decoding from the system, APP and APP-declared connections, the targeted
  form's empty-identity reply from the system account, the targeted form's
  `.noResponders` from the APP account, and the invalid-token
  `.invalidRequest`. Pure-only in `SP4` are strict decoding of permissions
  (`SubjectPermission`, `ResponsePermission`, `Permissions`) and
  `expires`/`account_name`/`user_name` optionals, present wrong-typed values
  and present-`null` refusal with same-run controls, the envelope's
  error-first/malformed/missing-`data` classification, the empty-payload and
  deadline bindings for both helpers from every declared context, and the
  non-empty targeted subject fixtures. The static live fixture's users carry
  no permissions, user name or expiry, so those decoders are not live-exercised.
- **Why:** user info is how a connection learns its own user, account and
  permissions. A helper that decoded `$SYS.REQ.USER.INFO` as a different
  identity, defaulted a missing required member or accepted wrong-typed
  permissions/expiry would misreport authority; the targeted form's v2.15.3
  empty identity is pinned exactly so neither the driver nor a reader mistakes
  it for a targeted lookup or an impersonation; and an invalid token must be
  refused with a typed `invalidRequest` before any exchange while a
  non-system direct wildcard request must be the typed `noResponders`.
  Binding the whole typed records and the exact `Error` constructors prevents
  a token-presence check from passing while those relations are wrong.
- **Base state (new surface):** at commit `22a05f5` the repository has no
  `Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
  `$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git ls-tree
  -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is
  empty, `git cat-file -e 22a05f5:Nats/Sys/User.lean` and
  `22a05f5:examples/sys-plane` fail, and `git grep -nE 'Nats\.Sys|\$SYS\.REQ'
  22a05f5 -- Nats packages NatsTest examples` exits 1 with no matches. The
  same grep detector at `22a05f5` finds the existing analogues
  `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
  (`inductive Error`), `:146` (`private def request`) and `:171` (`private def
  requestJson`), and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462`
  (`def request`) and `:533` (`def fetch`). The live path also depends on the
  LeanIn transport's bounded collect boundary (`IDZ` server discovery), absent
  at `22a05f5` under any name: `git grep -nE 'COLLECT\.|Client\.collect|Internal\.collect'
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
  `packages/auth-nkey/README.md:116`) and no typed user-info or system-account
  request surface under another name. This contract pins a new surface rather
  than a changed behavior; no staged cut is used.
- **Fixture:** `examples/sys-plane/scripts/test.sh` selects `SP9`, builds the
  `sys-plane-sp9-contract` native executable from `SysPlaneSP9Contract.lean`,
  writes the temporary static broker config, starts nats-server v2.15.3 on a
  loopback port, awaits the port, requires the driver file and built binary,
  and runs the driver under `harness_run_bounded 120`; the exit trap stops
  broker children and removes the temporary directory. The driver's checks
  compare whole typed `UserInfo` records and whole `Error` constructors; it
  starts no external network target and uses no mocks on the live path.
- **Running:** from the repository root:

      nix develop -c bash examples/sys-plane/scripts/test.sh SP9

  The command builds the driver target, starts the loopback broker and runs
  the scenario; a passing run prints
  `PASS  sys-plane user info: live USER.INFO reports the requesting user and account, targeted form and refusals are typed`
  and exits 0; a failed relation prints `FAIL` with the observation and exits
  non-zero. The pure system-plane suite runs alongside:

      nix develop -c ./.lake/build/bin/nats-test

  The `Sys` group contains the 115 pure checks (23 shared, 44 server
  monitoring, 28 account monitoring, 20 control/claims/user); a passing run
  prints each check and exits 0 with 816 checks in total (701 existing + 115).
  Both commands are expected green on the final bytes with nats-server v2.15.3.
