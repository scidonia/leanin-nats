# Live account claims list, update, lookup and pack against an operator and full directory resolver broker report resolver state with typed rejection and refusal

### SP8 — Live account claims list, update, lookup and pack against an operator and full directory resolver broker report resolver state with typed rejection and refusal

- **Actor:** a Lean application using the public `Nats.Sys.Claims` helpers
  over the example's LeanIn transport host.
- **Boundary:** the public `Nats.Sys.Claims` API (`listClaims`, `updateClaim`,
  `accountUpdateClaim`, `lookupClaim`, `packClaims`, and the models/decoders
  they use) invoked through `SysPlaneSupport.host` over a real nats-server
  v2.15.3 broker listening on a loopback address. The broker is started by
  `examples/sys-plane/scripts/test.sh` from a temporary operator fixture
  generated with `nats auth` under a temporary `HOME`/`XDG_DATA_HOME`/
  `XDG_CONFIG_HOME`: operator `TEST`, accounts `APP` and `MISSING` (created
  so its public key is a valid account key the resolver does not hold), a
  SYSTEM user `sys` and an APP user `app` with their `.creds` files, and the
  SYSTEM and APP account JWTs copied into a temporary FULL directory resolver
  as `<publicKey>.jwt`; MISSING's JWT is not copied. The broker config names
  the operator JWT, the SYSTEM account public key and
  `resolver: { type: FULL, dir: <tmp>/resolver, allow_delete: true }`. The
  system connection authenticates with `sys.creds` using the auth-nkey signer
  and declares `.systemAccount <systemPublic>`; the non-system connection
  authenticates with `app.creds` and is unspecified. The driver receives the
  loopback port, both credential paths, the SYSTEM, APP and MISSING public
  keys and the generated APP JWT file through flags; it runs under a
  120-second bound and the exit trap stops the broker and removes the
  temporary directory. No private key or JWT is committed and no external
  network is used.
- **Given:** the live operator + full-directory-resolver loopback broker; a
  system client and an APP client; the generated APP JWT text; the SYSTEM,
  APP and MISSING public keys; and clients declaring no context (system),
  `.account <appPublic>` (APP-declared) and `.unspecified` (APP).
- **When:** `SysPlaneSP8Contract.exercise` runs once against the live broker:
  listing the resolver's claims; updating APP through `$SYS.REQ.CLAIMS.UPDATE`
  and through `$SYS.REQ.ACCOUNT.<appPublic>.CLAIMS.UPDATE`; requesting an
  account-scoped update under `<systemPublic>` with the APP JWT (whose subject
  is APP); looking up APP's stored claim and looking up the valid but
  unresolvable MISSING public key; packing all claims; sending a malformed
  claim payload `"not-a-jwt"`; sending invalid account tokens and a 3-byte
  pack hash; and calling the claim helpers from the APP client with a declared
  account context and an unspecified context.
- **Then:** the observable results are bound to the parsed typed records and
  typed errors, not to printed text:

  - **List.** `listClaims` returns a response whose `server.ver == "2.15.3"`,
    whose `server.id` is bound as `serverId`, and whose `data` contains both
    the APP public key and the SYSTEM public key.
  - **Accepted updates.** `updateClaim appJwt` returns a response whose
    `server.id == serverId` and whose closed result is `.accepted` with
    `code == some 200`, `account == some appPublic` and
    `message == some "jwt updated"`. `accountUpdateClaim appPublic appJwt`
    returns the same exact accepted status fields with `server.id ==
    serverId`.
  - **Mismatched account update.** `accountUpdateClaim systemPublic appJwt`
    returns a response whose result is `.rejected` with `code == 500`,
    `account == some systemPublic` and
    `description == some "jwt update resulted in error - subject does not match jwt content"`.
  - **Lookup.** `lookupClaim appPublic` returns `some jwt` with `jwt ==
    appJwt` and `Nats.Auth.jwtSubject jwt == .ok appPublic`.
    `lookupClaim missingPublic` returns `none`: the fixture generates MISSING
    as a valid account public key and omits its JWT from the resolver
    directory, so the server's lookup answers an empty payload. A bare
    non-key token such as `"NOSUCHACCOUNT"` is not used: the v2.15.3 resolver
    fails the lookup with "invalid public key" rather than not-found and the
    lookup handler sends no reply, which would end in `.timeout` rather than
    `none`.
  - **Pack.** `packClaims` with the default empty hash returns exactly two
    entries: an entry whose `account == appPublic` and `jwt == appJwt`, and an
    entry whose `account == systemPublic` with a nonempty `jwt`; the helper's
    required empty-payload terminator is exercised by the successful return.
  - **Malformed claim payload.** `updateClaim "not-a-jwt"` returns a
    response whose result is `.rejected` with `code == 500`,
    `account == some "n/a"` and
    `description == some "jwt update resulted in error - expected 3 chunks"` —
    a typed claim-update rejection, not a malformed transport reply.
  - **Invalid inputs and context refusals.** `lookupClaim "a.b"` and
    `accountUpdateClaim "a.b" appJwt` fail with exactly `.invalidRequest`
    whose messages name `account` and `a.b`; `packClaims` with a 3-byte hash
    fails with exactly `.invalidRequest` whose message names `claims pack
    hash`. The APP-declared client is refused as exactly `.permissionDenied`
    whose message names `appPublic` on `listClaims`, `updateClaim`,
    `accountUpdateClaim`, `lookupClaim` and `packClaims`. The APP-unspecified
    client reaches the server and fails with exactly `.noResponders` on
    `listClaims`, `updateClaim`, `lookupClaim` and `packClaims`, because the
    APP account has no claim-subject interest. `.invalidRequest`,
    `.permissionDenied` and `.noResponders` are distinct constructors, each
    asserted as such; message-contains checks only confirm the refusal names
    the label/value or account beside the typed constructor.
  - **No live `CLAIMS.DELETE`.** The fixture mints no self-signed generic JWT
    (the `nats auth` CLI produces account and user JWTs, not the generic
    self-signed delete authorization `CLAIMS.DELETE` requires), so
    `deleteClaimsRaw` is not exercised live; its raw payload and typed response
    decoding remain pure checks in `SP4`. This limitation is recorded here and
    in `examples/sys-plane/README.md`.
- **Live versus pure-only coverage:** live are `CLAIMS.LIST`, `CLAIMS.UPDATE`
  accepted, `ACCOUNT.<app>.CLAIMS.UPDATE` accepted and mismatched rejection,
  `ACCOUNT.<app>.CLAIMS.LOOKUP` returning the stored JWT and a valid
  unresolved public key returning `none`, `CLAIMS.PACK` ordering/contents with
  terminator, malformed claim payload rejection, invalid account/hash
  `.invalidRequest`, and declared/unspecified context refusals for the live
  helpers. Pure-only in `SP4` are `CLAIMS.DELETE` request/response handling,
  strict decode of every claim model and malformed nested shapes, pack
  malformed-line/non-UTF-8/zero-reply/503/transport/missing-terminator cases
  and hash-equal terminator handling, lookup non-UTF-8/non-JWT/no-`sub`/
  trailing-newline refusals, and the fake-host exchange/window bindings for
  every claims helper.
- **Why:** claims are the account authority a resolver serves. A list,
  update, lookup or pack that misdecoded the account id, accepted a rejected
  update as accepted, returned another account's JWT, dropped a pack entry or
  treated a malformed claim payload as a transport fault would misreport
  resolver state; an unknown-account lookup that returned a JWT instead of
  `none` or a mismatched account update that was accepted would change an
  account's authority; and a declared non-system context must be refused
  before any exchange while an unspecified context must observe the server's
  own no-responders refusal. Binding the parsed typed records, the exact JWT
  text and subject, the entry contents and the whole typed errors prevents a
  token-presence check from passing while those relations are wrong.
- **Base state (new surface):** at commit `22a05f5` the repository has no
  `Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
  `$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git ls-tree
  -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is
  empty, `git cat-file -e 22a05f5:Nats/Sys/Claims.lean` and
  `22a05f5:examples/sys-plane` fail, and `git grep -nE 'Nats\.Sys|\$SYS\.REQ'
  22a05f5 -- Nats packages NatsTest examples` exits 1 with no matches. The
  same grep detector at `22a05f5` finds the existing analogues
  `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
  (`inductive Error`), `:146` (`private def request`) and `:171` (`private def
  requestJson`), and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462`
  (`def request`) and `:533` (`def fetch`). The live path also depends on the
  LeanIn transport's bounded collect boundary (`CLAIMS.PACK`), absent at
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
  `packages/auth-nkey/README.md:116`) and no typed claims or system-account
  request surface under another name. This contract pins a new surface rather
  than a changed behavior; no staged cut is used.
- **Fixture:** `examples/sys-plane/scripts/test.sh` selects `SP8`, builds the
  `sys-plane-sp8-contract` native executable from `SysPlaneSP8Contract.lean`,
  generates the temporary operator/account/user JWTs and credentials with
  `nats auth`, copies the SYSTEM and APP JWTs into the temporary resolver
  directory (leaving MISSING out), writes the operator config and starts
  nats-server v2.15.3 on a loopback port, awaits the port, requires the driver
  file and built binary, and runs the driver under `harness_run_bounded 120`
  with the port, credential paths, public keys and APP JWT path; the exit trap
  stops broker children and removes the temporary directory. The driver
  authenticates with `NatsAuthNKey.creds` and `NatsAuthNKey.signer`; its
  checks compare parsed typed records, JWT subject and exact JWT text, and
  whole `Error` constructors; it uses no mocks on the live path.
- **Running:** from the repository root:

      nix develop -c bash examples/sys-plane/scripts/test.sh SP8

  The command builds the driver target, generates the temporary operator
  fixture, starts the loopback broker and runs the scenario; a passing run
  prints
  `PASS  sys-plane account claims: live list, update, lookup and pack report the resolver state with typed rejection and refusal paths`
  and exits 0; a failed relation prints `FAIL` with the observation and exits
  non-zero. The pure system-plane suite runs alongside:

      nix develop -c ./.lake/build/bin/nats-test

  The `Sys` group contains the 115 pure checks (23 shared, 44 server
  monitoring, 28 account monitoring, 20 control/claims/user); a passing run
  prints each check and exits 0 with 779 checks in total (664 existing + 115).
  Both commands are expected green on the final bytes with nats-server v2.15.3.
