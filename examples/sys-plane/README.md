# System plane

A transport-neutral client and host for nats-server v2.15.3's system-account
request/reply plane: server and account monitoring, server control, account
claims and user info. `Nats/Sys/` holds the pure typed request/response models,
option writers, strict decoders, error taxonomy, context guard and the
transport-neutral `Host`/`Client`; this example supplies the LeanIn host, the
two loopback broker fixtures and five live driver scenarios.

`Nats/Sys/` is not on the client-session path. Its modules import
`Lean.Data.Json`, `Nats.Request`, `Nats.Headers`, `Nats.Subject`,
`Nats.Auth` and the shared `Nats.JetStream.Api.Error` object, and import no
transport and open no connection. `Nats.lean` imports the `Nats.Sys`
umbrella. Every exchange runs through a caller-supplied `Nats.Sys.Host`: one
request/reply exchange for a single helper, or one bounded collection for a
broadcast helper.

## The client

- **`Nats/Sys/Common.lean` — shared typed layer.** `ServerError` is the
  shared `Nats.JetStream.ApiError`; `ServerID`, `ServerInfo`, `MsgBytes`, `DataStats` and the envelope helpers
  decode strictly — required
  modelled members are required with their exact JSON type, optional modelled
  members default only when absent, and unknown members are ignored whole.
  `Error transportError` keeps `invalidRequest`, `permissionDenied`,
  `transport`, `noResponders`, `timeout`, `collectionTimeout windowMs`,
  `closed`, `serverError` and `malformed` distinct. `Context` is
  `.systemAccount account`, `.account account` or `.unspecified`;
  `requireSystem` refuses a declared `.account` with `.permissionDenied` before
  any exchange, while `.unspecified` reaches the server and reports the
  server's answer. `Host` has `request : Exchange → IO (Except transportError
  Nats.RequestResult)` and `collect : CollectExchange → IO (Except
  transportError (Array Nats.Msg))`; `Client` carries the host, a default
  request deadline, a collection window and a declared context, and
  `broadcast`/`broadcastRaw` return every responder collected within the
  window (`Responder α` binds the responder's `serverId` to its decoded
  response). Zero replies in the window are `.collectionTimeout windowMs`, a
  status-503 header reply is `.noResponders`, and a transport failure is
  `.transport`.
- **`Nats/Sys/Server/Monitor.lean` — server monitoring.** `ServerEndpoint`
  covers all fifteen nats-server v2.15.3 server endpoints: `IDZ`, `STATSZ`,
  `VARZ`, `SUBSZ`, `CONNZ`, `ROUTEZ`, `GATEWAYZ`, `LEAFZ`, `ACCOUNTZ`, `JSZ`,
  `HEALTHZ`, `EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and `PROFILEZ`. It builds the
  broadcast subjects `$SYS.REQ.SERVER.PING.<ENDPOINT>`, the legacy
  `$SYS.REQ.SERVER.PING` (`STATSZ`) subject and the targeted
  `$SYS.REQ.SERVER.<server-id>.<ENDPOINT>` subject (server id validated as one
  subject token); each endpoint has its option record and exact JSON writer and
  its response record and strict decoder. `IDZ` decodes the bare `ServerID` and
  `STATSZ` the bare `ServerStatsMsg`, including the STATSZ malformed-request
  error envelope; the other thirteen decode a `ServerAPIResponse` with the
  expected `data`. Broadcast and targeted helpers carry the system guard and
  per-responder server ids.
- **`Nats/Sys/Account/Monitor.lean` — account monitoring.**
  `AccountEndpoint` covers `INFO`, `SUBSZ`, `CONNZ`, `LEAFZ`, `JSZ` and
  `STATZ` under `$SYS.REQ.ACCOUNT.<account>.<ENDPOINT>`, plus
  `$SYS.REQ.ACCOUNT.PING.STATZ`, `$SYS.REQ.ACCOUNT.PING.CONNZ` and
  `$SYS.REQ.ACCOUNT.NSUBS`. The models reuse the server replies where the
  shapes match and add `AccountStatzOptions`, `AccountStat`, `AccountStatz`,
  `AccountDetail` (the `<acc>.JSZ` reply, distinct from `JSInfo`), and
  `NsubsRequest`/`NsubsResult` (the bare nonnegative integer reply). Direct
  helpers and `NSUBS` require the system context; `accountPingStatz` and
  `accountPingConnz` are account-imported and allowed from every context.
- **`Nats/Sys/Server/Control.lean` — server control.** `kick`, `ldm` and
  `reload` address `$SYS.REQ.SERVER.<server-id>.KICK`, `.LDM` and `.RELOAD`
  with `KickRequest {cid}`, `LdmRequest {cid}` and the filter-only
  `ReloadRequest`; `ControlResult` decodes the answering `server` envelope
  with absent `data` and classifies an error envelope first.
- **`Nats/Sys/Claims.lean` — account claims.** `updateClaim`,
  `accountUpdateClaim`, `listClaims`, `lookupClaim`, `deleteClaimsRaw` and
  `packClaims` address `$SYS.REQ.CLAIMS.UPDATE`, `.LIST`, `.DELETE`, `.PACK`
  and `$SYS.REQ.ACCOUNT.<account>.CLAIMS.LOOKUP`/`.UPDATE`. Claim payloads are
  the raw JWT text, not JSON. `ClaimUpdateResponse` decodes an accepted
  `.accepted status` or rejected `.rejected error` (account, code,
  description); `ClaimListResponse` carries the account public keys;
  `lookupClaim` returns `none` for an empty payload and `some jwt` for a valid
  three-segment JWT; `packClaims` collects `<account>|<jwt>` entries until the
  server's empty-payload terminator; `deleteClaimsRaw` sends a
  caller-supplied signed generic JWT unchanged.
- **`Nats/Sys/User.lean` — user info.** `userInfo` requests
  `$SYS.REQ.USER.INFO` and `userInfoFor` requests
  `$SYS.REQ.USER.<user>.INFO`, both with an empty body from any declared
  context. `UserInfo` carries `user` and `account`, optional `account_name`,
  `user_name`, `permissions` (`publish`/`subscribe` subject permissions and
  optional `responses`) and `expires` (nanoseconds); `UserInfoResponse` decodes
  the envelope with error-first classification.
- **`Nats/Sys.lean`.** The umbrella re-exports the shared layer and the five
  endpoint modules; `Nats.lean` gains that one import.

## The LeanIn host

`SysPlaneSupport.lean` is the example's host for the LeanIn transport:

- `host tcp` maps each `Exchange` to one `TransportBridge.Client.request` and
  each `CollectExchange` to one `TransportBridge.Client.collect` with the
  exchange's subject, payload, deadline and empty-terminator flag. The
  bridge's `ClientError` is the transport's `ConnectionError` returned
  unchanged, so the client's `.transport` case carries exactly what the
  transport reported.
- `client tcp context` builds a `Nats.Sys.Client` over that host with the
  declared `Context`; `withClient` starts one connection from a
  `ConnectionSpec` (user/password or credential plus optional signer, declared
  context and inbox id), runs the action and always closes it, and
  `withClients` starts and closes two connections in order. A close failure
  replaces the action's result.
- `TransportBridge.lean` is the example-only runtime facade: each client owns
  its own executor and carrier loop on a dedicated thread, and every operation
  crosses from the calling `IO` thread to that runtime and waits for its typed
  result. It exposes `request`, `collect`, `subscribe`, `unsubscribe`, `flush`
  and `close`; `SysPlaneSP6Contract.lean` uses the subscribe/flush pair to seed
  one live APP subscription.

Nothing in `Nats/Sys/` imports this adapter or the transport.

## Building

The example is its own Lake package. It requires the core at `../..`, the
LeanIn transport at `../../packages/transport-leanin` and the auth-nkey signer
package at `../../packages/auth-nkey`. Its library `SysPlane` has the adapter
`SysPlaneSupport` as its root; the five scenario drivers are native non-default
executables built by the scenario script. From the repository root:

```bash
cd examples/sys-plane
nix develop ../.. -c lake build
```

The pure system-plane checks live in the core test library, not in this
package: `NatsTest/Sys/` holds the four check modules (`Common`,
`ServerMonitor`, `AccountMonitor`, `ControlClaimsUser`) wired into the `Sys`
group of `nats-test` through `NatsTest/Sys.lean`.

## Running the scenarios

`scripts/test.sh` takes one selector — `SP5`, `SP6`, `SP7`, `SP8` or `SP9`;
no argument runs `SP5`, and any other selector exits `2`. It builds the
selected native driver, writes a temporary broker configuration, starts
nats-server v2.15.3 on a kernel-chosen loopback port, awaits the port from the
broker log, requires the driver file and built binary, runs the driver under a
120-second bound and removes the temporary directory and broker on exit. From
the repository root:

```bash
nix develop -c bash examples/sys-plane/scripts/test.sh SP5
nix develop -c bash examples/sys-plane/scripts/test.sh SP6
nix develop -c bash examples/sys-plane/scripts/test.sh SP7
nix develop -c bash examples/sys-plane/scripts/test.sh SP8
nix develop -c bash examples/sys-plane/scripts/test.sh SP9
```

A passing run prints one `PASS` line and exits `0`; a failed relation prints
`FAIL` with the observed relation and exits non-zero. The script prints the
broker version it observed; the runs verified for this page printed
`nats-server: v2.15.3`. No external network is used.

Two broker fixtures back the selectors:

1. **Static system-account broker (`SP5`, `SP6`, `SP7`, `SP9`).** A temporary
   config file with no `listen` member (the harness's `-p -1` selects the
   loopback port), a JetStream store under the temporary directory,
   `system_account: SYS`, and accounts `SYS` with user `sys`/password
   `syspass` and `APP` with JetStream enabled and user `app`/password
   `apppass`. The config file is written before the broker starts so `SP7`'s
   `RELOAD` re-reads the same file without moving the listener. The system
   connection declares `.systemAccount "SYS"`, the non-system connection is
   `.unspecified`, and the refusal cases use an APP-declared client
   (`.account "APP"`) and the unspecified APP client.
2. **Operator + full directory resolver broker (`SP8`).** Generated per run
   with `nats auth` under a temporary `HOME`/`XDG_DATA_HOME`/
   `XDG_CONFIG_HOME`: operator `TEST`, accounts `APP` and `MISSING`, users
   `sys` (SYSTEM) and `app` (APP) with generated `.creds` files. The SYSTEM
   and APP account JWTs are copied into a temporary resolver directory as
   `<publicKey>.jwt`; `MISSING`'s JWT is not copied, so its generated public
   key is a valid account key absent from the resolver. The config names the
   operator JWT, the system account public key and
   `resolver: { type: FULL, dir: <tmp>/resolver, allow_delete: true }`. The
   system connection authenticates with `sys.creds` through
   `NatsAuthNKey.creds` and the auth-nkey signer and declares the system
   account; the APP connection authenticates with `app.creds`. No private key,
   JWT or credential is committed; the exit trap removes everything generated.

The contract documents under `examples/sys-plane/tests/` record the boundary
and assertions for each checked outcome:

- `examples/sys-plane/tests/SP1-shared-layer.contract.md` — pure shared layer,
  fake host, strict decode, context guard, request mapping and bounded
  broadcast collection.
- `examples/sys-plane/tests/SP2-server-monitoring.contract.md` — pure server
  endpoint subjects, option writers, strict response decoders and
  broadcast/targeted helpers.
- `examples/sys-plane/tests/SP3-account-monitoring.contract.md` — pure account
  subjects/options, strict account decoders, direct and `PING` helpers and raw
  `NSUBS`.
- `examples/sys-plane/tests/SP4-control-claims-user.contract.md` — pure
  control, claims and user-info models, request/response classification and
  context guards.
- `examples/sys-plane/tests/SP5-live-server-monitoring.contract.md` — live
  server monitoring, bounded filter-mismatch collection and typed refusals.
- `examples/sys-plane/tests/SP6-live-account-monitoring.contract.md` — live
  account monitoring, `PING` forms, `NSUBS` and the empty-`Connz` limitation.
- `examples/sys-plane/tests/SP7-live-control.contract.md` — live `RELOAD`,
  `LDM` and `KICK` and typed failures.
- `examples/sys-plane/tests/SP8-live-claims.contract.md` — live claims
  list/update/lookup/pack, malformed-payload rejection and the lookup/DELETE
  limitations.
- `examples/sys-plane/tests/SP9-live-user-info.contract.md` — live
  `USER.INFO` identity, targeted-form limitation and typed refusals.

The `Sys` group in `nats-test` carries 115 pure checks — 23 shared, 44 server
monitoring, 28 account monitoring and 20 control/claims/user — inside the 816
registered checks (701 existing + 115). `scripts/check.sh` builds this example
and runs `SP5`–`SP9` as live steps; `nix flake check` performs the build step
and skips each live step with `skipped`.

## The scenarios

| selector | driver | fixture | what a passing run shows |
| --- | --- | --- | --- |
| `SP5` | `SysPlaneSP5Contract.lean` | static system-account broker | `IDZ`, `VARZ`, `STATSZ` and legacy `PING` broadcasts decode typed records with their responder ids, `VARZ` reports `version == "2.15.3"` and `system_account == some "SYS"`, an exact-match filter hits and an excluding filter ends in `.collectionTimeout 250` inside a bounded wait, targeted `STATSZ`/`HEALTHZ`/`JSZ`/`CONNZ`/`SUBSZ`/`ACCOUNTZ`/`EXPVARZ`/`IPQUEUESZ`/`RAFTZ`/`PROFILEZ` decode their typed fields, an invalid `CONNZ` sort sent through `targetEnvelope` is `.serverError` code 500, an unknown server id is `.noResponders`, a declared APP context is `.permissionDenied` naming `APP`, and an unspecified APP context is `.noResponders` |
| `SP6` | `SysPlaneSP6Contract.lean` | static system-account broker with a live APP subscription on `sp6.nsubs.demo` | direct `INFO`, `STATZ`, `CONNZ`, `SUBSZ`, `LEAFZ` and `JSZ` (an `AccountDetail`, not `JSInfo`) decode APP's record; `PING.STATZ` from the system and APP-declared clients and `PING.CONNZ` from the connected APP-declared client decode that responder; `NSUBS` returns `1`, `1` and `0` for the literal, wildcard and unrelated subjects, and the unknown account ends in `.timeout` on a 500-ms client; invalid tokens are `.invalidRequest`, a declared APP context is `.permissionDenied` and an unspecified APP context is `.noResponders` |
| `SP7` | `SysPlaneSP7Contract.lean` | static system-account broker from the temp config file, with a dedicated APP victim connection | `reload` decodes a `ControlResult` naming the discovered server; `CONNZ` discovers the victim's `cid`; `ldm` and `kick` decode the answering server; the victim's next flush is a typed error and the victim is absent from APP's following `CONNZ`; unknown cid `999999` yields the exact server-error descriptions for `kick` and `ldm`; unknown/invalid server ids and declared/unspecified APP contexts yield `.noResponders`, `.invalidRequest` and `.permissionDenied` as specified |
| `SP8` | `SysPlaneSP8Contract.lean` | operator + FULL directory resolver broker | `listClaims` names the APP and SYSTEM account keys; `updateClaim` and `accountUpdateClaim` APP return `.accepted` code 200, `message "jwt updated"`; `accountUpdateClaim` SYSTEM with the APP JWT is `.rejected` with the exact mismatch description; `lookupClaim` returns APP's exact JWT and `none` for the valid absent MISSING key; `packClaims` returns the APP and SYSTEM entries and requires the terminator; `updateClaim "not-a-jwt"` is `.rejected` code 500 with `account "n/a"`; invalid account tokens/hash are `.invalidRequest`, and declared/unspecified APP contexts yield `.permissionDenied`/`.noResponders` |
| `SP9` | `SysPlaneSP9Contract.lean` | static system-account broker | `userInfo` from the system, APP and APP-declared clients decodes the exact requester identity; `userInfoFor` from the system for `"APP"` and `"sys"` decodes the exact empty identity `{user := "", account := ""}`; `userInfoFor` from APP is `.noResponders`; `userInfoFor "a.b"` is `.invalidRequest` naming `user` and `a.b` |

## Live versus pure-only coverage

The pure scenarios `SP1`–`SP4` run over deterministic fake hosts and literal
nats-server v2.15.3-shaped JSON in `nats-test`, with no broker or socket. The
live scenarios `SP5`–`SP9` run against the loopback fixtures above. The split
is:

- **Server monitoring (`SP5`; pure in `SP2`).** Live-exercised broadcasts are
  `IDZ`, `VARZ`, `STATSZ` and the legacy `$SYS.REQ.SERVER.PING`; live-exercised
  targeted endpoints are `STATSZ`, `HEALTHZ`, `JSZ`, `CONNZ`, `SUBSZ`,
  `ACCOUNTZ`, `EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and `PROFILEZ` (instant
  empty-name error reply only). `PROFILEZ` with a nonzero duration is **pure
  only**: a CPU profile sleeps up to the requested duration and can block the
  server for seconds, so no nonzero profile is requested. Targeted `ROUTEZ`,
  `GATEWAYZ` and `LEAFZ` are **pure-decode only**: a single unclustered
  loopback broker has no routes, gateways or leaf connections, so its empty
  route/gateway/leaf replies carry empty or nil-slice shapes that remain
  decoder fixtures in `SP2` rather than a live claim. The other enveloped
  broadcast helpers are **pure routing checks** in `SP2` (the live broadcasts
  above exercise the same bounded collection path) — `ROUTEZ`, `GATEWAYZ`,
  `LEAFZ`, `SUBSZ`, `CONNZ`, `ACCOUNTZ`, `JSZ`, `HEALTHZ`, `EXPVARZ`,
  `IPQUEUESZ`, `RAFTZ` and `PROFILEZ` broadcasts are not separately sent
  live.
- **Account monitoring (`SP6`; pure in `SP3`).** Live-exercised are the six
  direct account endpoints `INFO`, `STATZ`, `CONNZ`, `SUBSZ`, `LEAFZ` and
  `JSZ`; `PING.STATZ` from the system and APP-declared clients; `PING.CONNZ`
  from the connected APP-declared client; `NSUBS` for a literal subject, a
  wildcard, an unrelated subject and an unknown account; invalid-token and
  declared/unspecified context refusals. **D2 — empty `Connz` limitation:**
  nats-server v2.15.3 marshals an empty `Connz`'s Go nil connection slice as
  `connections: null`. The connected APP account's importer answer has a
  populated array; a system-account direct `$SYS.REQ.ACCOUNT.PING.CONNZ`
  request (which matches the `<acc>.CONNZ` handler with `acc = "PING"`) and an
  unknown account `$SYS.REQ.ACCOUNT.NOSUCH.CONNZ` request return
  `connections: null`, which the strict decoder refuses as malformed (pinned
  by `SP2`/`SP3`). Those two empty-account replies are therefore **not
  live-decoded** and are covered only by pure fixtures with
  `connections: []`; `PING.CONNZ` is exercised live only from the connected
  APP account.
- **Server control (`SP7`; pure in `SP4`).** Live-exercised are `RELOAD`
  success against the config-file broker, `LDM` success on the ready victim,
  `KICK` success with the victim's failed flush and `CONNZ` absence, unknown
  cid `999999` typed `serverError` descriptions for both `KICK` and `LDM`,
  unknown server id `.noResponders`, invalid server id `.invalidRequest`, and
  declared/unspecified APP context refusals. **Pure-only in `SP4`:** the
  request JSON encoders (`KickRequest`/`LdmRequest` numeric `cid`, empty and
  filtered `ReloadRequest`), the success envelope with absent `data`,
  error-first decode over malformed `server`/`data`, malformed-envelope
  refusal, the filtered `RELOAD` body (the live call sends `{}`), the `LDM`
  error for a non-ready client, a config mutation observed across `RELOAD`
  (the live fixture re-reads the same config and asserts the acceptance
  envelope), and fake-host exchange/subject/deadline bindings.
- **Account claims (`SP8`; pure in `SP4`).** Live-exercised are
  `CLAIMS.LIST`, `CLAIMS.UPDATE` accepted, `ACCOUNT.<app>.CLAIMS.UPDATE`
  accepted and mismatched rejection, `ACCOUNT.<app>.CLAIMS.LOOKUP` for the
  stored APP claim and the valid absent MISSING key, `CLAIMS.PACK` contents
  and terminator, malformed claim payload rejection, invalid account/hash
  `.invalidRequest`, and declared/unspecified context refusals. **D4 —
  lookup `none` and `DELETE` limitations:** a lookup returning `none` needs a
  valid account public key absent from the resolver directory (the fixture
  generates `MISSING` and omits its JWT). A bare non-key token such as
  `NOSUCHACCOUNT` makes the v2.15.3 resolver load fail as "invalid public key"
  and the lookup handler sends no reply, ending in `.timeout`; the scenario
  therefore does not claim `none` for a non-key token. `CLAIMS.DELETE`
  (`deleteClaimsRaw`) is **pure only**: the fixture mints no self-signed
  generic JWT (the `nats auth` CLI produces account and user JWTs, not the
  generic self-signed delete authorization the server requires), so the raw
  payload and typed response handling remain `SP4` checks. Also pure in `SP4`:
  strict decoding of every claim model, malformed pack entries/non-UTF-8,
  missing-terminator/timeout/503/transport cases, hash-equal terminator,
  lookup non-JWT/non-UTF-8/no-`sub`/trailing-newline refusals, and fake-host
  bindings.
- **User info (`SP9`; pure in `SP4`).** Live-exercised are `$SYS.REQ.USER.INFO`
  identity decoding from the system, APP and APP-declared connections, the
  targeted `$SYS.REQ.USER.<user>.INFO` empty-identity reply from the system
  account, the targeted form's `.noResponders` from the APP account, and the
  invalid-token `.invalidRequest`. **D3 — targeted-form limitation:**
  nats-server v2.15.3 injects the requester identity through the
  `Nats-Request-Info` header added by each account's service import
  `$SYS.REQ.USER.INFO` → `$SYS.REQ.USER.<account>.INFO`. A direct publish to
  the internal wildcard subject bypasses that import, so from the system
  account the handler answers a typed `UserInfo` with empty `user` and
  `account` (and no optional members) for any token, and a non-system account
  has no interest in the direct wildcard subject (`.noResponders`). The
  helper returns only `UserInfo`, so no server id is asserted for this form;
  use `userInfo` for the connection's own identity. Pure only in `SP4`:
  strict decoding of permissions, `expires`, `account_name` and `user_name`,
  present wrong-typed/`null` refusals, envelope error/malformed/missing-`data`
  classification, empty-payload and deadline bindings from every declared
  context, and non-empty targeted fixtures. The static fixture's users carry
  no permissions, user name or expiry, so those decoders are not
  live-exercised.

No credentials, private keys or JWTs are committed; both fixtures generate
their material under the temporary directory the exit trap removes.
