# Server control, account claims and user info encode exact subjects and bodies and decode strict typed results

### SP4 — Server control, account claims and user info encode exact subjects and bodies and decode strict typed results

- **Actor:** a Lean application using the public `Nats.Sys.Server`,
  `Nats.Sys.Claims` and `Nats.Sys.User` surfaces through the
  `NatsTest.Sys.ControlClaimsUser` checks.
- **Boundary:** the public system-plane API — the control subjects
  `kickSubject?`, `ldmSubject?` and `reloadSubject?`, the control request
  writers `KickRequest.toJson` and `LdmRequest.toJson`, the
  `ReloadRequest` (`EventFilterOptions`) writer, the control decoder
  `ControlResult.decode`/`ofJson?` and helpers `kick`, `ldm` and `reload`;
  the claim subject constants (`claimsUpdateSubject`, `claimsListSubject`,
  `claimsDeleteSubject`, `claimsPackSubject`), the account-scoped claim
  subject builders `accountClaimsLookupSubject?` and
  `accountClaimsUpdateSubject?`, the claim models and decoders
  (`ClaimUpdateStatus`, `ClaimUpdateError`, `ClaimUpdateResult`,
  `ClaimUpdateResponse`, `ClaimListResponse`, `ClaimDeleteRequest`,
  `PackEntry.ofLine?`/`ofPayload?`) and helpers `updateClaim`,
  `accountUpdateClaim`, `listClaims`, `lookupClaim`, `deleteClaimsRaw` and
  `packClaims`; and the user-info subjects `userInfoSubject` and
  `userInfoForSubject?`, the models and decoders `SubjectPermission`,
  `ResponsePermission`, `Permissions`, `UserInfo` and `UserInfoResponse`,
  and helpers `userInfo` and `userInfoFor` — over deterministic fake
  `Host String` values that record every `Exchange` and `CollectExchange`
  and return canned `Nats.RequestResult` values or message arrays. No
  broker, socket, clock or file is involved, and this scenario makes no
  claim about a live server route.
- **Given:** fake hosts whose `request` and `collect` callbacks return
  scripted replies, enveloped control/claim/user replies, status-503
  header replies, server-error envelopes, malformed replies, request
  timeouts, no-responders and transport errors (`"link down"`); literal
  server-shaped JSON derived from the nats-server v2.15.3
  `server/events.go`, `server/server.go`, `server/accounts.go`,
  `server/auth.go` and `server/dirstore.go` structures, each carrying
  unmodelled `future` or nested unknown members; a three-segment JWT
  literal with a `sub` claim and a JWT literal without `sub`; client
  contexts `.systemAccount "SYS"`, `.account "APP"` and `.unspecified`;
  and request deadline `4321` ms.
- **When:** each check in `NatsTest.Sys.ControlClaimsUser.run` runs once
  in the same `nats-test` invocation: building control, claim and
  user-info subjects and request bodies, decoding literal replies, and
  invoking every control, claims and user-info helper over the fake
  hosts.
- **Then:** the subjects, request bodies, decoders and helper outcomes
  are bound exactly. The control subjects are exact —
  `kickSubject? "N1" == "$SYS.REQ.SERVER.N1.KICK"`, `ldmSubject?
  "APP_1-eu" == "$SYS.REQ.SERVER.APP_1-eu.LDM"`, `reloadSubject? "N1" ==
  "$SYS.REQ.SERVER.N1.RELOAD"` — and all three refuse empty, dotted,
  whitespace-carrying, wildcard, `.` and newline server ids naming
  `server id` and the offending value; `KickRequest.toJson {cid := 42}`
  is exactly `{"cid":42}`, `LdmRequest.toJson {cid := 7}` is exactly
  `{"cid":7}`, the empty `ReloadRequest` encodes `{}` and a filtered
  reload encodes `{"server_name":"S1","exact_match":true}`. The control
  decoder accepts a success envelope carrying `server` with no `data`
  member (and with unknown members or an unread `data` member present),
  classifies a present `error` member first into the whole `ServerError`
  even over malformed `server`/`data` or without `server`, refuses a
  malformed `error` member naming `error`, refuses a missing `server`
  naming `server`, and refuses non-object documents, with controls
  decoding; `ofJson?` returns the success result and refuses an error
  envelope. The control helpers bind one exchange with their exact
  subject, parsed body and deadline `4321`: `kick` sends
  `$SYS.REQ.SERVER.N1.KICK` with `{"cid":42}`, `ldm` sends
  `$SYS.REQ.SERVER.N1.LDM` with `{"cid":7}`, `reload` sends
  `$SYS.REQ.SERVER.N1.RELOAD` with `{}` or `{"server_name":"S9"}`, each
  decoding the exact `ControlResult`; a server error envelope maps to the
  exact `ServerError {code := 500, description := "no such client or
  leafnode id"}`, a non-JSON reply is `malformed` with a non-empty
  message, and a request timeout is `.timeout`. A declared `.account
  "APP"` context is refused as `permissionDenied` naming `APP` on
  `kick`, `ldm` and `reload` with zero exchanges; from `.systemAccount`
  the invalid ids `a.b`, `N1*` and `a b` are refused as `invalidRequest`
  naming `server id` with zero exchanges; and `.unspecified` reaches the
  host once and decodes the expected result.

  The claim subjects are exact — `$SYS.REQ.CLAIMS.UPDATE`, `.LIST`,
  `.DELETE`, `.PACK` — and `accountClaimsLookupSubject? "APP"` /
  `accountClaimsUpdateSubject? "APP_1-eu"` build
  `$SYS.REQ.ACCOUNT.APP.CLAIMS.LOOKUP` and
  `$SYS.REQ.ACCOUNT.APP_1-eu.CLAIMS.UPDATE`, with both refusing empty,
  dotted, whitespace-carrying, wildcard and `.` accounts naming `account`
  and the value. The claim-update models decode strictly with unknown
  members ignored: `ClaimUpdateStatus` decodes
  `{"account":"APP","code":200,"message":"jwt updated","future":1}` to
  its exact record, its empty form defaults every optional member to
  `none`, and wrong-typed or present-`null` `account`/`code`/`message`
  values are refused naming the member; `ClaimUpdateError` decodes
  `{"account":"n/a","code":500,"description":"jwt update resulted in
  error - bad","future":1}` to its exact record, refuses a missing `code`
  naming `code`, defaults `account`/`description` to `none` when absent,
  and refuses wrong-typed or present-`null` `account`/`description`/`code`
  values. `ClaimUpdateResponse` decodes the accepted status and the
  rejected error into the closed `ClaimUpdateResult` (`.accepted` /
  `.rejected`), classifies a present `error` first even over a malformed
  `data` member, refuses a missing `data` naming `data`, wrong-typed
  `data.code` naming both `data` and `code`, a `code`-less `error`
  naming both `error` and `code`, a missing `server` naming `server`, and
  non-object documents. `ClaimListResponse` decodes
  `{"server":…,"data":["APP","SYS"],"future":true}` and the empty list to
  their exact records, refuses missing `server`/`data`, every non-string
  `data` shape (`{}`, `null`, `"x"`, `[1]`, `[null]`, `[true]`) naming
  `data`, and non-object documents. `updateClaim` sends the raw JWT text
  (not JSON) on `$SYS.REQ.CLAIMS.UPDATE` with deadline `4321` and decodes
  both the accepted status and rejected error; `accountUpdateClaim` sends
  the raw JWT text on `$SYS.REQ.ACCOUNT.APP.CLAIMS.UPDATE` and decodes
  both results, refuses a non-token account `a.b` as `invalidRequest`
  naming `account` before any exchange, and non-JSON replies are
  `malformed` and request timeouts `.timeout`. `listClaims` sends an
  empty payload on `$SYS.REQ.CLAIMS.LIST` with deadline `4321` and
  decodes the exact list, with malformed and no-responders replies mapped
  to `malformed` and `.noResponders`. `deleteClaimsRaw` sends the
  caller's raw generic JWT text unchanged on `$SYS.REQ.CLAIMS.DELETE`
  with deadline `4321` and decodes accepted and rejected claim-update
  responses, with a non-JSON reply `malformed`. `lookupClaim` binds the
  account lookup subject `$SYS.REQ.ACCOUNT.APP.CLAIMS.LOOKUP` with
  deadline `4321` and an empty payload, returns `none` for an empty reply
  payload, returns `some` for a valid three-segment JWT with a `sub`
  claim, refuses non-UTF-8 bytes, `not-a-jwt`, a two-segment literal, a
  JWT without `sub` and a JWT with a trailing newline as `malformed`
  with a non-empty message, refuses a non-token account `a.b` as
  `invalidRequest` naming `account` before any exchange, and maps a
  request timeout to `.timeout`. `PackEntry.ofLine?` decodes
  `<account>|<jwt>` exactly and `ofPayload?` decodes it from UTF-8 bytes,
  refusing empty lines, a missing pipe, an empty side, extra pipes and
  non-UTF-8 payloads naming `entry` and `UTF-8`. `packClaims` binds one
  collection on `$SYS.REQ.CLAIMS.PACK` with the supplied 32-byte hash
  payload, `timeoutMs == 4321` equal to the client deadline and
  `stopOnEmpty == true`, and returns the decoded entries in order
  (`AACC1|jwt-one`, then the valid JWT entry) when the stream ends with
  an empty-payload terminator; an empty default hash sends an empty
  payload and returns the empty array for a lone terminator; a hash-equal
  terminator-only stream returns the empty array; a stream with entries
  but no terminator is `.timeout` with one recorded collection; zero
  replies are `.timeout`; a single status-503 reply is `.noResponders`;
  a collection transport failure `"link down"` is `.transport "link
  down"`; a malformed entry line is `malformed` naming `claims pack
  response` and `entry 0`; a non-UTF-8 entry is `malformed` naming
  `entry 0` and `UTF-8`; and a nonempty hash payload that is not 32 bytes
  is `invalidRequest` naming `claims pack hash` with zero collections.
  Every claim helper (`updateClaim`, `accountUpdateClaim`, `listClaims`,
  `lookupClaim`, `deleteClaimsRaw`, `packClaims`) is refused as
  `permissionDenied` naming `APP` under `.account "APP"` before any
  request or collection (from a host that records both callbacks), with
  zero recorded requests and zero recorded collections even when the
  account or hash argument is also invalid.

  The user-info subjects are exact — `userInfoSubject ==
  "$SYS.REQ.USER.INFO"` and `userInfoForSubject? "APP_1-eu" ==
  "$SYS.REQ.USER.APP_1-eu.INFO"` — with the targeted builder refusing
  empty, dotted, whitespace-carrying, wildcard, `.` and newline users
  naming `user` and the value. The permission models decode strictly
  with unknown members ignored: `SubjectPermission` decodes
  `{"allow":["pub.*"],"deny":["pub.secret"],"future":1}` to its exact
  record, defaults absent `allow`/`deny` to empty arrays, and refuses
  non-array or non-string-array values naming the member; `ResponsePermission` requires integer `max`
  and nonnegative integer `ttl` nanoseconds — missing `ttl`, negative
  `ttl` and wrong-typed or `null` `max`/`ttl` are refused naming the
  member; `Permissions` requires `publish` and `subscribe` objects with an
  optional `responses` object, defaults `responses` to `none` when
  absent, and refuses wrong-typed or `null` `publish`/`subscribe`/
  `responses` naming the member and a nested non-string `publish.allow`
  naming `publish` and `allow`. `UserInfo` decodes its full fixture
  (required `user`/`account`, optional `account_name`/`user_name`/
  `permissions`/`expires` in nanoseconds and an unknown nested `future`
  member) to its exact record, defaults all four optionals to `none` when
  absent, refuses each required member removed naming it, refuses
  wrong-typed or `null` values naming the member, refuses a missing
  `permissions.publish` naming `permissions` and `publish`, a present
  `null` `permissions` naming `permissions`, and a fractional `expires`
  naming `expires`, while empty `publish`/`subscribe` objects decode to
  empty permission arrays. The user-info envelope decodes success with
  `server` and `data` to the exact `ServerInfo` and `UserInfo`, maps a
  present `error` to the whole `ServerError` (code 400, no `err_code`, no
  `description`) before `data`, refuses missing `data` naming `data`,
  wrong-typed `data.user` naming `data` and `user`, a malformed `error`
  naming `error`, and non-object documents. `userInfo` and `userInfoFor`
  send an empty payload with deadline `4321` on their exact subjects,
  are allowed from `.systemAccount "SYS"`, `.account "APP"` and
  `.unspecified`, decode the full `UserInfo` fixture (with permissions
  and `expires`), refuse an invalid user `a.b` as `invalidRequest`
  naming `user` before any exchange, map an error envelope to the exact
  `ServerError {code := 400}`, refuse a non-JSON reply and a `UserInfo`
  missing `account` as `malformed` naming `data` and `account`, and map a
  request timeout and no-responders to `.timeout` and `.noResponders`.

**Why:** the server control, claims and user-info helpers are how an
operator disconnects or drains one connection, reloads a server's
configuration, updates/lists/looks up/deletes/packs account claims, and
asks for its own user identity. A body that encoded `cid` as a string or
spelled an endpoint differently would be dropped or misrouted; a control
decoder that required a `data` member or failed to classify `error` first
would misread a valid control reply or a refusal; a claim-update decoder
that collapsed the accepted status and rejected error or defaulted a
missing error `code` would hide an operator's rejection; a lookup decoder
that turned an empty payload into a JWT or accepted a non-JWT string would
misreport resolver state; a pack collector that returned partial entries
on a missing terminator or ignored `stopOnEmpty` would silently truncate a
claim pack; a delete helper that wrapped the raw generic JWT as JSON would
send a rejected payload; a user-info decoder that defaulted a missing
required identity or accepted wrong-typed permissions/`expires` would
misreport a user's authority; and a context guard that exchanged before
refusing a non-system context or before validating a subject token would
reach the server with a wrong caller. Binding the parsed typed records,
the exact recorded subjects, bodies, deadlines and collection flags, and
the whole typed errors prevents a token-presence check from passing while
those relations are wrong.

**Base state (new surface):** at commit `22a05f5` the repository has no
`Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no
`$SYS.REQ` typed surface and no `examples/sys-plane` directory: `git
ls-tree -r --name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys`
is empty, `git cat-file -e 22a05f5:Nats/Sys/Server/Control.lean`,
`22a05f5:Nats/Sys/Claims.lean`, `22a05f5:Nats/Sys/User.lean` and
`22a05f5:examples/sys-plane` fail, and `git grep -nE 'Nats\.Sys|\$SYS\.REQ'
22a05f5 -- Nats packages NatsTest examples` exits 1 with no matches. The
same grep detector at `22a05f5` finds the existing analogues
`Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
(`inductive Error`), `:146` (`private def request`) and `:171` (`private
def requestJson`), and
`packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462` (`def
request`) and `:533` (`def fetch`). The equivalent-exposure check `git
grep -nE 'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system
account|Sys\.Client|SysPlane' 22a05f5 -- Nats packages NatsTest examples`
finds only `system_account`/`system account` text in example scripts and
recorded contracts (`examples/auth-nkey/scripts/test.sh:162`,
`examples/jetstream-admin/scripts/test.sh:92`,
`examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`)
and no system-account request surface under another name. This contract
therefore pins a new surface rather than a changed behavior.

## Fixture

`NatsTest/Sys/ControlClaimsUser.lean` holds the 20 checks, registered in
the `Sys` group by `NatsTest/Sys.lean` and imported by `NatsTest.lean`.
The fixture is config-only: it starts no broker, opens no connection and
touches no network; the fake `Host String` values are constructed
deterministically and every reply is a literal JSON string, a JWT literal
or a hand-built `Nats.Msg`. The checks compare parsed typed records, typed
`Error`/`ServerError` constructors, closed `ClaimUpdateResult`
constructors and the recorded `Exchange`/`CollectExchange` values, never
printed text.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash -c 'lake build nats-test && ./.lake/build/bin/nats-test'

The command builds the test executable and runs the whole `nats-test` suite;
the `Sys` group contains this scenario's 20 checks. A passing run prints each
check's line and exits 0; a failed relation prints one line naming the check
and its observation and exits non-zero.
