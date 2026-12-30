# The account monitoring endpoints encode exact account subjects and option bodies and decode strict account replies and raw counts

### SP3 — The account monitoring endpoints encode exact account subjects and option bodies and decode strict account replies and raw counts

- **Actor:** a Lean application using the public `Nats.Sys.Account` surface
  through the `NatsTest.Sys.AccountMonitor` checks.
- **Boundary:** the public `Nats.Sys.Account` API — `AccountEndpoint.wire`,
  `AccountEndpoint.ofWire?`, `AccountEndpoint.all`, `targetedSubject?`, the
  account-wide subject constants (`accountPingStatzSubject`,
  `accountPingConnzSubject`, `accountNsubsSubject`), the
  `AccountStatzOptions` writer, the `NsubsRequest` writer and validator, the
  account response models and decoders (`AccountInfo` reused from
  `Nats.Sys.Server`, `AccountStat`, `AccountStatz`, `AccountDetail` and
  `NsubsResult`), the direct account helpers (`accountInfo`, `accountSubsz`,
  `accountConnz`, `accountLeafz`, `accountJsz`, `accountStatz`), the
  account-imported broadcast helpers (`accountPingStatz`,
  `accountPingConnz`), and `accountNsubs` — over deterministic fake
  `Host String` values that record every `Exchange` and `CollectExchange` and
  return canned `Nats.RequestResult` values or message arrays. No broker,
  socket, clock or file is involved, and this scenario makes no claim about a
  live server route.
- **Given:** fake hosts whose `request` and `collect` callbacks return
  scripted replies, enveloped account replies, status-503 header replies,
  server-error envelopes, bare integer replies, malformed replies, request
  timeouts, no-responders and closed-with-cause results; literal
  server-shaped JSON derived from the nats-server v2.15.3
  `server/events.go` and `server/monitor.go` structures, each carrying
  unmodelled `future` or nested unknown members; client contexts
  `.systemAccount "SYS"`, `.account "APP"` and `.unspecified`; request
  deadline `4321` ms and bounded collection windows of `750`, `900`, `600`
  and `500` ms.
- **When:** each check in `NatsTest.Sys.AccountMonitor.run` runs once in the
  same `nats-test` invocation: building account subjects and request bodies,
  decoding literal replies, and invoking every direct helper, account-imported
  broadcast helper and `accountNsubs` over the fake hosts.
- **Then:** the endpoint names and subjects are bound exactly — all six
  `AccountEndpoint` constructors report their wire name (`INFO`, `SUBSZ`,
  `CONNZ`, `LEAFZ`, `JSZ`, `STATZ`), round-trip through `ofWire?`, are listed
  by `AccountEndpoint.all`, and build `$SYS.REQ.ACCOUNT.APP.<WIRE>`;
  `ofWire?` maps `PING`, lower-case `info` and `CONNS` to `none`;
  `accountPingStatzSubject == "$SYS.REQ.ACCOUNT.PING.STATZ"`,
  `accountPingConnzSubject == "$SYS.REQ.ACCOUNT.PING.CONNZ"` and
  `accountNsubsSubject == "$SYS.REQ.ACCOUNT.NSUBS"`; `targetedSubject?` builds
  `$SYS.REQ.ACCOUNT.N1.<WIRE>` for every endpoint and refuses empty, dotted,
  whitespace-carrying, wildcard, `.` and newline account values naming the
  `account` label and the offending value, while `APP_1-eu` builds
  `$SYS.REQ.ACCOUNT.APP_1-eu.STATZ`. The request bodies encode their exact
  wire keys and omit unset members: `AccountStatzOptions.toJson` writes
  `{"server_name":"S1","cluster":"C1","exact_match":true,"accounts":["APP","SYS"],"include_unused":true}`
  for the full value and `{}` for the empty value, with accounts-only,
  `include_unused`-only, filter-only and empty-accounts/false-`include_unused`
  variants bound exactly and `ToJson` matching; `NsubsRequest.toJson` writes
  exactly `{"acc":"APP","subject":"orders.*"}` with no `queue` member and the
  exact literal-subject body; `NsubsRequest.validate` accepts literal, `*` and
  `>` subjects while refusing empty, dotted, whitespace-carrying and wildcard
  accounts naming `account` and the value, and empty, empty-token,
  whitespace-carrying and mid-token-wildcard subjects naming `subject` and the
  value. Every response fixture decodes to its exact typed record with unknown
  members ignored: the `AccountInfo` fixture decodes to its exact record with
  all fourteen optional members present and an unknown `future` member, its
  minimal form defaults every optional to `none`, each of the seven required
  members removed is refused naming that member, and every modelled member
  replaced by a wrong-typed or present-`null` value is refused naming it; the
  `AccountDetail` fixture decodes to its exact record while ignoring
  unmodelled `accounts`, `ha_assets`, `stream_detail` and `future`, each of
  its seven required members removed is refused naming it, and wrong-typed or
  `null` values are refused; an `AccountDetail` decoder refuses a `JSInfo`
  document naming `name` while a `JSInfo` decoder refuses an `AccountDetail`
  naming `server_id`, with both complete documents decoding in the same run;
  the `AccountStat` fixture decodes to its exact record including nested
  `sent`/`received` `DataStats`, refuses each required member removed, refuses
  wrong-typed or `null` members and a truncated `sent` (`{"msgs":1}` missing
  `bytes`); the `AccountStatz` fixture decodes to its exact record, refuses
  each required member removed, wrong-typed or `null` members and a malformed
  nested element (`[{}]`), and the empty `account_statz` fixture (with and
  without an unknown member) decodes to its exact record while
  `ofJsonString?` parses the full document; malformed JSON, truncated JSON
  and non-object documents are refused without the missing-member wording on
  `AccountStat` and `AccountStatz`, missing members name `has no member
  <key>`, wrong-typed members name the member, a nested malformed element
  names `account_statz`, and same-run controls decode; extra nested and
  top-level unknown members are ignored on `AccountStat`, `AccountStatz`,
  `AccountDetail` and `AccountInfo` while strictness still refuses a removed
  or wrongly typed modelled member and decoding is stable across repeats. The
  direct helpers bind their exact exchange and outcome: `accountInfo` sends
  one request to `$SYS.REQ.ACCOUNT.APP.INFO` with parsed
  `{"server_name":"S1","exact_match":true}` and deadline `4321`, decodes the
  exact `AccountInfo`, maps an unknown-account error envelope to the exact
  `ServerError {code := 500, description := "Account MISSING does not exist"}`
  and refuses a non-JSON reply as `malformed`; `accountSubsz` sends
  `$SYS.REQ.ACCOUNT.APP.SUBSZ` with parsed
  `{"offset":0,"limit":5,"account":"OTHER"}` and deadline `4321` and decodes
  the reused `Subsz`; `accountConnz` sends `$SYS.REQ.ACCOUNT.APP.CONNZ` with
  parsed `{"sort":"cid","limit":10}` and deadline `4321`, decodes the
  populated `Connz` and the empty `Connz` returned for an unknown account;
  `accountLeafz` sends `$SYS.REQ.ACCOUNT.APP.LEAFZ` with body
  `{"subscriptions":true}` and deadline `4321` and decodes the reused `Leafz`;
  `accountJsz` sends `$SYS.REQ.ACCOUNT.APP.JSZ` with parsed
  `{"streams":true,"consumer":true}` and deadline `4321`, decodes
  `AccountDetail`, maps a `jetstream not enabled` error envelope to the exact
  `ServerError {code := 500, description := "jetstream not enabled"}` and
  refuses a `JSInfo` reply as `malformed` naming `name`; `accountStatz` sends
  `$SYS.REQ.ACCOUNT.APP.STATZ` with body `{"include_unused":true}` and
  deadline `4321`, decodes the full and empty `AccountStatz` fixtures and maps
  a request timeout and no-responders to `.timeout` and `.noResponders`. A
  declared `.account "APP"` context is refused as `permissionDenied` naming
  `APP` on all six direct helpers and on `accountNsubs` (including an invalid
  account `a.b` and an empty NSUBS request) with zero exchanges and zero
  collections, while `.systemAccount "SYS"` and `.unspecified` proceed and
  decode the expected `AccountInfo`. The account-imported broadcast helpers
  collect a bounded window and classify every outcome: `accountPingStatz`
  returns both partial responders in delivery order binding `N1` to the exact
  `AccountStatz` and `N2` to the empty `AccountStatz`, from one collection on
  `$SYS.REQ.ACCOUNT.PING.STATZ` with body `{"include_unused":true}`,
  `timeoutMs == 750` equal to the collection window and `stopOnEmpty == false`;
  zero replies yield `collectionTimeout 900` with the recorded collection on
  `$SYS.REQ.ACCOUNT.PING.STATZ`, `timeoutMs == 900` and `stopOnEmpty == false`;
  a single 503 reply yields `noResponders`; a server-error reply yields the
  exact `ServerError {code := 500, err_code := some 3, description := some
  "boom"}`; a malformed reply is refused as `malformed` naming responder `N2`
  and member `server_id`; and a valid control decodes. `accountPingConnz`
  mirrors it on `$SYS.REQ.ACCOUNT.PING.CONNZ` with body `{"limit":5}`,
  `timeoutMs == 600` and `stopOnEmpty == false`, binding the partial `N1` and
  `N2` responders to the exact `Connz` and empty `Connz`, mapping zero replies
  to `collectionTimeout 500`, a single 503 to `noResponders`, a server-error
  reply to the exact whole `ServerError`, and a malformed reply to `malformed`
  naming responder `N2` and member `server_id`, with a valid control. Both
  account-imported `PING` helpers run from `.account "APP"`, `.unspecified`
  and `.systemAccount "SYS"` in the same run, each binding its subject, the
  client's collection window, `stopOnEmpty == false` and the responder's
  `serverId` and decoded record. `NsubsResult` decodes bare nonnegative
  integers `7`, `0` and `42` and refuses `-1`, `1.5`, `"7"`, `null`, `true`,
  `[]` and `{}` naming `nonnegative integer`, as well as `7x`, empty and
  enveloped documents; `accountNsubs` sends one request to
  `$SYS.REQ.ACCOUNT.NSUBS` with parsed
  `{"acc":"APP","subject":"orders.*"}` and deadline `4321`, decodes `7` and
  `0`, and refuses every bad reply (`-1`, `1.5`, `"7"`, `null`, `true`,
  `not json`, empty and enveloped) as `malformed` with a non-empty message;
  invalid account and subject components are refused as `invalidRequest`
  naming the component before any exchange while literal and wildcard valid
  requests pass; and a request timeout, no-responders and `closed (some
  "drain")` keep their exact typed constructors on the same subject, body and
  deadline.

**Why:** the account monitoring surface is how an operator inspects one
account's information, sublist, connections, leaf nodes, JetStream detail and
message statistics, and how an account can ask for its own statistics through
the service-imported `PING` subjects. A decoder that defaults a missing
required member, accepts a wrong type or present `null`, or mistakes the
`<account>.JSZ` `AccountDetail` for a `JSInfo` would misreport account state;
an option writer that emits an unset member or misnames a key would change the
server's answer; an `NSUBS` decoder that accepts a string, negative or
fractional value or that a helper reaches the wrong subject would misreport
subscription counts; and a broadcast helper that dropped a partial responder,
used another window or failed to name a malformed responder would hide which
server answered badly or hang on zero replies. Binding the parsed typed
records, the exact recorded subjects, bodies, deadlines and windows, the
responder ids and the whole typed errors prevents a token-presence check from
passing while those relations are wrong.

**Base state (new surface):** at commit `22a05f5` the repository has no
`Nats/Sys` tree, no `NatsTest/Sys` tree, no `Nats.Sys` module, no `$SYS.REQ`
typed surface and no `examples/sys-plane` directory: `git ls-tree -r
--name-only 22a05f5 -- Nats/Sys examples/sys-plane NatsTest/Sys` is empty,
`git cat-file -e 22a05f5:Nats/Sys/Account/Monitor.lean` and
`22a05f5:examples/sys-plane` both fail, and `git grep -nE 'Nats\.Sys|\$SYS\.REQ'
22a05f5 -- Nats packages NatsTest examples` exits 1 with no matches. The same
grep detector at `22a05f5` finds the existing analogues
`Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110` (`inductive
Error`), `:146` (`private def request`) and `:171` (`private def requestJson`),
and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462` (`def
request`) and `:533` (`def fetch`). The equivalent-exposure check
`git grep -nE 'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system account|Sys\.Client|SysPlane' 22a05f5 -- Nats packages NatsTest examples`
finds only `system_account`/`system account` text in example scripts and
recorded contracts (`examples/auth-nkey/scripts/test.sh:162`,
`examples/jetstream-admin/scripts/test.sh:92`,
`examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`)
and no system-account request surface under another name. This contract
therefore pins a new surface rather than a changed behavior.

## Fixture

`NatsTest/Sys/AccountMonitor.lean` holds the 28 checks, registered in the
`Sys` group by `NatsTest/Sys.lean` and imported by `NatsTest.lean`. The
fixture is config-only: it starts no broker, opens no connection and touches
no network; the fake `Host String` values are constructed deterministically
and every reply is a literal JSON string, a bare integer string or a hand-built
`Nats.Msg`. The checks compare parsed typed records, typed `Error`/`ServerError`
constructors, `Responder` fields and the recorded `Exchange`/`CollectExchange`
values, never printed text.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash -c 'lake build nats-test && ./.lake/build/bin/nats-test'

The command builds the test executable and runs the whole `nats-test` suite;
the `Sys` group contains this scenario's 28 checks. A passing run prints each
check's line and exits 0; a failed relation prints one line naming the check
and its observation and exits non-zero.
