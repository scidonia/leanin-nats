# The server monitoring endpoints encode exact option bodies and decode strict bare and enveloped replies

### SP2 — The server monitoring endpoints encode exact option bodies and decode strict bare and enveloped replies

- **Actor:** a Lean application using the public `Nats.Sys.Server` surface
  through the `NatsTest.Sys.ServerMonitor` checks.
- **Boundary:** the public `Nats.Sys.Server` API — the `ServerEndpoint` wire
  names, broadcast, legacy and targeted subject builders, every endpoint's
  option record and `toJson` writer, every response record and decoder, and
  the broadcast and targeted request helpers (`serverBroadcastIdz`,
  `serverTargetIdz`, `serverBroadcastStatsz`, `serverBroadcastLegacyStatsz`,
  `serverTargetStatsz`, and the `serverBroadcast*`/`serverTarget*` helpers for
  the thirteen enveloped endpoints) — over deterministic fake `Host String`
  values that record every `Exchange` and `CollectExchange` and return canned
  `Nats.RequestResult` values or message arrays. No broker, socket, clock or
  file is involved, and this scenario makes no claim about a live server
  route.
- **Given:** fake hosts whose `request` and `collect` callbacks return
  scripted replies, enveloped and bare server replies, status-503 header
  replies, server-error envelopes, malformed replies, or request timeouts;
  literal server-shaped JSON derived from the nats-server v2.15.3
  `server/events.go`, `server/monitor.go` and `server/monitor_sort_opts.go`
  structures, each carrying unmodelled `future` or other unknown members;
  client contexts `.systemAccount "SYS"`, `.account "APP"` and
  `.unspecified`; request deadlines of `4321` ms and bounded collection
  windows of `750`, `900`, `500` and `600` ms.
- **When:** each check in `NatsTest.Sys.ServerMonitor.run` runs once in the
  same `nats-test` invocation: building subjects and option bodies, decoding
  literal replies and invoking the broadcast and targeted helpers over the
  fake hosts.
- **Then:** the endpoint names and subjects are bound exactly — all fifteen
  `ServerEndpoint` constructors report their wire name, round-trip through
  `ofWire?`, are listed by `ServerEndpoint.all`, and build the broadcast
  subject `$SYS.REQ.SERVER.PING.<WIRE>`; `legacyStatszSubject` is
  `$SYS.REQ.SERVER.PING` and differs from `$SYS.REQ.SERVER.PING.STATSZ`;
  unknown and lower-case wire names map to `none`; `targetedSubject?` builds
  `$SYS.REQ.SERVER.N1.<WIRE>` for every endpoint and refuses empty, dotted,
  whitespace-carrying, wildcard, `.` and newline server ids naming the
  `server id` label and the offending value, while `APP_1-eu` builds
  `$SYS.REQ.SERVER.APP_1-eu.JSZ`. Every option record encodes its exact wire
  keys and omits unset members, writing `{}` when empty: the shared
  `EventFilterOptions` (empty, partial, and full with `exact_match`, `tags`
  and `domain`), `StatszEventOptions` wrapping it, the fourteen `ConnSort`
  strings and `ConnState` numbers `0`/`1`/`2`, and the `Subsz`, `Connz`,
  `Routez`, `Gatewayz`, `Leafz`, `Accountz`, `JSz`, `Healthz`, `Ipqueuesz`,
  `Raftz` and `Profilez` bodies — including `HEALTHZ`'s hyphenated
  `js-enabled`, `js-enabled-only`, `js-server-only`, `js-meta-only` and
  `leaf-remotes-connected` keys, `CONNZ`'s sort string and numeric `state`,
  `JSZ`'s account/streams/consumer/config/leader/paging/Raft filters,
  `Profilez`'s omitted zero `debug` and unset `duration`, and its integer
  nanosecond duration when set. Every response fixture decodes to its exact
  typed record with unknown members ignored: the bare `STATSZ`
  `ServerStatsMsg` with required `server` and `statsz`, `ServerStats` with
  its required counters and options and nested `SlowConsumersStats`,
  `RouteStat` and `GatewayStat`; `Varz` with its required core and optional
  `git_commit`, `system_account`, `tags`, `metadata`, `connect_urls`,
  `ws_connect_urls` and `jetstream` while unmodelled `cluster`,
  `http_req_stats` and other members are ignored; `Subsz` with required
  `num_subscriptions`, pagination and optional `SubDetail` list while the
  other embedded sublist counters are ignored; `Connz` and `ConnInfo`
  (including JSON `type` bound to `client_type` and typed `ProxyInfo`);
  `Routez`, `RouteInfo` and `SubjectPermission`; `Gatewayz` with typed
  identity and raw `outbound_gateways`/`inbound_gateways` objects; `Leafz`
  and `LeafInfo`; `Accountz` and `AccountInfo`; `JSInfo`, `JetStreamStats`,
  `JetStreamAPIStats` and `AccountDetail` (whose unmodelled `stream_detail`,
  `accounts` and `ha_assets` are ignored); `HealthStatus` and `HealthzError`
  with a string `type` that accepts a newer kind; `ExpvarzStatus` with a
  required object `memstats` and array `cmdline`; `IpqueueszStatus` decoding
  its queue map in deterministic key order with unknown entry members
  ignored; `RaftzStatus` decoding its nested account/group map with empty
  account maps allowed and raw `wal`, `wal_error` and `peers`; and
  `ProfilezStatus` accepting a string or `null` profile with a required
  string `error`. In every strict decode check removing each required member
  is refused naming that member, removing every optional member produces the
  expected minimal record with each optional defaulted, and replacing each
  modelled member with a wrong-typed or present-`null` value is refused
  naming it, with the complete fixture as the same-run control; nested
  malformed elements are refused; non-object documents are refused; and a
  separate check distinguishes malformed JSON and non-object replies from a
  missing member on `Varz` (truncated and non-JSON refused without the
  missing-member wording, non-object naming JSON object, missing
  `server_id` naming `has no member server_id`, wrong-typed `port` naming
  member `port`, and the complete fixture decoding). The bare and enveloped
  shapes stay distinct: broadcast `IDZ` decodes bare `ServerID` replies in
  delivery order with the reply's own `id` as the responder id and refuses an
  enveloped reply naming responder `N1`; targeted `IDZ` sends `{}` and
  decodes the bare record while refusing an enveloped reply and a wrong-typed
  `name`; `STATSZ` decodes the bare `ServerStatsMsg` on both
  `$SYS.REQ.SERVER.PING.STATSZ` and the legacy `$SYS.REQ.SERVER.PING`,
  refuses an enveloped success reply naming the responder and `statsz`, and
  classifies a present `error` member first — including an error envelope
  with an empty `server` object — to the exact whole typed `ServerError`, while
  a malformed `error` member and non-JSON reply are refused. Broadcast and
  targeted exchanges are bound to the recorded request: a broadcast `VARZ`
  returns both partial responders in delivery order binding each responder's
  `serverId` (`N1`, `N2`) to its exact `Varz`, from one collection on
  `$SYS.REQ.SERVER.PING.VARZ` with body `{}`, `timeoutMs == 750` equal to the
  collection window and `stopOnEmpty == false`; zero replies yield
  `collectionTimeout 900`, a single 503 reply yields `noResponders`, a server
  error reply yields the exact `ServerError {code := 500, err_code := some 3,
  description := some "boom"}`, a malformed reply is refused naming responder
  `N2` and member `server_id`, and a valid control succeeds; targeted `VARZ`
  sends `$SYS.REQ.SERVER.N1.VARZ` with the parsed filter body
  `{"server_name":"S1","cluster":"C1","exact_match":true}` and deadline
  `4321`, decodes the exact `Varz`, maps a server error envelope to its exact
  `ServerError`, refuses an invalid server id as `invalidRequest` before any
  exchange while leaving the recorded exchange count unchanged, maps an
  unknown server id's request timeout to `.timeout`, and refuses a non-JSON
  reply as `.malformed` with a non-empty message; a `.account "APP"` context
  is refused as `permissionDenied` naming `APP` at every broadcast and
  targeted helper family (including an invalid server id tried with that
  context) with zero collections and zero exchanges, while `.systemAccount`
  and `.unspecified` contexts proceed. Finally, every enveloped broadcast
  helper (`VARZ`, `SUBSZ`, `CONNZ`, `ROUTEZ`, `GATEWAYZ`, `LEAFZ`,
  `ACCOUNTZ`, `JSZ`, `HEALTHZ`, `EXPVARZ`, `IPQUEUESZ`, `RAFTZ`,
  `PROFILEZ`) is checked to address its own `broadcastSubject` with body `{}`,
  window `750` and `stopOnEmpty == false` and decode a reply, and every
  enveloped targeted helper is checked to address
  `$SYS.REQ.SERVER.N9.<WIRE>` with body `{}` and deadline `4321` and decode
  its reply.

**Why:** the server monitoring endpoints are the read surface an operator uses
to identify a running server and inspect its connections, subscriptions,
JetStream and Raft state, health and profiles. A decoder that defaults a
missing required member, accepts a wrong type or present `null`, or mistakes a
bare `IDZ`/`STATSZ` reply for the `ServerAPIResponse` envelope (or the reverse)
would misreport server state; an option writer that emits unset members or
misspells the server's hyphenated or numeric keys would change the server's
answer; and a broadcast helper that routed to another endpoint, dropped a
partial responder or failed to name the failing responder would hide which
server answered badly. Binding the parsed typed records, the exact recorded
subjects, bodies, deadlines and windows, and the whole typed error fields
prevents a token-presence check from passing while those relations are wrong.

**Base state (new surface):** at commit `22a05f5` the repository has no
`Nats/Sys` tree, no `Nats.Sys` module, no `$SYS.REQ` typed surface and no
`examples/sys-plane` directory: `git ls-tree -r --name-only 22a05f5 -- Nats/Sys
examples/sys-plane NatsTest/Sys` is empty, `git cat-file -e
22a05f5:Nats/Sys/Common.lean` and `22a05f5:examples/sys-plane` both fail, and
`git grep -nE 'Nats\.Sys|\$SYS\.REQ' 22a05f5 -- Nats packages NatsTest examples`
exits 1 with no matches. The same grep detector at `22a05f5` finds the existing
analogues `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
(`inductive Error`), `:146` (`private def request`) and `:171`
(`private def requestJson`), and
`packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462` (`def
request`) and `:533` (`def fetch`). The equivalent-exposure check
`git grep -nE 'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system account|Sys\.Client|SysPlane' 22a05f5 -- Nats packages NatsTest examples`
finds only `system_account`/`system account` text in example scripts and
recorded contracts (`examples/auth-nkey/scripts/test.sh:162`,
`examples/jetstream-admin/scripts/test.sh:92`,
`examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`)
and no system-account request surface under another name. This contract
therefore pins a new surface rather than a changed behavior.

## Fixture

`NatsTest/Sys/ServerMonitor.lean` holds the 44 checks, registered in the
`Sys` group by `NatsTest/Sys.lean` and imported by `NatsTest.lean`. The
fixture is config-only: it starts no broker, opens no connection and touches
no network; the fake `Host String` values are constructed deterministically
and every reply is a literal JSON string or a hand-built `Nats.Msg`. The
checks compare parsed typed records, typed `Error`/`ServerError` constructors,
`Responder` fields and the recorded `Exchange`/`CollectExchange` values, never
printed text.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash -c 'lake build nats-test && ./.lake/build/bin/nats-test'

The command builds the test executable and runs the whole `nats-test` suite;
the `Sys` group contains this scenario's 44 checks. A passing run prints each
check's line and exits 0; a failed relation prints one line naming the check
and its observation and exits non-zero.
