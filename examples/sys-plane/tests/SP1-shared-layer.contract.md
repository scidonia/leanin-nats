# The shared system-plane layer decodes strictly, refuses declared non-system contexts and collects partial broadcast replies

### SP1 — The shared system-plane layer decodes strictly, refuses declared non-system contexts and collects partial broadcast replies

- **Actor:** a Lean application using the public `Nats.Sys` shared layer through
  the `NatsTest.Sys.Common` checks.
- **Boundary:** the public `Nats.Sys` API — the `ServerInfo`, `ServerID`,
  `DataStats` and `MsgBytes` decoders, `decodeEnvelope` and `requireToken`, the
  `Context.requireSystem` and `Client.requireSystem` guards, and the
  `Client.requestRaw`, `Client.requestJson`, `Client.broadcast` and
  `Client.broadcastRaw` operations — over deterministic fake `Host String`
  values that record every `Exchange` and `CollectExchange` and return canned
  replies or fail at the transport. No broker, socket, clock or file is
  involved, and this scenario makes no claim about a live server route.
- **Given:** fake hosts whose `request` and `collect` callbacks return scripted
  `Nats.RequestResult` values, status-503 header replies, enveloped `ServerID`
  replies, server-error envelopes, malformed replies, or transport errors
  `"socket down"` / `"link down"`; literal server-shaped JSON derived from the
  nats-server v2.15.3 `server/events.go` and `server/jetstream_errors.go`
  structures — a complete `ServerInfo` with every optional member and an
  unknown member, a minimal `ServerInfo`, a `ServerID` with an unknown member,
  `DataStats`/`MsgBytes`, success and error envelopes; client contexts
  `.systemAccount "SYS"`, `.account "APP"` and `.unspecified`; request deadline
  `4321` and bounded collection windows `750`, `900`, `1234` and `700` ms.
- **When:** each check in `NatsTest.Sys.Common.run` runs once in the same
  `nats-test` invocation: decoding the literal documents, invoking the client
  over the fake hosts and invoking the context guards.
- **Then:** the strict decoders bind every modeled field to its literal — the
  complete `ServerInfo` decodes to its exact record, the minimal one defaults
  absent optionals to `none`/empty, and the `ServerID` with an unknown member
  decodes to its exact `{name, host, id}`; removing each of the eight required
  `ServerInfo` members or each of the three `ServerID` members is refused, as
  are malformed and non-object documents, wrong-typed modelled members and
  present `null` optionals (including negative `flags`/`seq`); `DataStats`
  decodes its exact counters and optional gateway/route/leaf breakdowns,
  preserves a signed negative `msgs`, and refuses missing, wrong-typed or
  `null` required counters and breakdowns; `MsgBytes` is equally strict; and
  unknown object members are ignored at every level. A present `error` member
  of an envelope is decoded strictly to the whole `ServerError` and decides
  `.serverError` before `server` or `data` are read, even when `data` is
  malformed or `server`/`data` are absent; a success requires both a strictly
  decoded `server` and a present, typed `data`, while a missing or wrongly
  typed `server`/`data`, a malformed `error` member (non-object, `null`,
  missing `code`, non-integer `code`) and a non-object document are refused.
  `requireToken` returns `N1` and `APP_1-eu` unchanged and refuses empty,
  dotted, whitespace-carrying, wildcard and newline components with the
  component label and offending value named; `requestRaw` on unpublishable
  subjects returns `invalidRequest` before the host records any exchange and
  `broadcast` does so before any collection, while each valid control records
  exactly one exchange or collection. `.account "APP"` is refused with
  `permissionDenied` naming `APP` at both `Context.requireSystem` and
  `Client.requireSystem`; `.systemAccount "SYS"` and `.unspecified` proceed; an
  account-context broadcast is `permissionDenied` before any collection while
  the same client's single request still exchanges once on an account-imported
  subject; and unspecified and system-account clients reach the collection host
  with the window (`700`) and decode the responder `serverId == "N1"`,
  `response.id == "D1"`. One request binds the exact subject
  `$SYS.REQ.SERVER.PING.VARZ`, the compressed body `{"a":1}`, the client
  deadline `4321` and the parsed reply; `timeout`, `noResponders`, `closed`
  with no cause, `closed` with cause `"drain"`, `transport "socket down"` and a
  delivered reply keep their exact typed outcomes and recorded exchange count.
  A non-UTF-8, non-JSON, empty or truncated reply to `requestJson` is
  `malformed` with a non-empty message while a valid JSON reply parses. A
  broadcast of two replies returns both `Responder`s in delivery order,
  binding each `serverId` to its decoded `ServerID`, from one collection on
  `$SYS.REQ.SERVER.PING.IDZ` with body `{}`, `timeoutMs == 750` equal to the
  collection window and `stopOnEmpty == false`. Zero replies yield
  `collectionTimeout 900` while the one-reply control succeeds; a single
  status-503 reply yields `noResponders` while a normal reply decodes; a
  server-error reply after a decoded reply fails with the whole
  `ServerError {code := 500, err_code := some 3, description := some "boom"}`
  and a bare error envelope with `ServerError {code := 400}`, while a
  two-reply control succeeds; a wrong-typed-data reply, non-JSON reply,
  non-object reply or malformed-error reply is `malformed` naming the
  responder (`N2`/`N3`) or position (`reply 0`) and the failed shape, while a
  valid control decodes; a collection transport failure stays
  `transport "link down"` while a delivered control succeeds; and an
  unpublishable broadcast subject is `invalidRequest` with zero collections
  while the valid control collects once.

**Why:** the system plane is the operator surface of a NATS server, so a
decoder that defaults a missing required member, accepts a wrong type or lets a
present `error` be overridden by `data` would misreport server state; the
typed error constructors, context refusal and bounded broadcast window are what
let a caller distinguish an invalid subject, a refused non-system context, a
transport failure, a request timeout, a zero-reply collection window, a server
error and an undecodable reply without inspecting message text. Binding the
decoded records, responder ids, exact exchange subject/body/window and typed
error fields prevents an echo or token-presence check from passing while the
relations are wrong.

**Base state (new surface):** at commit `22a05f5` the repository has no
`Nats/Sys` tree, no `Nats.Sys` module, no `$SYS.REQ` typed surface and no
`examples/sys-plane` directory: `git ls-tree -r --name-only 22a05f5 -- Nats/Sys
examples/sys-plane NatsTest/Sys` is empty, `git cat-file -e
22a05f5:Nats/Sys/Common.lean` and `22a05f5:examples/sys-plane` both fail, and
`git grep -nE 'Nats\.Sys|\$SYS\.REQ' 22a05f5 -- Nats packages NatsTest examples`
exits 1 with no matches. The same grep detector at `22a05f5` finds the existing
analogues `Nats/JetStream/Admin/Client.lean:75` (`structure Host`), `:110`
(`inductive Error`) and `packages/transport-leanin/NatsTransport/LeanIn/Client.lean:462`
(`def request`) and `:533` (`def fetch`). The equivalent-exposure check
`git grep -nE 'REQ\.(SERVER|ACCOUNT|CLAIMS|USER)|system_account|system account|Sys\.Client|SysPlane' 22a05f5 -- Nats packages NatsTest examples`
finds only `system_account`/`system account` text in example scripts and
recorded contracts (`examples/auth-nkey/scripts/test.sh:162`,
`examples/jetstream-admin/scripts/test.sh:92`,
`examples/jetstream-admin/tests/AD14-jetstream-admin-account-prefix-remap.contract.md:15`)
and no system-account request surface under another name. This contract
therefore pins a new surface rather than a changed behavior.

## Fixture

`NatsTest/Sys/Common.lean` holds the checks, registered in the `Sys` group by
`NatsTest/Sys.lean` and `NatsTest/Main.lean` and imported by `NatsTest.lean`.
The fixture is config-only: it starts no broker, opens no connection and
touches no network; the fake `Host String` values are constructed
deterministically and every reply is a literal JSON string or a hand-built
`Nats.Msg`. The checks compare parsed typed records, typed `Error`/`ServerError`
constructors, `Responder` fields and the recorded `Exchange`/`CollectExchange`
values, never printed text.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash -c 'lake build nats-test && ./.lake/build/bin/nats-test'

The command builds the test executable and runs the whole `nats-test` suite;
the `Sys` group contains this scenario's 23 checks. A passing run prints each
check's line and exits 0; a failed relation prints one line naming the check
and its observation and exits non-zero.
