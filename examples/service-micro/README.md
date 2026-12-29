# Service micro protocol

A micro service answered by the core over the LeanIn transport. A service definition — name,
version, description, metadata, discovery prefix, queue group and endpoints — answers the
discovery subjects under its configured prefix (default `$SRV`) with the protocol's
JSON, and each endpoint's work is counted at handler-return timing. The definition is a
library, the server serves it, and the client discovers it from a connection of its own.

The protocol is the NATS micro ADR (ADR-32), cited in
`Nats/Service/Micro.lean`'s module documentation. The discovery prefix is
configurable (`Definition.discoveryPrefix`, default `$SRV`, used verbatim including
case), and the endpoint queue group is configurable (`Definition.queueGroup`,
default `none`): `INFO` and `STATS` report the configured group for every endpoint
and `""` when unset, and the example serving layer joins the configured group on
endpoint subjects while discovery subscriptions stay plain. A raising endpoint
handler answers with the standardized ADR-32 error headers rather than
propagating. Four implementation notes matter up front: the in-flight count sits in
the endpoint's `data` member, because ADR-32 defines no in-flight member; request
and error counters update at handler return; discovery answers exact keys only,
with no wildcard subscription; and the instance id is generated at build.

## The pieces

| file | what it is |
| --- | --- |
| `MicroService.lean` | the library `MicroService`: an echo contract, a handler on the exact subject `svc.echo`, and the default definition named `micro-example` (version `1.0.0`, default `$SRV` discovery prefix and no queue group) with one `echo` endpoint |
| `MicroServer.lean` | the `micro-server` executable: it connects to `127.0.0.1`, builds the definition with `Micro.build` and `Clock.production`, and serves the service's routing and subject list through `TransportBridge.Service.startConfigured`, with discovery subjects plain and endpoint subjects grouped when `micro.queueGroup` is `some` |
| `MicroClient.lean` | the `micro-client` executable: one connection of its own, requesting the three broker-wide `$SRV` discovery subjects and printing each answer (no custom prefix flag; default discovery behavior unchanged) |
| `TransportBridge.lean` | the LeanIn bridge: client request/subscribe/subscribeWithQueue helpers, `Service.start` and `Service.startConfigured`, and the `Responder` that owns every started route for `drain` and `nextFault` |
| `tests/MicroServiceContract.lean` | the scenario driver for SM1–SM6 and SM8–SM17 (SM7 has its own driver): the definition each one configures, the discovering/requesting clients, and the parsed relations, including the config-only scenarios |
| `tests/MicroJsonEscaping.lean` | the check behind SM7: a definition whose description, metadata and endpoint fields carry U+0008 (with the validated version `"1.2.3"`), and the `$SRV.INFO` response that must parse as JSON and round-trip every field |
| `scripts/test.sh` | the harness that builds the package, starts an isolated broker where a scenario needs one, and runs one selected driver; dispatches SM1–SM17 and enforces the `fixed`/`red` modes |

The example's Lake package is `examples-service-micro`. Its default targets are
the two executables, and it requires the core and `leanin-nats-transport` by path,
so nothing needs installing. It imports only published modules.

## Run it

A broker, from the repository root (the dev shell provides `nats-server`):

```bash
nix develop -c nats-server
```

Build and serve, from this directory (`examples/service-micro`):

```bash
nix develop -c lake build
nix develop -c ./.lake/build/bin/micro-server
# micro service serving on nats://127.0.0.1:4222; Ctrl-C to stop
```

Then discover it from another shell, over a connection of its own. The responder
subscribes on the connection that serves it, and the core asks the server not to
echo a connection's own publications, so a request published on the responder's
connection would not reach its own subscription; the client is a distinct
connection.

```bash
nix develop -c ./.lake/build/bin/micro-client
# $SRV.PING -> {"type":"io.nats.micro.v1.ping_response",...}
# $SRV.INFO -> {"type":"io.nats.micro.v1.info_response",...}
# $SRV.STATS -> {"type":"io.nats.micro.v1.stats_response",...}
```

Each line is the subject, ` -> ` and the response text. The instance `id` and
the `started` instant differ per run; the other fields are the definition's.
The example's default definition uses the `$SRV` discovery prefix and no queue
group; responses, validation, error handling and counters are described below.
Both executables take a port as their first argument, defaulting to `4222`, and
both connect to `127.0.0.1`. The client gives each request five seconds, prints
a `<5 non-text bytes>`-shaped placeholder instead of text when a payload is not
text, and exits `1` when any request was refused or went unanswered. The server
exits `1` when the definition is refused, the connection fails, serving fails,
or the connection ends with a fault, and `0` when it ends without one.

## The discovery subjects

The three verbs are answered under the definition's configured
`discoveryPrefix` — `<prefix>.PING`, `<prefix>.INFO` and `<prefix>.STATS` —
where the prefix defaults to `$SRV` and is used verbatim including case. `build`
subscribes to the nine prefixed keys (`<prefix>.VERB`, `<prefix>.VERB.<name>`
and `<prefix>.VERB.<id>` for each verb) plus the endpoint subjects. The responder
uses exact-key subscriptions and no wildcard. Reserved-subject validation uses
the configured prefix's keys, so an endpoint claiming one of them is refused.
Discovery requests are answered by separate handlers and never counted. A
discovering client requests these subjects from a connection distinct from the
responder.

## The responses

All three responses carry `type`, `name`, `id`, `version` and `metadata`, where
`metadata` is an object of string values. They are rendered as UTF-8 and
published without a header block.

| verb | type | members beyond the standard five |
| --- | --- | --- |
| `PING` | `io.nats.micro.v1.ping_response` | none: a ping deliberately has no endpoint array |
| `INFO` | `io.nats.micro.v1.info_response` | `description`, and `endpoints`: one entry per configured endpoint with `name`, the handler's own `subject`, `queue_group` and `metadata` |
| `STATS` | `io.nats.micro.v1.stats_response` | `endpoints`: one entry per configured endpoint with `name`, `subject`, `queue_group`, `num_requests`, `num_errors`, `last_error`, `processing_time`, `average_processing_time` and `data`; and `started` |

In both endpoint arrays `queue_group` is the configured `Definition.queueGroup`
(`some group`) for every endpoint entry, and `""` when unset (no default `q`).
The example serving route joins the configured group on endpoint subjects while
discovery subscriptions remain plain, so a configured group is both advertised
and actually joined on the endpoint subjects. `STATS` puts the in-flight count at
`data.in_flight`, because ADR-32 defines no in-flight member and permits an
endpoint's `data` to carry implementation-specific JSON.

`last_error` is the last raised handler error's message, and an empty string when
there has been none. Errors and processing time update at handler return:
`processing_time` is the total time spent inside the endpoint's handler,
including a failed handler's time up to its error return, and
`average_processing_time` is that total divided by `num_requests`, truncated,
and zero when no request ran. `started` is the RFC3339 UTC timestamp of the
build, at second precision.

### Error responses

A raising endpoint handler is caught by the Micro endpoint wrapper and answers
with a response carrying `formatErrorHeaders 500 <message>` — exactly
`Nats-Service-Error` bound to the handler error's message and
`Nats-Service-Error-Code` bound to `"500"`, in that order, signed decimal, with
no status line and no other fields — and an empty payload. `serviceErrorResponse`
wraps `formatErrorHeaders` in that response, and `errorResponse` builds one from
a parsed `ServiceError`. Callers therefore receive the error response headers
instead of a timeout or handler fault, and `stats.lastError` records the same
message.

`Nats.Service.parseServiceError` parses a response's optional header block into
a `ServiceError` (`code : Int`, `description : String`), accepting negative, zero
and positive signed decimal codes and ignoring unrelated fields, or a typed
`ServiceErrorParseError`: `notServiceError`, `missingCode`, `missingDescription`,
`duplicateCode`, `duplicateDescription`, `invalidCode` and
`invalidDescription`. `formatErrorHeaders` remains the single formatter for the
emitted header bytes.

## The instance identifier

A `Definition` names no instance and is immutable after `build`: `build`
generates the id once, from the monotonic clock and eight random bytes, and all
three responses report that one value. It is included in the responses and is not
a cryptographic-security promise. A change to any definition field — including
the discovery prefix or queue group — is a new definition, not a mutation of a
running one.

## The clock

`Micro.Clock` is injectable: a caller supplies the wall clock read once for
`started` and a monotonic clock read before and after each endpoint handler, so
a measured duration is a difference no wall-clock adjustment can make negative.
`Clock.production` uses the standard library's wall clock and monotonic
nanosecond counter; the scenarios that assert a time supply a scripted clock, so
their assertions are exact values rather than ranges.

## The counters

Counting happens in the instrumented endpoint handler the responder calls, at
ADR-32's handler-return timing, so a counted request is accepted work: the
runtime invokes the handler only after the session accepted the request and
scheduled its pending entry. While the handler runs, only `in_flight` is
incremented. When the handler returns, `in_flight` decrements and `num_requests`
and `processing_time` update. On an error return, the same duration and request
count are recorded, `num_errors` and `last_error` update from the handler error,
and the endpoint returns the ADR-32 error response instead of re-raising. Both
`respond` and `respondWithPublish` are wrapped through the same accounting and
error conversion, and `in_flight` decrements on both paths. Discovery requests
are answered by separate handlers and never enter an endpoint's counters.

Each endpoint owns its own counter lock, so two endpoints' handler work does not
serialize on one counter. `average_processing_time` is the total divided by
`num_requests`, truncated, and zero when the count is zero.

## When a definition is refused

`Micro.build` returns `Except BuildError Micro`. It validates in order — name,
version, discovery prefix, queue group, reserved endpoint subject, duplicate
endpoint subject — and every refusal returns before the start time is read or a
responder is created; the first four configuration refusals return before the
instance id is generated.

| error | when |
| --- | --- |
| `invalidName name` | the name is not 1–64 characters from `[A-Za-z0-9_-]` |
| `invalidVersion version` | the version is not SemVer 2.0: no leading `v`, optional prerelease/build metadata, no leading zeros in the core numbers |
| `invalidDiscoveryPrefix prefix` | the prefix is not a NATS publish subject; exact and multi-token literal prefixes are allowed, wildcard or empty tokens refused |
| `invalidQueueGroup group` | the group is not a single NATS token; empty, spaced, dotted or wildcard groups refused |
| `reservedSubject subject` | an endpoint's exact subject is one of the configured prefix's nine discovery keys, so it would shadow a protocol handler |
| `duplicateSubject subject` | two endpoints claim the same exact subject, which the subject-keyed routing cannot both answer |

Each constructor carries the offending value, and `BuildError.message` renders it
in words for a caller that reports rather than branches on it. A refused
definition starts no responder.

## The isolated scenarios

`scripts/test.sh` runs one scenario without a broker of your own: it builds the
package, starts `nats-server` on a kernel-chosen loopback port where the
scenario needs one, runs the selected driver, and removes the broker and the
harness's temporary files on exit, so a run leaves no process and no state
behind.

From the repository root:

```bash
nix develop -c bash examples/service-micro/scripts/test.sh SM1
```

| scenario | needs a broker | what a passing run shows |
| --- | --- | --- |
| SM1 | yes | a second connection's `$SRV.PING` reports the configured name, version, metadata and the build's id, and carries no `endpoints` member |
| SM2 | yes | `$SRV.INFO` reports the description and every configured endpoint, each found by name and binding its own subject, default `queue_group: ""` and metadata |
| SM3 | yes | a raising endpoint delivers the ADR-32 error headers (description bound to the handler message, code `"500"`), and then `$SRV.STATS` reports `num_requests` 1, `num_errors` 1, `last_error` the message, scripted processing and average times 1500, `data.in_flight` 0, and `started` as an instant equal to the scripted wall clock |
| SM4 | yes | while a held handler is still running, `$SRV.STATS` reports `num_requests` 0 and `data.in_flight` 1; after return the echo response arrives and `$SRV.STATS` reports `num_requests` 1, `num_errors` 0, processing and average 500, and `data.in_flight` 0 |
| SM5 | no | `build` refuses two endpoints with the same exact subject as `duplicateSubject`, carrying that subject |
| SM6 | no | `build` refuses an endpoint on `$SRV.INFO` as `reservedSubject`, carrying that subject |
| SM7 | yes | a definition whose description, metadata, endpoint name and endpoint metadata carry U+0008 (with version `"1.2.3"` validated) produces an `$SRV.INFO` response that `Lean.Json.parse` accepts and whose fields round-trip that character |
| SM8 | no | empty, overlong and out-of-charset names are refused with the `invalidName` message naming the rule; boundary-valid names build to the nine default subjects |
| SM9 | no | malformed and non-SemVer versions (including leading `v`, leading zeros and empty) are refused with the `invalidVersion` message; SemVer-valid forms build |
| SM10 | yes | configured prefix `Custom.SRV` answers prefixed `PING`/`INFO`/`STATS` with the configured identity, description, endpoints and `queue_group: ""`, while `$SRV.INFO` and lowercase `custom.srv.INFO` receive no delivered answer |
| SM11 | yes | configured queue group `some "workers"` and prefix `Custom.SRV`; `Custom.SRV.INFO` reports each endpoint's exact subject, `queue_group: "workers"` and metadata |
| SM12 | yes | the same configured service; `Custom.SRV.STATS` reports `started` as the fixed instant, endpoint subjects, `queue_group: "workers"` and `data.in_flight: 0` |
| SM13 | yes | two grouped instances built from the same definition; one `Custom.SRV.INFO` request yields exactly two replies (one per built id, order-independent), proving discovery subscriptions stay plain |
| SM14 | yes | two grouped instances with distinct gated handlers; one endpoint request enters exactly one handler and produces exactly one echoed reply, proving shared group routing |
| SM15 | yes | a grouped service endpoint competes with an independent `subscribeWithQueue` `"workers"` member; exactly one activates and the caller and observer receive exactly one tailored reply |
| SM16 | yes | a raising endpoint request settles with a delivered response whose header block has no status line, exactly the two ADR-32 error fields binding the handler message and `"500"`, and an empty payload |
| SM17 | no | pure `parseServiceError`: positive blocks parse to the exact code and description (including negative and zero codes, empty, JSON-bearing and UTF-8 descriptions, with an extra field ignored), and each malformed block returns its exact typed refusal |

SM1–SM4, SM7 and SM10–SM16 start an isolated broker; SM5, SM6, SM8, SM9 and
SM17 run configuration or parser calls only. U+0008 is the case SM7 exists for
because JSON writes it as the four hex digits of `\u0008`; an escape carrying only
two digits is not JSON at all. SM7 keeps U+0008 on description, metadata and
endpoint fields while the version is `"1.2.3"` because `Micro.build` validates
the name and version.

The harness serves the contract fixture's own definition in-process by default
(`fixed`, the default mode). `red` takes no fixture definition: it requires
`MICRO_SERVICE_EXTERNAL_RESPONDER` to name an executable, starts it on the
broker's port, and runs only the client, so the same scenario bytes observe that
responder. The executable receives the port as its first argument and reports
readiness with the word `serving` on standard output. Only SM1–SM4, SM10 and
SM16 take a `red` route; SM11–SM15 are fixed-only new-surface configured-route
scenarios and `red` exits `2`; SM5, SM6, SM8 and SM9 configure definitions, SM17
parses headers, and SM7 serves the escaping definition it builds.

A run without the selected driver fails rather than reporting a build-only
success, and a selector outside `SM1`–`SM17` or an unexpected mode exits `2`
before anything is built.

## Deferred to ADR-32 part B (decision record)

This repository implements the wire-conformance part A of ADR-32. Four areas
remain deferred to part B, none of them offered or advertised here:

1. **Dynamic groups and endpoints.** No add, remove or update of groups or
   endpoints after `Micro.build`. The `Definition` is immutable, and a changed
   service is a new definition and build (a new id and start). Part A fixes the
   discovery prefix, queue group and endpoints at build.
2. **Stats reset.** No reset or counter-clear operation. Endpoint counters and
   timings accumulate from build; a new build or process is the only reset.
3. **Custom stats API/data.** No custom stats schema, callback or user-defined
   `data` beyond the implementation's `data.in_flight`. `INFO` and `STATS`
   expose only the ADR-32 standard fields plus that in-flight member.
4. **Broader mutable lifecycle.** No runtime drain, restart, reconfigure or
   shutdown control on `Micro`. Serving lifecycle stays with the example
   responder and transport and is not part of part A.

The rationale is that part A is wire conformance of the existing immutable
definition/build model: keeping the definition immutable and the serving
lifecycle in the transport/example avoids an unowned transport change and keeps
stats deterministic. Part A's guarantees are kept: build validation and typed
refusals before the start time is read or a responder starts, configured prefix
and queue group reflected in the discovery subjects and `INFO`/`STATS`, plain
discovery versus grouped endpoint routing in the example serving layer,
standardized ADR-32 error response headers, typed parsing, and handler-return
counters. No part-B API is added.

## Scope of the evidence

The discovery responses, build validation and refusals, error responses, typed
parser and counters are established by the 17 scenarios above (SM1–SM17), not by
a theorem: the module states no gated result, and the axiom gate registers
nothing from it. The broker-backed scenarios are SM1–SM4, SM7 and SM10–SM16
against one local loopback `nats-server` (the contract files name v2.15.3);
SM5 and SM6 are configuration-only, and SM8, SM9 and SM17 are pure
configuration/parser scenarios. They are observations of that build on a
loopback listener started for the run: they say what that build did in those
runs, not what another broker version, a cluster, a proxy or a non-loopback
listener will do. No rate is measured. The scenario contract files under `tests/`
state each observation and why it is the one worth making.

The module is part of the core package but is not imported by `Nats.lean`, so
the library's root import graph is unchanged; importing `Nats.Service.Micro` is
what adds the discovery layer. It imports the pure responder session, not a
connection or a transport, and the clock and counter effects are the caller's
`IO`.

## See also

- `Nats/Service/Micro.lean` for the definition, the encoders, the counters and
  `build`.
- `Nats/Service/Session.lean` for the exact-key responder session the service
  routing comes from, and `Nats/Service/Handler.lean` for the contract, handler,
  typed answer, `formatErrorHeaders`, the typed service-error parser
  `parseServiceError` and the `serviceErrorResponse`/`errorResponse` helpers.
- `packages/transport-leanin/NatsTransport/LeanIn/Service.lean` for the LeanIn
  serving loop and `Responder.drain`, and `TransportBridge.lean`'s
  `Service.startConfigured` for the discovery-plain/endpoint-grouped split.
- `tests/SM1-micro-ping.contract.md` through
  `tests/SM17-micro-service-error-parser.contract.md` for the scenario
  contracts, and `tests/MicroJsonEscaping.lean` for the escaping check's own
  description (SM7 is documented by that driver rather than a separate contract
  markdown).
- `examples/echo/README.md` for the smaller service example these endpoints are
  written like.
- `## Deferred to ADR-32 part B (decision record)` above for the four deferred
  areas and what part A keeps.
