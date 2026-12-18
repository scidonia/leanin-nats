# Service micro protocol

A micro service answered by the core over the LeanIn transport. A service definition — name,
version, description, metadata and endpoints — answers the discovery subjects
`$SRV.PING`, `$SRV.INFO` and `$SRV.STATS` with the protocol's JSON, and each
endpoint's work is counted. The definition is a library, the server serves it,
and the client discovers it from a connection of its own.

The protocol is the NATS micro ADR (ADR-32), cited in
`Nats/Service/Micro.lean`'s module documentation. Three implementation notes
matter up front: an endpoint reports an empty `queue_group`, because the
exact-key responder runtime exposes no queue-group argument; the in-flight count
sits in the endpoint's `data` member, because ADR-32 defines no in-flight
member; and discovery answers exact keys only, with no wildcard subscription.

## The pieces

| file | what it is |
| --- | --- |
| `MicroService.lean` | the library `MicroService`: an echo contract, a handler on the exact subject `svc.echo`, and the definition named `micro-example` with one `echo` endpoint |
| `MicroServer.lean` | the `micro-server` executable: it connects to `127.0.0.1`, builds the definition with `Micro.build`, and serves the service's routing and subject list |
| `MicroClient.lean` | the `micro-client` executable: one connection of its own, requesting the three broker-wide discovery subjects and printing each answer |
| `tests/MicroServiceContract.lean` | the scenario driver for SM1–SM6: the definition each one configures, the discovering client, and the parsed relations |
| `tests/MicroJsonEscaping.lean` | the check behind SM7: a definition whose fields carry U+0008, and the `$SRV.INFO` response that must parse as JSON and round-trip every field |
| `scripts/test.sh` | the harness that builds the package, starts an isolated broker where a scenario needs one, and runs one selected driver |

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
Both executables take a port as their first argument, defaulting to `4222`, and
both connect to `127.0.0.1`. The client gives each request five seconds, prints
a `<5 non-text bytes>`-shaped placeholder instead of text when a payload is not
text, and exits `1` when any request was refused or went unanswered. The server
exits `1` when the definition is refused, the connection fails, serving fails,
or the connection ends with a fault, and `0` when it ends without one.

## The discovery subjects

Each verb is answered at its root subject: `$SRV.PING`, `$SRV.INFO`, and
`$SRV.STATS`. The responder uses exact-key subscriptions and no wildcard. A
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

In both endpoint arrays `queue_group` is the empty string: the exact-key
responder runtime exposes no queue-group argument, so the endpoint is served on
a single subscription and advertising a group the responder does not join would
be a routing claim it does not make. `STATS` puts the in-flight count at
`data.in_flight`, because ADR-32 defines no in-flight member and permits an
endpoint's `data` to carry implementation-specific JSON.

`last_error` is the last raised handler exception's message, and an empty
string when there has been none. The two timings are nanoseconds:
`processing_time` is the total time spent inside the endpoint's handler,
including a failed handler's time up to its raise, and
`average_processing_time` is that total divided by `num_requests`, truncated,
and zero when no request ran. `started` is the RFC3339 UTC timestamp of the
build, at second precision.

## The instance identifier

A `Definition` names no instance: `build` generates the id once, from the
monotonic clock and eight random bytes, and all three responses report that one
value. It is included in the responses and is not a cryptographic-security
promise. A change to any definition field is a new definition, not a mutation of
a running one.

## The clock

`Micro.Clock` is injectable: a caller supplies the wall clock read once for
`started` and a monotonic clock read before and after each endpoint handler, so
a measured duration is a difference no wall-clock adjustment can make negative.
`Clock.production` uses the standard library's wall clock and monotonic
nanosecond counter; the scenarios that assert a time supply a scripted clock, so
their assertions are exact values rather than ranges.

## The counters

Counting happens in the endpoint handler the responder calls, so a counted
request is accepted work: the runtime invokes the handler only after the session
accepted the request and scheduled its pending entry. The request count and the
in-flight increment happen before the handler runs; the in-flight decrement and
the duration happen after it returns or raises. A handler that raises is counted
as an error with its message and the exception is re-raised, so the runtime's
own fault path still reports it and releases the pending entry.

Each endpoint owns its own counter lock, so two endpoints' handler work does not
serialize on one counter. Discovery requests are answered by separate handlers
and never enter an endpoint's counters.

## When a definition is refused

`Micro.build` returns `Except BuildError Micro`. Before it reads the start time,
it refuses two endpoint sets, in this order:

| error | when |
| --- | --- |
| `reservedSubject subject` | an endpoint's exact subject is one of the discovery keys this build generates, so it would shadow a protocol handler |
| `duplicateSubject subject` | two endpoints claim the same exact subject, which the subject-keyed routing cannot both answer |

Each constructor carries the offending subject, and `BuildError.message` renders
it in words for a caller that reports rather than branches on it. A refused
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
| SM2 | yes | `$SRV.INFO` reports the description and every configured endpoint, each found by name and binding its own subject, empty queue group and metadata |
| SM3 | yes | after one invocation fed through the runtime, `$SRV.STATS` reports the request and error counts, the error's own message, the scripted processing and average times, `data.in_flight` 0, and `started` as an instant equal to the scripted wall clock |
| SM4 | yes | while a held handler is still running, `$SRV.STATS` reports `num_requests` 1 and `data.in_flight` 1, so in-flight work is observed rather than inferred |
| SM5 | no | `build` refuses two endpoints with the same exact subject as `duplicateSubject`, carrying that subject |
| SM6 | no | `build` refuses an endpoint on `$SRV.INFO` as `reservedSubject`, carrying that subject |
| SM7 | yes | a definition whose version, description, metadata, endpoint name and endpoint metadata carry U+0008 produces an `$SRV.INFO` response that `Lean.Json.parse` accepts and whose fields round-trip that character |

SM1–SM4 and SM7 start an isolated broker; SM5 and SM6 call the configuration
API only. U+0008 is the case SM7 exists for because JSON writes it as the four
hex digits of `\u0008`; an escape carrying only two digits is not JSON at all.

The harness serves the contract fixture's own definition in-process by default
(`fixed`, the default mode). `red` takes no fixture definition: it requires
`MICRO_SERVICE_EXTERNAL_RESPONDER` to name an executable, starts it on the
broker's port, and runs only the discovering client, so the same scenario bytes
observe that responder. The executable receives the port as its first argument
and reports readiness with the word `serving` on standard output. Only SM1–SM4
take a mode; SM5, SM6 and SM7 serve or configure the definition they build.

A run without the selected driver fails rather than reporting a build-only
success, and a selector outside `SM1`–`SM7` or an unexpected mode exits `2`
before anything is built.

## Scope of the evidence

The discovery responses and the counters are established by the scenarios
above, not by a theorem: the module states no gated result, and the axiom gate
registers nothing from it. The scenarios are observations of one local
`nats-server` (the contract files name v2.15.3) on a loopback listener started
for the run: they say what that build did in those runs, not what another broker
version, a cluster, a proxy or a non-loopback listener will do. No rate is
measured. The scenario contract files under `tests/` state each observation and
why it is the one worth making.

The module is part of the core package but is not imported by `Nats.lean`, so
the library's root import graph is unchanged; importing `Nats.Service.Micro` is
what adds the discovery layer. It imports the pure responder session, not a
connection or a transport, and the clock and counter effects are the caller's
`IO`.

## See also

- `Nats/Service/Micro.lean` for the definition, the encoders, the counters and
  `build`.
- `Nats/Service/Session.lean` for the exact-key responder session the service
  routing comes from, and `Nats/Service/Handler.lean` for the contract, handler
  and typed answer the endpoints are written with.
- `packages/transport-leanin/NatsTransport/LeanIn/Service.lean` for the LeanIn
  serving loop and `Responder.drain`.
- `tests/SM1-micro-ping.contract.md` through
  `tests/SM6-micro-reserved-subject.contract.md` for the scenario contracts,
  and `tests/MicroJsonEscaping.lean` for the escaping check's own description.
- `examples/echo/README.md` for the smaller service example these endpoints are
  written like.
