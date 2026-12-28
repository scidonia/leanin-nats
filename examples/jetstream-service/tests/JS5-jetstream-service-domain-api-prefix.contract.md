## JS5 — A domain-configured LeanIn bridge and service setup address their JetStream API and fetch requests under `$JS.JS5DOM.API`, in-process push and pull service bindings answer on the payload inboxes and settle on each delivery's exact raw acknowledgement reply, a same-run default-prefix fetch uses `$JS.API`, and data, delivery and acknowledgement handling stay unchanged

- **Actor:** a Lean application invoking the example's bridge and public
  service libraries — `TransportBridge.start` with `apiPrefix` configured from
  `ApiPrefix.ofDomain? "JS5DOM"`, `JetStreamService.ensureStream`,
  `JetStreamService.ensurePushConsumer`, `JetStreamService.ensurePullConsumer`
  with that prefix, and in-process `Nats.JetStream.Service.run` bindings over
  `JetStreamService.pushOps` and `JetStreamService.pullOps` — then a same-run
  default-prefix bridge client (`TransportBridge.start` with no `apiPrefix`
  field, so `ApiPrefix.default`) invoking `TransportBridge.Client.fetch` on the
  existing pull consumer — through the public route
  `bash examples/jetstream-service/scripts/test.sh JS5`.
- **Boundary:** the live broker's `-DV` protocol trace and the public service
  binding, caller and transport outcomes. The configured clients and the
  default-prefix control each open their own LeanIn connection to the
  script-started, isolated, loopback-only `nats-server v2.15.3` (fresh
  kernel-chosen port, temporary store, `jetstream { domain: JS5DOM }`
  configuration, and temporary trace log under the script's exit trap). The
  trace records the exact inbound `PUB`/`HPUB` request subjects and reply
  inboxes and the outbound `MSG`/`HMSG` deliveries on each connection. No other
  network, mock broker, clock, or filesystem outside the temporary run
  directory is used.
- **Given:** the domain-configured broker with `-DV`, whose log path the script
  passes in `NATS_JETSTREAM_SERVICE_BROKER_LOG`; a configured setup bridge
  client with `inboxId := "js5setup"` and `apiPrefix := "$JS.JS5DOM.API"`; a
  configured push binding client with `inboxId := "js5push"` and the same
  `apiPrefix`; a configured pull binding client with `inboxId := "js5pull"` and
  the same `apiPrefix`; an observer client with `inboxId := "js5observe"`; a
  default-prefix control client with `inboxId := "js5default"` and
  `ApiPrefix.default` (`$JS.API`); the example's own stream `SERVICE` and
  durable consumers `push-worker` and `pull-worker` ensured with the domain
  prefix on a fresh store; push work body `"JS5 distinctive push body 4c2a"`
  with application inbox `"_INBOX.js5.push.answer"`; pull work body
  `"JS5 distinctive pull body 8e17"` with application inbox
  `"_INBOX.js5.pull.answer"`; the configured push binding's handler composing
  `push:<body>` and the configured pull binding's handler composing
  `pull:<body>`; the pull binding's configured window `JetStreamService.pullWindow`
  (`1`) and a 5000 ms deadline horizon; exact configured API subjects
  `$JS.JS5DOM.API.STREAM.INFO.SERVICE`,
  `$JS.JS5DOM.API.STREAM.CREATE.SERVICE`,
  `$JS.JS5DOM.API.CONSUMER.INFO.SERVICE.push-worker`,
  `$JS.JS5DOM.API.CONSUMER.CREATE.SERVICE.push-worker`,
  `$JS.JS5DOM.API.CONSUMER.INFO.SERVICE.pull-worker`,
  `$JS.JS5DOM.API.CONSUMER.CREATE.SERVICE.pull-worker` and
  `$JS.JS5DOM.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`; the configured pull
  binding's first fetch reply inbox `FETCH.js5pull.0`; the default-prefix
  control's fetch subject `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` and
  reply inbox `FETCH.js5default.0`; data subjects `service.work.push` and
  `service.work.pull` and push delivery subject `service.deliver.push`.
- **When:** (1) The configured setup client ensures the `SERVICE` stream and
  both durable consumers with the domain prefix, then closes; its connection is
  closed. (2) The observer client subscribes the two application inboxes and
  flushes once. (3) The configured push binding runs `Nats.JetStream.Service.run`
  in push mode over `JetStreamService.pushOps` on its own connection; the
  driver reads the push connection from the trace's subscription on
  `service.deliver.push`, publishes the push work item on `service.work.push`,
  waits for the push relations, closes the push client, and awaits the run.
  (4) The configured pull binding runs `Nats.JetStream.Service.run` in pull
  mode over `JetStreamService.pullOps` with the configured window and horizon on
  its own connection; the driver reads the pull connection from its first
  fetch request on `$JS.JS5DOM.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`,
  publishes the pull work item on `service.work.pull`, waits for the pull
  relations, closes the pull client, and awaits the run. (5) The observer is
  closed. (6) The default-prefix control client fetches on the existing pull
  consumer using the parsed request body the configured pull binding's first
  fetch sent; it is closed. (7) The driver reads the broker's `-DV` trace from
  `NATS_JETSTREAM_SERVICE_BROKER_LOG` and checks every relation.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  JS5 property. Every live outcome is matched on the parsed typed constructors
  and their structured fields, and every trace relation parses connection ids,
  `PUB`/`HPUB` and `MSG`/`HMSG` frames, subjects, reply subjects, declared
  sizes and paired payload lines rather than searching free text.

  1. **Configured setup requests.** The setup connection publishes exactly one
     publication each on `$JS.JS5DOM.API.STREAM.INFO.SERVICE`,
     `$JS.JS5DOM.API.STREAM.CREATE.SERVICE`,
     `$JS.JS5DOM.API.CONSUMER.INFO.SERVICE.push-worker`,
     `$JS.JS5DOM.API.CONSUMER.CREATE.SERVICE.push-worker`,
     `$JS.JS5DOM.API.CONSUMER.INFO.SERVICE.pull-worker` and
     `$JS.JS5DOM.API.CONSUMER.CREATE.SERVICE.pull-worker`. Every JetStream API
     publication on that connection (any `$JS.` subject other than
     `$JS.ACK...`) starts with `$JS.JS5DOM.API.`; none bypasses the configured
     root.

  2. **Configured push binding round-trip.** The trace has exactly one
     subscription on `service.deliver.push`, on the push connection. The push
     work publication on the push connection has subject `service.work.push`
     and its parsed payload has reply `"_INBOX.js5.push.answer"` and body
     `"JS5 distinctive push body 4c2a"`. The push connection has exactly one
     outbound delivery whose `$JS.ACK` reply decodes to stream `"SERVICE"` and
     consumer `"push-worker"` with a positive stream sequence; that delivery's
     message subject is the unchanged data subject `service.work.push` and its
     parsed work payload binds the same reply and body. Exactly one result
     publication on the push connection has subject `"_INBOX.js5.push.answer"`
     and body `"push:JS5 distinctive push body 4c2a"` (headerless, declared size
     equal to the body's UTF-8 bytes), and it precedes exactly one inbound
     publication on the delivery's exact raw acknowledgement reply string on
     the push connection whose complete body is `+ACK` (headerless, declared
     size 4). The observer's inbox subscription received exactly
     `"push:JS5 distinctive push body 4c2a"`. The push run ends `.ok .closed`
     after the driver closes its client. No acknowledgement subject token
     count or domain token is asserted: only the parsed stream, consumer and
     positive stream sequence, and the exact raw reply settlement subject.

  3. **Configured pull binding round-trip and fetch route.** The trace has at
     least one fetch publication on the pull connection with subject
     `$JS.JS5DOM.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker`; the first one has
     reply inbox `FETCH.js5pull.0`. Every such fetch publication is a headerless
     `PUB` whose parsed `FetchRequest` has `batch == 1` and a positive server
     expiry, and whose reply inbox starts with `FETCH.js5pull.`. The broker
     trace contains a domain mapping line
     `<<- [MAPPING $JS.JS5DOM.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker ->
     $JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker]` on the pull connection.
     The trace has exactly one pull work publication on the pull connection
     with subject `service.work.pull` and parsed payload reply
     `"_INBOX.js5.pull.answer"` and body `"JS5 distinctive pull body 8e17"`.
     The pull connection has exactly one outbound delivery whose `$JS.ACK`
     reply decodes to stream `"SERVICE"` and consumer `"pull-worker"` with a
     positive stream sequence; that delivery follows the first fetch request,
     its message subject is the unchanged data subject `service.work.pull`,
     and its parsed work payload binds the same reply and body. Exactly one
     result publication on the pull connection has subject
     `"_INBOX.js5.pull.answer"` and body `"pull:JS5 distinctive pull body
     8e17"` (headerless, declared size equal to the body's UTF-8 bytes), and it
     precedes exactly one inbound publication on the delivery's exact raw
     acknowledgement reply string on the pull connection whose complete body is
     `+ACK` (headerless, declared size 4). Any later fetch request on the pull
     connection follows that settlement, matching the window of one. The
     observer's inbox subscription received exactly `"pull:JS5 distinctive pull
     body 8e17"`. The pull run ends `.ok .closed` after the driver closes its
     client. Again only the parsed stream, consumer and positive stream
     sequence are asserted for the acknowledgement address, with no
     domain-token form claim.

  4. **Same-run default-prefix fetch control.** The default-prefix control
     client's `ApiPrefix` is `ApiPrefix.default` (`$JS.API`). Its fetch is
     observed on a connection distinct from the setup, push and pull
     connections, with exact subject
     `$JS.API.CONSUMER.MSG.NEXT.SERVICE.pull-worker` and reply
     `FETCH.js5default.0`; its headerless traced request body equals the
     configured first fetch request's exact body and parsed `FetchRequest`, and
     its transport outcome is `.ok batch` with no deliveries and a
     `requestTimeout` or `noMessages` status. Every JetStream API publication on
     the default control connection starts with `$JS.API.`, and the setup,
     push, pull and default control connection ids are pairwise distinct.

  5. **Connection separation and unchanged subjects.** Every JetStream API
     publication on each configured connection (setup, push, pull) starts with
     `$JS.JS5DOM.API.`; none bypasses the configured root. Data subjects remain
     the unprefixed `service.work.push` and `service.work.pull`, the push
     delivery subscription remains `service.deliver.push`, and the result
     publications use the payload inboxes rather than an API or data subject.
     The only `$JS` subject outside the configured or default API root is the
     `$JS.ACK...` acknowledgement reply on which the service settles.

**Why:** A domain-configured JetStream serves `$JS.<domain>.API...` while the
server's default account also accepts `$JS.API...`, so asserting only that the
service round-trips would pass even if the configured prefix were ignored. The
contract therefore binds the exact setup and fetch subjects and their
connections to the domain-configured clients and compares them in the same run
against a default-prefix control on a separate connection whose fetch subject
is exactly the unchanged `$JS.API...` form with an equal request body. Binding
each delivery's exact raw acknowledgement reply to its parsed stream, consumer
and positive stream sequence, and its settlement publication to that same raw
reply string, proves settlement addressing without claiming any rarer
acknowledgement token form. Binding the work, delivery and result publications
to their parsed payloads and unchanged data and delivery subjects proves the
service semantics stayed as they were while only the API routes moved.

## Fixture

`JetStreamServiceJS5Contract.lean` is the scenario driver, run from the
`examples/jetstream-service` package. It starts the configured setup, push,
pull and default-prefix control LeanIn bridge clients and an inbox observer
against the same isolated broker: the configured ones use
`ApiPrefix.ofDomain? "JS5DOM"` (`$JS.JS5DOM.API`) with distinct inbox
namespaces, and the default control omits `apiPrefix` (so `$JS.API`) with
`js5default`. The setup phase ensures `SERVICE`, `push-worker` and
`pull-worker` under the domain prefix; the push binding serves one fixed work
item; the pull binding serves one fixed work item with window `1`; the default
control fetches on the pull consumer with the configured first fetch's parsed
request body. Expected subjects are explicit wire strings for the fixed
`JS5DOM` domain, `SERVICE` stream and consumer names; data and delivery
subjects are explicitly `service.work.push`, `service.work.pull` and
`service.deliver.push`; payloads are compared through the example's own work
decoder and byte-for-byte result bodies. No fake host or broker is used, and no
sleep or clock is an assertion input beyond the bounded waits for the trace and
observer receipts (the broker's readiness loop is the script's setup wait and
the pull horizon bounds the loop's fetch).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_SERVICE_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; client tags are dropped; inbound
`PUB`/`HPUB` and outbound `MSG`/`HMSG` frames are parsed into structures, with
payload lines paired to the following payload marker on the same connection and
direction (skipping a domain `MAPPING` line when present). A traced body is
accepted only when its byte size matches the declared size.

`scripts/test.sh` starts the isolated broker itself for `JS5` with a temporary
`jetstream { domain: JS5DOM }` configuration, `-DV`, and `-sd <temporary
store>`, passes the kernel-selected port as the first argument and in
`NATS_JETSTREAM_SERVICE_PORT`, and passes the broker log path in
`NATS_JETSTREAM_SERVICE_BROKER_LOG`. The store directory, configuration and
broker are removed by the script's exit trap. The `JS5` selector is present in
the script's dispatch and the `jetstream-service-js5-contract` executable
target is present in `lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated
domain-configured broker with tracing and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JS5

The scenario's domain addressing, fetch route, data-subject and
acknowledgement claims are scoped to `nats-server v2.15.3` as provided by the
flake's shell. A passing run prints one `PASS` line and exits `0`. A first
failed relation prints `FAIL` with the expected and observed values and exits
`1`.
