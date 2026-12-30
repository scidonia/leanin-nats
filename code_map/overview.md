# Code map

This directory maps the code in the tree: where each layer lives, which declaration
carries each invariant, and where the proof boundary sits. It is a reading aid, not a
specification. `README.md` says what the client and the responder side do,
`docs/architecture.md` fixes the layering and the phases, and the pages here point at
the code that implements them.

Everything described here is pure data and functions, except a service handler's
`respond` and `respondWithPublish` work, the responder runtime that runs it,
`Nats.JetStream.Service.run` (the binding over the push and pull loops),
`Nats.JetStream.Service.Policy.run` (the dedupe store's `IO` behind a mutex),
`Nats.Service.Micro.build` with its injectable `Clock`, the JetStream runtime's
three `IO` loops, the four JetStream clients' caller-supplied callbacks, and the
`Nats.Sys` `Host` callbacks (one request exchange and one bounded collection).
Neither the protocol, the cluster pool, the client model, the JetStream value and model modules,
the policy `Model` and `Invariants`, the `Nats.Sys` models, option writers and
strict decoders, nor the micro encoders name `IO`, read a
clock, spawn a thread, open a socket or touch a file (`Nats/Wire.lean:1-22`, `Nats/Auth.lean:1-35`,
`Nats/Cluster.lean:1-16`, `Nats/Connection.lean:1-59`, `Nats/Headers.lean:1-29`, `Nats/Headers/Builder.lean:1-8`,
`Nats/Client/Session.lean:1-78`, `Nats/Service/Session.lean:1-43`,
`Nats/JetStream/Consumer.lean:1-29`, `Nats/JetStream/Delivery.lean:1-67`,
`Nats/JetStream/Submit.lean:1-45`, `Nats/JetStream/Ttl.lean:1-19`,
`Nats/Sys/Common.lean:1-42`). In the core,
`IO` appears in a handler's `respond` and `respondWithPublish` fields, in the
transport-neutral responder runtime, `Nats/Service/Runtime.lean`, which is
mapped below and is not in `Nats.lean`'s import graph, in the transport-neutral
`Nats/JetStream/Runtime/Push.lean`, `Flow.lean` and `Pull.lean`, and in the
`Host` and `Broker` callbacks the KV, object, administration and snapshot/restore
clients are given, in the `Nats.Sys` `Host` callbacks, beside the object
client's identifier for one put. The KV and administration
`Host`s perform bounded request/reply exchanges (the KV host also a bounded
pull), the snapshot/restore `Host` adds a publish and a subscribe with a
bounded `nextWithin` and an `unsubscribe`, and the object `Broker` seam is a
request, a publish, an acknowledged `publishAck` and a bounded `pullBatch`. A
snapshot delivery subscription must hold at least
`Snapshot.maxSubscriptionCapacity` (`32769`) queued messages, the worst-case
`maxInflight + 1` over nats-server v2.15.3's clamps (`chunk_size` 1 KiB..1 MiB,
`window_size` 1 KiB..32 MiB, so `maxInflight = wndSize / chunk_size ≤ 32768`),
and the example LeanIn host sizes each snapshot subscription to it. The
system-plane `Host` is a request exchange and a bounded collection
(`Nats/Sys/Common.lean:585-598`); the LeanIn host lives in
`examples/sys-plane/SysPlaneSupport.lean` and `TransportBridge.lean`.
Other `IO` lives in the
checks under `NatsTest/` and in the optional packages under `packages/`; the packages
are outside this map's scope.

## Pages

| page | what it answers |
| --- | --- |
| [Module map](modules.md) | What each module holds, its public surface, and what it deliberately does not do. |
| [Proof map](proofs.md) | Which declaration carries each invariant C11–C72, each message-ownership result, each service result or each JetStream result, where its witness is, and how the axiom gate works. |
| [Boundaries](boundaries.md) | What is proven, what is checked, what is deferred, and what is absent from the tree. |

Current dependency pins: LeanIn v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (additive public API with no public API change to existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned` computations with lexical restore, entry seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive installation via `withLocal`; existing `Pinned` signatures/awaitability unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/`withLocal` and needs no source adaptation), sc-http-lean v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` read-back `narHash`
`sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified` `1798588924`; compile-cone source-compatible with no compatibility shim, no production source adaptation, carries
the earlier HTTP-client/H2 and W3/adapter surfaces and adds #260 server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261 client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262 unified H1/h2c and TLS H1/H2 streaming-sink routes as opt-in/inert or client-facade surfaces not adopted here, no feature adoption; its carried additions are
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming, async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`, `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed `Error.streamProtocol`,
`Error.unprocessedFor?` and `StreamHandle.unprocessed?`, non-retaining HTTPS H2 body-source, mixed H2/H1 benchmark, package code adapted where hand-written
`runWithAbort` wrappers exist, and no nats-relevant API change, sc_tls v0.9.0 unchanged), and sc_tls v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86` (unchanged); both pin moves are compile-cone source-compatible. Carried earlier sc-http-lean releases add #251 end-to-end HTTP/3 client benchmark (loopback-only), #252 explicit client protocol policy (auto negotiation never selects or probes H3; H3 opt-in), #254 `TransportQuic` congestion-write retry and congestion-refusal retry, and fixes #253 `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here). Adopted: sc-http-lean #248 `tlsServerName`. Available and not adopted, deferred migrations: H2 non-retaining client streaming (#240, `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238, `packages/http-server-leanin`), H1 streaming-sink `Expect: 100-continue` policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249, `packages/transport-quic`) and sc_tls `Tls.Server`.

## The layers

| module | role | entry points |
| --- | --- | --- |
| [Nats/Wire.lean](../Nats/Wire.lean) | the protocol's byte format and the view decoder | `encode` (`Nats/Wire.lean:710`), `decode` (`Nats/Wire.lean:922`), `decodeSlice` (`:997`), `ownFrame` (`:529`), `rebase` (`:536`), `Buffer` (`:1120`) |
| [Nats/Info.lean](../Nats/Info.lean) | the `INFO` options object and its carried `connect_urls` array | `Nats.Info.parse` (`Nats/Info.lean:480`) |
| [Nats/Auth.lean](../Nats/Auth.lean) | credentials and `CONNECT` auth fields | `Nats.Auth.parseCreds` (`Nats/Auth.lean:334`), `Nats.Auth.jwtAuth` (`Nats/Auth.lean:444`) |
| [Nats/Connection.lean](../Nats/Connection.lean) | the protocol machine, including the carried `connect_urls` list | `Nats.Connection.start` (`:411`), `tlsDemandUnmet` (`:437`), `handshake` (`:451`), `update` (`:642`), `deliver` (`:504`), `feed` (`:748`), `publish` (`:798`) |
| [Nats/Cluster.lean](../Nats/Cluster.lean) | the pure server pool: address parsing, ordered deduplication, latest-advertisement replacement and cyclic next-server selection | `Address` (`Nats/Cluster.lean:24`), `parseAddress?` (`:97`), `dedupe` (`:109`), `Pool` (`:123`), `Pool.known` (`:133`), `Pool.fromSeeds` (`:138`), `Pool.observeAdvertised` (`:144`), `Pool.nextAfter` (`:168`) |
| [Nats/Headers.lean](../Nats/Headers.lean) | the `HMSG` header block as ranges of the header view, and its canonical encoder | `Nats.Headers.parseHeaders` (`:371`), `HeaderBlock.encode` (`:520`), `HeaderBlock.encodedSize` (`:397`), `isNoResponders` (`:259`) |
| [Nats/Headers/Builder.lean](../Nats/Headers/Builder.lean) | the pure checked from-pairs header builder and exact-byte-key default merge helpers | `HeaderBlock.fromPairs` (`:55`), `HeaderBlock.mergeFields` (`:68`), `Nats.Headers.mergeHeaders` (`:80`) |
| [Nats/Msg.lean](../Nats/Msg.lean) | a delivered message, every byte field a view of its own frame | `Nats.Msg` (`:37`) |
| [Nats/Subject.lean](../Nats/Subject.lean) | subjects, queue groups and inboxes | `isPublishSubject` (`:121`), `isSubscribeSubject` (`:140`), `inbox` (`:152`) |
| [Nats/Subscription.lean](../Nats/Subscription.lean) | bounded queue state and options | `Nats.Options` (`:46`), `Nats.Subscription` (`:83`) |
| [Nats/Request.lean](../Nats/Request.lean) | a request's outcome | `RequestError` (`:23`), `RequestResult` (`:34`) |
| [Nats/Client/Inbound.lean](../Nats/Client/Inbound.lean) | the inbound payload limit and the frame walk | `step` (`:78`), `takeFrames` (`:130`), `feed` (`:178`) |
| [Nats/Client/Queue.lean](../Nats/Client/Queue.lean) | queue transitions and accounting | `receive` (`:131`), `deliver` (`:223`), `run` (`:325`) |
| [Nats/Client/Request.lean](../Nats/Client/Request.lean) | the request tracker | `request` (`:159`), `settledResult` (`:177`), `respond` (`:188`), `timeout` (`:224`) |
| [Nats/Client/Session.lean](../Nats/Client/Session.lean) | the pure client session | `connect` (`:556`), `feed` (`:652`), `publish` (`:668`), `request` (`:779`), `close` (`:1171`), `stepInput` (`:1238`) |
| [Nats/Client/Recovery.lean](../Nats/Client/Recovery.lean) | the shared reconnect policy as total functions over configuration and counts: retry eligibility, attempt accounting, jitter and deadline, the bounded offline writer and the replay order | `Config` (`:41`), `lossDecision` (`:90`), `attemptFailed` (`:123`), `initialFailure` (`:150`), `jitterBound` (`:162`), `retryDelay` (`:169`), `retryDeadline` (`:176`), `pendingDecision` (`:197`), `replayPlan` (`:223`) |
| [Nats/Client.lean](../Nats/Client.lean) | the model's public names | `Nats.Event` (`:51`) |
| [Nats/JetStream/](../Nats/JetStream/) | the JetStream layer, its clients and its runtime: the checked API root `Nats.JetStream.ApiPrefix` (default `$JS.API`, domain `$JS.<domain>.API`, or any dotted-token imported/remapped prefix; leaf builders take an optional trailing `ApiPrefix` and the four clients carry `apiPrefix : ApiPrefix := .default`, while payloads, KV `$KV...`/object `$O...` data subjects and server-returned snapshot ack/restore-deliver subjects stay unchanged), policy values (including `PriorityPolicy`), stream and consumer configuration JSON (including the stream's `subject_transform` and source `subject_transforms`, and the consumer's `pause_until` and priority-group members), stream, consumer, message and account administration subjects and typed responses (stream create/info/update/delete/purge/list/names, consumer create/info/delete/pause/resume/list/names with `ConsumerInfo`'s optional `paused`/`pause_remaining` and typed `priority_groups`, `STREAM.MSG.DELETE`, the `$JS.API.INFO` default account-info exchange with limits and API statistics, and the stream snapshot and restore exchanges with subjects, checked request bodies, response decoders and `StreamState.empty`/`toJson`), acknowledgement subjects and bodies, the publish acknowledgement, the consumer's ack-pending and redelivery bookkeeping, the pure `Delivery` engine, the pure `Submit` classification, retry and typed `Nats-TTL` publish-header model with the shared `Nats.JetStream.Ttl` encoder, a pull request with its JSON body and typed statuses, the receive machine that counts a batch, the `STREAM.MSG.GET` and `DIRECT.GET` exchanges, the KV key, wildcard-filter, bucket, purge and mutation values with the pure watch/state model and the transport-neutral KV client (TTL writes, enumeration and key revisions, history, pattern and bucket watches, bucket status and purge, key existence), the object metadata, chunk and digest values — with the streaming chunk framer, incremental SHA-256 and transfer values and pure rules — with the transport-neutral object client (bucket lifecycle, whole-buffer and streamed content, object info with chunk listing, resumable upload, links, seal, metadata update and watch), the transport-neutral administration client over the closed eighteen-operation administration set, and the transport-neutral snapshot/restore client `snapshotStream`/`restoreStream` over a bounded request/reply, publish and bounded-receive `Host` with server-returned ack and restore-deliver subjects used verbatim | `Nats.JetStream.Config` (`Nats/JetStream/Config.lean`), `Nats.JetStream.Api` (`Nats/JetStream/Api.lean`), `Nats.JetStream.ApiPrefix.default` (`Nats/JetStream/ApiPrefix.lean:38`), `Nats.JetStream.Consumer.step` (`Nats/JetStream/Consumer.lean:78`), `Nats.JetStream.Delivery.step` (`Nats/JetStream/Delivery.lean:317`), `Nats.JetStream.Submit.Route.step` (`Nats/JetStream/Submit.lean:361`), `Nats.JetStream.Fetch.FetchRequest.toJson?` (`Nats/JetStream/Fetch/Json.lean:111`), `Nats.JetStream.Fetch.Receive.step` (`Nats/JetStream/Fetch/Receive.lean:97`), `Nats.JetStream.Get.GetRequest.make?` (`Nats/JetStream/Get.lean:125`), `Nats.JetStream.Api.Stream.StreamPurgeRequest.make?` (`Nats/JetStream/Api/Stream.lean:401`), `Nats.JetStream.Api.Stream.SnapshotRequest.make?` (`Nats/JetStream/Api/Stream.lean:619`), `Nats.JetStream.Snapshot.snapshotStream` (`Nats/JetStream/Snapshot.lean:414`), `Nats.JetStream.Api.Consumer.PauseRequest.make?` (`Nats/JetStream/Api/Consumer.lean:327`), `Nats.JetStream.Api.Msg.MsgDeleteRequest.make?` (`Nats/JetStream/Api/Msg.lean:93`), `Nats.JetStream.Api.Account.InfoRequest` (`Nats/JetStream/Api/Account.lean:336`), `Nats.JetStream.Api.Direct.DirectGetSelector` (`Nats/JetStream/Api/Direct.lean:110`), `Nats.JetStream.Kv.Client.put` (`Nats/JetStream/Kv/Client.lean:655`), `Nats.JetStream.Kv.Watch.Entry` (`Nats/JetStream/Kv/Watch.lean:119`), `Nats.JetStream.Object.Client.put` (`Nats/JetStream/Object/Client.lean:663`), `Nats.JetStream.Object.Meta.metaSubjectFor` (`Nats/JetStream/Object/Meta.lean:158`), `Nats.JetStream.Admin.Client.createStream` (`Nats/JetStream/Admin/Client.lean:193`), the gate `Nats.JetStream.Invariants` (`Nats/JetStream/Invariants.lean:21-27`) |
| [Nats/JetStream/Runtime/](../Nats/JetStream/Runtime/) | the transport-neutral `IO` loops over caller-supplied operations: `Push` (handler tasks with serialized delivery-engine decisions and settlements, an optional joined queue group accepted only under explicit acknowledgement, pre-subscription policy/window refusals and an optional finite handler window ordering every settlement), `Flow` (flow-control and idle-heartbeat replies, drain, liveness bound and ordered mode over Push, inheriting its refusals) and `Pull` (a bounded completion-paced window, free-capacity fetches and settlement after handler completion) | `Push.Ops` (`Push.lean:176`) with `subscribeWithQueue` (`:190`), `Config.deliverGroup` (`:232`) and `maxInFlight` (`:245`), `Push.run` (`:1674`), `Flow.Ops` (`Flow.lean:182`), `Flow.run` (`:1004`), `Pull.Ops` (`Pull.lean:160`), `Pull.run` (`:721`) |
| [Nats/JetStream/Service.lean](../Nats/JetStream/Service.lean) | the push/pull service binding: one consumer spec, a mode, one handler, typed pre-transport policy refusals and the optional result published before its settlement | `Spec` (`:155`), `Mode` (`:171`), `Binding` (`:209`), `run` (`:317`) |
| [Nats/JetStream/Service/Policy.lean](../Nats/JetStream/Service/Policy.lean) | the explicit-acknowledgement delivery policy over a binding: bounded dedupe, bounded retry with a delay and dead-letter publication, with a pure log `Model` and a by-name `Invariants` | `Config` (`:124`), `Policy` (`:176`), `run` (`:312`); `Log.record_bounded` (`Nats/JetStream/Service/Policy/Invariants.lean:96`), `Log.record_lookup_self` (`:103`), `Log.record_lookup_other` (`:114`), registration (`:165-168`) |
| [Nats/Service/Micro.lean](../Nats/Service/Micro.lean) | the ADR-32 micro discovery surface: a definition configuring the discovery prefix and queue group, an injectable clock, build validation returning typed `BuildError` values, the three discovery encoders and return-time endpoint counters, and the error-tolerant `build` | `Endpoint` (`:78`), `Definition` (`:93`), `Clock` (`:116`), `EndpointStats` (`:147`), `BuildError` (`:172`), `Micro` (`:205`), `encodePing` (`:262`), `encodeInfo` (`:284`), `encodeStats` (`:316`), `build` (`:660`) |
| [Nats/JetStream/Invariants.lean](../Nats/JetStream/Invariants.lean) | the JetStream gate blocks | `#assert_core_axioms` (`:21-27`), six names in one block; the delivery theorem is also audited beside its model (`Nats/JetStream/Invariants/Delivery.lean:983-984`) |
| [Nats/Sys/](../Nats/Sys/) | the system-account request/reply layer for nats-server v2.15.3: `Nats/Sys/Common.lean` (shared strict decoders, envelope classification, `Context` guard, typed `Error`, `Host`/`Client` request and bounded collection), `Nats/Sys/Server/Monitor.lean` (all fifteen server endpoint subjects, option writers, response decoders and broadcast/targeted helpers), `Nats/Sys/Account/Monitor.lean` (six account endpoints, `PING` subjects and helpers, `NSUBS`), `Nats/Sys/Server/Control.lean` (`KICK`/`LDM`/`RELOAD`), `Nats/Sys/Claims.lean` (`UPDATE`/`LIST`/`DELETE`/`PACK`, account `LOOKUP`/`UPDATE`), `Nats/Sys/User.lean` (`USER.INFO` and targeted form), and `Nats/Sys.lean` (umbrella imported by `Nats.lean:38`) | `ServerInfo` (`Nats/Sys/Common.lean:325`), `Client.broadcast` (`:879`), `ServerEndpoint` (`Nats/Sys/Server/Monitor.lean:148`), `serverTargetVarz` (`:2882`), `AccountEndpoint` (`Nats/Sys/Account/Monitor.lean:87`), `accountNsubs` (`:514`), `kick` (`Nats/Sys/Server/Control.lean:178`), `packClaims` (`Nats/Sys/Claims.lean:493`), `userInfo` (`Nats/Sys/User.lean:266`) |
| [Nats/Service/Handler.lean](../Nats/Service/Handler.lean) | a subject-keyed handler, its contract, the proof-carrying typed answer its `IO` work returns, the service error header formatter, the typed service-error parser and the error response helpers | `Response` (`:58`), `formatErrorHeaders` (`:76`), `ServiceError` (`:85`), `ServiceErrorParseError` (`:99`), `parseServiceError` (`:159`), `serviceErrorResponse` (`:182`), `errorResponse` (`:188`), `Contract` (`:198`), `Answer` (`:212`), `Handler` (`:225`), `answer_satisfies_contract` (`:249`) |
| [Nats/Service/Session.lean](../Nats/Service/Session.lean) | the responder session: pending entries, the total transition and the lifecycle | `Request` (`:66`), `Pending` (`:86`), `State` (`:128`), `step` (`:237`), `Session.publishes` (`:436`) |
| [Nats/Service/Runtime.lean](../Nats/Service/Runtime.lean) | the transport-neutral responder runtime: the explicit transport operations and serving loops for a transport that supplies them (no package imports it) | `Ops` (`:87`), `answerOne` (`:168`), `serveOne` (`:231`), `Responder` (`:278`), `nextFault` (`:299`), `Responder.drain` (`:347`), `start` (`:433`) |
| [Nats/Service/Invariants.lean](../Nats/Service/Invariants.lean) | the service gate blocks | `#assert_core_axioms` (`:17-281`), 38 names in 38 blocks, four of them wildcard-cover results (`:272,275,278,281`) |
| [Nats/Client/Invariants.lean](../Nats/Client/Invariants.lean) | the client gate blocks | `#assert_core_axioms` (`:24-94`), 38 names in nine blocks |
| [Nats/Connection/Invariants/Wire.lean](../Nats/Connection/Invariants/Wire.lean) | theorems about the codec and the view decoder | `decode_success_strictly_consumes` (`:324`), the frame theorems (`:786-1054`), `decodeSlice_refines_decode` (`:2701`) |
| [Nats/Connection/Invariants/Machine.lean](../Nats/Connection/Invariants/Machine.lean) | theorems about the machine | `Step` (`:64`), the carrier-TLS handshake results (`:216-258`), the C15–C19 results (`:328-2384`) and the header-bearing publish results (`:474-605`) |
| [Nats/Connection/Invariants/InfoWitness.lean](../Nats/Connection/Invariants/InfoWitness.lean) | the fixed `INFO` object and the credentials payload, with the later-`INFO` step's witness | `info_parse_max_payload_eight` (`:41`), `jwt_payload_members` (`:54`), the later-`INFO` example (`:75`) |
| [Nats/Connection/Invariants/OwnFrame.lean](../Nats/Connection/Invariants/OwnFrame.lean) | the one frame copy a completed message makes | `ownFrame_copies_exact_prefix` (`:10`) |
| [Nats/Connection/Invariants/Rebase.lean](../Nats/Connection/Invariants/Rebase.lean) | moving a field onto its frame's copy | `rebase_owner_and_frame_offsets` (`:10`) |
| [Nats/Connection/Invariants/DecodeSliceMsgOwnership.lean](../Nats/Connection/Invariants/DecodeSliceMsgOwnership.lean) | a decoded `MSG` owns its frame | `decodeSlice_msg_owner_and_suffix` (`:191`) |
| [Nats/Connection/Invariants/DecodeSliceHMsgOwnership.lean](../Nats/Connection/Invariants/DecodeSliceHMsgOwnership.lean) | a decoded `HMSG` owns its frame | `decodeSlice_hmsg_owner_and_suffix` (`:216`) |
| [Nats/Connection/Invariants/HeaderViewOwnership.lean](../Nats/Connection/Invariants/HeaderViewOwnership.lean) | parsed header fields stay ranges of the header view | `parseHeaders_views_within_raw` (`:170`) |
| [Nats/Connection/Invariants/DeliveryOwnership.lean](../Nats/Connection/Invariants/DeliveryOwnership.lean) | the connection delivery carries the message's views | `deliver_emits_exact_views_after_sub_lookup` (`:9`) |
| [Nats/Connection/Invariants.lean](../Nats/Connection/Invariants.lean) | the axiom gate command and connection registrations | `#assert_core_axioms` (`:48`), its thirteen registrations (`:85-219`) |
| [Nats/Client/Invariants/](../Nats/Client/Invariants/) | theorems about the client model | the gated client-model and ownership results; `QueueOwnership.deliverTo_queue_retains_exact_msg` (`QueueOwnership.lean:37`), `RequestOwnership.deliverTo_request_settlement_preserves_msg` (`RequestOwnership.lean:29`) |
| [NatsTest/](../NatsTest/Harness.lean) | the checks | `NatsTest.check` (`NatsTest/Harness.lean:18`), one `run` per module, `main` (`NatsTest/Main.lean:23`) |

The import graph runs one way from bytes to the session. `Nats.Info` imports
`Nats.Wire`, `Nats.Auth` imports `Nats.Info`, `Nats.Connection` imports
`Nats.Auth`; `Nats.Headers` imports `Nats.Wire`, `Nats.Headers.Builder` imports
`Nats.Headers`, `Nats.Msg` imports
`Nats.Headers`, `Nats.Subscription` imports `Nats.Msg`; and the client modules
stack in order through `Nats/Client/Session.lean:79-84`, with `Nats/Client` as
the facade. The service model's modules take only the wire, subject and header types:
`Nats/Service/Handler` imports `Nats/Wire`, `Nats/Subject` and `Nats/Headers`,
and `Nats/Service/Session` imports the handler and `Nats/Headers`, so the
responder side holds no connection and no client session.
`Nats.lean:10-38` imports the core modules together with the four invariant roots,
including `Nats.Cluster` at `:15` and `Nats.Headers.Builder` at `:17` so the root
library exports them. `Nats.Cluster` imports nothing: it is pure data and total
functions over addresses and pools, consumed by the LeanIn transport. The
JetStream configuration and administration modules are one-way leaves: they import
`Nats.Subject`, `Nats.Wire` and each other where their subjects and bytes need them;
the root imports the two administration leaves (`Nats.lean:29-30`) and the
snapshot/restore client (`Nats.lean:31`), so the stream and
consumer configuration records, the stream snapshot/restore wire shapes, the shared
API error, `Nats.JetStream.Types` and the
acknowledgement module are all in the root's closure. The root's other JetStream
imports are the group's axiom gate and the five top-level model and exchange modules
— `Nats/JetStream/Delivery`, `Nats/JetStream/Submit`, `Nats/JetStream/Get`,
`Nats/JetStream/Kv` and `Nats/JetStream/Object` (`Nats.lean:32-37`). `Get`,
the two administration leaves and the snapshot/restore client bring
`Lean.Data.Json` and the shared
`Nats.JetStream.Api.Error` object into the closure, and the gate's own imports bring
the consumer model, its result modules, the fetch receive machine and the delivery
engine; the KV, object and administration clients, the KV watch, the object metadata, chunk and
transfer modules, the message-delete and account-info leaves, and the
direct-get leaf are not in that closure (the `Api` umbrella compiles those three
leaves through the checks' coverage module). The three runtime loops are not
in it either: `Nats.lean`
imports none of them. `Push` builds on `Nats/JetStream/Delivery`, `Flow` on `Push`, and `Pull` on
`Delivery` and `Nats/JetStream/Fetch`; beyond those they import only `Nats.Msg`,
`Nats.Wire`, `Nats.Headers` and Lean's standard library.
The KV, object, administration and snapshot/restore clients' `IO` is the caller's callbacks — plus,
in the object client, the identifier it mints for one put and its streaming
`Source`/`Sink` callbacks — and no root module
imports a transport.
`Nats/Service/Runtime.lean` imports the model and `Std` only and is not imported by
`Nats.lean`: no package currently imports it, so the root library carries
no serving loop; a handler's `respond` and `respondWithPublish` fields are the only
`IO` in its import graph.
`Nats/Sys` is a separate transport-neutral layer imported by `Nats.lean:38`:
its leaves import `Lean.Data.Json`, `Nats.Request`, `Nats.Headers`,
`Nats.Subject`, `Nats.Auth` and `Nats.JetStream.Api.Error`, and import no
transport or package; the `examples/sys-plane` host maps its callbacks onto the
LeanIn transport, its `tests/` carry `SP1`–`SP9`, and its five live drivers run
against loopback `nats-server` v2.15.3 brokers. The pure system-plane checks
live in `NatsTest/Sys/` (23 shared, 44 server monitoring, 28 account monitoring
and 20 control/claims/user in the `Sys` group of `nats-test`, inside the 816
registered checks).
`Nats/JetStream/Service.lean` composes the push and pull loops and is outside the
root too; its `Policy` adds the dedupe store and deliberately does not import its
`Invariants`, so the shipped path carries no proof dependency; and `Nats/Service/Micro`
imports the responder session, `Std.Sync.Mutex` and `Std.Time` and is not in the
root either. The root names none of the three.

Three library modules reach into a proof bundle. `Nats/Connection.lean:51`
imports the wire invariants so the frame splitter's termination is discharged
by `decode_success_strictly_consumes`; `Nats/Client/Inbound.lean:28` imports the
same theorem for its own frame walk; and `Nats/Client/Session.lean:84` imports
the machine bundle for the phase facts its accounting lemmas use. That is what
lets a production definition's termination be discharged by a proved bound
rather than an assumption. The library root's imports of `Nats.lean:14`,
`Nats.lean:26`, `Nats.lean:28` and `Nats.lean:32` are the other direction: the gate
runs because the root imports all four gate modules. The connection gate imports the
two result bundles, the INFO witness bundle and the six ownership bundles
(`Nats/Connection/Invariants.lean:29-38`), the client gate the
two on the session path (`Nats/Client/Invariants.lean:15,17`), the service
gate the connection gate itself, for the command
(`Nats/Service/Invariants.lean:10-12`), and the JetStream gate the same
command plus the consumer model, its three result modules, the fetch receive
result and the delivery engine's result module
(`Nats/JetStream/Invariants.lean:11-17`).

## One exchange

1. **Bytes to views.** A read is appended to a `Nats.Wire.Buffer`, and
   `Nats.Wire.decodeSlice` scans its live window. It answers with a frame and the
   suffix view, `none` when the window may still become a frame, or an error when
   its front can never be one (`Nats/Wire.lean:997`). The reference decoder
   `Nats.Wire.decode` works the same grammar on `Bytes` (`:922`), and
   `decodeSlice_refines_decode` states the two agree shape by shape
   (`Nats/Connection/Invariants/Wire.lean:2701`). A completed `MSG`/`HMSG` copies
   its frame once and hands every field out as a range of that copy; an
   incomplete or malformed frame copies nothing, a control frame carries no
   message fields, and the suffix stays a view of the read (`Nats/Wire.lean:529`,
   `:536`).
2. **Frames to effects.** `Nats.Connection.feed` appends the read to the state's
   `Buffer`, splits the window with the private `takeFrames` over `decodeSlice`,
   and applies each frame through `stepAll` and `step`, which return the next
   `State` and the ordered `Effect`s (`Nats/Connection.lean:522-600`).
3. **Effects.** An `Effect` is `send` (bytes for a transport), `deliver` (a message for
   the subscription its sid names), `flushAcked` (a settled flush, by number),
   `report` (a recoverable server error) or `closed` (the end, with a cause)
   (`Nats/Connection.lean:130-143`).
4. **Commands.** A caller command is a function from a `State` to an
   `Except String Outcome`. A refusal is an error and emits nothing, so a caller's
   mistake never becomes bytes on the wire (`Nats/Connection.lean:601-722`).
5. **The greeting.** The first `INFO` reaches `handshake` through `greet`: the
   options object is read by `Nats.Info.parse`, and the greeting is refused when it
   demands TLS the carrier did not establish or authentication the caller cannot
   supply (`tlsDemandUnmet`, `:361`; `handshake`, `:375`). Otherwise it is answered
   with `CONNECT` built by `connectOptions` (`:246-260`), whose `tls_required` is the
   carrier's fact. A later
   `INFO` goes through `update`, which applies the payload limit it carries, replaces
   the carried `connect_urls` list when the member is present or keeps it when the
   member is omitted, and rebuilds nothing (`Nats/Connection.lean:642-656`). The core
   never dials or follows an advertised address; the LeanIn transport builds the
   server pool from `Nats.Cluster` and the advertised list (`Connection.Config.seeds`,
   `Connection.serverPool`, `Connection.currentEndpoint?`).
6. **Credentials.** Credential text → `Nats.Auth.parseCreds` → a `Creds` value; a
   chosen `Nats.Connection.Credential` becomes `CONNECT` auth fields through
   `Nats.Auth`'s four constructors (`Nats/Auth.lean:334-351,353-364`,
   `Nats/Connection.lean:268-278`).
7. **The session's read.** `Nats.Client.Session.feed` appends the bytes to the
   connection's buffer, splits the window with `Nats.Client.Inbound.takeFrames`
   and applies each frame through `stepFrame` (`Nats/Client/Session.lean:652-662`).
   An `HMSG`'s header view is parsed by `Nats.Headers.parseHeaders` into a
   `HeaderBlock` before delivery; the block's status description and pairs are
   ranges of that header view, which is a range of the message's own frame. A
   malformed block, an over-limit payload or a fatal frame ends the session with
   one `closed` effect and nothing after it.
8. **Two delivery routes and a SID fallback.** `deliverTo` builds the `Msg` from
   the delivery's views without copying. A pending request whose exact inbox the
   delivery names is settled through `Nats.Client.Request.respond`, and the
   settlement carries that same `Msg` in its result. Otherwise a delivery whose
   sid names a live client interest is received into that subscription's queue
   through `Nats.Client.Queue.receive`, which retains the same `Msg` in the queue
   or in its one `block` slot; only a sid with no live interest reaches
   `Request.respondBySid`, which settles the pending request that sid was
   subscribed under and keeps the delivered `Msg`, and a delivery naming neither
   is discarded (`Nats/Client/Session.lean:299-382`;
   `Nats/Client/Invariants/QueueOwnership.lean:37`,
   `Nats/Client/Invariants/RequestOwnership.lean:29`).
9. **The caller's inputs.** Commands return `Except CommandError Outcome`;
   `dequeue` is an `Input` applied by `stepInput`; `onTimeout` and
   `onDrainDeadline` are the caller's deadlines (`Nats/Client/Session.lean:1185-1290`).
   The outcome's `Effect` list is `send`, `deliver`, `event`, `settle` or
   `closed`, in order (`Nats/Client/Session.lean:125-138`).
10. **The responder's answer.** On the service side,
    `Nats.Service.Session.step` takes a request, a completion naming one id and the
    typed `Response` it publishes (or `none`), a drain or a close and returns the next
    state, ordered effects, the pending entry that an acceptance scheduled, and an
    optional refusal (`Nats/Service/Session.lean:239`). A request is accepted into a
    pending entry carrying its handler, reply subject, payload, inbound header block
    and acceptance proof; a completion emits `publish id reply headers bytes` from
    that record and the supplied response, to the reply subject stored with that id
    (`:570`, where `completeWith` publishes the returned `Answer`'s own response).
    `Session.publishes` (`:436`) reads the ordered `(id, reply, response)` tuples out
    of an effect list, which is where "one response" is counted. The runtime passes
    the message's parsed headers into the request and the pending entry's block into
    `respond`, and runs that `IO` work off the model lock: admission under it,
    `respond` in a forked task, completion under it again, publication of the
    answer's response after releasing it (`Nats/Service/Runtime.lean:231`, `:168`).

## Invariant identifiers

The identifiers `C11`–`C72` are the ones `README.md` and `docs/architecture.md` use, and
the ones the theorem bundles group themselves by. `C11`–`C34` are the protocol and
machine results; `C37`–`C72` are the pure client model's, except `C37` (the pure
boundary) and `C67` (the public name surface), which are behavioural or structural and
have no single theorem. Each proved identifier carries its concrete witness; `C35` and
`C36` are fixed-input evaluations declared and gated beside them. The
[proof map](proofs.md) resolves each identifier to declarations. `C1`–`C9` are
behavioural requirements (`C8` structural): their evidence is the modules and the
checks described in the [module map](modules.md). `C10` is this directory.

Eight further results are not C-numbered, because they state a byte-ownership
property of one path rather than a numbered behavioural invariant: the one copy a
completed message makes of its frame, the field rebase onto it, the two decode
results, the parsed header's ranges, the connection delivery, the subscription
queue, and the request settlement. They are gated and witnessed like the rest;
the [proof map](proofs.md#the-message-ownership-results) lists the declarations.

The header-bearing publish commands add eight audited machine results
(`Nats/Connection/Invariants.lean:144-152`).

The service results are not C-numbered either: thirteen gated results state the
responder side's contract and lifecycle — the handler's answer proof, acceptance
with its scheduled entry, completion, exactly-once completion, the carried answer's
contract, the no-answer completion, no reply, interleaving, drain, drain
completion, close refusal, close completion and the phase fence — and each has a
witness beside it. Their statements constrain each emitted response's optional
header block as well as its bytes; inbound request headers are passed to the
handler as metadata and are not relation operands. The [proof map](proofs.md#the-service-results) lists
them.

The JetStream results are not C-numbered for the same reason: six gated results state
the pure ack-pending bookkeeping's invariant, explicit settlement, cumulative
settlement and redelivery refresh, the fetch receive transition's batch bound, and
the delivery engine's pending-set invariant with its settled-prefix floor advance,
and each has a witness beside it. They
carry no `C` identifier: the repository's register names the wire, machine and
client-model invariants. The
[proof map](proofs.md#the-jetstream-model-results) lists the declarations, with the
[fetch receive result](proofs.md#the-fetch-receive-result) and the
[delivery-engine result](proofs.md#the-delivery-engine-result) beside them. `Submit`
has no gated result.

## Building and checking

The toolchain comes from the flake. These commands are the ones `AGENTS.md:5-11` gives:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-test
nix develop -c bash scripts/check.sh
```

`lake build` is enough to run the axiom gate: `Nats.lean:14` imports
`Nats.Connection.Invariants`, `Nats.lean:26` imports `Nats.Client.Invariants`,
`Nats.lean:28` imports `Nats.Service.Invariants` and `Nats.lean:32` imports
`Nats.JetStream.Invariants`,
and the gate is an elaborator command that runs whenever a module listing its
names is elaborated (`Nats/Connection/Invariants.lean:16-27`,
`Nats/Client/Invariants.lean:1-18`, `Nats/Service/Invariants.lean:1-15`,
`Nats/JetStream/Invariants.lean:1-27`).
`NatsTest` and `nats-test` are default targets (`lakefile.toml:5`), so
`lake build` compiles the checks and the executable, but it does not run them: a
check whose assertion fails is reported only by `nats-test`, the run
`nix flake check` and `scripts/packages-build.sh` perform. A check that does not
elaborate fails `lake build`.

`scripts/check.sh` is the workspace gate: it runs the core suite, the
`leanin-nats-transport` package's six contract drivers and their default selectors,
`packages/auth/scripts/test.sh` (pure and live), the auth-nkey pure checks, flow
contract and live script, the echo and JetStream echo builds, the JetStream
echo's three live scenarios (the round trip, terminal malformed work, and a
failed echo publication recovered by redelivery), the JetStream KV example's fourteen
contracts (KV1–KV14; KV14 with a domain-configured broker), the object example's
fourteen (JO1, JO3–JO11, JO13 and JO14 against an isolated broker, with JO14
domain-configured; JO2 over a caller-supplied fake; JO12's three
broker cases — missing-prefix refusal, stored-prefix-at-index-0 refusal with its
index-1 control, and the untouched-prefix control — and its two fake-`Broker`
cases — unsupported-response refusal and listed-prefix control), the
administration example's build and twenty-two contracts (AD1–AD22, including the
domain-configured AD13, the static explicit-accounts mapped/imported prefix AD14,
the consumer priority/pause configuration, priority-group info, general publish
`Nats-TTL` and stream subject-transform scenarios AD15–AD18, the
snapshot/restore round-trip, typed-error and domain-prefix scenarios AD19–AD21,
and the default-window snapshot in-flight delivery and bounded-read scenario AD22),
the service
example's build and nine live scenarios (JS1 push completion and acknowledgement,
JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit, JS5
domain-configured service setup and push/pull fetch route, JSB3 grouped
non-explicit refusals, JSB4 ungrouped push `.none` dispatch and pull `.none`
refusal, JSB5 ungrouped push `.all` cumulative order and refusals, JSB6
`.working` exposure and refusal), the system-plane example's build and five
live scenarios (SP5 server monitoring, SP6 account monitoring, SP7 server
control, SP8 account claims, SP9 user info), and the queue, push-window,
service-micro and dead-letter examples' builds and their twenty-four live steps
(JQ1; PW1 and PW1-CAP; SM1–SM17; and JDP1–JDP4, selectors `duplicate`,
`dead-letter`, `eviction` and `policy-boundary`) as separate steps
(`scripts/check.sh:187-382`).
The domain/prefix scenarios run against `nats-server` v2.15.3, pair observed
configured subjects with same-run default-prefix controls, use static explicit
accounts only for the mapped-prefix case, and claim no operator-plane account
management or domain-token acknowledgement shape.
The `leanin-nats-transport` contract drivers are listed explicitly: a partial selector
list (full list: `scripts/check.sh:86-137,384-416`) — the plain tcp and ws
channel and client selectors, the client `connection-handle` and `client-handle`
selectors, the fetch run, the service `service`, `machine`, `drain`, `failure`
and `service-handle` selectors, the dispatch `ar`, `ha`, `hc`, `hb`, `hw`, `hf`,
`hq`, `hd` and `ec` selectors, and the broker-backed JetStream driver's selectors
(`c1`–`c6`, `c7a`, `c7b`, `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`,
`push`, `broker`) run by default, while the channel TLS/`wss://` selectors
(including `tls-mtls`, `tls-server-name`, `tls-insecure-refused`, `tls-facts`,
`tls-reload`, `wss-server-name` and `wss-mtls`) and `wsf` probe, the client
`tls`/`wss` selectors (including `tls-required`, `connection-tls-facts`,
`client-tls-config` and `client-wss-config`), the client cluster discovery and
failover selector (`cluster`, CD1–CD5) and the service `tls` selector are
the slow set under `scripts/check-slow.sh`. `nix flake check` sets
`NATS_LEAN_SANDBOX=1`, so its sandboxed run performs the gate's explicit build
steps and the pure checks and prints `skipped` for each live step; the workspace
gate runs those steps. A live step whose script builds its example (the KV,
object and system-plane examples) is skipped whole.
The check workflow (`.github/workflows/check.yml`) runs two parallel jobs:
`sandbox` runs `nix flake check --print-build-logs`, and `live` runs the
workspace gate as `env -u NATS_LEAN_SANDBOX nix develop -c bash scripts/check.sh`
with no CI-only skip; both tee logs to `actions/upload-artifact@v4`, the `live`
job fails when its log is missing or reports a `skipped` step, both have
`timeout-minutes` (120 and 180), and `actions/cache@v4` caches the Nix eval
cache plus (in `live`) `**/.lake/packages` by exact key only. Lean build objects
are not cached across runs (no Cachix cache; `LAKE_NO_CACHE=1`), so cold
compilation still happens per job. Live scripts share
`scripts/lib/broker-harness.sh` (bounded 30 s broker readiness, bounded
`timeout --kill-after=10` children, TERM/INT cleanup exiting 130/143), and the
Lean contract drivers retry partial `.ports` files to 30 s and reap with 2 s
TERM grace and 5 s post-KILL wait.

## Conventions

- Citations are `path:line` against the working tree, using repository-relative
  paths. Line numbers move with edits; a named declaration is the durable pointer.
- A claim in these pages is about this repository's code unless it names a document
  or a check as its source.
- Nothing here describes a server or a later phase except to say it is absent. The
  transport package under `packages/` is outside this map except where the shared
  runtime is named; see [Boundaries](boundaries.md).
