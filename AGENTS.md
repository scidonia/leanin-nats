# Repository instructions

## Toolchain

Lean and Lake come from the flake. Run every toolchain command through it:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-test
nix develop -c bash scripts/check.sh
nix flake check
```

The core is the repository root, the Lake package `leanin-nats`, and has no Lake
dependencies: every module elaborates from Lean's own library, so the core
builds without a network beyond the flake's own inputs. Optional packages under
`packages/` declare their own dependencies — a runtime, a crypto library, an
HTTP library, a TLS stream — and the core never imports them;
`scripts/check.sh` is the gate: it runs the core suite, the LeanIn package's
six contract drivers and their default selectors, `packages/auth/scripts/test.sh`
(pure and live), the auth-nkey pure checks, the auth-nkey flow contract, the
auth-nkey live script, the echo and JetStream echo builds, the JetStream echo's
three live scenarios (JE1–JE3), the JetStream KV example's fourteen contracts
(KV1–KV14; KV14 with a domain-configured broker), the object example's fourteen
(JO1, JO3–JO11, JO13 and JO14 against an isolated broker, with JO14
domain-configured; JO2 over a caller-supplied fake; JO12's three broker cases —
missing-prefix refusal, stored-prefix-at-index-0 refusal with its index-1
control, and the untouched-prefix control — and its two fake-`Broker` cases —
unsupported-response refusal and listed-prefix control), the administration
example's build and twenty-two contracts (AD1–AD22, including the
domain-configured AD13, the static explicit-accounts mapped/imported prefix
AD14, the priority/pause configuration, priority-group info, general publish
`Nats-TTL` and stream subject-transform scenarios AD15–AD18, the
snapshot/restore round-trip, typed-error, domain-prefix and default-window
in-flight/bounded-read scenarios AD19–AD22),
the
service example's build and nine live scenarios (JS1 push completion
and acknowledgement, JS2 pull bounded window, JS3 failed-handler redelivery, JS4
pull failure exit, JS5 domain-configured service setup and push/pull fetch
route, JSB3 grouped non-explicit refusals, JSB4 ungrouped push `.none` dispatch
and pull `.none` refusal, JSB5 ungrouped push `.all` cumulative order and
refusals, JSB6 `.working` exposure and refusal), the queue, push-window,
service-micro and dead-letter examples' builds, and their twenty-four live steps —
JQ1; PW1 and PW1-CAP; SM1–SM17; and JDP1–JDP4, whose selectors are `duplicate`,
`dead-letter`, `eviction` and `policy-boundary`; the system-plane example's
build and five live scenarios (SP5 server monitoring, SP6 account monitoring,
SP7 server control, SP8 account claims against an operator + FULL directory
resolver broker, and SP9 user info, each against a loopback `nats-server`
v2.15.3); JSB1 and JSB2 remain focused
library-caller scenarios, not gate steps. `nix flake check` sets
`NATS_LEAN_SANDBOX=1`, so
its sandboxed run performs the gate's explicit build steps and the pure checks,
and prints `skipped` for each live step; a live step whose script builds its
example is skipped whole, and the workspace gate runs those steps. The check
workflow (`.github/workflows/check.yml`) runs two parallel jobs: `sandbox`
(`nix flake check --print-build-logs`) and `live`
(`env -u NATS_LEAN_SANDBOX nix develop -c bash scripts/check.sh`); the `live`
job has no CI-only skip, tees `live-gate.log` to an `actions/upload-artifact@v4`
artifact, and fails when the log is missing or reports a `skipped` line. Both
jobs carry `timeout-minutes` (120 and 180) and an `actions/cache@v4` entry for
the Nix eval cache; `live` also caches `**/.lake/packages` by exact key only
(no restore-key). Lean build objects remain uncached across runs (no Cachix
cache is configured; the dev shell sets `LAKE_NO_CACHE=1`), so each job still
compiles cold, bounded by the parallel split and timeouts. The live scripts
share `scripts/lib/broker-harness.sh` (bounded 30 s broker readiness with early
exit detection and log dump, `timeout --kill-after=10` child runs, TERM/INT
cleanup that exits 130/143), and the Lean contract drivers retry a partial
`.ports` file to 30 s and reap with a 2 s TERM grace and 5 s post-KILL wait. The
`leanin-nats-transport` package is listed explicitly: the script builds its six
contract drivers (channel, client, service, dispatch, JetStream and standalone
cluster) and names
their selectors, so its plain TCP and WebSocket channel selectors, the client
`tcp`, `ws`, `lifecycle`, `errors`, `cross-call`, `released-loop`,
`connection-handle` and `client-handle` selectors plus the `fetch` run, the
service `service`, `machine`, `drain`, `failure` and `service-handle`
selectors, the dispatch `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec`
selectors,
and the broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`,
`c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`) run
by default. The compiled-machine capability selectors `handler-publish`,
`handler-await` and `handler-http` are named commands on the service driver
outside that default gate loop, because `scripts/check.sh` is not edited; they
are pinned by C14–C16 in `packages/transport-leanin/tests/L4-machine-handler.contract.md`.
The slow set holds its channel and client TLS and `wss://` selectors, the client
cluster discovery and failover selector (`cluster`, CD1–CD5), the service `tls`
selector (TLS7 plus the WS2 wss service routes) and the channel `wsf` framing
probe: they generate certificates or start real brokers or test-controlled
loopback peers, so `scripts/check-slow.sh` (or `NATS_LEAN_SLOW=1` with
`scripts/check.sh`) runs them and the default gate skips them. The slow set
includes the channel `tls-mtls`, `tls-server-name`, `tls-insecure-refused`,
`tls-facts`, `tls-reload`, `wss-server-name` and `wss-mtls` selectors and the
client `tls-required`, `connection-tls-facts`, `client-tls-config` and
`client-wss-config` selectors. The LeanIn boundary's observed coverage
is the channel `tls1`–`tls8`, `wss1`–`wss3` and `wsf` selectors, the channel
`tls-mtls` (TLS10–TLS11), `tls-server-name` (TLS12), `tls-insecure-refused`
(TLS13), `tls-facts` (TLS14), `tls-reload` (TLS15), `wss-server-name` (WSS8)
and `wss-mtls` (WSS9) selectors, the client `tls`/`wss` selectors including the
ported TLS2/3/5/8/9 relations and the new `client-tls-config` (C25),
`client-wss-config` (C26), `tls-required` (C23) and `connection-tls-facts`
(C24) selectors, and the service `tls` selector (TLS7 plus the WS2 wss service
routes); channel WSS2
passes with the exact TLS refusal
`the server's certificate chain did not verify`, and the untrusted connection
receives no Upgrade. The TLS mapping is: TLS2/3/5 kept-as and ported, TLS7
ported to the service driver, and TLS8/9 ported with the `.transport`
nested-cause category rename (`tcp`'s `.tls (.io _)` has no LeanIn equivalent
after establishment); TLS9 remains observed rather than retired. Separately,
`packages/transport-leanin` builds its four carriers over LeanIn v0.36.0's
(`02b5feb520ee03e2a33eef7cb38591c84be6e70a`; `flake.lock` node read-back holds
`narHash` `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=` and
`lastModified` `1798479674`; additive public API with no public API change to
existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or
awaitability row; #334 adds `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in `Pinned` computations with lexical restore, entry seeding from
firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts,
compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and
per-request keep-alive installation via `withLocal`; existing `Pinned`
signatures/awaitability unchanged; only non-test/non-doc source change
`LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/
`withLocal` and needs no source adaptation; compile-cone source-compatible)
pinned TCP carrier; LeanIn v0.36.0
splits its core into the inherited `leanin-core` package at
`.lake/packages/leanin/leanin-core` (the manifest's inherited path entry) and
folds its native archives into the single `libleanin_LeanIn.so` loader. The
WebSocket connection layer is
sc-http-lean's `WebSocketLeanin` (`packages/websocket-leanin` over
`packages/transport-leanin`), pinned at `sc-http-lean` v0.36.0
(`fa1034d25435b1f7f0cae1ead1d8fc0f149908b0`, annotated tag object
`2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` node read-back holds
`narHash` `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=` and
`lastModified` `1798588924`, the three Lake requirements and the package and
twelve example manifests carry that same `rev`/`inputRev`): the package's Lake requirements
name `http` plus the sub-directory requirements `«transport-leanin»`
(`packages/transport-leanin`) and `«websocket-leanin»`
(`packages/websocket-leanin`) at that revision, and `flake.nix` stages the full
sc-http-lean tree at `.lake/packages/sc-http-lean` with `package-overrides.json`
entries for the three packages (and applies the same staging to every example
through `stage_leanin_deps`). `WebSocketLeanin` owns the dial through
`TransportLeanin`, the HTTP Upgrade, the RFC 6455 frame/message pump (masking,
fragmentation, reassembly and UTF-8 checks, ping/pong, close handshake and close
code/reason) and the `Socket`-pattern byte-stream view; its RFC 6455 contracts
are sc-http-lean's `Http/WebSocket/*`, `packages/websocket-leanin/check/*` and
`tests/websocket/*`. `NatsTransport/LeanIn/WebSocket.lean` is only a thin
adapter: it validates a `.wss` `Tls.Config` before any dial and maps the
endpoint/TLS configuration onto `WebSocketLeanin.Config` and its
`TransportLeanin.Config` (`clientKind := .pinned`; `caFile`, `clientCertFile`
and `clientKeyFile` from `Tls.Config`, mapped to `caFile`,
`tlsClientCertFile` and `tlsClientKeyFile`; `Tls.Config.serverName` mapped to
`TransportLeanin.Config.tlsServerName` (sc-http-lean #248's adopted
server-name override, `none` for `ws://` or no override), so TLS SNI,
verification and `tlsFacts` use the effective server name while the URL
authority, Upgrade `Host` and resolver input stay the endpoint host with no
resolver mapping;
8 MiB message bound, 65,536 fragments, connect timeout, and the W3 knobs `writeQueue`,
`outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes`
defaulting to `writeFrameBytes` (1 MiB; `0` falls back) and `closeTimeout`
defaulting to `none`) and the worker's hooks/clock/stop onto
`TransportLeanin.Controls`, validates the `ws`/`wss` target before any dial,
opens one `SendMailbox` per connection via `openMailbox`/`Config.writeQueue`,
routes view `write` and `sendBinary` payloads through `SendMailbox.offer` plus
`Client.flushMailbox`/`FlushResult.writtenSeq` coverage (both split at the
effective chunk bound `min(Config.socketWriteChunkBytes,
writeQueue.maxQueuedBytes)` when `maxQueuedBytes` is positive, with the default
`writeFrameBytes` 1 MiB and `0` falling back; the adapter tracks unflushed
message count and payload octets and flushes before an offer would exceed
`writeQueue.maxQueuedMessages` or `writeQueue.maxQueuedBytes`, so payloads
beyond the queue byte bound complete as consecutive complete binary messages
instead of parking; `sendBinary` stays one message within the bound and splits
larger payloads the same way; a NATS `FLUSH`/PING buffer written after prior
`PUB` buffers is ordered after them at mailbox sequence and the pinned write
slot; each chunk a distinct complete binary message; `writeQueue.coalesce`
only batches wire frames in one carrier write; an oversized message over
`maxOutboundMessageBytes` is refused typed non-fatal `.messageLimit` before any
offer), holds one `writeLock` across the whole of each
`write`/`sendBinary`/`flush` enqueue-and-`flushMailbox` loop and `closeLock`
then `writeLock` for close/abort, keeps the read loop over
`ReceiveControls`/`receiveWith?` with `Http.WebSocket.RetainedBuffer` and
`takeView?`/`ByteView.toByteArray` for the retained suffix without a suffix
copy, orders close as stop the parked receive → await its settlement →
`Socket.close`, refuses text frames on the binary route as non-fatal
`.protocol`, treats an observed peer Close or abrupt carrier end as sticky view
EOF, and maps `WebSocketLeanin`'s errors onto the NATS-typed
`ConnectError`/`WebSocketError`.
The public `Channel` reads stay message-level while its writes use the view; the
worker connection engine's `ws`/`wss` channel uses the view for both. Mixing the
adapter's message-level and view reads is unsupported because the view's
retained suffix is not drained by `recv`/`recv?`. In the worker
connection engine, `tcp`/`tls` episodes run the compiled `PinnedConn`-carried
`connectionBody`/`connectionReader` machines over `Runtime.connectPinned`, while
`ws`/`wss` episodes run compiled non-`PinnedConn` `wsConnectionBody`/
`wsConnectionReader` machines spawned on the worker lane with `DispatchRoute`
awaits and a pinned `WebSocketLeanin` dial through `setupWebSocketChannel` (no
`Runtime.connectPinned` body, no second connection, a persistent reader parked
in the view read). The lane pairing is pinned at the `Task.Async.spawn` form and
`DispatchRoute.capture`, not LeanIn internals. Pinned v0.36.0 `WebSocketLeanin`
carries W1 write admission, close fencing and `Config.closeTimeout`, W2's
canonical `Http.WebSocket.Session` core, and W3's additive client surface; this
adapter adopts the one-mailbox write path (`openMailbox`, `offer`,
`flushMailbox`/`writtenSeq`, with the effective chunk bound capped by a
positive `writeQueue.maxQueuedBytes` and flush-before-offer on message/byte
bounds), the mapped `Config` knobs (`writeQueue`,
`outboundFragmentBytes`, `maxOutboundMessageBytes`, `socketWriteChunkBytes`,
and `closeTimeout` default `none`, with a caller-set bounded budget), and the
`RetainedBuffer`/`ByteView` retained-suffix representation, while
`Socket.readView?`/`readWithView?` delegation and `Client.startPump` are
deliberately not adopted (pinned view text-to-UTF-8/abrupt-end semantics, and
the pump's read-admission and persistent-reader duplication). `writeLock` spans
each whole write operation because pinned `flushMailbox` does not reserve
pending application writes and reports `closed := true` on a busy write slot
even when open, and close still orders stop-read →
await settlement → `Socket.close` because pinned close admission refuses an
active read `.busy`. Residual couplings: WS2's exact Upgrade
wording derives from the pinned `wrongStatus` message; the view-level
`StreamError` has no cleanup-cause constructor; close-after-local-close TLS
truncation is treated as peer-terminated release; an observed peer Close or
abrupt view end is ordinary end of stream for NATS reconnect, while malformed
frames stay protocol failures. sc-http-lean v0.36.0 moves the pin for `http`,
`«transport-leanin»` and `«websocket-leanin»` compile-cone source-compatible
with no compatibility shim, no production source adaptation, and no
nats-relevant API change (sc_tls v0.9.0 unchanged): it carries the earlier
HTTP-client/H2 and W3/adapter surfaces, leaving the `WebSocketLeanin` client
surface unchanged, and adds #260's server H2 start/complete telemetry and
`HttpOtel.ServerH2StartAdapter`, #261's client `CallOptions`/parenting/
lifecycle token/destination-role redaction, and #262's unified H1/h2c and TLS
H1/H2 streaming-sink routes — opt-in/inert or client-facade surfaces not
adopted here (no feature adoption). Its carried releases include #251's
end-to-end HTTP/3 client
benchmark (loopback-only), #252's explicit client protocol policy (auto
negotiation never selects or probes H3; H3 is opt-in), #254's `TransportQuic`
congestion-write retry and congestion-refusal retry, and #248's `tlsServerName`
server-name override (adopted here as the `Tls.Config.serverName` mapping), and
fixes #253's `TransportStd` HTTPS `BodySource` upload across TLS records (not
adopted here); its carried HTTP-client/H2 surface is
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on
retaining HTTP/2 streaming, the async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`,
typed `Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; `sc_tls` v0.9.0 remains unchanged. Available and
not adopted, deferred migrations: H2 non-retaining client streaming (#240,
`TransportLeanin` client streaming with `retainBody := false`), the adaptive
HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238,
`packages/http-server-leanin`), the H1 streaming-sink `Expect: 100-continue`
policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249,
`packages/transport-quic`) and `Tls.Server`; `Tls.Handshake` remains available
and not adopted. LeanIn v0.36.0 is an additive public API release with no
public API change to existing run/spawn/spawnAwait signatures and no new
classifier, effect-verb or awaitability row: #334 adds
`Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned`
computations with lexical restore, entry seeding from firing `Task.Ctx.local`,
propagation through `Pinned` ops/derived contexts, compiled/hand-written
`Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
installation via `withLocal`; existing `Pinned` signatures/awaitability
unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this
repository does not call `Pinned.local`/`withLocal` and needs no source
adaptation; compile-cone source-compatible.
Its own `Tls.lean` module drives the directly
required `sc_tls` v0.9.0 `Tls` library for direct `tls://` over that connected
handle; `wss://` maps its `caFile`, `clientCertFile`/`clientKeyFile` and
`serverName` override (`tlsServerName`) into `WebSocketLeanin`'s
`TransportLeanin`, which
drives the same `sc_tls` v0.9.0 session before the Upgrade. LeanIn
v0.36.0 declares no `sc_tls` dependency, and upstream LeanIn v0.18.0 removed
`LeanIn.Net.Tls` entirely and moved its `Http.*` modules to `sc-http-lean`. This
package requires `sc_tls` v0.9.0 (`d6496a88f9a08288b9fb418a40144095175deb86`;
`flake.lock` node read-back holds `narHash`
`sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=` and `lastModified`
`1798128037`) directly; the client `Tls.Session`/`Tls.Config`/`Tls.Error` API is
unchanged, `Tls.Handshake` remains available and not adopted, and `Tls.Server`
(the server-mode record session re-exported by `Tls`) is available and not
adopted. Its two libraries set
`precompileModules := true` for LeanIn's `@[extern]` opaques, its two umbrella
root modules exist for the lib-level dynlib plugin initializers, the root `Nats`
lean_lib carries `globs = ["Nats.*"]` so its shared library holds every core
module, and the adapter exposes a `ConnectedStream` view over the message-level
client for LeanIn's `BufReader`-class surfaces where adopted. The package's
Lake manifest and the root flake's `leanin`, `sc-http-lean` and
`sc-tls-lean-v09` inputs are separate declarations and resolutions.
`scripts/packages-build.sh` is the separate build-only helper (the core build,
`nats-test`, and every package and example build).
`packages/README.md` states the boundary and the interfaces a package plugs
into. When a package adds a dependency, that dependency belongs in the flake's
check inputs and in that package's manifest, never in the core.

`packages/transport-leanin` runs in that gate: `scripts/check.sh` builds its six contract drivers and runs a partial selector
list (full list: `scripts/check.sh:86-137,384-416`); its TLS and `wss://`
selectors (including `tls-mtls`, `tls-server-name`, `tls-insecure-refused`,
`tls-facts`, `tls-reload`, `wss-server-name`, `wss-mtls`, `tls-required`,
`connection-tls-facts`, `client-tls-config` and `client-wss-config`), the client
cluster discovery and failover selector (`cluster`, CD1–CD5), service `tls` and
channel `wsf` are in the slow set.
`Nats.Connection` parses and carries `INFO.connect_urls` as data and never follows
an advertised address; the LeanIn transport maintains the seed and advertised
server pool (`Connection.Config.seeds`, `Connection.serverPool`,
`Connection.currentEndpoint?`) and follows it for failover under the shared
recovery policy, while caller `close`/`drain` stay terminal. Advertised
`connect_urls` are client TCP listener addresses (`ws_connect_urls` is not
parsed), so a `ws`/`wss` route dialing an advertised address may fail behind a
ws/wss-only ingress or distinct WS port and fall through the pool and seeds; the
live cluster contracts CD1–CD5 run over plaintext `tcp`.
`packages/transport-leanin/tests/L0-pin-migration.contract.md` M7 pins the
three sc-http-lean requirements and the flake/manifest staging for them; M2–M5
retain their selector accounting, and the focused `ws3`/`ws18`–`ws25` selectors
(`ws23`, `ws24` and `ws25` are focused non-default selector additions) do not
enter the default gate counts. These commands remain the
package-local way to run one selector:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp1'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client lifecycle'
```

Its contracts live in its own `tests/`; the channel driver's other selectors
(`tcp2`, `tcp3`, `tls1`–`tls8`, `ws1`–`ws4`, `ws18`–`ws25`, `wsf`, `wss1`–`wss3`,
`can5`, the `lbc*` set and `l1c1`–`l1c4`; the scripted-transport adapter
contracts `ws5`–`ws17` and the pruned `L1-ws-adapter-*.md` and
`L1-channel-ws-extension-refusal.contract.md` files are gone, while `ws3` was
re-expressed as the pre-dial target refusal and the eight `ws18`–`ws25`
contracts are the retained NATS-visible adapter contracts, with focused `ws23`
(Config knobs), `ws24` (explicit bounded `closeTimeout`) and `ws25`
(queue-bounded write/send chunking))
and the client's `tcp`, `tls`, `lifecycle`, `errors`, `ws`, `wss`, `fetch`,
`cross-call`, `released-loop`, `connection-handle`, `client-handle`,
`reconnect-replay`, `reconnect-controls`, `worker-local`, `worker-reconnect`
and `worker-carriers` selectors are listed in
`packages/transport-leanin/README.md`, where the focused, non-default
`reconnect-replay` covers one established loss on each of the four carriers and
`reconnect-controls` the initial-retry controls and exhausted replacement
deadlines on plaintext `tcp`, and the focused `worker-local`, `worker-reconnect`
and `worker-carriers` cover one connection per worker with worker identity and
refusals, per-worker reconnect and the worker's own `tls://`/`wss://` carriers;
the `tcp` client contract also drives grouped delivery through
`Client.subscribe`'s optional queue group. The package has a service driver: the
five service entry points (`start`, `startMachine`, `startWildcard`,
`startQueueGroup`, `startMachineQueueGroup`) are present, with the `service`,
`machine`, `drain`, `failure`, `wildcard`, `overlap`, `service-handle`, `tls`,
`c2`, `service-without-hp4`, `wconn`, `topology`, `handler-publish`,
`handler-await` and `handler-http` selectors. The `service`
selector covers handler publishing for the IO `start` and `startQueueGroup`
routes via `packages/transport-leanin/tests/L4-service.contract.md`; the
compatibility fallback for those IO routes is their deferred FIFO
`respondWithPublish`. The compiled-machine selectors `handler-publish`,
`handler-await` and `handler-http` cover C14–C16 in
`packages/transport-leanin/tests/L4-machine-handler.contract.md`: true-during
`Capability.publish` and typed submit refusal, awaited `Capability.request`
with lane locality and two-worker drain, and a real `sc-http-lean` exchange
through the supplied `HttpPool` with typed exchange failures. They are named
commands on the service driver outside that default gate loop. The `failure`
selector also carries C13, the five service routes over a loopback `ws://`
websocket listener, and the slow `tls` selector also carries WS2, the same five
routes over a loopback `wss://` TLS websocket listener, beside the unchanged
TLS7 rows. Each route
takes a `Service` handle created by `Connection.service` and registers durable
subscriptions on that service handle's worker connection over all four
carriers — `tcp`, `tls`, `ws` and `wss` — through the per-worker connection
engine and its socket view. The package's dispatch driver pins its own surface
with default selectors `ar`, `ha`, `hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec`;
queue-group distribution is pinned by `hq`, per-subscription fault scoping on
the connection worker by `hf`, one connection per worker by `wconn`, service
topology by `topology`, worker-bound pull take/ack refusal by `pull-worker`, and
end-to-end per-subscription ordering by `hd`. The focused, non-default
`worker-source`, `pull-worker`, `hoff`, `shared`, `hoff-owner`, `hoff-destroy`,
`pull-close`, `return-queued`, `compiled-loop` and `compiled-local` selectors
and the service `wildcard`, `overlap`, `c2`, `service-without-hp4`, `wconn`,
`topology`, `handler-publish`, `handler-await` and `handler-http` selectors
live in the package README and contracts; `compiled-loop` evaluates ten relations over the
elaborated `NatsTransport.LeanIn.Dispatch` module environment rather than
source text, and `compiled-local` evaluates eight relations over `Dispatch.lean`
source. The former `hoff-source` and `cleanup-fault`
dispatch selectors are not part of the driver.

`lean-toolchain` and the flake's `leanPackages.lean4` are one unit: moving one
without the other gives a `lake` that tries to fetch a toolchain of its own, and
the failure looks like a build failure rather than a missing toolchain.

## Verification

A property is established by the strongest instrument that fits it, and a claim
says which instrument produced it.

- An invariant over the pure core is proven as a theorem, not sampled by a
  check. A theorem's axiom dependencies are collected by a build-enforced check
  that fails compilation when the theorem rests on `sorryAx` or on any axiom
  outside `{propext, Classical.choice, Quot.sound}` — the command
  `#assert_core_axioms` in `Nats/Connection/Invariants.lean`, imported by
  `Nats.lean` — and the check reports every theorem it examined, passing or
  failing, so a clean run is visible rather than merely silent. A theorem whose
  audit is not clean does not establish its invariant, however green the rest of
  the build.
- Byte-level and API-level behavior is covered by a check in `NatsTest`, run by
  `nats-test`. The `NatsTest` library and `nats-test` executable are default
  targets, so `lake build` compiles both; compiling a check does not run it, and
  a failing assertion is reported only when `nats-test` runs, which
  `scripts/packages-build.sh` and `nix flake check` make it do. A check drives
  the public API with literal bytes and asserts on the ordered effects a caller
  and a transport would carry out.
- `packages/auth/scripts/test.sh` (pure and live), the auth-nkey pure checks,
  flow contract and live script, the echo and JetStream example builds and their
  contract steps — including the service example's JS1–JS5 and JSB3–JSB6 and the
  queue, push-window, service-micro and dead-letter examples' JQ1, PW1/PW1-CAP,
  SM1–SM17 and JDP1–JDP4, and the system-plane example's SP5–SP9 — are run by
  `scripts/check.sh`, as is the
  `leanin-nats-transport`
  package: its six contract drivers are explicit in the script rather than
  derived, and its plain TCP/WebSocket channel and client selectors, fetch run,
  service selectors, dispatch selectors (`ar`, `ha`, `hc`, `hb`, `hw`, `hf`,
  `hq`, `hd`, `ec`) and the broker-backed JetStream driver's selectors (`c1`–`c6`,
  `c7a`, `c7b`, `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`,
  `broker`) are in the default set. The slow set under `scripts/check-slow.sh`
  is LeanIn's channel and client TLS/`wss://` selectors (including the
  mTLS, server-name, insecure-refusal, facts, reload, `tls_required` and
  TLS/WSS configuration selectors), the client cluster discovery and failover
  selector (`cluster`, CD1–CD5), the service `tls` selector and the channel
  `wsf` framing probe; `nix flake check` builds the
  packages, the gate's explicit example builds and the pure checks in a sandbox
  and prints `skipped` for each live step, while the live example scenarios run
  in the workspace gate (the check workflow's `live` job runs it with
  `NATS_LEAN_SANDBOX` unset).
- Server behavior is observed against a real broker once a transport lands, and
  a claim about it says what was observed and against which broker. Until then
  it is not claimed: a scripted byte sequence establishes what the client emits
  for those bytes, not what a server accepts. The direct-TLS and `wss://`
  observations use a loopback `nats-server` 2.15.3 listener, test-controlled
  loopback peers and, where a scenario needs one, a test-only terminator. None
  is a general server, proxy or trust-store guarantee.
- The shared `sc_tls` v0.9.0 OpenSSL session is trusted native code: OpenSSL
  makes the trust, chain and host-name decisions for the LeanIn transport's
  direct `tls://` and `wss://` TLS, and the contracts observe the refusals and
  the accepted connections rather than proving that a peer was verified.
  `packages/transport-leanin` drives it for direct `tls://` through its own
  `Tls.lean` over the directly required `sc_tls` v0.9.0 session; for `wss://` it
  maps the endpoint's `caFile`, `clientCertFile`/`clientKeyFile` and
  `serverName` override (`tlsServerName`) into
  `WebSocketLeanin`/`TransportLeanin`, which
  drives that same shared `sc_tls` v0.9.0 session before the Upgrade.
- `packages/transport-leanin`'s TLS boundary is its own `Tls.lean` adapter over
  the directly required `sc_tls` v0.9.0 session and its OpenSSL bridge, trusted on the
  same terms. Verification is mandatory: `insecureSkipVerify := true` is refused
  typed before any connection or TLS byte because pinned `sc_tls` v0.9.0 exposes
  no verification-off hook (sc-tls-lean #26); `Tls.Facts.verified` is derived
  from mandatory-verification handshake completion (sc-tls-lean #27). The
  observed LeanIn boundary coverage is the channel `tls1`–`tls8`, `wss1`–`wss3`
  and `wsf` selectors, the channel `tls-mtls` (TLS10–TLS11), `tls-server-name`
  (TLS12), `tls-insecure-refused` (TLS13), `tls-facts` (TLS14), `tls-reload`
  (TLS15), `wss-server-name` (WSS8) and `wss-mtls` (WSS9) selectors, the client
  `tls`/`wss` selectors including the ported TLS2/3/5/8/9 relations and the new
  `client-tls-config` (C25), `client-wss-config` (C26), `tls-required` (C23)
  and `connection-tls-facts` (C24) selectors, and the service `tls` selector
  (TLS7 plus the WS2 wss service routes). Channel WSS2
  (C11) passes with the exact TLS refusal
  `the server's certificate chain did not verify`; the untrusted connection
  receives no Upgrade. TLS2/3/5 are kept-as and ported, TLS7 is ported to the
  service driver, and TLS8/9 are ported with the `.transport` nested-cause
  category rename so an abrupt idle verified close remains observed rather than
  retired.
- A focused observation is used only for a property that can be neither proven
  nor checked, and it is recorded with what was observed, because it does not
  repeat itself.

## Tests

- Checks live in `NatsTest/`, in the `NatsTest` library, and run from the
  `nats-test` executable. Both are default targets, so a default `lake build`
  compiles them, but it does not run them: a check that does not elaborate fails
  `lake build`, while a check whose assertion fails is reported only by
  `nats-test`. `scripts/check.sh` runs the core suite, the auth package checks,
  the auth-nkey pure checks, flow contract and live script, the echo and
  JetStream echo builds and the JetStream examples' contract steps (the service
  example's build and JS1–JS5 and JSB3–JSB6, and the queue, push-window,
  service-micro and dead-letter examples' builds and JQ1, PW1/PW1-CAP, SM1–SM17
  and JDP1–JDP4, and the system-plane example's build and SP5–SP9), and
  the LeanIn package's explicit contract drivers and default selectors; LeanIn's
  channel and client TLS/`wss://` selectors (including the mTLS, server-name,
  insecure-refusal, facts, reload, `tls_required` and TLS/WSS configuration
  selectors), service `tls` (TLS7 plus the WS2 wss service routes) and channel
  `wsf` are
  the slow set under `scripts/check-slow.sh`; the three compiled-machine
  capability selectors `handler-publish`, `handler-await` and `handler-http` are
  named commands on the service driver outside both gate loops; `nix flake check` builds the
  packages, example builds and the pure checks in a sandbox and prints `skipped`
  for each live step, while the live example scenarios run in the workspace gate
  (the check workflow's `live` job runs it with `NATS_LEAN_SANDBOX` unset).
- **JetStream API addressing.** `Nats.JetStream.ApiPrefix` is the checked API
  root (`default` `$JS.API`, `ofDomain?` `$JS.<domain>.API` for one subject
  token, `ofPrefix?` for any dotted-token root); `Admin.Client`, `Kv.Client`,
  `Object.Client` (and `Object.Client.create`), `Snapshot.Client` and the LeanIn
  `Client.Config`
  carry `apiPrefix : ApiPrefix := .default`, and every API subject builder takes
  an optional trailing `apiPrefix`. The LeanIn `Client.Config.apiPrefix` addresses
  `CONSUMER.MSG.NEXT` fetch requests while the application `subjectPrefix` stays
  application-only; KV `$KV...`/object `$O...` data subjects, payloads, headers
  and acknowledgement parsing stay unchanged, and the snapshot/restore client's
  server-returned `$JS.SNAPSHOT.ACK...` reply subjects and
  `$JS.SNAPSHOT.RESTORE...` deliver subject are used verbatim rather than rebuilt
  from the prefix. Live domain/prefix evidence is
  scoped to `nats-server` v2.15.3; the mapped-prefix scenario uses static
  explicit accounts only (no operator-plane/JWT/resolver management), observed
  domain `$JS.ACK` replies parsed as the 9-token v1 form so no domain-token
  `$JS.ACK` shape is claimed, and AD21 observes the domain-configured snapshot
  and restore requests on `$JS.AD21DOM.API.STREAM.SNAPSHOT.<stream>` and
  `$JS.AD21DOM.API.STREAM.RESTORE.<stream>` mapped to `$JS.API.STREAM.*` with
  unprefixed `$JS.SNAPSHOT.*` chunk subjects.
- **Snapshot delivery subscription capacity.** `Nats.JetStream.Snapshot.maxSubscriptionCapacity`
  is `32769`: on nats-server v2.15.3 the snapshot server clamps `chunk_size` to
  1 KiB..1 MiB and `window_size` to 1 KiB..32 MiB, sets
  `wndSize = max(window_size, chunk_size)` and
  `maxInflight = wndSize / chunk_size` (at most `32 MiB / 1 KiB = 32768`),
  sends at most `maxInflight` data chunks before acknowledgements including the
  reply-less trailing partial chunk on a slot, and sends the terminal message
  without a slot, so `maxInflight + 1` messages can be offered; a host's
  snapshot delivery subscription must hold at least that many (or otherwise
  guarantee no drop), and the example `snapshotHost` sizes each subscription to
  it. The bound is scoped to nats-server v2.15.3's clamps; AD22 is its live
  evidence (default window over more than 64 chunks and the bounded-read
  timeout/recheck leg) beside AD19–AD21.
- **System-plane layer.** `Nats/Sys/` is transport-neutral: typed server and
  account monitoring, server control, account claims and user info models and
  strict decoders are pure, its `Host`/`Client` take caller-supplied `IO`
  callbacks, and `Nats.lean` imports `Nats.Sys`. The 115 pure checks in
  `NatsTest/Sys/` (23 shared, 44 server monitoring, 28 account monitoring and
  20 control/claims/user) and the `examples/sys-plane` SP5–SP9 live scenarios
  against a loopback `nats-server` v2.15.3 cover the surface; `examples/sys-plane/README.md`
  records the live-versus-pure coverage and the documented limitations
  (pure-only `ROUTEZ`/`GATEWAYZ`/`LEAFZ` and nonzero-duration `PROFILEZ`,
  empty `Connz` `connections: null`, `CLAIMS.DELETE` and valid-absent-key
  lookup, and the targeted `$SYS.REQ.USER.<user>.INFO` empty identity).
- The core suite has 816 checks, including the 19 header checks
  (`NatsTest/Client/Headers.lean`) covering `HeaderBlock.fromPairs`, the
  exact-byte merge helpers and canonical encoding, and the 115 system-plane
  checks in `NatsTest/Sys/`. The transport package's
  `connection-handle`, `client-handle` and `service-handle` selectors run in
  `scripts/check.sh`'s default client and service loops.
- A check names the property it establishes, not the function it calls:
  "HPUB reports the header size and the header-plus-payload total" rather than
  "encodeHpub works".
- Wire behavior gets a check that distinguishes *incomplete* (`none`) from
  *malformed* (an error). A truncated frame must stay retryable, and a frame
  that cannot become valid must not.
- A failing run prints each check's line and its expected and actual bytes;
  `Bytes` renders as text when it is printable ASCII and as hex otherwise, so
  the CRLFs in a frame stay visible.

## Style

- `Nats/Wire.lean` is pure: no `IO`, no sockets. Transport belongs in its own
  module.
- Payload lengths are byte counts. Do not compute them from `String.length`.
- Protocol docstrings cite the sentence of the protocol they implement.
