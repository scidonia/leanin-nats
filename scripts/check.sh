#!/usr/bin/env bash
# The workspace gate: build the core and run its checks, then build and run
# the optional packages' checks, the leanin-nats-transport package's drivers and
# selectors, the auth-nkey pure, flow and live checks, and every example
# package's build and live scenarios: echo; jetstream-echo (JE1–JE3); the
# fourteen JetStream KV scenarios (KV1–KV14); the fourteen JetStream object
# scenarios (JO1–JO14); the twenty-two JetStream administration scenarios
# (AD1–AD22); the JetStream service scenarios (JS1–JS5 and JSB3–JSB6; JSB1 and
# JSB2 are focused non-gate selectors); the queue scenario (JQ1); the push-window
# scenarios (PW1 and PW1-CAP); the service-micro scenarios (SM1–SM17); the
# dead-letter scenarios (JDP1–JDP4), and the sys-plane example's scenarios (SP5–SP9).
# In the slow set it runs the transport-leanin channel and client TLS and
# `wss://` selectors — including the client certificate/key and server-name
# configuration, insecure-skip-verify refusal, negotiated TLS facts, certificate
# reload and the `tls_required` plaintext refusal — the client cluster
# discovery and failover selector (`cluster`: pool contents and current server,
# later-INFO pool update and seed ordering, and failover to another known server),
# the service `tls` selector and the channel `wsf` framing probe.
#
# The auth-nkey live script generates its own operator and account credentials
# with `nats auth` and starts its own brokers, so the gate needs `natscli` but
# no prepared credentials.
#
# Each JetStream KV, object and administration scenario is its own step, so a
# failing scenario is named in the output. The step invokes the example's
# script with that scenario's selector; the script builds the example, starts
# the broker the scenario needs (JO2 runs a caller-supplied fake instead), and
# requires the selected driver, so an absent driver fails the step rather than
# passing as a build-only success.
#
# The leanin-nats-transport package's six contract driver executables (channel,
# client, service, dispatch, JetStream and standalone cluster) and their
# selectors are listed explicitly rather than derived. The plain TCP and
# WebSocket channel and client selectors, the service and dispatch selectors and
# the broker-backed JetStream selectors are in the default set; the channel and
# client TLS and `wss://` selectors — including client certificate/key and
# server-name configuration, insecure-skip-verify refusal, negotiated TLS facts,
# certificate reload and the `tls_required` plaintext refusal — the client
# cluster discovery and failover selector (`cluster`: pool contents and current
# server, later-INFO pool update and seed ordering, and failover to another
# known server), the service `tls` selector and the channel `wsf` framing probe
# are in the slow set. The LeanIn source is the flake's pinned input, and the
# package's own `.lake` fetches the same revision.
#
# The slow set generates temporary certificates and starts real brokers or
# test-controlled loopback peers, so it is not part of the default gate. Set
# `NATS_LEAN_SLOW=1` (or run `scripts/check-slow.sh`) to include it.
#
# This is the full gate; `scripts/packages-build.sh` is the separate build-only
# helper. `nix flake check` sets `NATS_LEAN_SANDBOX=1`, so its sandboxed run
# builds the packages and runs the pure checks and skips the live example
# scenarios, which start brokers and client processes; the check workflow's
# live job runs this gate unsandboxed with no CI-only skip, and it runs them. A
# step that fails stops the run.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

step() { printf '== %s\n' "$*"; }

# The flake's sandboxed check sets this: it builds the packages and runs the
# pure checks, while the live example scenarios start brokers and client
# processes and run in this gate, unsandboxed.  A skipped step names itself, so
# the sandboxed run's coverage is visible rather than silently smaller.
sandbox="${NATS_LEAN_SANDBOX:-}"
live() {
  step "$1"
  shift
  if [[ -n "$sandbox" ]]; then
    printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs this live scenario\n'
  else
    timeout --kill-after=10 "${NATS_LEAN_LIVE_TIMEOUT:-900}" "$@"
  fi
}

step "core: lake build"
lake build

step "core: nats-test"
./.lake/build/bin/nats-test

step "core: policy invariants"
lake build Nats.JetStream.Service.Policy.Invariants

step "packages/transport-leanin: build and contract drivers"
(cd packages/transport-leanin \
  && lake build \
  && lake build nats-transport-leanin-contract-channel \
       nats-transport-leanin-contract-client \
       nats-transport-leanin-contract-service \
       nats-transport-leanin-contract-dispatch \
       nats-transport-leanin-contract-jetstream \
       nats-transport-leanin-contract-cluster)

if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs these LeanIn live selectors\n'
else
step "packages/transport-leanin: channel checks (plain TCP and WebSocket)"
for selector in tcp1 tcp2 ws1 ws2 lbc1tcp lbc1ws lbc2tcp lbc2ws lbc4ws l1c1 l1c2 l1c3 l1c4 can5; do
  step "packages/transport-leanin: channel $selector"
  (cd packages/transport-leanin \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-channel "$selector")
done

step "packages/transport-leanin: client checks (plain TCP and WebSocket)"
for selector in tcp ws lifecycle errors cross-call released-loop connection-handle client-handle; do
  step "packages/transport-leanin: client $selector"
  (cd packages/transport-leanin \
    && unset NATS_LEANIN_C4_TEST_MODE \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-client "$selector")
done

step "packages/transport-leanin: client fetch"
(cd packages/transport-leanin \
  && timeout --kill-after=10 180 lake exe nats-transport-leanin-contract-client fetch)

step "packages/transport-leanin: service checks"
for selector in service machine drain failure service-handle; do
  step "packages/transport-leanin: service $selector"
  (cd packages/transport-leanin \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service "$selector")
done

step "packages/transport-leanin: dispatch checks"
for selector in ar ha hc hb hw hf hq hd ec; do
  step "packages/transport-leanin: dispatch $selector"
  (cd packages/transport-leanin \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-dispatch "$selector")
done

step "packages/transport-leanin: JetStream checks (broker-backed)"
for selector in c1 c2 c3 c4 c5 c6 c7a c7b c8 c9 kv object flow try-next pull push broker; do
  step "packages/transport-leanin: JetStream $selector"
  (cd packages/transport-leanin \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-jetstream "$selector")
done
fi

step "packages/auth: build and checks, pure and live (its own brokers)"
if [[ -n "$sandbox" ]]; then
  (cd packages/auth && lake build)
  printf '   skipped: the sandboxed check builds the auth package; the workspace gate runs its pure and live checks\n'
else
  timeout --kill-after=10 "${NATS_LEAN_LIVE_TIMEOUT:-900}" bash packages/auth/scripts/test.sh
fi

step "packages/auth-nkey: build and pure checks"
(cd packages/auth-nkey && lake build)
if [[ -n "$sandbox" ]]; then
  printf ' skipped: the sandboxed check builds the auth-nkey package; the workspace gate runs its pure executable\n'
else
  (cd packages/auth-nkey && timeout --kill-after=10 120 ./.lake/build/bin/nats-auth-nkey-test)
fi

step "examples/auth-nkey: build and run the flow contract"
(cd examples/auth-nkey && lake build nats-auth-nkey-flow-contract)
if [[ -n "$sandbox" ]]; then
  printf ' skipped: the sandboxed check builds the auth-nkey flow contract; the workspace gate runs it\n'
else
  (cd examples/auth-nkey && timeout --kill-after=10 120 ./.lake/build/bin/nats-auth-nkey-flow-contract)
fi

# There is no CI-only skip for the auth-nkey flow contract or live script:
# the check workflow's live job runs this gate with NATS_LEAN_SANDBOX unset,
# so the flow contract above and the live script below run in CI like every
# other live step. The sandboxed check builds the flow contract and skips it,
# and the sandbox branch of live() reports the live script as skipped, as it
# does for every live step. A CI-only exclusion here would hide coverage from
# the workflow job that runs the workspace gate unsandboxed. The live()
# wrapper bounds the live script with timeout --kill-after=10.

live "examples/auth-nkey: live checks (its own brokers)" bash examples/auth-nkey/scripts/test.sh

step "examples/echo: build"
(cd examples/echo && lake build)

step "examples/jetstream-echo: build"
(cd examples/jetstream-echo && lake build && lake build jetstream-echo-fault-server)

live "examples/jetstream-echo: live round trip" bash examples/jetstream-echo/scripts/test.sh

live "examples/jetstream-echo: terminal malformed work (JE2)" bash examples/jetstream-echo/scripts/test.sh JE2

live "examples/jetstream-echo: failed echo publication and redelivery (JE3)" bash examples/jetstream-echo/scripts/test.sh JE3

live "examples/jetstream-kv: put, get and delete, absent and deleted keys (KV1)" bash examples/jetstream-kv/scripts/test.sh KV1

live "examples/jetstream-kv: create-if-absent refuses an existing key (KV2)" bash examples/jetstream-kv/scripts/test.sh KV2

live "examples/jetstream-kv: compare-and-update refuses a stale revision (KV3)" bash examples/jetstream-kv/scripts/test.sh KV3

live "examples/jetstream-kv: bucket watch returns put, delete and purge in order (KV4)" bash examples/jetstream-kv/scripts/test.sh KV4

live "examples/jetstream-kv: key watch filters another key's publish (KV5)" bash examples/jetstream-kv/scripts/test.sh KV5

live "examples/jetstream-kv: history returns a key's revisions and delete marker (KV6)" bash examples/jetstream-kv/scripts/test.sh KV6

live "examples/jetstream-kv: purge removes old revisions and history keeps the marker (KV7)" bash examples/jetstream-kv/scripts/test.sh KV7

live "examples/jetstream-kv: bucket and key watches report writer events in order (KV8)" bash examples/jetstream-kv/scripts/test.sh KV8

live "examples/jetstream-kv: live bucket keys omit markers and return after a put (KV9)" bash examples/jetstream-kv/scripts/test.sh KV9

live "examples/jetstream-kv: bucket info, counts, update, storage refusal and delete (KV10)" bash examples/jetstream-kv/scripts/test.sh KV10

live "examples/jetstream-kv: per-entry TTL readable then expiring to no-message, control survives (KV11)" bash examples/jetstream-kv/scripts/test.sh KV11

live "examples/jetstream-kv: wildcard watches a.* and a.> deliver matching keys and exclude siblings (KV12)" bash examples/jetstream-kv/scripts/test.sh KV12

live "examples/jetstream-kv: bucket purge returns the stored count, erases markers and keeps the stream (KV13)" bash examples/jetstream-kv/scripts/test.sh KV13

live "examples/jetstream-kv: domain-configured bridge and KV client address API and fetch under the domain prefix with a default-prefix control (KV14)" bash examples/jetstream-kv/scripts/test.sh KV14

live "examples/jetstream-object: multi-chunk object round trip, list and delete (JO1)" bash examples/jetstream-object/scripts/test.sh JO1

live "examples/jetstream-object: failed chunk purge after the tombstone is reported (JO2)" bash examples/jetstream-object/scripts/test.sh JO2

live "examples/jetstream-object: metadata watch delivers puts and delete as typed entries (JO3)" bash examples/jetstream-object/scripts/test.sh JO3

live "examples/jetstream-object: bucket lifecycle applies settings and deletes the stream (JO4)" bash examples/jetstream-object/scripts/test.sh JO4

live "examples/jetstream-object: object and bucket links name the target bucket (JO5)" bash examples/jetstream-object/scripts/test.sh JO5

live "examples/jetstream-object: seal succeeds and a later put is refused as sealed (JO6)" bash examples/jetstream-object/scripts/test.sh JO6

live "examples/jetstream-object: metadata update replaces description and user metadata (JO7)" bash examples/jetstream-object/scripts/test.sh JO7

live "examples/jetstream-object: link get follows a chain and refuses bucket and cyclic links (JO8)" bash examples/jetstream-object/scripts/test.sh JO8

live "examples/jetstream-object: streamed put from a source and get to a sink with chunk-bounded callbacks (JO9)" bash examples/jetstream-object/scripts/test.sh JO9

live "examples/jetstream-object: object info lists stored chunks and digest, refusing a missing object (JO10)" bash examples/jetstream-object/scripts/test.sh JO10

live "examples/jetstream-object: resumable upload resumes by index and per-chunk digest without duplicating the prefix (JO11)" bash examples/jetstream-object/scripts/test.sh JO11

live "examples/jetstream-object: resume refuses missing, unexposed or index-0-conflicting stored prefixes with available-prefix controls (JO12)" bash examples/jetstream-object/scripts/test.sh JO12

live "examples/jetstream-object: corrupted stored chunk refused as a typed digest mismatch with a control (JO13)" bash examples/jetstream-object/scripts/test.sh JO13

live "examples/jetstream-object: domain-configured bridge and object client address API and fetch under the domain prefix with a default-prefix control (JO14)" bash examples/jetstream-object/scripts/test.sh JO14

step "examples/jetstream-admin: build"
(cd examples/jetstream-admin && lake build)

live "examples/jetstream-admin: stream create, info, update and delete (AD1)" bash examples/jetstream-admin/scripts/test.sh AD1

live "examples/jetstream-admin: consumer create, info and delete (AD2)" bash examples/jetstream-admin/scripts/test.sh AD2

live "examples/jetstream-admin: stream and consumer lists and names report created objects (AD3)" bash examples/jetstream-admin/scripts/test.sh AD3

live "examples/jetstream-admin: stream config breadth round trip through create and info (AD4)" bash examples/jetstream-admin/scripts/test.sh AD4

live "examples/jetstream-admin: consumer config breadth round trip through create and info (AD5)" bash examples/jetstream-admin/scripts/test.sh AD5

live "examples/jetstream-admin: direct get reads stored messages by sequence and last subject (AD6)" bash examples/jetstream-admin/scripts/test.sh AD6

live "examples/jetstream-admin: fetch a stored message by sequence with parsed headers (AD7)" bash examples/jetstream-admin/scripts/test.sh AD7

live "examples/jetstream-admin: delete a stored message and surface the typed missing-sequence error (AD8)" bash examples/jetstream-admin/scripts/test.sh AD8

live "examples/jetstream-admin: purge a stream by sequence and keep bounds and report the removed count (AD9)" bash examples/jetstream-admin/scripts/test.sh AD9

live "examples/jetstream-admin: purge a stream by subject filter and leave nonmatching messages (AD10)" bash examples/jetstream-admin/scripts/test.sh AD10

live "examples/jetstream-admin: account info and limits match the configured account limits (AD11)" bash examples/jetstream-admin/scripts/test.sh AD11

live "examples/jetstream-admin: consumer pause and resume with structured info (AD12)" bash examples/jetstream-admin/scripts/test.sh AD12

live "examples/jetstream-admin: domain-configured admin round-trip addresses API, direct-get and publish under the domain prefix with a default-prefix control (AD13)" bash examples/jetstream-admin/scripts/test.sh AD13

live "examples/jetstream-admin: account-local mapped and imported prefix reaches account B's API with an unmapped refusal and a default-prefix control (AD14)" bash examples/jetstream-admin/scripts/test.sh AD14

live "examples/jetstream-admin: consumer priority/pause config round trip (AD15)" bash examples/jetstream-admin/scripts/test.sh AD15

live "examples/jetstream-admin: typed consumer priority-group info state (AD16)" bash examples/jetstream-admin/scripts/test.sh AD16

live "examples/jetstream-admin: general publish Nats-TTL expiry, max_age bound and typed refusals (AD17)" bash examples/jetstream-admin/scripts/test.sh AD17

live "examples/jetstream-admin: stream subject transforms config and live transformed storage (AD18)" bash examples/jetstream-admin/scripts/test.sh AD18

live "examples/jetstream-admin: multi-chunk stream snapshot and restore round trip (AD19)" bash examples/jetstream-admin/scripts/test.sh AD19

live "examples/jetstream-admin: snapshot and restore typed errors for unknown streams, existing streams and corrupt or truncated chunk sources (AD20)" bash examples/jetstream-admin/scripts/test.sh AD20

live "examples/jetstream-admin: domain-configured snapshot and restore API prefix, server-returned chunk subjects and default-prefix control (AD21)" bash examples/jetstream-admin/scripts/test.sh AD21

live "examples/jetstream-admin: default-window snapshot in-flight delivery and bounded read (AD22)" bash examples/jetstream-admin/scripts/test.sh AD22

step "examples/sys-plane: build"
(cd examples/sys-plane && lake build)

live "examples/sys-plane: live server monitoring against a loopback system-account broker (SP5)" bash examples/sys-plane/scripts/test.sh SP5

live "examples/sys-plane: live account monitoring against a loopback system-account broker (SP6)" bash examples/sys-plane/scripts/test.sh SP6

live "examples/sys-plane: live server control against a loopback system-account broker (SP7)" bash examples/sys-plane/scripts/test.sh SP7

live "examples/sys-plane: live account claims against an operator and full resolver broker (SP8)" bash examples/sys-plane/scripts/test.sh SP8

live "examples/sys-plane: live user info against a loopback system-account broker (SP9)" bash examples/sys-plane/scripts/test.sh SP9

step "examples/jetstream-service: build"
(cd examples/jetstream-service && lake build)

live "examples/jetstream-service: publish, deliver and settle over the service (JS1)" bash examples/jetstream-service/scripts/test.sh JS1

live "examples/jetstream-service: pull bounded window (JS2)" bash examples/jetstream-service/scripts/test.sh JS2

live "examples/jetstream-service: failed-handler redelivery (JS3)" bash examples/jetstream-service/scripts/test.sh JS3

live "examples/jetstream-service: pull failure exit (JS4)" bash examples/jetstream-service/scripts/test.sh JS4

live "examples/jetstream-service: domain-configured bridge and service setup address API and fetch under the domain prefix with push/pull settlement and a default-prefix control (JS5)" bash examples/jetstream-service/scripts/test.sh JS5

live "examples/jetstream-service: grouped non-explicit acknowledgement policy is refused before transport (JSB3)" bash examples/jetstream-service/scripts/test.sh JSB3

live "examples/jetstream-service: ungrouped none push dispatches without settlement and pull refuses none (JSB4)" bash examples/jetstream-service/scripts/test.sh JSB4

live "examples/jetstream-service: ungrouped all push settles cumulatively and refuses unsafe policy configurations (JSB5)" bash examples/jetstream-service/scripts/test.sh JSB5

live "examples/jetstream-service: working outcome is exposed under explicit and all with ordered nonterminal settlement and refused under none (JSB6)" bash examples/jetstream-service/scripts/test.sh JSB6

step "examples/jetstream-queue: build"
(cd examples/jetstream-queue && lake build)

live "examples/jetstream-queue: a group routes each delivery to one worker and settles once (JQ1)" bash examples/jetstream-queue/scripts/test.sh JQ1

step "examples/jetstream-push-window: build"
(cd examples/jetstream-push-window && lake build)

live "examples/jetstream-push-window: capped order, omitted default and zero window (PW1)" bash examples/jetstream-push-window/scripts/test.sh PW1

live "examples/jetstream-push-window: finite window cap over a fake transport (PW1-CAP)" bash examples/jetstream-push-window/scripts/test.sh PW1-CAP

step "examples/service-micro: build"
(cd examples/service-micro && lake build)

live "examples/service-micro: discovery answers PING for the instance (SM1)" bash examples/service-micro/scripts/test.sh SM1

live "examples/service-micro: discovery answers INFO for the endpoints (SM2)" bash examples/service-micro/scripts/test.sh SM2

live "examples/service-micro: STATS reports completed work and its start instant (SM3)" bash examples/service-micro/scripts/test.sh SM3

live "examples/service-micro: STATS observes in-flight work (SM4)" bash examples/service-micro/scripts/test.sh SM4

live "examples/service-micro: duplicate endpoint subjects are refused (SM5)" bash examples/service-micro/scripts/test.sh SM5

live "examples/service-micro: reserved discovery subjects are refused (SM6)" bash examples/service-micro/scripts/test.sh SM6

live "examples/service-micro: a control character in a field still parses as JSON (SM7)" bash examples/service-micro/scripts/test.sh SM7

live "examples/service-micro: invalid service names are refused with their rule message (SM8)" bash examples/service-micro/scripts/test.sh SM8

live "examples/service-micro: invalid semantic versions are refused with their rule message (SM9)" bash examples/service-micro/scripts/test.sh SM9

live "examples/service-micro: a configured discovery prefix serves the configured subjects (SM10)" bash examples/service-micro/scripts/test.sh SM10

live "examples/service-micro: a configured queue group is reported in INFO (SM11)" bash examples/service-micro/scripts/test.sh SM11

live "examples/service-micro: a configured queue group is reported in STATS (SM12)" bash examples/service-micro/scripts/test.sh SM12

live "examples/service-micro: grouped instances keep prefixed discovery plain (SM13)" bash examples/service-micro/scripts/test.sh SM13

live "examples/service-micro: grouped instances share one endpoint handler (SM14)" bash examples/service-micro/scripts/test.sh SM14

live "examples/service-micro: endpoint group membership matches the configured name (SM15)" bash examples/service-micro/scripts/test.sh SM15

live "examples/service-micro: a raising endpoint answers with the ADR-32 error response (SM16)" bash examples/service-micro/scripts/test.sh SM16

live "examples/service-micro: the typed service-error parser binds ADR-32 error headers (SM17)" bash examples/service-micro/scripts/test.sh SM17

step "examples/jetstream-dlq: build"
(cd examples/jetstream-dlq && lake build)

live "examples/jetstream-dlq: a duplicate idempotency key settles without a second handler invocation (JDP1)" bash examples/jetstream-dlq/scripts/test.sh duplicate

live "examples/jetstream-dlq: an exhausted delivery is retried, dead-lettered once and terminated (JDP2)" bash examples/jetstream-dlq/scripts/test.sh dead-letter

live "examples/jetstream-dlq: the dedupe store evicts at its bound without disturbing a settlement (JDP3)" bash examples/jetstream-dlq/scripts/test.sh eviction

live "examples/jetstream-dlq: the delivery policy requires explicit acknowledgement and passes working without a dedupe record (JDP4)" bash examples/jetstream-dlq/scripts/test.sh policy-boundary

if [[ "${NATS_LEAN_SLOW:-0}" == "1" ]]; then
  step "packages/transport-leanin: channel TLS and WebSocket checks"
  for selector in tls1 lbc1tls lbc2tls lbc1wss lbc2wss lbc4wss wss1 wss2 wss3 wsf tls-mtls tls-server-name tls-insecure-refused tls-facts tls-reload wss-server-name wss-mtls; do
    step "packages/transport-leanin: channel $selector"
    (cd packages/transport-leanin \
      && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-channel "$selector")
  done

  step "packages/transport-leanin: client TLS and WebSocket checks"
  for selector in tls wss tls-required connection-tls-facts client-tls-config client-wss-config; do
    step "packages/transport-leanin: client $selector"
    (cd packages/transport-leanin \
      && unset NATS_LEANIN_C4_TEST_MODE \
      && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-client "$selector")
  done

  if [[ -z "$sandbox" ]]; then
    step "packages/transport-leanin: client cluster discovery and failover"
    (cd packages/transport-leanin \
      && unset NATS_LEANIN_C4_TEST_MODE \
      && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-cluster cluster)
  else
    printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs this LeanIn live scenario\n'
  fi

  step "packages/transport-leanin: service tls check"
  (cd packages/transport-leanin \
    && timeout --kill-after=10 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls)

else
  printf '== slow contracts (NATS_LEAN_SLOW=1 to run): LeanIn channel TLS/WSS (including mTLS, server-name override, insecure-skip-verify refusal, TLS facts, certificate reload) and wsf, client tls/wss (including tls-required, connection TLS facts, TLS/WSS configuration), client cluster discovery and failover, and service tls selectors\n'
  printf '   run NATS_LEAN_SLOW=1 %s (or scripts/check-slow.sh) to include it\n' "$0"
fi
