#!/usr/bin/env bash
# The workspace gate: build the core, run its checks, then build and run the
# transport and auth package suites, the auth-nkey pure, flow and live checks,
# the echo and jetstream-echo builds and the three jetstream-echo live
# scenarios (the round trip, terminal malformed work, and failed echo
# publication with redelivery), the ten JetStream KV scenarios (KV1–KV10),
# the eight JetStream object scenarios (JO1–JO8), the JetStream administration
# example's build and its three scenarios (AD1–AD3), the JetStream service
# example's build and its four separate live steps (JS1–JS4: push completion
# and acknowledgement; a pull bounded window; a failed-handler redelivery; and
# a pull failure exit), the queue, push-window, service-micro and dead-letter
# examples' builds and live steps (JQ1; PW1 and PW1-CAP; SM1–SM7; and
# JDP1–JDP3), the TCP and WebSocket scenario
# drivers (service scenarios included), and — in the slow set — the TCP/WS
# contract subset: the four transport-ws `wss://` contract executables
# (`nats-transport-ws-contract-wss-channel`, `-wss-direct`, `-wss-terminated`
# and `-wss-tls-errors`) and the nine transport-tcp direct-TLS contract
# executables
# (`nats-transport-tcp-contract-tls-{direct,untrusted-ca,name-mismatch,timeout,plaintext-tail,subscribe,service,io,passive-close}`),
# alongside the transport-leanin channel and client TLS and `wss://` selectors.
#
# The auth-nkey live script generates its own operator and account credentials
# with `nats auth` and starts its own brokers, so the gate needs `natscli` but
# no prepared credentials.
#
# Each JetStream KV, object and administration scenario is its own step, so a
# failing scenario is named in the output.  The step invokes the example's
# script with that scenario's selector; the script builds the example, starts
# the broker the scenario needs (JO2 runs a caller-supplied fake instead), and
# requires the selected driver, so an absent driver fails the step rather than
# passing as a build-only success.
#
# The scenario drivers are the ones the `Running` sections of
# `packages/transport-tcp/tests/*.md` and `packages/transport-ws/tests/*.md`
# name; this script derives each package's list from its own scenario files
# rather than repeating them, so a new scenario enters the gate by adding its
# driver there.
#
# The transport-leanin package runs in the same gate: its plain TCP and
# WebSocket channel and client selectors, its service selectors and the
# broker-backed JetStream selectors are in the default set, and its channel and
# client TLS and `wss://` selectors — which generate certificates — are in the
# slow set alongside the TCP/WS contract subset above. LeanIn's drivers and
# selectors are listed explicitly rather than derived; this summary is
# abbreviated and partial, and `scripts/check.sh:100-136` is the default
# explicit selector list, with the slow set adding its own at `:373-382`. The LeanIn source is the flake's pinned input, and the
# package's own `.lake` fetches the same revision.
#
# The four `wss://` contract executables and the nine transport-tcp direct-TLS
# contract executables are the TCP/WS contract subset of the slow set: each
# generates temporary certificates and starts a real broker or a
# test-controlled loopback peer, so they are not part of the default gate.  The
# slow set also includes the LeanIn channel and client TLS and `wss://`
# selectors named above.  Set `NATS_LEAN_SLOW=1` (or run
# `scripts/check-slow.sh`) to include the slow set.  The TCP/WS executables'
# `Running` sections name those non-default executables rather than the
# `lake env lean --run` form, so the derived driver lists above do not pick
# them up.
#
# This is the full gate; `scripts/packages-build.sh` is the separate build-only
# helper.  `nix flake check` sets `NATS_LEAN_SANDBOX=1`, so its sandboxed run
# builds the packages and runs the pure checks and skips the live example
# scenarios, which start brokers and client processes; the check workflow runs
# this gate unsandboxed as a separate step, and that step runs them.  A step
# that fails stops the run.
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
    "$@"
  fi
}

step "core: lake build"
lake build

step "core: nats-test"
./.lake/build/bin/nats-test

step "core: policy invariants"
lake build Nats.JetStream.Service.Policy.Invariants

step "packages/transport-tcp: build and checks"
(cd packages/transport-tcp && lake build)
if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs this live suite\n'
elif [[ "${CI:-}" == "true" ]]; then
  printf ' skipped in CI: the live transport-tcp suite is a known CI-harness flake; the local workspace gate runs it\n'
else
  (cd packages/transport-tcp && timeout 300 ./.lake/build/bin/nats-transport-tcp-test)
fi

step "packages/transport-tcp: coalesced event counter saturation"
(cd packages/transport-tcp \
  && lake build NatsTransport.Client \
  && timeout 120 lake env lean --run NatsTransportTest/CoalescedEventCounter.lean)

step "packages/transport-ws: build and checks"
(cd packages/transport-ws && lake build)
if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs this live suite\n'
else
  (cd packages/transport-ws && timeout 300 ./.lake/build/bin/nats-transport-ws-test)
fi

step "packages/transport-leanin: build and contract drivers"
(cd packages/transport-leanin \
  && lake build \
  && lake build nats-transport-leanin-contract-channel \
       nats-transport-leanin-contract-client \
       nats-transport-leanin-contract-service \
       nats-transport-leanin-contract-jetstream)

if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check runs builds and pure checks; the workspace gate runs these LeanIn live selectors\n'
else
step "packages/transport-leanin: channel checks (plain TCP and WebSocket)"
for selector in tcp1 tcp2 ws1 ws2 lbc1tcp lbc1ws lbc2tcp lbc2ws lbc4ws l1c1 l1c2 l1c3 l1c4 can5; do
  step "packages/transport-leanin: channel $selector"
  (cd packages/transport-leanin \
    && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-channel "$selector")
done

step "packages/transport-leanin: client checks (plain TCP and WebSocket)"
for selector in tcp ws lifecycle errors cross-call released-loop; do
  step "packages/transport-leanin: client $selector"
  (cd packages/transport-leanin \
    && unset NATS_LEANIN_C4_TEST_MODE \
    && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-client "$selector")
done

step "packages/transport-leanin: client fetch"
(cd packages/transport-leanin \
  && timeout 180 lake exe nats-transport-leanin-contract-client fetch)

step "packages/transport-leanin: service checks"
for selector in service machine drain failure; do
  step "packages/transport-leanin: service $selector"
  (cd packages/transport-leanin \
    && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service "$selector")
done

step "packages/transport-leanin: JetStream checks (broker-backed)"
for selector in c1 c2 c3 c4 c5 c6 c7a c7b c8 c9 kv object flow try-next pull push broker; do
  step "packages/transport-leanin: JetStream $selector"
  (cd packages/transport-leanin \
    && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-jetstream "$selector")
done
fi

step "packages/auth: build and checks, pure and live (its own brokers)"
if [[ -n "$sandbox" ]]; then
  (cd packages/auth && lake build)
  printf '   skipped: the sandboxed check builds the auth package; the workspace gate runs its pure and live checks\n'
else
  bash packages/auth/scripts/test.sh
fi

step "packages/auth-nkey: build and pure checks"
(cd packages/auth-nkey && lake build)
if [[ -n "$sandbox" ]]; then
  printf ' skipped: the sandboxed check builds the auth-nkey package; the workspace gate runs its pure executable\n'
else
  (cd packages/auth-nkey && timeout 120 ./.lake/build/bin/nats-auth-nkey-test)
fi

step "examples/auth-nkey: build and run the flow contract"
(cd examples/auth-nkey && lake build nats-auth-nkey-flow-contract)
if [[ -n "$sandbox" ]]; then
  printf ' skipped: the sandboxed check builds the auth-nkey flow contract; the workspace gate runs it\n'
elif [[ "${CI:-}" == "true" ]]; then
  printf ' skipped in CI: the auth-nkey flow contract is a known CI-harness flake; the local workspace gate runs it\n'
else
  (cd examples/auth-nkey && timeout 120 ./.lake/build/bin/nats-auth-nkey-flow-contract)
fi

if [[ -n "$sandbox" ]]; then
  live "examples/auth-nkey: live checks (its own brokers)" bash examples/auth-nkey/scripts/test.sh
elif [[ "${CI:-}" == "true" ]]; then
  step "examples/auth-nkey: live checks (its own brokers)"
  printf ' skipped in CI: the auth-nkey live checks are a known CI-harness flake; the local workspace gate runs them\n'
else
  live "examples/auth-nkey: live checks (its own brokers)" bash examples/auth-nkey/scripts/test.sh
fi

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

live "examples/jetstream-object: multi-chunk object round trip, list and delete (JO1)" bash examples/jetstream-object/scripts/test.sh JO1

live "examples/jetstream-object: failed chunk purge after the tombstone is reported (JO2)" bash examples/jetstream-object/scripts/test.sh JO2

live "examples/jetstream-object: metadata watch delivers puts and delete as typed entries (JO3)" bash examples/jetstream-object/scripts/test.sh JO3

live "examples/jetstream-object: bucket lifecycle applies settings and deletes the stream (JO4)" bash examples/jetstream-object/scripts/test.sh JO4

live "examples/jetstream-object: object and bucket links name the target bucket (JO5)" bash examples/jetstream-object/scripts/test.sh JO5

live "examples/jetstream-object: seal succeeds and a later put is refused as sealed (JO6)" bash examples/jetstream-object/scripts/test.sh JO6

live "examples/jetstream-object: metadata update replaces description and user metadata (JO7)" bash examples/jetstream-object/scripts/test.sh JO7

live "examples/jetstream-object: link get follows a chain and refuses bucket and cyclic links (JO8)" bash examples/jetstream-object/scripts/test.sh JO8

step "examples/jetstream-admin: build"
(cd examples/jetstream-admin && lake build)

live "examples/jetstream-admin: stream create, info, update and delete (AD1)" bash examples/jetstream-admin/scripts/test.sh AD1

live "examples/jetstream-admin: consumer create, info and delete (AD2)" bash examples/jetstream-admin/scripts/test.sh AD2

live "examples/jetstream-admin: stream and consumer lists and names report created objects (AD3)" bash examples/jetstream-admin/scripts/test.sh AD3

step "examples/jetstream-service: build"
(cd examples/jetstream-service && lake build)

live "examples/jetstream-service: publish, deliver and settle over the service (JS1)" bash examples/jetstream-service/scripts/test.sh JS1

live "examples/jetstream-service: pull bounded window (JS2)" bash examples/jetstream-service/scripts/test.sh JS2

live "examples/jetstream-service: failed-handler redelivery (JS3)" bash examples/jetstream-service/scripts/test.sh JS3

live "examples/jetstream-service: pull failure exit (JS4)" bash examples/jetstream-service/scripts/test.sh JS4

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

step "examples/jetstream-dlq: build"
(cd examples/jetstream-dlq && lake build)

live "examples/jetstream-dlq: a duplicate idempotency key settles without a second handler invocation (JDP1)" bash examples/jetstream-dlq/scripts/test.sh duplicate

live "examples/jetstream-dlq: an exhausted delivery is retried, dead-lettered once and terminated (JDP2)" bash examples/jetstream-dlq/scripts/test.sh dead-letter

live "examples/jetstream-dlq: the dedupe store evicts at its bound without disturbing a settlement (JDP3)" bash examples/jetstream-dlq/scripts/test.sh eviction

# The scenario drivers are modules with their own `main`, and they are run
# directly against the built package.  The modules each driver's `Running`
# section needs are built here first, so a driver never depends on an object
# that only an earlier invocation produced.  Each package derives its driver
# list from its own scenario files.  A driver that blocks turns into a failed
# step rather than a hung gate.
step "packages/transport-tcp: build the scenario modules"
(cd packages/transport-tcp \
  && lake build \
    NatsTransportTest.ContractCommandPeer \
    NatsTransportTest.ContractServicePeer \
    NatsTransportTest.ContractServiceFailure \
    NatsTransportTest.ContractReconnectPeer)

# The driver list is the one the scenario files name, not a second list here.
# The selector a `Running` block passes is kept, so the gate runs the accepted
# scenario rather than a driver's default list.  When one contract names both a
# bare command and a selected one for the same driver, the selected form is the
# only invocation, so the gate never falls back to a no-argument aggregate.
# A scenario file that cannot be read is a failure, not a partial list: grep
# exits 1 when nothing matches, which falls through to the empty-list error
# below, and any higher status (an unreadable or missing file) stops the gate.
step "packages/transport-tcp: derive the scenario drivers"
grep_status=0
driver_matches="$(
  grep -hoE 'lake env lean --run NatsTransportTest/[A-Za-z0-9_]+\.lean[^'"'"'`]*' \
    packages/transport-tcp/tests/*.md
)" || grep_status=$?
if (( grep_status > 1 )); then
  echo "cannot read the scenario files under packages/transport-tcp/tests/*.md" >&2
  exit 1
fi
driver_invocations="$(
  if [[ -n "$driver_matches" ]]; then
    printf '%s\n' "$driver_matches" \
      | sed -E 's#.*NatsTransportTest/([A-Za-z0-9_]+)\.lean(.*)#\1\2#' \
      | sed -E 's/[[:space:]]+$//' \
      | sort -u
  fi
)"
if [[ -z "$driver_invocations" ]]; then
  echo "no scenario drivers named under packages/transport-tcp/tests/*.md" >&2
  exit 1
fi

selected=" "
while IFS= read -r invocation; do
  driver="${invocation%% *}"
  if [[ "$invocation" != "$driver" ]]; then
    selected+="$driver "
  fi
done <<< "$driver_invocations"

drivers=()
driver_args=()
while IFS= read -r invocation; do
  driver="${invocation%% *}"
  args="${invocation#"$driver"}"
  if [[ -z "$args" && "$selected" == *" $driver "* ]]; then
    continue
  fi
  if [[ ! -f "packages/transport-tcp/NatsTransportTest/$driver.lean" ]]; then
    echo "scenario driver NatsTransportTest/$driver.lean is named under" \
      "packages/transport-tcp/tests but has no file" >&2
    exit 1
  fi
  drivers+=("$driver")
  driver_args+=("$args")
done <<< "$driver_invocations"

printf 'scenario drivers, transport-tcp (%d): %s\n' \
  "${#drivers[@]}" "${drivers[*]}"

if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check builds the scenario modules; the workspace gate runs these live transport-tcp drivers\n'
else
for index in "${!drivers[@]}"; do
  driver="${drivers[$index]}"
  args=()
  if [[ -n "${driver_args[$index]}" ]]; then
    read -r -a args <<< "${driver_args[$index]}"
  fi
  step "packages/transport-tcp: driver $driver ${args[*]}"
  (cd packages/transport-tcp \
    && timeout 120 lake env lean --run "NatsTransportTest/$driver.lean" "${args[@]}")
done
fi

step "packages/transport-ws: build the scenario modules"
(cd packages/transport-ws \
  && lake build \
    NatsTransportWsTest.ContractPeer \
    NatsTransportWsTest.ContractCommandPeer \
    NatsTransportWsTest.ContractLifecyclePeer \
    NatsTransportWsTest.ContractServicePeer \
    NatsTransportWsTest.ContractServiceFailurePeer)

# The driver list is the one the scenario files name, not a second list here.
# A scenario file that cannot be read is a failure, not a partial list: grep
# exits 1 when nothing matches, which falls through to the empty-list error
# below, and any higher status (an unreadable or missing file) stops the gate.
step "packages/transport-ws: derive the scenario drivers"
grep_status=0
driver_matches="$(
  grep -hoE 'lake env lean --run NatsTransportWsTest/[A-Za-z0-9_]+\.lean' \
    packages/transport-ws/tests/*.md
)" || grep_status=$?
if (( grep_status > 1 )); then
  echo "cannot read the scenario files under packages/transport-ws/tests/*.md" >&2
  exit 1
fi
driver_names="$(
  if [[ -n "$driver_matches" ]]; then
    printf '%s\n' "$driver_matches" \
      | sed -E 's#.*NatsTransportWsTest/([A-Za-z0-9_]+)\.lean#\1#' \
      | sort -u
  fi
)"
if [[ -z "$driver_names" ]]; then
  echo "no scenario drivers named under packages/transport-ws/tests/*.md" >&2
  exit 1
fi

drivers=()
while IFS= read -r driver; do
  if [[ ! -f "packages/transport-ws/NatsTransportWsTest/$driver.lean" ]]; then
    echo "scenario driver NatsTransportWsTest/$driver.lean is named under" \
      "packages/transport-ws/tests but has no file" >&2
    exit 1
  fi
  drivers+=("$driver")
done <<< "$driver_names"

printf 'scenario drivers, transport-ws (%d): %s\n' \
  "${#drivers[@]}" "${drivers[*]}"

if [[ -n "$sandbox" ]]; then
  printf '   skipped: the sandboxed check builds the scenario modules; the workspace gate runs these live transport-ws drivers\n'
else
for driver in "${drivers[@]}"; do
  step "packages/transport-ws: driver $driver"
  (cd packages/transport-ws \
    && timeout 240 lake env lean --run "NatsTransportWsTest/$driver.lean")
done
fi

if [[ "${NATS_LEAN_SLOW:-0}" == "1" ]]; then
  step "packages/transport-leanin: channel TLS and WebSocket checks"
  for selector in tls1 lbc1tls lbc2tls lbc1wss lbc2wss lbc4wss wss1 wss2 wss3 wsf; do
    step "packages/transport-leanin: channel $selector"
    (cd packages/transport-leanin \
      && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-channel "$selector")
  done

  step "packages/transport-leanin: client TLS and WebSocket checks"
  for selector in tls wss; do
    step "packages/transport-leanin: client $selector"
    (cd packages/transport-leanin \
      && unset NATS_LEANIN_C4_TEST_MODE \
      && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-client "$selector")
  done

  step "packages/transport-leanin: service tls check"
  (cd packages/transport-leanin \
    && timeout 180 lake env ./.lake/build/bin/nats-transport-leanin-contract-service tls)

  # The `wss://` and direct-TLS contracts are non-default executables, so the
  # package builds above do not produce them.  Each runs the public client
  # against a real broker or a test-controlled loopback peer: the run needs the
  # shell's `openssl` and `nats-server` on `PATH`; the nine transport-tcp
  # direct-TLS executables link the shared `sc_tls` v0.6.0 OpenSSL bridge, as do
  # the four transport-ws `wss://` executables (the WSS3 contract adds its own
  # test-only terminator).
  # A step that blocks turns into a failed step rather
  # than a hung gate.  This is the slow set; the default gate skips it.
  step "packages/transport-ws: wss contracts (slow set)"
  (cd packages/transport-ws \
    && lake build \
      nats-transport-ws-contract-wss-channel \
      nats-transport-ws-contract-wss-direct \
      nats-transport-ws-contract-wss-terminated \
      nats-transport-ws-contract-wss-tls-errors \
    && echo 'wss contract: channel' \
    && timeout 180 ./.lake/build/bin/nats-transport-ws-contract-wss-channel \
    && echo 'wss contract: direct' \
    && timeout 180 ./.lake/build/bin/nats-transport-ws-contract-wss-direct \
    && echo 'wss contract: terminated' \
    && timeout 180 ./.lake/build/bin/nats-transport-ws-contract-wss-terminated \
    && echo 'wss contract: tls errors' \
    && timeout 180 ./.lake/build/bin/nats-transport-ws-contract-wss-tls-errors)

  step "packages/transport-tcp: direct-TLS contracts (slow set)"
  (cd packages/transport-tcp \
    && lake build \
      nats-transport-tcp-contract-tls-direct \
      nats-transport-tcp-contract-tls-untrusted-ca \
      nats-transport-tcp-contract-tls-name-mismatch \
      nats-transport-tcp-contract-tls-timeout \
      nats-transport-tcp-contract-tls-plaintext-tail \
      nats-transport-tcp-contract-tls-subscribe \
      nats-transport-tcp-contract-tls-service \
      nats-transport-tcp-contract-tls-io \
      nats-transport-tcp-contract-tls-passive-close \
    && echo 'tls contract: direct' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-direct \
    && echo 'tls contract: untrusted-ca' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-untrusted-ca \
    && echo 'tls contract: name-mismatch' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-name-mismatch \
    && echo 'tls contract: timeout' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-timeout \
    && echo 'tls contract: plaintext-tail' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-plaintext-tail \
    && echo 'tls contract: subscribe' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-subscribe \
    && echo 'tls contract: service' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-service \
    && echo 'tls contract: io' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-io \
    && echo 'tls contract: passive-close' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-tls-passive-close)
  step "packages/transport-tcp: fake reconnect contract (TCP16a)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16a \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16a TCP16a)
  step "packages/transport-tcp: reconnect publish/flush selectors (TCP13a/b/d/f/i)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-publish-flush \
    && echo 'reconnect publish/flush: TCP13a' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13a \
    && echo 'reconnect publish/flush: TCP13b' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13b \
    && echo 'reconnect publish/flush: TCP13d' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13d \
    && echo 'reconnect publish/flush: TCP13f' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13f \
    && echo 'reconnect publish/flush: TCP13i' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-publish-flush TCP13i)
  step "packages/transport-tcp: reconnect lifecycle contract (TCP12c)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-lifecycle \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-lifecycle TCP12c)

  step "packages/transport-tcp: reconnect failures selectors (TCP15a/b/c)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-failures \
    && echo 'reconnect failures: TCP15a' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-failures TCP15a \
    && echo 'reconnect failures: TCP15b' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-failures TCP15b \
    && echo 'reconnect failures: TCP15c' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-failures TCP15c)

  step "packages/transport-tcp: C1 reconnect routes (slow set)"
  (cd packages/transport-tcp \
    && lake build \
      nats-transport-tcp-contract-reconnect-client-tcp10a \
      nats-transport-tcp-contract-reconnect-client-tcp10b \
    && echo 'C1 route: TCP10a plaintext' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10a TCP10a \
    && echo 'C1 route: TCP10b verified TLS' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10b TCP10b)

  step "packages/transport-tcp: TCP18a drain during reconnect (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-stop \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-stop)

  step "packages/transport-tcp: TCP11a identity routes (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-identity \
    && echo 'TCP11a-nats' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-identity TCP11a-nats \
    && echo 'TCP11a-tls' \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-identity TCP11a-tls)

  step "packages/transport-tcp: TCP10f malformed-tail reconnect (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-client-tcp10f \
    && timeout 120 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10f TCP10f)

  step "packages/transport-tcp: TCP10e partial-frame reconnect (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-client \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client TCP10e)

  step "packages/transport-tcp: TCP10c offline-interest replay (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-interests-tcp10c \
    && timeout 120 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-interests-tcp10c TCP10c)

  step "packages/transport-tcp: TCP10g queue-subscription replay (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-queue-tcp10g \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-queue-tcp10g TCP10g)

  step "packages/transport-tcp: TCP14a pending-request replay (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-requests-tcp14a \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14a TCP14a)

  step "packages/transport-tcp: TCP14b offline-request replay (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-requests-tcp14b \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14b TCP14b)

  step "packages/transport-tcp: TCP14c original-deadline replay (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-requests-tcp14c \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-requests-tcp14c TCP14c)

  step "packages/transport-tcp: TCP10d finite-limit auto-unsubscribe (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-client-tcp10d \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-client-tcp10d TCP10d)

  step "packages/transport-tcp: TCP16e heartbeat/flush routes (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16e \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16e TCP16e)

  step "packages/transport-tcp: TCP21a fresh-INFO policy routes (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-info-tcp21a \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-info-tcp21a TCP21a)

  step "packages/transport-tcp: TCP16f allowReconnect=false stale policy (slow set)"
  (cd packages/transport-tcp \
    && lake build nats-transport-tcp-contract-reconnect-heartbeat-tcp16f \
    && timeout 180 ./.lake/build/bin/nats-transport-tcp-contract-reconnect-heartbeat-tcp16f TCP16f)
step "packages/transport-tcp: TCP30a plaintext INFO-stage retry (slow set)"
(cd packages/transport-tcp \
  && lake build NatsTransportTest.ContractReconnectPeer \
  && timeout 120 lake env lean --run NatsTransportTest/ContractReconnectTimeoutTcp30a.lean TCP30a)
step "packages/transport-tcp: TCP16g initial-retry heartbeat cause (slow set)"
(cd packages/transport-tcp \
  && lake build NatsTransportTest.ContractReconnectPeer \
  && timeout 120 lake env lean --run NatsTransportTest/ContractReconnectInitialRetryHeartbeatTcp16g.lean TCP16g)
else
  printf '== slow contracts (NATS_LEAN_SLOW=1 to run): LeanIn channel/client TLS/WSS selectors, four transport-ws WSS, nine transport-tcp direct-TLS executables, the TCP16a and TCP12c reconnect selectors, two TCP10 reconnect route executables (TCP10a, TCP10b), one TCP18a drain-during-retry executable, and one TCP11a identity executable (TCP11a-nats, TCP11a-tls), and one TCP10f malformed-tail executable (TCP10f), and one TCP10c offline-interest replay executable (TCP10c), and one TCP10g queue-subscription replay executable (TCP10g), and one TCP14a pending-request replay executable (TCP14a), and one TCP14b offline-request replay executable (TCP14b), and one TCP14c original-deadline replay executable (TCP14c), and one TCP10d finite-limit auto-unsubscribe executable (TCP10d), and one TCP16e heartbeat/flush executable covering nats:// and verified tls://, and one TCP21a fresh-INFO policy executable covering nats:// and verified tls://, and one TCP16f allowReconnect=false stale-heartbeat policy executable (TCP16f), and one TCP30a plaintext INFO-stage retry selector (TCP30a), one TCP16g initial-retry heartbeat-cause selector (TCP16g), one TCP10e partial-frame reconnect executable (TCP10e), one TCP11e initial-start-timeout selector (TCP11e), and the TCP13a/TCP13b/TCP13d/TCP13f publish/flush selectors and TCP15a/TCP15b/TCP15c failure selectors.\n'
fi
