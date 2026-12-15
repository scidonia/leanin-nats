#!/usr/bin/env bash
# Run one JetStream object scenario.
#
# The optional first argument selects the scenario; no argument keeps JO1,
# the object operations contract.
#
#   (no argument)  JO1  object operations: JetStreamObjectContract.lean
#   JO2            purge failure:      JetStreamObjectPurgeFailureContract.lean
#   JO3            metadata watch:     JetStreamObjectWatchContract.lean
#   JO4            bucket lifecycle:   JetStreamObjectBucketLifecycleContract.lean
#   JO5            link metadata:      JetStreamObjectLinkContract.lean
#   JO6            seal refusal:       JetStreamObjectSealContract.lean
#   JO7            metadata update:    JetStreamObjectMetadataUpdateContract.lean
#   JO8            link get semantics: JetStreamObjectLinkGetContract.lean
#
# JO1 runs against an isolated real broker: `nats-server -js` with a store
# directory under this run's temporary directory, listening on a kernel-chosen
# loopback port.  The store directory and the broker are both removed by the
# exit trap, so a run leaves no process and no state behind.
#
# JO2 starts no broker.  Its driver builds its own caller-supplied fake broker,
# so no process, socket or external file is involved.
#
# JO3 runs against the same isolated real broker as JO1.  Its driver creates an
# empty bucket, starts a `.new` metadata watch, and consumes each entry between
# the put, delete and sentinel put it performs, so no pull depends on a sleep,
# clock or retry schedule.
#
# JO4 runs against the same isolated real broker as JO1.  Its driver reads the
# bucket status, puts one object, updates the max bytes and deletes the bucket
# through the public client, and observes the raw configuration and the
# post-delete absence over a second LeanIn connection.
#
# JO5 runs against the same isolated real broker as JO1.  Its driver creates a
# source and a target bucket for each case, links an object and a bucket
# through the public client, and reads each link's target back through the
# public metadata read, without reading object content or chunks.
#
# JO6 runs against the same isolated real broker as JO1.  Its driver stores a
# control object, seals the bucket through the public client, and puts a second
# object, which the sealed stream refuses with the server's 400/10109 error;
# the public status is unchanged across the refused put.
#
# JO7 runs against the same isolated real broker as JO1.  Its driver stores a
# two-chunk object, updates its description and user metadata through the
# public client, and verifies through public reads that the content identity is
# preserved and the bucket's message count and first sequence are unchanged
# while the last sequence advances by one.
#
# JO8 runs against the same isolated real broker as JO1.  Its driver stores a
# payload, links it across three buckets and reads the source link's content
# through the public client, then reads a bucket link and one link of a
# mutually targeting pair, observing the returned bytes and the typed
# `Error.linkObject` refusals.
#
# The example's adapter is built first, and every broker-backed driver (JO1 and
# JO3-JO8) is built as a native target and run as its binary from this
# directory. Every broker-backed driver receives the broker's port as its first
# argument and in `NATS_JETSTREAM_OBJECT_PORT`; JO2 is core-only and keeps
# `lake env lean --run`, taking no port. The driver is required: a run without
# it fails,
# because an absent check must not become a build-only success.
#
# Run from the flake's shell:
#
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO1
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO2
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO3
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO4
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO5
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO6
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO7
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO8
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

selector="${1:-JO1}"
case "$selector" in
  JO1)
    driver="JetStreamObjectContract.lean"
    target="jetstream-object-contract"
    with_broker=1
    ;;
  JO2)
    driver="JetStreamObjectPurgeFailureContract.lean"
    target=""
    with_broker=0
    ;;
  JO3)
    driver="JetStreamObjectWatchContract.lean"
    target="jetstream-object-watch-contract"
    with_broker=1
    ;;
  JO4)
    driver="JetStreamObjectBucketLifecycleContract.lean"
    target="jetstream-object-bucket-lifecycle-contract"
    with_broker=1
    ;;
  JO5)
    driver="JetStreamObjectLinkContract.lean"
    target="jetstream-object-link-contract"
    with_broker=1
    ;;
  JO6)
    driver="JetStreamObjectSealContract.lean"
    target="jetstream-object-seal-contract"
    with_broker=1
    ;;
  JO7)
    driver="JetStreamObjectMetadataUpdateContract.lean"
    target="jetstream-object-metadata-update-contract"
    with_broker=1
    ;;
  JO8)
    driver="JetStreamObjectLinkGetContract.lean"
    target="jetstream-object-link-get-contract"
    with_broker=1
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JO1, JO2, JO3, JO4, JO5, JO6, JO7 or JO8" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
broker_pid=""
port=""

cleanup() {
  if [[ -n "$broker_pid" ]]; then
    if kill -0 "$broker_pid" 2>/dev/null; then
      kill "$broker_pid" 2>/dev/null || true
      for _ in {1..50}; do
        kill -0 "$broker_pid" 2>/dev/null || break
        sleep 0.1
      done
      kill -KILL "$broker_pid" 2>/dev/null || true
    fi
    wait "$broker_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

lake build
if [[ -n "$target" ]]; then
  lake build "$target"
fi

if [[ "$with_broker" == 1 ]]; then
  mkdir -p "$tmp/store"

  echo "== $(nats-server --version)"

  # `-p -1` lets the kernel choose a free port; the server reports it on its
  # readiness line, which is what this loop reads.  The broker's protocol trace
  # is not needed: the driver observes the broker through its JetStream API.
  nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
  broker_pid=$!

  for _ in {1..200}; do
    if ! kill -0 "$broker_pid" 2>/dev/null; then
      echo "nats-server exited before it was ready:" >&2
      cat "$tmp/broker.log" >&2
      exit 1
    fi
    text=""
    if [[ -f "$tmp/broker.log" ]]; then
      text="$(< "$tmp/broker.log")"
    fi
    if [[ "$text" == *"Server is ready"* ]]; then
      rest="${text##*Listening for client connections on }"
      rest="${rest%%$'\n'*}"
      candidate="${rest##*:}"
      if [[ "$candidate" =~ ^[0-9]+$ ]]; then
        port="$candidate"
        break
      fi
    fi
    sleep 0.05
  done

  if [[ -z "$port" ]]; then
    echo "nats-server did not report a client port:" >&2
    cat "$tmp/broker.log" >&2
    exit 1
  fi

  if [[ ! -f "$driver" ]]; then
    echo "$driver is absent: the $selector driver is required," >&2
    echo "so the broker on 127.0.0.1:$port was started but nothing could run." >&2
    exit 1
  fi

  NATS_JETSTREAM_OBJECT_PORT="$port" \
    timeout 120 ".lake/build/bin/$target" "$port"
else
  if [[ ! -f "$driver" ]]; then
    echo "$driver is absent: the $selector driver is required." >&2
    exit 1
  fi

  timeout 120 lake env lean --run "$driver"
fi
