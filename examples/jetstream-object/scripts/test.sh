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
#   JO9            streamed transfer:  JetStreamObjectStreamedTransferContract.lean
#   JO10           object info:        JetStreamObjectInfoContract.lean
#   JO11           resume upload:      JetStreamObjectResumeContract.lean
#   JO12           resume refusal:     JetStreamObjectResumeRefusalContract.lean
#   JO13           digest mismatch:    JetStreamObjectDigestMismatchContract.lean
#   JO14           domain API/fetch prefix plus default control: JetStreamObjectJO14Contract.lean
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
# JO9 runs against the same isolated real broker as JO1.  Its driver stores a
# 300 KiB object through public `putFromSource` from a deterministic source
# yielding non-aligned pieces, reads it back through public `getToSink` into a
# block-recording sink, and observes the stored chunks and their count through
# raw `STREAM.INFO` and `STREAM.MSG.GET` on the same transport.
#
# JO10 runs against the same isolated real broker as JO1.  Its driver stores a
# 300 KiB object through public `put`, reads the object's info and metadata
# documents through the public client, checks the per-chunk listing against
# the stored chunks and the broker's first chunk read through raw
# `STREAM.MSG.GET`, and observes the typed missing-object outcome for an
# absent name.
#
# JO11 runs against the same isolated real broker as JO1.  Its driver stores an
# interrupted upload whose first source yields one chunk and then fails, in two
# independent buckets, and observes the orphan chunk and absent metadata
# through raw `STREAM.INFO` and `STREAM.MSG.GET` before resuming each upload
# once by stored chunk index and once by the stored chunk's per-chunk digest
# through public `resumeUpload`, then reads each resumed object back through
# public `get`.
#
# JO12 runs against the same isolated real broker as JO1 for its three
# real-broker cases: its driver purges an interrupted upload's one-chunk prefix
# with a raw subject-filtered `STREAM.PURGE` and observes public
# `resumeUpload` refusing with the typed `Error.resumeRefused` without
# publishing anything; resumes an intact stored prefix with
# `ResumePoint.index 0` and observes the same typed refusal with no restart or
# publication, then completes it through the index-1 control; and completes an
# untouched prefix control.  Its unsupported-response and listed-prefix control
# cases build a caller-supplied fake broker that captures requests and
# publications and answers filtered `STREAM.INFO` and `STREAM.MSG.GET`
# deterministically, with no second socket or external file.
#
# JO13 runs against the same isolated real broker as JO1.  Its driver stores a
# corrupted object through a wrapper around the real broker that flips one byte
# of the second chunk payload before storage while the metadata digest stays
# the original payload's digest, stores an uncorrupted control object, and
# observes `getToSink` and `get` returning the typed digest mismatch on the
# corrupted object and succeeding on the control.
#
# JO14 additionally runs its broker with `jetstream { domain: JO14DOM }` and
# `-DV`, passing the broker log path in `NATS_JETSTREAM_OBJECT_BROKER_LOG`; its
# driver parses the protocol trace.  No other selector sets that variable.
#
# The example's adapter is built first, and every broker-backed driver (JO1 and
# JO3–JO14) is built as a native target and run as its binary from this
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
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO9
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO10
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO11
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO12
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO13
#   nix develop -c bash examples/jetstream-object/scripts/test.sh JO14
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
  JO9)
    driver="JetStreamObjectStreamedTransferContract.lean"
    target="jetstream-object-streamed-transfer-contract"
    with_broker=1
    ;;
  JO10)
    driver="JetStreamObjectInfoContract.lean"
    target="jetstream-object-info-contract"
    with_broker=1
    ;;
  JO11)
    driver="JetStreamObjectResumeContract.lean"
    target="jetstream-object-resume-contract"
    with_broker=1
    ;;
  JO12)
    driver="JetStreamObjectResumeRefusalContract.lean"
    target="jetstream-object-resume-refusal-contract"
    with_broker=1
    ;;
  JO13)
    driver="JetStreamObjectDigestMismatchContract.lean"
    target="jetstream-object-digest-mismatch-contract"
    with_broker=1
    ;;
  JO14)
    driver="JetStreamObjectJO14Contract.lean"
    target="jetstream-object-jo14-contract"
    with_broker=1
    ;;
  *)
    echo "unknown scenario selector '$selector': expected JO1, JO2, JO3, JO4, JO5, JO6, JO7, JO8, JO9, JO10, JO11, JO12, JO13 or JO14" >&2
    exit 2
    ;;
esac

tmp="$(mktemp -d)"
broker_pid=""
port=""
domain_broker=0
if [[ "$selector" == "JO14" ]]; then
  domain_broker=1
  cat > "$tmp/domain.conf" <<'EOF'
jetstream {
  domain: JO14DOM
}
EOF
fi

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
  # readiness line, which is what this loop reads.  JO14 configures a JetStream
  # domain and `-DV` adds the protocol trace its driver parses.
  if (( domain_broker )); then
    nats-server -a 127.0.0.1 -p -1 -js -DV -sd "$tmp/store" -c "$tmp/domain.conf" > "$tmp/broker.log" 2>&1 &
  else
    nats-server -a 127.0.0.1 -p -1 -js -sd "$tmp/store" > "$tmp/broker.log" 2>&1 &
  fi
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

  if (( domain_broker )); then
    NATS_JETSTREAM_OBJECT_PORT="$port" \
      NATS_JETSTREAM_OBJECT_BROKER_LOG="$tmp/broker.log" \
      timeout 120 ".lake/build/bin/$target" "$port"
  else
    NATS_JETSTREAM_OBJECT_PORT="$port" \
      timeout 120 ".lake/build/bin/$target" "$port"
  fi
else
  if [[ ! -f "$driver" ]]; then
    echo "$driver is absent: the $selector driver is required." >&2
    exit 1
  fi

  timeout 120 lake env lean --run "$driver"
fi
