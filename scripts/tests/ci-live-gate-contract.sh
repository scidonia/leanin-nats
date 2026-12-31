#!/usr/bin/env bash
# CI1 contract runner: run the workspace gate in an isolated fixture root with
# stubbed lake, binaries, and live example scripts, and assert that a CI=true
# unsandboxed run executes every live step with no skipped marker while the
# NATS_LEAN_SANDBOX=1 control does neither.
set -u -o pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
source_check="$repo_root/scripts/check.sh"

skip_regex='(^|[[:space:]])skipped( in CI)?:'
ledger_var='CI_LIVE_CONTRACT_LEDGER'
failures=0

harness_fail() {
  printf 'CI1 HARNESS/SETUP FAILURE: %s\n' "$*" >&2
  exit 2
}

assert_fail() {
  local id="$1" desc="$2" expected="$3" actual="$4"
  failures=$((failures + 1))
  printf 'ASSERTION FAILED [%s]: %s\n' "$id" "$desc"
  printf '  expected: %s\n' "$expected"
  printf '  actual:   %s\n' "$actual"
}

tmp_root="$(mktemp -d "${TMPDIR:-/tmp}/ci-live-gate-contract.XXXXXX")" \
  || harness_fail "cannot create isolated temporary directory"
cleanup() { rm -rf "$tmp_root"; }
trap cleanup EXIT

fixture="$tmp_root/fixture"
fixture_bin="$tmp_root/bin"
[[ -f "$source_check" ]] || harness_fail "cannot read repository gate: $source_check"
mkdir -p "$fixture/scripts" "$fixture/.lake/build/bin" "$fixture_bin" \
  || harness_fail "cannot create fixture root"

cp "$source_check" "$fixture/scripts/check.sh" \
  || harness_fail "cannot copy scripts/check.sh into fixture root"

for dir in \
  packages/transport-leanin \
  packages/auth \
  packages/auth-nkey \
  examples/auth-nkey \
  examples/echo \
  examples/jetstream-echo \
  examples/jetstream-kv \
  examples/jetstream-object \
  examples/jetstream-admin \
  examples/sys-plane \
  examples/jetstream-service \
  examples/jetstream-queue \
  examples/jetstream-push-window \
  examples/service-micro \
  examples/jetstream-dlq; do
  mkdir -p "$fixture/$dir" || harness_fail "cannot create fixture directory $dir"
done

write_stub() {
  local path="$1" label="$2"
  mkdir -p "$(dirname "$path")" || harness_fail "cannot create stub directory for $path"
  {
    printf '#!/usr/bin/env bash\n'
    printf '{\n'
    printf "  printf '%%s' '%s'\n" "$label"
    printf '  for arg in "$@"; do printf "\\t%%s" "$arg"; done\n'
    printf '  printf "\\n"\n'
    printf '} >> "${%s:?%s is not set}"\n' "$ledger_var" "$ledger_var"
    printf 'exit 0\n'
  } > "$path" || harness_fail "cannot write stub $path"
  chmod 755 "$path" || harness_fail "cannot mark stub executable: $path"
}

write_stub "$fixture_bin/lake" "lake"
write_stub "$fixture/.lake/build/bin/nats-test" ".lake/build/bin/nats-test"
write_stub "$fixture/packages/auth-nkey/.lake/build/bin/nats-auth-nkey-test" \
  "packages/auth-nkey/.lake/build/bin/nats-auth-nkey-test"
write_stub "$fixture/examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract" \
  "examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract"
write_stub "$fixture/packages/auth/scripts/test.sh" "packages/auth/scripts/test.sh"
for name in \
  auth-nkey \
  jetstream-echo \
  jetstream-kv \
  jetstream-object \
  jetstream-admin \
  sys-plane \
  jetstream-service \
  jetstream-queue \
  jetstream-push-window \
  service-micro \
  jetstream-dlq; do
  write_stub "$fixture/examples/$name/scripts/test.sh" "examples/$name/scripts/test.sh"
done

# Build the expected live-step invocation ledger: each record is the stub name
# followed by tab-separated arguments, matching the runner's ledger format.
expected_live="$tmp_root/expected-live.tsv"
: > "$expected_live" || harness_fail "cannot initialise expected ledger"
expect_live() {
  local name="$1"; shift
  {
    printf '%s' "$name"
    local arg
    for arg in "$@"; do printf '\t%s' "$arg"; done
    printf '\n'
  } >> "$expected_live" || harness_fail "cannot write expected ledger"
}

expect_live "examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract"
expect_live "packages/auth/scripts/test.sh"
expect_live "examples/auth-nkey/scripts/test.sh"

expect_live "examples/jetstream-echo/scripts/test.sh"
for selector in JE2 JE3; do
  expect_live "examples/jetstream-echo/scripts/test.sh" "$selector"
done
for n in {1..14}; do
  expect_live "examples/jetstream-kv/scripts/test.sh" "KV$n"
done
for n in {1..14}; do
  expect_live "examples/jetstream-object/scripts/test.sh" "JO$n"
done
for n in {1..22}; do
  expect_live "examples/jetstream-admin/scripts/test.sh" "AD$n"
done
expect_live "examples/sys-plane/scripts/test.sh" "SP5"
expect_live "examples/sys-plane/scripts/test.sh" "SP6"
expect_live "examples/sys-plane/scripts/test.sh" "SP7"
expect_live "examples/sys-plane/scripts/test.sh" "SP8"
expect_live "examples/sys-plane/scripts/test.sh" "SP9"
for selector in JS1 JS2 JS3 JS4 JS5 JSB3 JSB4 JSB5 JSB6; do
  expect_live "examples/jetstream-service/scripts/test.sh" "$selector"
done
expect_live "examples/jetstream-queue/scripts/test.sh" "JQ1"
for selector in PW1 PW1-CAP; do
  expect_live "examples/jetstream-push-window/scripts/test.sh" "$selector"
done
for n in {1..17}; do
  expect_live "examples/service-micro/scripts/test.sh" "SM$n"
done
for selector in duplicate dead-letter eviction policy-boundary; do
  expect_live "examples/jetstream-dlq/scripts/test.sh" "$selector"
done

expected_live_sorted="$tmp_root/expected-live.sorted.tsv"
LC_ALL=C sort "$expected_live" -o "$expected_live_sorted" \
  || harness_fail "cannot sort expected live ledger"
expected_live_count="$(awk 'END { print NR }' "$expected_live_sorted")" \
  || harness_fail "cannot count expected live ledger"

# Run 1: CI=true, NATS_LEAN_SANDBOX unset (the workflow live-job environment).
live_ledger="$tmp_root/live.ledger"
live_out="$tmp_root/live.out"
: > "$live_ledger" || harness_fail "cannot initialise live ledger"
live_status=0
env -u NATS_LEAN_SANDBOX \
    -u NATS_LEAN_SLOW \
    -u NATS_LEAN_LIVE_TIMEOUT \
    -u NATS_LEAN_BROKER_READY_TIMEOUT \
    CI=true \
    PATH="$fixture_bin:$PATH" \
    "$ledger_var=$live_ledger" \
    bash "$fixture/scripts/check.sh" >"$live_out" 2>&1 || live_status=$?

# Run 2: NATS_LEAN_SANDBOX=1, CI=true affirmative control.
control_ledger="$tmp_root/sandbox.ledger"
control_out="$tmp_root/sandbox.out"
: > "$control_ledger" || harness_fail "cannot initialise control ledger"
control_status=0
env -u NATS_LEAN_SLOW \
    -u NATS_LEAN_LIVE_TIMEOUT \
    -u NATS_LEAN_BROKER_READY_TIMEOUT \
    CI=true \
    NATS_LEAN_SANDBOX=1 \
    PATH="$fixture_bin:$PATH" \
    "$ledger_var=$control_ledger" \
    bash "$fixture/scripts/check.sh" >"$control_out" 2>&1 || control_status=$?

# Assertion 1: live run exit status and absence of skipped markers.
if [[ "$live_status" -ne 0 ]]; then
  live_tail="$(tail -n 20 "$live_out" || true)"
  assert_fail "live-exit-status" \
    "CI=true workspace gate exits 0" \
    "exit status 0" \
    "exit status $live_status; last output lines:
$live_tail"
fi

live_skip_matches="$(grep -E "$skip_regex" "$live_out" || true)"
if [[ -n "$live_skip_matches" ]]; then
  assert_fail "live-no-skipped-marker" \
    "CI=true live gate output contains no skipped marker" \
    "no line matching /$skip_regex/" \
    "$live_skip_matches"
fi

# Assertion 2: parsed live-step ledger equals the exact expected step set.
actual_live="$tmp_root/actual-live.sorted.tsv"
awk -F '\t' '
  $1 ~ /(^|\/)scripts\/test\.sh$/ ||
  $1 == "examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract" {
    print $0
  }
' "$live_ledger" | LC_ALL=C sort > "$actual_live" \
  || harness_fail "cannot parse or sort live ledger"
actual_live_count="$(awk 'END { print NR }' "$actual_live")" \
  || harness_fail "cannot count live ledger"

missing_file="$tmp_root/missing.tsv"
unexpected_file="$tmp_root/unexpected.tsv"
LC_ALL=C comm -23 "$expected_live_sorted" "$actual_live" > "$missing_file" \
  || harness_fail "cannot compute missing live records"
LC_ALL=C comm -13 "$expected_live_sorted" "$actual_live" > "$unexpected_file" \
  || harness_fail "cannot compute unexpected live records"
missing="$(<"$missing_file")"
unexpected="$(<"$unexpected_file")"
if [[ -n "$missing" || -n "$unexpected" ]]; then
  actual_msg="observed ${actual_live_count} live-step records"
  if [[ -n "$missing" ]]; then
    actual_msg+=$'\n'"missing from ledger (expected, absent):"$'\n'"$missing"
  fi
  if [[ -n "$unexpected" ]]; then
    actual_msg+=$'\n'"unexpected in ledger (observed, not expected):"$'\n'"$unexpected"
  fi
  assert_fail "live-ledger-invocations" \
    "parsed live invocation ledger equals the expected live step set" \
    "${expected_live_count} invocation records: the auth-nkey flow-contract binary, packages/auth live script, examples/auth-nkey live script, and every live example script with its selector args" \
    "$actual_msg"
fi

# Assertion 3: sandbox control exit status, skip detector positive, build-only ledger.
if [[ "$control_status" -ne 0 ]]; then
  control_tail="$(tail -n 20 "$control_out" || true)"
  assert_fail "control-exit-status" \
    "NATS_LEAN_SANDBOX=1 control gate exits 0" \
    "exit status 0" \
    "exit status $control_status; last output lines:
$control_tail"
fi

control_skip_matches="$(grep -E "$skip_regex" "$control_out" || true)"
if [[ -z "$control_skip_matches" ]]; then
  assert_fail "control-skipped-marker" \
    "NATS_LEAN_SANDBOX=1 control output contains a skipped marker" \
    "at least one line matching /$skip_regex/" \
    "no matching line"
fi
control_skip_count="$(grep -Ec "$skip_regex" "$control_out" || true)"

control_build_count="$(awk -F '\t' '
  $1 == "lake" && $2 == "build" { count++ }
  END { print count + 0 }
' "$control_ledger")" || harness_fail "cannot count control build records"
if [[ "$control_build_count" -eq 0 ]]; then
  assert_fail "control-build-records" \
    "NATS_LEAN_SANDBOX=1 control ledger contains build-stub records" \
    "at least one lake build stub record" \
    "no lake build record in control ledger"
fi

control_offenders="$(awk -F '\t' '
  {
    name = $1
    if (name == "lake" && $2 == "build") next
    if (name == ".lake/build/bin/nats-test") next
    print $0
  }
' "$control_ledger")" || harness_fail "cannot parse control ledger"
if [[ -n "$control_offenders" ]]; then
  assert_fail "control-ledger-build-only" \
    "NATS_LEAN_SANDBOX=1 control ledger contains only build-stub records" \
    "only lake build ... records and the core .lake/build/bin/nats-test record; no live script, flow-contract binary, auth-nkey test binary, or driver invocation" \
    "offending records:
$control_offenders"
fi

control_live_matches="$(awk -F '\t' '
  $1 ~ /(^|\/)scripts\/test\.sh$/ ||
  $1 == "examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract" {
    print $0
  }
' "$control_ledger")" || harness_fail "cannot parse control live records"
if [[ -n "$control_live_matches" ]]; then
  assert_fail "control-no-live-invocations" \
    "NATS_LEAN_SANDBOX=1 control ledger omits live script and flow-contract binary invocations" \
    "no script invocation and no examples/auth-nkey/.lake/build/bin/nats-auth-nkey-flow-contract record" \
    "observed live invocation records:
$control_live_matches"
fi

if [[ "$failures" -ne 0 ]]; then
  printf 'CI1 FAIL: %d assertion(s) failed\n' "$failures"
  exit 1
fi

printf 'CI1 PASS: CI=true run exited 0 with no skipped marker and all %d live invocation records; NATS_LEAN_SANDBOX=1 control exited 0 with %s skipped-marker line(s), %s lake build records, and no live invocations\n' \
  "$expected_live_count" "$control_skip_count" "$control_build_count"
exit 0
