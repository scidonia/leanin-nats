#!/usr/bin/env bash
# Run the auth-nkey live checks against two real `nats-server` brokers.
#
# The NKey broker is configured with one user's public NKey.  The operator-mode
# broker uses an operator, an account with bearer tokens enabled, a system
# account, and an alice user for the seeded JWT plus a bob user for the bearer
# JWT.  The `nats auth` CLI generates all of them in an isolated store under
# this run's temporary directory:
#
#   HOME, XDG_DATA_HOME, XDG_CONFIG_HOME  -> $tmp/{home,xdg,config}
#
# The operator JWT, account JWTs, user creds, seeds, broker configs and logs all
# live under $tmp and are removed by the exit trap.  No private key or JWT is
# committed.
#
# Run from the flake's shell (nats-server and the CLI come from there):
#
#   nix develop -c bash examples/auth-nkey/scripts/test.sh
set -euo pipefail

package="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$package"

tmp="$(mktemp -d)"
export HOME="$tmp/home"
export XDG_DATA_HOME="$tmp/xdg"
export XDG_CONFIG_HOME="$tmp/config"
mkdir -p "$HOME" "$XDG_DATA_HOME" "$XDG_CONFIG_HOME"

pids=()
port=""

cleanup() {
  local pid attempt
  for pid in "${pids[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      for attempt in {1..50}; do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

# Start `nats-server` on a kernel-chosen port, wait for its readiness line, and
# leave the chosen port in `port`.  Starting it in this shell keeps it a child
# the trap can stop.
start_broker() {
  local name="$1" config="$2"
  local log="$tmp/$name.log"
  local pid attempt text rest candidate

  : > "$log"
  nats-server -a 127.0.0.1 -p -1 -c "$config" > "$log" 2>&1 &
  pid=$!
  pids+=("$pid")

  port=""
  for attempt in {1..200}; do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "nats-server ($name) exited before it was ready:" >&2
      cat "$log" >&2
      return 1
    fi
    text=""
    if [[ -f "$log" ]]; then
      text="$(< "$log")"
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
    echo "nats-server ($name) did not report a client port:" >&2
    cat "$log" >&2
    return 1
  fi
}

echo "== $(nats-server --version)"

# ---------------------------------------------------------------- NKey broker
nkey_out="$(nats auth nkey gen user --public)"
nkey_seed="$(printf '%s\n' "$nkey_out" | sed -n '1p')"
nkey_public="$(printf '%s\n' "$nkey_out" | sed -n '2p')"
wrong_out="$(nats auth nkey gen user --public)"
wrong_seed="$(printf '%s\n' "$wrong_out" | sed -n '1p')"

if [[ -z "$nkey_seed" || -z "$nkey_public" || "$nkey_seed" != S* || "$nkey_public" != U* ]]; then
  echo "nats auth nkey gen did not yield a user seed and public key" >&2
  exit 1
fi
if [[ -z "$wrong_seed" || "$wrong_seed" != S* ]]; then
  echo "nats auth nkey gen did not yield a second user seed" >&2
  exit 1
fi
printf '%s\n' "$nkey_seed" > "$tmp/nkey-seed"
printf '%s\n' "$wrong_seed" > "$tmp/nkey-wrong-seed"

cat > "$tmp/nkey.conf" <<CONF
authorization {
  users: [
    { nkey: "$nkey_public" }
  ]
}
CONF

start_broker nkey "$tmp/nkey.conf"
nkey_port="$port"
echo "== NKey broker on 127.0.0.1:$nkey_port; allowed public NKey $nkey_public"

# ----------------------------------------------------------- operator broker
nats auth operator add TEST >/dev/null
nats auth account add APP --operator TEST --defaults --bearer >/dev/null
nats auth user add alice APP --operator TEST --defaults --credential "$tmp/alice.creds" >/dev/null
nats auth user add bob APP --operator TEST --defaults --bearer --credential "$tmp/bob.creds" >/dev/null

store="$XDG_DATA_HOME/nats/nsc/stores/TEST"
operator_jwt="$store/TEST.jwt"
account_jwt="$store/accounts/APP/APP.jwt"
system_jwt="$store/accounts/SYSTEM/SYSTEM.jwt"
system_public="$(nats auth operator info | sed -n 's/.*System Account: SYSTEM (\([A-Z0-9]*\)).*/\1/p')"
account_public="$(nats auth account info APP | sed -n 's/^Account APP (\([A-Z0-9]*\)).*/\1/p')"

if [[ -z "$system_public" || -z "$account_public" ]]; then
  echo "could not read the operator's system or account public key" >&2
  exit 1
fi
for file in "$operator_jwt" "$account_jwt" "$system_jwt" "$tmp/alice.creds" "$tmp/bob.creds"; do
  if [[ ! -f "$file" ]]; then
    echo "nats auth did not generate $file" >&2
    exit 1
  fi
done

# The bearer user's JWT, the good JWT with a different seed, and a
# syntactically valid JWT whose decoded signature differs by one byte.
awk '/BEGIN NATS USER JWT/{getline; print; exit}' "$tmp/bob.creds" > "$tmp/bearer.jwt"
awk '/BEGIN NATS USER JWT/,/END NATS USER JWT/' "$tmp/alice.creds" > "$tmp/mismatch.creds"
awk '/BEGIN USER NKEY SEED/,/END USER NKEY SEED/' "$tmp/bob.creds" >> "$tmp/mismatch.creds"

bearer="$(cat "$tmp/bearer.jwt")"
if [[ -z "$bearer" || "$(tr -cd '.' <<< "$bearer" | wc -c)" -ne 2 ]]; then
  echo "the bearer JWT fixture is not a three-segment JWT" >&2
  exit 1
fi
IFS=. read -r bearer_header bearer_payload bearer_signature <<< "$bearer"

# Decode a canonical unpadded base64url segment to bytes.
base64url_decode() {
  local text="$1" out="$2" pad
  pad=$(( (4 - ${#text} % 4) % 4 ))
  printf '%s' "$text" | tr '_-' '/+' |
    { cat; printf '%*s' "$pad" '' | tr ' ' '='; } |
    base64 -d > "$out"
}
base64url_decode "$bearer_signature" "$tmp/signature.bin"
if [[ "$(wc -c < "$tmp/signature.bin")" -ne 64 ]]; then
  echo "the bearer JWT signature does not decode to 64 bytes" >&2
  exit 1
fi

# Change a meaningful signature byte (the first), not the final character's
# unused padding bits, then re-encode canonically.
cp "$tmp/signature.bin" "$tmp/signature.invalid.bin"
first="$(od -An -tu1 -N1 "$tmp/signature.invalid.bin" | tr -d '[:space:]')"
changed=$(( (first + 1) % 256 ))
printf '%b' "\\$(printf '%03o' "$changed")" |
  dd of="$tmp/signature.invalid.bin" bs=1 count=1 conv=notrunc status=none
if cmp -s "$tmp/signature.bin" "$tmp/signature.invalid.bin"; then
  echo "the invalid JWT signature decodes to the accepted signature" >&2
  exit 1
fi
invalid_segment="$(base64 -w0 "$tmp/signature.invalid.bin" | tr '+/' '-_' | tr -d '=')"
printf '%s.%s.%s\n' "$bearer_header" "$bearer_payload" "$invalid_segment" > "$tmp/invalid.jwt"

invalid="$(cat "$tmp/invalid.jwt")"
IFS=. read -r invalid_header invalid_payload invalid_signature <<< "$invalid"
if [[ "$invalid_header" != "$bearer_header" || "$invalid_payload" != "$bearer_payload" ]]; then
  echo "the invalid JWT changed the header or payload" >&2
  exit 1
fi
if [[ "$invalid_signature" == "$bearer_signature" ]]; then
  echo "the invalid JWT signature text is unchanged" >&2
  exit 1
fi
base64url_decode "$invalid_signature" "$tmp/signature.invalid.decoded.bin"
if [[ "$(wc -c < "$tmp/signature.invalid.decoded.bin")" -ne 64 ]] ||
    cmp -s "$tmp/signature.bin" "$tmp/signature.invalid.decoded.bin"; then
  echo "the invalid JWT signature does not differ from the accepted one" >&2
  exit 1
fi
echo "== bearer JWT: decoded signature byte 0 0x$(printf '%02x' "$first") -> 0x$(printf '%02x' "$changed"); header and payload unchanged"

{
  printf 'operator: "%s"\n' "$operator_jwt"
  printf 'system_account: "%s"\n' "$system_public"
  printf 'resolver: MEMORY\nresolver_preload: {\n'
  printf '  "%s": "%s"\n' "$account_public" "$(< "$account_jwt")"
  printf '  "%s": "%s"\n' "$system_public" "$(< "$system_jwt")"
  printf '}\n'
} > "$tmp/operator.conf"

start_broker operator "$tmp/operator.conf"
jwt_port="$port"
echo "== operator broker on 127.0.0.1:$jwt_port; system account $system_public; account $account_public"

# --------------------------------------------------------------- live checks
echo "== building nats-auth-nkey-transport-test"
lake build nats-auth-nkey-transport-test

echo "== live checks"
timeout 180 ./.lake/build/bin/nats-auth-nkey-transport-test \
  --nkey-port "$nkey_port" \
  --nkey-seed "$tmp/nkey-seed" \
  --nkey-wrong-seed "$tmp/nkey-wrong-seed" \
  --jwt-port "$jwt_port" \
  --creds "$tmp/alice.creds" \
  --mismatched-creds "$tmp/mismatch.creds" \
  --bearer-jwt "$tmp/bearer.jwt" \
  --invalid-jwt "$tmp/invalid.jwt"
