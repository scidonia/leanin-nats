# KV2: Create-if-absent classifies a nonmatching API error as `.apiError` and refuses an existing key with the typed `(400, 10071)` sequence conflict, retaining each full `ApiError` and leaving the original value stored

- **Actor:** a caller using the public `JetStreamKv.client` through the KV2
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `createIfAbsent`, and `get`
  results against the loopback JetStream broker; the conflict and generic-error
  assertions inspect the typed result and every modeled `ApiError` field. The
  stream-admin request in the fixture creates setup state only.
- **Given:** bucket `"KV2B"`; key `"alpha"` and distinct byte payloads
  `firstPayload` and `secondPayload`. The key is absent before the first
  ordinary `createIfAbsent`. A fixture stream `KV_KV2SMALL` is created over
  `$KV.KV2SMALL.>` by requesting
  `$JS.API.STREAM.CREATE.KV_KV2SMALL` with exactly this JSON body:
  `{"name":"KV_KV2SMALL","subjects":["$KV.KV2SMALL.>"],"max_msg_size":16}`.
  The fixture payload is exactly 64 ASCII `x` bytes, so the payload alone
  exceeds `max_msg_size`; headers count toward that limit too.
- **When:** first the caller calls
  `createIfAbsent "KV2SMALL" "oversize"` with the 64-byte fixture payload and
  asserts its result before continuing; then calls
  `createIfAbsent "KV2B" "alpha" firstPayload`, gets the key, calls
  `createIfAbsent "KV2B" "alpha" secondPayload`, then gets the key again.
- **Then:** the oversized fixture call returns `.error (.apiError e)`, not
  `.conflict`, with `e.code == 400`, `e.err_code == some 10054`, and
  `e.description == some "message size exceeds maximum allowed"` exactly as
  returned by the broker. These fields are all read from the same returned
  `ApiError e`, binding the generic variant and its full modeled error. The
  first ordinary create-if-absent returns `.ok firstAck`, the affirmative
  control that this same operation accepts an absent key. The first get
  returns `.ok firstStored`, with
  `firstStored.subject == "$KV.KV2B.alpha"` for the requested bucket/key,
  `firstStored.seq == firstAck.seq` for that create acknowledgement, and
  `firstStored.data == firstPayload` for the first submitted bytes. The
  second create-if-absent returns `.error (.conflict e)` with
  `e.code == 400`, `e.err_code == some 10071`, and
  `e.description == s!"wrong last sequence: {firstAck.seq}"`, the exact
  description derived from the first acknowledgement's sequence. These fields
  are all read from that same returned `ApiError e`, binding the conflict
  variant to the complete modeled error rather than only its numeric fields.
  The final get returns `.ok stillStored`, with
  `stillStored.seq == firstAck.seq` and
  `stillStored.data == firstPayload`, binding the returned state to the
  original successful acknowledgement and payload rather than the rejected
  second payload.

**Why:** The oversized-publish API error is a deterministic negative control
for broad API-error-to-conflict classification. Together with the positive
expected-sequence conflict, it establishes that classification follows the
exact error pair and retains each full `ApiError`, while the original value
remains stored.

## Fixture

`JetStreamKvKV2Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds bucket `"KV2B"`, key `"alpha"`, two
distinct payloads, and the small fixture stream's name, subject, exact
admin-create body, and 64-byte payload. The fixture stream is created through
the transport's own `Nats.Transport.TCP.Client.request` on
`$JS.API.STREAM.CREATE.KV_KV2SMALL`; its reply must decode as a successful
stream-create response, so a setup failure is the run's failure rather than an
assertion. The caller's public client comes from `JetStreamKv.withClient`,
which connects to `127.0.0.1:<port>` and closes the connection however the run
ends, including when an assertion throws. The driver compares the parsed typed
constructors and their structured fields — the create acknowledgement, the
stored message's `subject`, `seq` and `data` bytes, and each mutation error's
variant with its `code`, `err_code` and `description` — rather than searching
printed text.

`scripts/test.sh` starts the isolated broker itself — `nats-server -a 127.0.0.1
-p -1 -js -sd <temporary store>` — and passes its kernel-selected port to the
driver as the first argument and in `NATS_JETSTREAM_KV_PORT`. The store
directory and the broker are removed by the script's exit trap. There is no
fake broker: the scenario exercises the real server process, and every
broker-behavior claim above is scoped to the version reported under
**Running**.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV2

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the publish-acknowledgement and get-response claims are scoped
to that observed server version. A passing run prints one `PASS` line and
exits `0`. A first failed relation prints `FAIL` with the expected and
observed values and exits `1`.
