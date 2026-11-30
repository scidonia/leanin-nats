# KV3: Compare-and-update with a stale revision is refused with the typed `(400, 10071)` sequence conflict and leaves the newer value stored

- **Actor:** a caller using the public `JetStreamKv.client` through the KV3
  scenario driver.
- **Boundary:** the caller's public `createBucket`, `createIfAbsent`,
  `compareAndUpdate`, and `get` results against the loopback JetStream broker;
  assertions inspect the acknowledgement sequences, typed mutation error, and
  returned stored message.
- **Given:** bucket `"KV3B"` and key `"alpha"` with distinct `firstPayload`,
  `secondPayload`, and `stalePayload`. The key is absent before the initial
  create.
- **When:** the caller creates the key with `createIfAbsent`; takes `r1` from
  that successful acknowledgement's sequence as a `Nat`; updates once using
  `r1` and `secondPayload`; takes `r2` from that successful update
  acknowledgement's sequence as a `Nat`; retries `compareAndUpdate` using the
  now-stale `r1` and `stalePayload`; finally gets the key.
- **Then:** the initial create returns `.ok firstAck`; the matching-revision
  update returns `.ok updateAck`, and the bound operands satisfy
  `r2 == updateAck.seq.toNat` and `r2 > r1`, where `r1` is
  `firstAck.seq.toNat`. Retrying with that same original `r1` returns
  `.error (.conflict e)`, with the exact pair `e.code == 400` and
  `e.err_code == some 10071`; the driver asserts the typed variant, not
  description text. The final get is `.ok stored`, with
  `stored.subject == "$KV.KV3B.alpha"` for the requested bucket/key,
  `stored.seq.toNat == r2` for the successful matching-revision update's
  acknowledgement, and `stored.data == secondPayload` for that update's
  submitted bytes, proving the rejected stale payload did not replace it.

**Why:** The accepted matching-revision update establishes that the operation
succeeds for its current revision; reusing its predecessor `r1` after the
resulting sequence `r2` is established exercises the stale-revision refusal
without a competing writer, and the final get checks the newer acknowledged
value remains stored.

## Fixture

`JetStreamKvKV3Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It builds bucket `"KV3B"`, key `"alpha"`, and
three distinct payloads, and obtains the public client from
`JetStreamKv.withClient`, which connects to `127.0.0.1:<port>` and closes the
connection however the run ends. The revisions are read from the
acknowledgements the operation returned: `r1` from the initial create and `r2`
from the matching-revision update, so the stale operand and the current state
are the broker's own sequences rather than retyped values. The driver compares
the parsed typed constructors and their structured fields — the
acknowledgements' `seq`, the mutation error's `conflict` variant with its
`code` and `err_code`, and the stored message's `subject`, `seq` and `data`
bytes — rather than searching printed text.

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

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV3

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the publish-acknowledgement and get-response claims are scoped
to that observed server version. A passing run prints one `PASS` line and
exits `0`. A first failed relation prints `FAIL` with the expected and
observed values and exits `1`.
