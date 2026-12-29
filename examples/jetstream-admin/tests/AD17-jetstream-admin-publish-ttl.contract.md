# AD17: General JetStream publish Nats-TTL encodes and validates, expires and respects max_age, and refuses disabled or malformed TTLs

### AD17 — general JetStream publish `Nats-TTL`

- **Actor:** a Lean application using the public `Nats.JetStream.Ttl` encoder
  (`header`, `minTtlNs`, `wire?`, `field?`), the public
  `Nats.JetStream.Submit` publish model (`publishHeaders?`, `Submission.ttlNs`,
  `Submission.headers?`, `messageIdHeaders`, `PublishOutcome`), the public
  `Nats.Transport.LeanIn.JetStream.publishWithAck`/`submit` path through the
  example's `TransportBridge.JetStream` facade, the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`), and `TransportBridge.Client.request` for raw malformed-TTL
  controls through the scenario driver
  `examples/jetstream-admin/JetStreamAdminAD17Contract.lean`.
- **Boundary:** the public pure `Nats.JetStream.Ttl.wire?`/`field?`
  (`Nats/JetStream/Ttl.lean`) and
  `Nats.JetStream.Submit.publishHeaders?`/`Submission.headers?`/`Attempt.retry`
  (`Nats/JetStream/Submit.lean`) header-block and refusal surface, checked as
  structured fields and exact encoded wire text; the public live acknowledged
  publish `TransportBridge.JetStream.publishWithAck` →
  `Nats.Transport.LeanIn.JetStream.publishWithAck` → `Client.request` over the
  loopback broker's stream subjects, and `TransportBridge.JetStream.submit`
  for the pre-exchange validation outcome; raw malformed-`Nats-TTL` publishes
  use `TransportBridge.Client.request` with an explicit `Nats.Headers.HeaderBlock`
  carrying only `Nats-TTL`. The state observers are `Admin.Client.infoStream`
  (stored message count) and `Admin.Client.getMessage` (stored subject,
  sequence and payload, and the typed 404/10037 missing-message error). No
  fake broker, no external network, and no wall-clock-derived expectation:
  expiry is observed through bounded monotonic-deadline polls with fixed
  100 ms sleeps and no payload/sequence assertion depends on the clock.
- **Given:** literal pure inputs: `Ttl.header == "Nats-TTL"`,
  `Ttl.minTtlNs == 1000000000`, accepted durations `1000000000` (`"1s"`),
  `1500000000` (`"1.5s"`), `1000000001` (`"1.000000001s"`), `60000000000`
  (`"60s"`), `1200000000` (`"1.2s"`), refused durations `0`, `1`, `500000000`,
  `999999999`, and message id `"job-4711"`. Isolated loopback broker with
  stream fixtures `AD17_TTL` (`{"name":"AD17_TTL","subjects":["ad17.ttl.>"],"allow_msg_ttl":true}`),
  `AD17_AGE` (`{"name":"AD17_AGE","subjects":["ad17.age.>"],"allow_msg_ttl":true,"max_age":2000000000}`),
  and `AD17_OFF` (`{"name":"AD17_OFF","subjects":["ad17.off.>"]}`). Fixed live
  payloads/message ids: `control`/`ad17-control` on `ad17.ttl.control`, `ttl`/`ad17-ttl`
  on `ad17.ttl.expire` with a 1 s TTL, `bounded`/`ad17-bounded` on
  `ad17.age.bounded` with a 60 s TTL, `refused`/`ad17-off` on `ad17.off.a`
  with a 1 s TTL, `plain`/`ad17-off-plain` on `ad17.off.b` with no TTL,
  `x`/`ad17-zero` and submission `ad17-submit-ttl` on `ad17.ttl.never`, and
  raw payload `raw` on `ad17.ttl.raw` with `Nats-TTL` literals `-1`, `0`,
  `500ms` and `bogus` (no `Nats-Msg-Id`).
- **When:** one pure invocation checks the `Ttl` accepted encodings and
  refusals, `Ttl.field?`, `Submit.messageIdHeaders`, `Submit.publishHeaders?`
  with no TTL / 1 s / 1.5 s TTL, `Submission.headers?` with none / TTL /
  sub-second values, and `Attempt.retry`; after that passes, one live
  invocation creates the three streams, issues the typed client-side
  refusals, publishes the TTL and no-TTL fixtures, observes expiry/control by
  bounded get-message polls and stream counts, checks the disabled-stream
  refusal and non-TTL control, and sends the four raw malformed-`Nats-TTL`
  publishes through `TransportBridge.Client.request`.
- **Then:** `Ttl.wire?` encodes exactly the five accepted values to their
  listed strings and refuses `0`, `1`, `500000000` and `999999999` with
  `Except.error` containing `"at least one second"` and `"1000000000"`;
  `Ttl.field? none == .ok none`; `some 1500000000` yields
  `.ok (some (viewOfString Ttl.header, viewOfString "1.5s"))` with the exact
  `View` bytes; `some 0` and `some 999999999` yield `.error` with the
  one-second message; each refusal family is evaluated in the same run as its
  accepted counterparts. `Submit.messageIdHeaders "job-4711"` is unchanged
  with exact wire `"NATS/1.0\r\nNats-Msg-Id: job-4711\r\n\r\n"`;
  `Submit.publishHeaders? "job-4711"` without TTL equals `messageIdHeaders`
  byte-for-byte; with `some 1500000000` its fields are
  `[(Nats-Msg-Id, job-4711), (Nats-TTL, 1.5s)]` in that order with exact wire
  `"NATS/1.0\r\nNats-Msg-Id: job-4711\r\nNats-TTL: 1.5s\r\n\r\n"`; with
  `some 1000000000` the TTL field is `1s`; `Submission.headers?` with `none`
  equals the no-TTL block, with `some 1500000000` equals the combined block,
  and with `some 0` or `some 500000000` returns `.error` containing the
  one-second message and `1000000000`; `Attempt.retry` retains `ttlNs` and the
  same header block. Live, the zero-TTL `publishWithAck` and sub-second
  `submit` return `.error` with the one-second message and leave `AD17_TTL`'s
  stored count at 0. On `AD17_TTL`, the no-TTL control and the 1 s TTL publish
  are both acknowledged as stored and immediately readable with their exact
  payload bytes; the bounded poll (5000 ms deadline, 100 ms sleeps, at most 50
  attempts) of the TTL sequence reaches `.error (.apiError error)` with
  `code == 404`, `err_code == some 10037` and `description == some "no message
  found"`; after expiry the control still reads `.ok` with payload `control`
  and `infoStream "AD17_TTL"` reports `state.messages == 1`. On `AD17_AGE`, the
  60 s TTL publish is acknowledged and immediately readable; the bounded poll
  (8000 ms deadline, 100 ms sleeps, at most 80 attempts) reaches the typed
  404/10037 missing-message error and `infoStream "AD17_AGE"` reports
  `state.messages == 0`. On `AD17_OFF`, the 1 s TTL publish returns
  `.acknowledged (.refused error)` with `code == 400`, `err_code == some 10166`
  and `description == some "per-message TTL is disabled"`, with
  `state.messages == 0`; the no-TTL control is stored and
  `state.messages == 1`. Each raw malformed `Nats-TTL` literal (`-1`, `0`,
  `500ms`, `bogus`) produces `.acknowledged (.refused error)` with
  `code == 400`, `err_code == some 10165` and `description == some "invalid
  per-message TTL"`, and the `AD17_TTL` stored count stays unchanged across the
  four attempts. A malformed reply, transport failure, non-answer or
  wrong-typed error is a setup failure or failed relation, not a pass. A
  failed relation prints one `FAIL` line with expected and observed values and
  exits 1; a passing run prints one `PASS` line and exits 0.

**Why:** A general JetStream publish must carry a typed positive `Nats-TTL`
option with one shared encoder and pre-exchange validation, while the broker
applies the TTL against the stream's `allow_msg_ttl` and `max_age` rules; the
shared statusless header block, the preserved message-id ordering, the typed
refusals and the live expiry/control observations pin that boundary end to
end.

## Reachability

`new surface` at the pre-change revision
`b482a31d9299f8aa197360857197609affe760f6`.

## Base observation at b482a31

No pre-fix assertion run exists and no reconstructed cut or waiver is staged:
the intended external boundary is the typed `Nats-TTL` publish surface, which
is genuinely absent at `b482a31d9299f8aa197360857197609affe760f6` under the
general publish path.

- **Absence evidence (at `b482a31d9299f8aa197360857197609affe760f6`).**
  - The shared `Ttl` module is absent; the archive tree listing is empty:

        git ls-tree b482a31d9299f8aa197360857197609affe760f6 Nats/JetStream/Ttl.lean
        # exit 0, no output

  - The base `Nats/JetStream/Submit.lean` has `Submission` with only
    `subject`/`payload`/`messageId` (lines 155–163), no `ttlNs` field,
    `Submission.headers` returns `messageIdHeaders submission.messageId`
    (lines 169–170), and no `publishHeaders?`; a search for the new symbols
    exits 1 with no output:

        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Submit.lean | grep -nE 'ttlNs|publishHeaders\?|Ttl\.'
        # exit 1, no output

  - The base transport `publishWithAck` takes `(client subject payload messageId timeoutMs)` only (lines 88–89) and builds
    `Nats.JetStream.Submit.messageIdHeaders messageId` (line 91); a search for
    the new symbols on the same file exits 1 with no output, and the example
    `TransportBridge.JetStream.publishWithAck` had no `ttlNs` parameter.
  - Base `Nats/JetStream/Kv.lean` had its own KV-write-only `ttlHeader`
    (line 79), `minTtlNs`, `ttlWire?` (line 95) and `ttlField?` (line 114).
- **Equivalent-exposure check under another name.** The only typed
  `Nats-TTL` surface at base is KV-write-only (`Kv.ttlHeader`, `Kv.ttlWire?`,
  `Kv.putHeaders?`, `Mutation.headersWith?`), which cannot publish arbitrary
  JetStream subjects with a message id. The general `Client.publish`/`request`
  methods accept an arbitrary raw `Nats.Headers.HeaderBlock`, so a hand-built
  header can reach the broker, but no typed positive-TTL option, encoder
  binding, validation/refusal or `Nats-Msg-Id`/`Nats-TTL` ordering exists on
  the general JetStream publish path (`Submit`, `publishWithAck`, `submit`).
  A caller cannot pass a TTL to `publishWithAck`/`Submission` and cannot
  obtain the shared encoded `Nats-TTL` field through those routes; a
  raw-header-only expiry scenario would pass at base and would be vacuous for
  this typed surface. The intended typed external boundary is genuinely absent
  under another name.
- **Detector-validity control (same symbol/field search detector, separate
  role).** On the same base tree the same search finds the base-present
  symbols the publish path and KV use:

        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Submit.lean | grep -nE 'messageIdHeaders|messageIdField'
        # 50:def messageIdField : String := "Nats-Msg-Id"
        # 56:def messageIdHeaders (messageId : String) : Headers.HeaderBlock :=
        # 57:  { fields := [(viewOfString messageIdField, viewOfString messageId)] }
        # 64:    if viewEqString pair.1 messageIdField then viewText? pair.2 else none
        # 170:  messageIdHeaders submission.messageId

        git show b482a31d9299f8aa197360857197609affe760f6:Nats/JetStream/Kv.lean | grep -nE 'ttlHeader|ttlWire\?|ttlField\?'
        # 79:def ttlHeader : String := "Nats-TTL"
        # 95:def ttlWire? (ttlNs : Nat) : Except String String :=
        # 112:No TTL is `none`; a TTL is encoded with `ttlWire?` and paired with the
        # 113:`Nats-TTL` name.  A refused TTL is the error `ttlWire?` reports. -/
        # 114:def ttlField? (ttlNs : Option Nat) : Except String (Option (View × View)) :=
        # 118:    match ttlWire? ns with
        # 120:    | .ok value => .ok (some (viewOfString ttlHeader, viewOfString value))
        # 126:refused TTL is the error `ttlWire?` reports. -/
        # 131:    match ttlField? (some ns) with
        # 250:      match ttlField? (some ns) with

  The same driver's pure check decodes/encodes `messageIdHeaders` (a
  base-present header block) in the same run, proving the header-block
  detector accepts a valid publish header block while the new typed
  `ttlNs`/`publishHeaders?`/`Ttl` surface is absent. These controls are
  distinct from the absence evidence and the equivalent-exposure check.

## Expected failure

Not applicable: this is a `new surface` contract with no assertion-level
pre-fix run; the base observation above replaces it. A base build attempt of
the driver fails at elaboration because `Ttl`, `ttlNs` and `publishHeaders?`
are absent, which is absence evidence rather than a red. The driver compiles
and runs when the shared encoder and publish path exist, and must be pinned
passing with one `PASS` line and exit `0` on the final bytes.

## Running

From the repository root, which builds the example, starts the isolated
default broker, and runs the driver with that broker's port:

    nix develop -c bash examples/jetstream-admin/scripts/test.sh AD17

The scenario is verified against `nats-server v2.15.3` as provided by the
flake's shell; the script prints the observed broker version, and the
broker-behavior claims — including the TTL expiry, `max_age` bound, typed
disabled-stream `(400, 10166)` refusal and typed malformed-TTL `(400, 10165)`
refusals — are scoped to that observed version. A passing invocation prints
one `PASS` line and exits `0`; a failed relation prints `FAIL` with the
expected and observed values and exits `1`.
