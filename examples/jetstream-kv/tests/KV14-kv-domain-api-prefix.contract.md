## KV14 — A domain-configured LeanIn bridge and KV client address their JetStream API and fetch requests under `$JS.KV14DOM.API`, `watchNext` returns the stored put entry, a same-run default-prefix control fetches the same entry on `$JS.API`, and KV data subjects, payloads and headers stay unchanged

- **Actor:** a Lean application invoking the example's bridge and public KV
  client operations — `TransportBridge.start` with `apiPrefix` configured from
  `ApiPrefix.ofDomain? "KV14DOM"` and `JetStreamKv.client tcp domainPrefix`
  (`Client.createBucket`, `Client.put`, `Client.get`, `Client.watch`,
  `Client.watchNext`, `Client.stopWatch`), then a same-run default-prefix
  bridge/client (`TransportBridge.start` with no `apiPrefix` field, so
  `ApiPrefix.default`, and `JetStreamKv.client tcp`) — through the public route
  `bash examples/jetstream-kv/scripts/test.sh KV14`.
- **Boundary:** the live broker's `-DV` protocol trace and the public KV and
  transport outcomes. The configured client and the default-prefix control each
  open their own LeanIn connection to the script-started, isolated,
  loopback-only `nats-server v2.15.3` (fresh kernel-chosen port, temporary
  store, `jetstream { domain: KV14DOM }` configuration, and temporary trace
  log under the script's exit trap). The trace records the exact inbound
  `PUB`/`HPUB` request subjects and reply inboxes and the outbound `MSG`/`HMSG`
  deliveries on each connection. No other network, mock broker, clock, or
  filesystem outside the temporary run directory is used.
- **Given:** the domain-configured broker with `-DV`, whose log path the script
  passes in `NATS_JETSTREAM_KV_BROKER_LOG`; a configured bridge client with
  `inboxId := "kv14domain"` and `apiPrefix := "$JS.KV14DOM.API"`, whose
  `JetStreamKv.client tcp domainPrefix` carries the same domain prefix; a
  default-prefix bridge client with `inboxId := "kv14default"` and its
  `JetStreamKv.client tcp` using the default `$JS.API` root and default 5000 ms
  deadline; fresh bucket `KV14B` with configuration `{ name := "KV14B",
  history := 4, maxAge := 0, storage := .file }`; key `kv14key` with UTF-8
  payload `payloadText := "KV14 payload bytes"` (`payload := payloadText.toUTF8`,
  18 bytes); configured watch consumer `KV14WATCH` and default-prefix control
  watch consumer `KV14WATCHD`, both bucket-target watches starting at sequence
  1; the configured client's reply inboxes `FETCH.kv14domain.0` for its fetch
  and `INBOX.kv14domain.1` for the KV put; the default-prefix control's fetch
  reply inbox `FETCH.kv14default.0`; exact expected fetch subject
  `$JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH` (configured) and
  `$JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCHD` (default control), each
  carrying the `watchNext` request body for one message with `expires`
  2500000000 nanoseconds (`batch := 1, expires := some (5000 * 500000),
  no_wait := false`); exact configured API subjects
  `$JS.KV14DOM.API.STREAM.CREATE.KV_KV14B`,
  `$JS.KV14DOM.API.STREAM.MSG.GET.KV_KV14B`,
  `$JS.KV14DOM.API.CONSUMER.CREATE.KV_KV14B.KV14WATCH`,
  `$JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH` and
  `$JS.KV14DOM.API.CONSUMER.DELETE.KV_KV14B.KV14WATCH`, and default control API
  subjects `$JS.API.CONSUMER.CREATE.KV_KV14B.KV14WATCHD`,
  `$JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCHD` and
  `$JS.API.CONSUMER.DELETE.KV_KV14B.KV14WATCHD`; KV data subject
  `$KV.KV14B.kv14key` (derived as `$KV.<bucket>.<key>` without any API
  prefix).
- **When:** (1) The configured client creates bucket `KV14B`, puts `payload`
  under `kv14key`, reads it back with `Client.get`, creates the `KV14WATCH`
  bucket watch at sequence 1, performs `Client.watchNext` (which issues the
  `CONSUMER.MSG.NEXT` fetch through `TransportBridge.Client.fetch` on the
  configured bridge handle), and stops the watch; that connection is closed.
  (2) The default-prefix control on its own connection creates the
  `KV14WATCHD` bucket watch at sequence 1 on the same stream, performs
  `Client.watchNext`, and stops the watch; that connection is closed. (3) The
  driver reads the broker's `-DV` trace from
  `NATS_JETSTREAM_KV_BROKER_LOG`.
- **Then:** the live route exits `0` and prints one `PASS` line reporting the
  KV14 property. Every live outcome is matched on the parsed typed constructors
  and their structured fields, and every trace relation parses connection ids,
  `PUB`/`HPUB` and `MSG`/`HMSG` frames, subjects, reply subjects, declared
  sizes and paired payload lines rather than searching free text.

  1. **Bucket creation and configured read-back.** `Client.createBucket client
     config` returns `.ok response` with `response.config.name == "KV_KV14B"`,
     `response.config.subjects == #["$KV.KV14B.>"]`,
     `response.config.max_msgs_per_subject == 4`, `response.config.max_age ==
     0`, and `response.config.storage == .file`. `Client.put client "KV14B"
     "kv14key" payload` returns `.ok ack` with `ack.stream == "KV_KV14B"` and
     `ack.seq > 0`. `Client.get client "KV14B" "kv14key"` returns `.ok stored`
     with `stored.subject == "$KV.KV14B.kv14key"`,
     `stored.seq.toNat == ack.seq`, `stored.data == payload` byte-for-byte, and
     `stored.hdrs == none` (the put is headerless).

  2. **Configured watch and domain fetch round-trip.**
     `Client.watch client "KV14B" "KV14WATCH" Watch.Target.bucket 1` returns
     `.ok handle` with `handle.stream == "KV_KV14B"`,
     `handle.consumer == "KV14WATCH"`, `handle.target == Watch.Target.bucket`
     and `handle.startSequence == 1`. `Client.watchNext client handle` returns
     `.ok (some entry)` — never `.error` and never `.ok none` — with
     `entry.subject == "$KV.KV14B.kv14key"`,
     `entry.payload == payload` byte-for-byte, `entry.streamSeq == ack.seq`,
     `entry.kind == Watch.Kind.put`, and `entry.headers == none`.
     `Client.stopWatch client handle` returns `.ok ()`.

  3. **Configured connection trace subjects, bodies, data publish and
     delivery.** The trace contains exactly one inbound publication on
     connection `configuredCid` with subject
     `$JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH`, reply
     `FETCH.kv14domain.0` and no header block; its paired payload line has the
     declared size and its parsed body equals the fetch request
     `{ batch := 1, expires := some (5000 * 500000), no_wait := false }`. Every
     publication on `configuredCid` whose subject starts `$JS.` starts with
     `$JS.KV14DOM.API.` (none bypasses the configured root), and the
     configured connection has exactly one publication each on
     `$JS.KV14DOM.API.STREAM.CREATE.KV_KV14B`,
     `$JS.KV14DOM.API.STREAM.MSG.GET.KV_KV14B`,
     `$JS.KV14DOM.API.CONSUMER.CREATE.KV_KV14B.KV14WATCH`,
     `$JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH` and
     `$JS.KV14DOM.API.CONSUMER.DELETE.KV_KV14B.KV14WATCH`. The trace contains
     exactly one server mapping line on `configuredCid`:
     `<<- [MAPPING $JS.KV14DOM.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH ->
     $JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCH]`. The configured connection
     has exactly one headerless KV put publication on the unprefixed subject
     `$KV.KV14B.kv14key`, with reply under `INBOX.kv14domain.`, declared size
     18 and body `"KV14 payload bytes"`. The configured connection has exactly
     one outbound delivery to the fetch inbox, with message subject
     `$KV.KV14B.kv14key`, no header block, declared size 18 and body
     `"KV14 payload bytes"`; its `$JS.ACK` reply parses with stream
     `"KV_KV14B"`, consumer `"KV14WATCH"` and stream sequence `ack.seq`.

  4. **Default-prefix control watch and fetch.** The default-prefix client's
     `ApiPrefix` is `ApiPrefix.default` (`$JS.API`).
     `Client.watch client "KV14B" "KV14WATCHD" Watch.Target.bucket 1` returns
     `.ok handle` with `handle.stream == "KV_KV14B"`,
     `handle.consumer == "KV14WATCHD"`, `handle.target ==
     Watch.Target.bucket` and `handle.startSequence == 1`.
     `Client.watchNext client handle` returns `.ok (some entry)` with
     `entry.subject == "$KV.KV14B.kv14key"`,
     `entry.payload == payload` byte-for-byte, `entry.streamSeq == ack.seq`,
     `entry.kind == Watch.Kind.put`, and `entry.headers == none`.
     `Client.stopWatch client handle` returns `.ok ()`.

  5. **Default-prefix connection trace subject and equal payload.** The trace
     contains exactly one inbound publication on connection `defaultCid` with
     subject `$JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCHD`, reply
     `FETCH.kv14default.0` and no header block; its parsed body equals the
     configured fetch's parsed request and the configured fetch's exact body
     text. `defaultCid != configuredCid`. Every publication on `defaultCid`
     whose subject starts `$JS.` starts with `$JS.API.` (none carries the
     domain prefix), and the default connection has exactly one publication
     each on `$JS.API.CONSUMER.CREATE.KV_KV14B.KV14WATCHD`,
     `$JS.API.CONSUMER.MSG.NEXT.KV_KV14B.KV14WATCHD` and
     `$JS.API.CONSUMER.DELETE.KV_KV14B.KV14WATCHD`. The default connection has
     exactly one outbound delivery with subject `$KV.KV14B.kv14key`, no header
     block, declared size 18 and body `"KV14 payload bytes"`, and its
     `$JS.ACK` reply parses with stream `"KV_KV14B"`, consumer `"KV14WATCHD"`
     and stream sequence `ack.seq` (the same stored put observed by the
     configured watch). The default fetch subject is therefore the unchanged
     `$JS.API...` form while the configured fetch uses
     `$JS.KV14DOM.API...`, on distinct connections with identical request
     bodies and the same stored entry.

**Why:** A domain-configured JetStream serves `$JS.<domain>.API...` while the
server's default account also accepts `$JS.API...`, so asserting only that the
operations succeed would pass even if the configured prefix were ignored. The
contract therefore binds the exact configured request and fetch subjects and
their connection to the configured client, and compares them in the same run
against a default-prefix control on a separate connection whose fetch subject
is exactly the unchanged `$JS.API...` form and whose request body is identical.
Binding the watch result and the traced deliveries to the put's subject,
payload bytes, stored sequence and absent headers proves the round-trip reads
the stored value, while the traced KV put on unprefixed `$KV.KV14B.kv14key`
and the unchanged bucket settings prove only the API routes moved.

## Fixture

`JetStreamKvKV14Contract.lean` is the scenario driver, run from the
`examples/jetstream-kv` package. It starts two LeanIn bridge clients against
the same isolated broker: the configured one uses
`ApiPrefix.ofDomain? "KV14DOM"` (`$JS.KV14DOM.API`) and inbox namespace
`kv14domain`, and the default-prefix control omits `apiPrefix` (so
`$JS.API`) with inbox namespace `kv14default`. The configured phase creates
`KV14B`, puts `kv14key` with `"KV14 payload bytes"`, reads it back, watches
from sequence 1, pulls with `watchNext`, and stops the watch; the default
control watches the same bucket from sequence 1, pulls with `watchNext`, and
stops its watch. Expected subjects are explicit wire strings for the fixed
`KV14DOM` domain, `KV14B` bucket, `KV14WATCH`/`KV14WATCHD` consumers and
`KV14B` stream names; the KV data subject is explicitly
`$KV.KV14B.kv14key`; payloads are compared byte-for-byte; headers are compared
as absent. No fake host or broker is used, and no sleep or clock is an
assertion input (the broker's readiness loop is the script's setup wait).

The trace is read from the broker's `-DV` log at
`NATS_JETSTREAM_KV_BROKER_LOG`. Lines are parsed into a trace position,
connection id and protocol text; client tags are dropped; inbound `PUB`/`HPUB`
and outbound `MSG`/`HMSG` frames are parsed into structures, with payload lines
paired to the immediately following payload marker on the same connection and
direction (skipping a domain `MAPPING` line when present). A traced body is
accepted only when its byte size matches the declared size.

`scripts/test.sh` starts the isolated broker itself for `KV14` with a temporary
`jetstream { domain: KV14DOM }` configuration, `-DV`, and `-sd <temporary
store>`, passes the kernel-selected port as the first argument and in
`NATS_JETSTREAM_KV_PORT`, and passes the broker log path in
`NATS_JETSTREAM_KV_BROKER_LOG`. The store directory, configuration and broker
are removed by the script's exit trap. The `KV14` selector is present in the
script's dispatch and the `jetstream-kv-kv14-contract` executable target is
present in `lakefile.toml`.

## Running

From the repository root, which builds the example, starts the isolated
domain-configured broker with tracing and runs the driver with that broker's
port and trace path:

    nix develop -c bash examples/jetstream-kv/scripts/test.sh KV14

The scenario's domain addressing, fetch route, data-subject and header claims
are scoped to `nats-server v2.15.3` as provided by the flake's shell. A passing
run prints one `PASS` line and exits `0`. A first failed relation prints `FAIL`
with the expected and observed values and exits `1`.
