# A JetStream object resume refuses a missing, unexposed or conflicting stored prefix without publishing

### JO12 — resumable upload refuses an unavailable or conflicting stored chunk prefix with the typed refusal and publishes nothing

JO12 states that a caller who resumes an upload through `resumeUpload` receives
the typed `Error.resumeRefused` naming the stored chunk prefix when the broker
no longer holds that prefix, when the server reply does not expose it, or when
the broker holds a prefix that a resume point selects as empty
(`ResumePoint.index 0`), that no chunk or metadata is published after such a
refusal, and that matching controls with an available stored prefix complete
with metadata matching the submitted payload.

- **Actor:** a caller running the JO12 driver through the public
  `Nats.JetStream.Object.Client` API — `createBucket`, `putFromSource`,
  `resumeUpload` and `ResumePoint` — with the `JetStreamObjectTcp` LeanIn
  adapter against the isolated broker, and with a caller-supplied
  `Nats.JetStream.Object.Broker` fake for the unsupported-response cases.
- **Boundary:** for the real-broker cases, one real LeanIn transport connected
  to the isolated `nats-server` JetStream process the fixture harness starts,
  with raw `STREAM.INFO`, `STREAM.MSG.GET` and subject-filtered
  `STREAM.PURGE` requests on the same transport for the independent broker
  observations; for the fake-broker cases, the caller-supplied broker record,
  which captures every request and publication and answers deterministically,
  so no second socket, network service, external file or process is involved.
- **Given:** on the real broker, the deterministic 300 KiB payload whose byte
  at index `i` is `i % 251` and whose pinned chunk sizes are 131072, 131072 and
  45056; in bucket `jo12-missing` an interrupted upload whose first
  `putFromSource` stored one chunk and then failed, with that chunk subject
  purged by a raw subject-filtered `STREAM.PURGE`; in bucket `jo12-control` the
  same kind of one-chunk prefix left untouched; in bucket `jo12-zero` a stored
  one-chunk prefix resumed first with `ResumePoint.index 0` and a source at
  offset 0, then with `ResumePoint.index 1` and a source at offset 131072 on
  the same upload; on the fake broker, an `Upload`
  recording the submitted payload's first chunk in bucket `jo12-fake` under
  object `jo12-fake-object` and `nuid` `jo12nuid0001`, with
  `ResumePoint.index 1`. The fake's filtered `STREAM.INFO` reply either omits
  `state.subjects` or lists the stored chunk subject with count 1 and its
  `STREAM.MSG.GET` reply returns the stored first chunk.
- **When:** In the missing-prefix, untouched-prefix and both fake cases the
  caller runs `resumeUpload` once with `ResumePoint.index 1` and a continuation
  source at offset 131072; on the `jo12-zero` upload the caller runs
  `resumeUpload` first with `ResumePoint.index 0` and a source at offset 0,
  then as a control with `ResumePoint.index 1` and a source at offset 131072.

**Then:** every assertion below is a structured value assertion over a typed
result, a decoded broker reply or a captured fake effect.

1. On the real broker, the raw purge reports one purged message; an affirmative
   control before the purge showed the filtered view listing the chunk subject
   with count 1 and raw `STREAM.MSG.GET last_by_subj` on the metadata subject
   reporting no message; after the purge the stream holds no message at all
   and its filtered view does not list the chunk subject.
2. In the missing-prefix real-broker case, `resumeUpload` returns exactly
   `Nats.JetStream.Object.Client.Error.resumeRefused` whose detail names the
   stored chunk subject, its caller-visible message names that subject, the
   continuation source supplied 0 bytes, and after the refusal the stream still
   holds 0 messages, its filtered view does not list the chunk subject, and the
   metadata remains absent.
3. In the stored-prefix-at-index-0 real-broker case, raw filtered `STREAM.INFO`
   reports 1 stored chunk and the metadata is absent before the resume;
   `resumeUpload` with `ResumePoint.index 0` returns exactly
   `Nats.JetStream.Object.Client.Error.resumeRefused` whose detail and
   caller-visible message name the stored chunk subject, the offset-0 source
   supplied 0 bytes, the raw filtered chunk subject count remains 1 and the
   metadata remains absent (no publication or restart from chunk 0); then, as
   a control on the same upload and bucket, `resumeUpload` with
   `ResumePoint.index 1` and a source at offset 131072 returns a complete
   outcome whose metadata carries the submitted name and bucket, the
   incomplete upload's `nuid`, byte count 307200, chunk count 3 and the
   whole-object digest of the submitted payload, with the raw filtered chunk
   subject reporting 3 stored messages.
4. In the untouched-prefix real-broker control, `resumeUpload` returns a
   complete outcome whose metadata carries the submitted name and bucket, the
   incomplete upload's `nuid`, byte count 307200, chunk count 3 and the
   whole-object digest of the submitted payload; the continuation source
   supplied the 176128 bytes after the prefix; and the filtered chunk subject
   reports 3 stored messages.
5. In the fake-broker unsupported-response case, `resumeUpload` returns exactly
   `Nats.JetStream.Object.Client.Error.resumeRefused` whose detail and message
   name the stored chunk subject, the continuation source supplied 0 bytes,
   the captured effects contain no publication at all, and the single captured
   `STREAM.INFO` request carries `subjects_filter` equal to the stored chunk
   subject.
6. In the fake-broker listed-prefix control, `resumeUpload` returns a complete
   outcome whose metadata carries the submitted name, bucket, `nuid`, byte
   count 307200, chunk count 3 and whole-object digest; the continuation source
   supplied the 176128 bytes after the prefix; the captured `STREAM.INFO`
   request carries `subjects_filter` equal to the chunk subject and the
   captured `STREAM.MSG.GET` request carries `next_by_subj` equal to it; the
   captured publications on the chunk subject are exactly the submitted second
   and third chunks in order, with no republication of the first chunk; and
   the single captured metadata publication decodes to metadata carrying the
   submitted name, bucket, `nuid`, size, chunk count and digest.
7. The driver emits one `PASS` line when every assertion holds. On a failure it
   emits `FAIL` with the case and observed values and exits `1`. These output
   conventions report the result only; no assertion matches output text to
   establish any relation above.

**Why:** resuming an upload from a stored prefix is only safe when the client
can read and verify that prefix against the recorded chunks. A broker that has
lost the orphan chunks, or a server response that does not expose them, must
produce a typed refusal rather than silently restarting from chunk 0 or
publishing a metadata that does not describe the stored bytes; the positive
controls show the same client completes when the prefix is available, so the
refusal is not a path that never succeeds.

## Fixture

`JetStreamObjectResumeRefusalContract.lean` is the scenario driver. It starts
one `TransportBridge.Client` for the broker the harness supplies and runs the
real-broker cases (missing prefix, stored prefix at index 0 with its index-1
control, and untouched prefix) over the `JetStreamObjectTcp` adapter; its raw broker
observations use the same transport for subject-filtered `STREAM.PURGE`,
`STREAM.INFO` and `STREAM.MSG.GET`. For the fake-broker cases it builds the
object client over a caller-supplied `Nats.JetStream.Object.Broker` whose
`request` records each call, answers the filtered `STREAM.INFO` reply with or
without `state.subjects`, answers `STREAM.MSG.GET` with the stored first chunk
standard-base64-encoded, and whose `publish` and `publishAck` record each
publication and acknowledge it; no socket, process or external file is used
there. The recorded `Upload` is built from the submitted payload's first chunk
using the production per-chunk digest, and the missing-prefix, untouched-prefix
and fake cases invoke `resumeUpload` with `ResumePoint.index 1` and a source at
offset 131072, and the `jo12-zero` case invokes it first with
`ResumePoint.index 0` and a source at offset 0 and then with
`ResumePoint.index 1` and a source at offset 131072.

`scripts/test.sh JO12` builds the example package and the native driver target,
starts the isolated broker — `nats-server -a 127.0.0.1 -p -1 -js -sd <temporary
store>` — takes the kernel-chosen port from the server's readiness line, and
passes it to the driver as its first argument and in
`NATS_JETSTREAM_OBJECT_PORT`, then removes the broker and the store directory
on exit. An unknown selector returns status 2.

## Running

From the repository root, which builds the example, starts the isolated broker
and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO12

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the failed case and observed values, and exits `1`.
