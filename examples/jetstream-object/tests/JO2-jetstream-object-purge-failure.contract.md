# A JetStream object delete reports a failed chunk purge after the tombstone without reporting success

### JO2 — the purge-failure outcome after the tombstone and the successful-purge control

JO2 states that when a caller deletes an object through the public object
client and the chunk purge fails, the caller receives a typed purge-failure
outcome after the metadata was already tombstoned — never a success — and that
the tombstone publication reaches the broker-visible boundary before the purge
request. A successful purge through the same fake returns success with the same
order, so the failure assertion has an affirmative control.

- **Actor:** a caller invoking `Nats.JetStream.Object.Client.delete` through the
  public object-client API, supplying a fake `Nats.JetStream.Object.Broker`.
- **Boundary:** the one caller-supplied broker record. The fake captures every
  request and every publication, so the tombstone's subject and payload and the
  purge request's subject and order are read at the same boundary the client
  crosses. No real broker, network service, model or external filesystem is
  used.
- **Given:** bucket `jo2` and object `jo2-object`, whose live metadata is a
  `Meta` value for that bucket and name with its byte count, chunk count and
  digest derived from a deterministic 1000-byte payload. The fake answers the
  metadata `STREAM.MSG.GET` with a valid success envelope whose message carries
  the metadata subject computed by
  `Nats.JetStream.Object.metaSubjectFor "jo2" "jo2-object"`, sequence 1, a fixed
  string time, and standard-base64 data encoding `Meta.toJson` for that live
  metadata. Its `publish` succeeds and records each publication's subject and
  payload. In the failure case its purge request returns the fixed transport
  error; in the control it returns a valid successful `stream_purge_response`
  whose `purged` count is derived from the live metadata's chunk count. Each
  case uses a fresh instance of the same fake implementation with its selected
  purge outcome.
- **When:** the caller invokes public `delete` once with the object's name in
  each fake-broker case.
- **Then:** every assertion below is a structured value assertion over the
  typed result or a parsed captured effect.

1. In the failure case, `delete` returns
   `Nats.JetStream.Object.Client.Error.purgeFailed` naming `jo2-object`: the
   error's name field equals the submitted object name.
2. That error's caller-visible message, from
   `Nats.JetStream.Object.Client.Error.message`, says the metadata was already
   tombstoned and the object's chunks may remain.
3. The captured effects contain a publication on the metadata subject
   `Nats.JetStream.Object.metaSubjectFor "jo2" "jo2-object"`. Its payload
   decodes as object metadata whose `deleted` is `true`, whose `size` is `0` and
   whose `chunks` is `0`.
4. The captured effects contain a request on
   `$JS.API.STREAM.PURGE.OBJ_jo2`, and the tombstone publication's captured
   index is before that purge request's index.
5. In the affirmative control, the same fake implementation answers the purge
   request successfully, so `delete` returns `.ok ()`, and the captured
   tombstone publication is again before the captured purge request on
   `$JS.API.STREAM.PURGE.OBJ_jo2`.
6. The driver emits one `PASS` line when both cases hold. On a failed
   assertion it emits `FAIL` with the case and observed values and exits `1`.
   These output conventions report the result only; no assertion matches output
   text to establish any relation above.

**Why:** a delete publishes the tombstone first and purges the chunks
afterwards, so a purge failure leaves an object that is already deleted but
whose chunks may remain. Reporting that as success would tell a caller the
object is gone from the broker when its data may still be there. The successful
control proves the fake and the order check observe the expected success path,
so the failure assertion is not satisfied by a delete that never publishes or
never sends a purge request.

## Fixture

`JetStreamObjectPurgeFailureContract.lean` is the scenario driver. It builds
the object client over a fake `Nats.JetStream.Object.Broker` with the mock
shape above: `request` records the call, answers the metadata `STREAM.MSG.GET`
with the live metadata envelope, and returns the selected purge outcome on
`$JS.API.STREAM.PURGE.OBJ_jo2`; `publish` records each publication and succeeds.
The captured effects are the evidence: the metadata subject and decoded payload
of the tombstone publication, and the purge request's subject and position.

The live metadata is built from a `Meta` record and encoded by `Meta.toJson`,
so the reply is a real live record, not a hand-written tombstone or an invalid
document. The envelope's `data` is standard base64 of that JSON, which the
shared message-get decoder reads back into the metadata bytes the client
parses. The control's success response carries the
`io.nats.jetstream.api.v1.stream_purge_response` type, `success = true` and the
derived purged count.

`scripts/test.sh JO2` builds the example package and runs the driver with
`lake env lean --run` without starting `nats-server`; no port is passed and no
broker process is created. `scripts/test.sh JO1` keeps its isolated real-broker
fixture unchanged. An unknown selector returns status 2.

## Running

From the repository root, which builds the example and runs the driver:

    nix develop -c bash examples/jetstream-object/scripts/test.sh JO2

Or, from the example package after `lake build`:

    lake env lean --run JetStreamObjectPurgeFailureContract.lean

A passing run prints one `PASS` line and exits `0`. A failure prints `FAIL`
with the failed case and the observed values, and exits `1`.
