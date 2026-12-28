/-
  Bucket purge: the bucket-purge request (by default
  `$JS.API.STREAM.PURGE.KV_<bucket>`, or the same route under a configured
  `ApiPrefix`) and its typed response.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/nats-concepts/jetstream/streams#purge>

  A bucket is the stream `KV_<bucket>` over `$KV.<bucket>.>`, so purging the
  whole bucket is one filtered stream purge: the request subject is
  `$JS.API.STREAM.PURGE.KV_<bucket>` by default (the same route under a
  configured API prefix) and its body is
  `{"filter":"$KV.<bucket>.>"}`, scoped to the bucket's own subjects.  The
  stream name must be a single subject token, because a period, a space or a
  wildcard would address another subject rather than the stream.

  The tombstone policy has three distinct operations, and this module serves
  the third:

  * a key `delete` publishes a `KV-Operation: DEL` message that stays as the
    key's latest message and in its history;
  * a key `purge` publishes a `KV-Operation: PURGE` message with
    `Nats-Rollup: sub`, which removes the key's older revisions and keeps only
    the purge marker;
  * a bucket purge sends `STREAM.PURGE` filtered to `$KV.<bucket>.>`, which
    removes every stored message under the bucket, including delete and purge
    markers, without deleting the stream, its configuration or its consumers.
    It leaves no per-key marker behind, so a key reads as never written
    (`Missing.noMessage`), history is empty and `keys` is empty.

  The server answers a purge with a `type` string, a `success` flag and the
  `purged` message count.  A present `error` member decides the failure
  whatever the `type` says, matching the stream administration envelopes; the
  `type` is still required to be a string.  Otherwise the `type` must be
  `io.nats.jetstream.api.v1.stream_purge_response`, `success` must be a
  boolean and `purged` a nonnegative integer: `success: true` is `.ok purged`
  and `success: false` is `.notPurged purged`, never a silent success.  A
  missing or wrong-typed member, a wrong `type` and malformed JSON are
  refusals.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error
import Nats.JetStream.Kv.Bucket
import Nats.JetStream.Kv.Key

namespace Nats
namespace JetStream
namespace Kv

open Lean

/-- A bucket-purge exchange: the request subject and the subject filter its
body carries.

`subject` is `$JS.API.STREAM.PURGE.KV_<bucket>` by default, or the same route
under the configured API prefix, and `filter` is the bucket's
`$KV.<bucket>.>` subject filter, so the purge removes every message stored
under the bucket and nothing else. -/
structure BucketPurgeRequest where
  /-- `$JS.API.STREAM.PURGE.KV_<bucket>` by default, or under the configured
  API prefix. -/
  subject : String
  /-- The bucket's `$KV.<bucket>.>` filter. -/
  filter : String
  deriving Repr, DecidableEq, BEq

namespace BucketPurgeRequest

/-- Build a bucket-purge request for `bucket` under `apiPrefix`.

The stream `BucketConfig.streamName { name := bucket }` must be a single
subject token: a bucket name carrying a period, a space or a wildcard would
address another subject rather than the stream.  The subject is
`$JS.API.STREAM.PURGE.<stream>` by default, or the same route under
`apiPrefix`, and the filter is the bucket's `$KV.<bucket>.>` subject filter. -/
def make? (bucket : String) (apiPrefix : ApiPrefix := .default) :
    Except String BucketPurgeRequest := do
  let stream := BucketConfig.streamName { name := bucket }
  if !isToken stream then
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"
  pure { subject := apiPrefix.subject s!"STREAM.PURGE.{stream}"
         filter := Key.subjectFilter bucket }

/-- The request body: the bucket's subject filter as the only member. -/
def body (request : BucketPurgeRequest) : Json :=
  Json.mkObj [("filter", Json.str request.filter)]

end BucketPurgeRequest

/-- The outcome a stream-purge response reports.

`ok` is a purge the server reported successful, carrying the number of messages
it removed; `notPurged` is a response saying `success: false`, carrying the
reported count so the caller can see what the server claimed; `error` is the
server's refusal, retained whole. -/
inductive BucketPurgeResult where
  /-- The server reported the purge succeeded, removing `purged` messages. -/
  | ok (purged : Nat)
  /-- The server answered with `success: false`, reporting `purged` messages. -/
  | notPurged (purged : Nat)
  /-- The server refused the purge; its whole error is kept. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace BucketPurgeResult

/-- The success `type` value a stream-purge response carries. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_purge_response"

/-- A member of the response object, by its wire key. -/
private def member (label : String) (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"{label} has no member {key}"

/-- Decode a stream-purge response.

A present `error` decides the outcome whatever the `type` says, and the whole
`ApiError` is retained; as in the stream administration envelopes, the `type`
is still required to be a string.  Otherwise the `type` must be exactly the
purge success literal, `success` must be a boolean and `purged` a nonnegative
integer: `success: true` decodes to `.ok purged` and `success: false` to
`.notPurged purged`.  A missing or wrong-typed member, a wrong `type` and
malformed JSON are refusals. -/
def ofJson? (json : Json) : Except String BucketPurgeResult := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"the stream purge response must be a JSON object; got {json.compress}"
  let typeJson ← member "the stream purge response" json "type"
  let type ←
    match typeJson.getStr? with
    | .ok value => pure value
    | .error _ =>
      throw s!"the stream purge response member type must be a string, \
        got {typeJson.compress}"
  match json.getObjVal? "error" with
  | .ok errorJson =>
    match (fromJson? errorJson : Except String ApiError) with
    | .ok apiError => pure (.error apiError)
    | .error message => throw s!"the stream purge response error: {message}"
  | .error _ =>
    if type != responseType then
      throw s!"the stream purge response has type {repr type}, \
        expected {repr responseType}"
    let successJson ← member "the stream purge response" json "success"
    let success ←
      match successJson.getBool? with
      | .ok value => pure value
      | .error _ =>
        throw s!"the stream purge response member success must be a boolean, \
          got {successJson.compress}"
    let purgedJson ← member "the stream purge response" json "purged"
    let purged ←
      match purgedJson.getNat? with
      | .ok value => pure value
      | .error _ =>
        throw s!"the stream purge response member purged must be a \
          nonnegative integer, got {purgedJson.compress}"
    if success then
      pure (.ok purged)
    else
      pure (.notPurged purged)

/-- Decode a stream-purge response from a JSON document. -/
def ofJsonString? (text : String) : Except String BucketPurgeResult :=
  Json.parse text >>= ofJson?

end BucketPurgeResult

end Kv
end JetStream
end Nats
