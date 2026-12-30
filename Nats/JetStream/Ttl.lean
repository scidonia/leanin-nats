/-
  The `Nats-TTL` per-message header encoder shared by JetStream publishes and
  KV writes.

  The server accepts a Go duration of at least one second (`1000000000`
  nanoseconds) in the `Nats-TTL` header and refuses anything shorter as an
  invalid per-message TTL (`400`, `10165`).  This module is the single place
  that renders a nanosecond count as the wire duration: a whole-second value is
  `<seconds>s`, and a fractional value is `<seconds>.<fraction>s`, where the
  fraction is the nine-digit nanosecond part with trailing zeros trimmed
  (`1000000000 → "1s"`, `1500000000 → "1.5s"`, `1000000001 → "1.000000001s"`,
  `60000000000 → "60s"`).  No other unit is emitted.

  The typed option carries only a positive duration of at least one second.
  The server's raw-header `never` sentinel and the stream's `allow_msg_ttl`
  requirement stay server rules: a stream that does not allow per-message TTLs
  refuses the publish with `(400, 10166)`, and a positive TTL rides with the
  stream's `max_age` according to the server's own expiry rules.
-/
import Nats.Wire

namespace Nats
namespace JetStream
namespace Ttl

open Nats.Wire

/-- The header carrying a per-message time-to-live for one stored message. -/
def header : String := "Nats-TTL"

/-- The smallest per-message TTL the server accepts, in nanoseconds (one
second). -/
def minTtlNs : Nat := 1000000000

/-- Encode a per-message TTL as the server's Go-duration wire value.

The server accepts a Go duration of at least one second (`1000000000`
nanoseconds) and refuses anything shorter as an invalid per-message TTL
(`400`, `10165`).  This encoding uses only the seconds unit: a whole-second
value is `<seconds>s`; a fractional value is `<seconds>.<fraction>s`, where the
fraction is the nine-digit nanosecond part with trailing zeros trimmed.  No
other unit is emitted. -/
def wire? (ttlNs : Nat) : Except String String :=
  if ttlNs < minTtlNs then
    .error s!"a per-entry TTL is at least one second (1000000000 nanoseconds); \
      got {ttlNs} nanoseconds"
  else
    let seconds := ttlNs / 1000000000
    let remainder := ttlNs % 1000000000
    if remainder == 0 then
      .ok (toString seconds ++ "s")
    else
      let digits := (toString remainder).toList
      let padded := List.replicate (9 - digits.length) '0' ++ digits
      let trimmed := (padded.reverse.dropWhile (fun char => char == '0')).reverse
      .ok (toString seconds ++ "." ++ String.ofList trimmed ++ "s")

/-- The `Nats-TTL` header field for an optional TTL.

No TTL is `none`; a TTL is encoded with `wire?` and paired with the `Nats-TTL`
name.  A refused TTL is the error `wire?` reports. -/
def field? (ttlNs : Option Nat) : Except String (Option (View × View)) :=
  match ttlNs with
  | none => .ok none
  | some ns =>
    match wire? ns with
    | .error message => .error message
    | .ok value => .ok (some (viewOfString header, viewOfString value))

end Ttl
end JetStream
end Nats
