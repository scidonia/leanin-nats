/-
  What a request settles as.

  A request is one message published with a reply inbox, answered once or
  failed once.  Its outcome is `Except RequestError Msg`: a successful answer
  carries the delivered message, and a failure names why there is no answer.

  The failures are local to the request.  `timeout` is a deadline the caller
  supplied — this layer reads no clock, so a deadline is an input, not a timer.
  `noResponders` is the server's status 503 on the response, meaning nothing
  was subscribed to the inbox.  `closed` carries the client close that settled
  the request before an answer arrived: `none` for a clean close, which the
  drain completion also is, and `some cause` when the end carried one.

  The outcome is an `Except` rather than a bespoke sum so a caller's `match`
  and the standard `Except` combinators work directly on it.
-/
import Nats.Msg

namespace Nats

/-- Why a request produced no message. -/
inductive RequestError where
  /-- The caller's deadline for this request elapsed. -/
  | timeout
  /-- Status 503: no subscriber answered on the request's inbox. -/
  | noResponders
  /-- The client closed before an answer arrived: `none` for a clean close or a
drain completion, `some cause` when the end carried a cause. -/
  | closed (cause : Option String)
  deriving Repr, BEq, DecidableEq, Inhabited

/-- One request's outcome: its answer, or why there is none. -/
abbrev RequestResult : Type := Except RequestError Msg

/-- Two outcomes are equal when they agree on the side and on its contents. -/
instance : BEq RequestResult where
  beq
    | .ok left, .ok right => left == right
    | .error left, .error right => left == right
    | _, _ => false

end Nats
