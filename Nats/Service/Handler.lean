/-
  The service side of request/reply: a subject-keyed handler and the contract
  its responses uphold.

  A `Contract` is what a service subject promises about its answers.  `accepts`
  says whether a request payload is one the handler takes at all, and `relates`
  says which response payloads satisfy the contract for a given request payload.
  Keeping the two apart is deliberate: turning a request away and answering it
  wrongly are different failures, and the relation names the second one without
  folding it into the first.

  A `Handler` owns one exact subject key, its contract, and the deterministic
  function that computes the response from a request payload.  `fulfills` is the
  handler's obligation carried as a field, so a handler cannot be built without
  it: every payload its contract accepts has a response that stands in the
  contract's relation to that payload.  The subject key is what routing matches
  on; it is held here so a handler carries the key it answers, rather than
  relying on a lookup table to agree with it.

  This module also states the contract-surfacing theorem and carries an echo
  handler as its concrete instance.  The responder session that accepts requests
  and emits response effects is a separate layer.
-/
import Nats.Wire

namespace Nats.Service

/-- The request-to-response relation a service subject upholds, together with
the payloads it takes.

`accepts` decides a payload in `Bool`, so a handler can refuse without a
proof obligation; `relates` is a proposition, because a response either stands
in the contract's relation to its request or it does not. -/
structure Contract where
  /-- Whether this contract takes a request payload. -/
  accepts : Wire.Bytes → Bool
  /-- Which response payloads satisfy the contract for a request payload. -/
  relates : Wire.Bytes → Wire.Bytes → Prop

/-- A responder for one exact subject key.

`respond` computes the answer; `fulfills` states that the computed answer
satisfies the contract for every payload the contract accepts. -/
structure Handler where
  /-- The exact subject key this handler answers. -/
  subject : String
  /-- The contract the handler's responses uphold. -/
  contract : Contract
  /-- The response this handler computes for a request payload. -/
  respond : Wire.Bytes → Wire.Bytes
  /-- Every accepted payload's response stands in the contract's relation to
  that payload. -/
  fulfills : ∀ payload, contract.accepts payload = true →
    contract.relates payload (respond payload)

/-- A handler's response satisfies its contract for every payload the contract
accepts. -/
theorem Handler.response_satisfies_contract
    (handler : Handler) (payload : Wire.Bytes)
    (haccepted : handler.contract.accepts payload = true) :
    handler.contract.relates payload (handler.respond payload) :=
  handler.fulfills payload haccepted

/-- The echo contract: it takes every payload, and its response must be
byte-identical to the request. -/
def echoContract : Contract where
  accepts := fun _ => true
  relates := fun request response => request = response

/-- A handler at subject `"echo"` that answers every request with the request's
own payload. -/
def echoHandler : Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload => payload
  fulfills := fun _ _ => rfl

/-- The theorem instantiates for the echo handler at an arbitrary payload: the
response is the payload itself, so the acceptance proof is `rfl`. -/
example (payload : Wire.Bytes) :
    echoHandler.contract.relates payload (echoHandler.respond payload) :=
  Handler.response_satisfies_contract echoHandler payload rfl

end Nats.Service
