/-
  Checks for `Nats.Subject`: which publish, subscription, queue-group and inbox
  names are accepted, and which are refused by the pure grammar.

  These checks are about the validator alone.  A command's refusal before it
  writes a frame is the command boundary's concern, so nothing here encodes or
  emits a byte.
-/
import Nats.Subject
import NatsTest.Harness

namespace NatsTest.Client.Subject

open NatsTest
open Nats

/-- A publish subject with a wildcard is refused, in any token position and
also inside a token.  The plain subject is the affirmative control for the same
predicate. -/
def refusesWildcardPublish : IO Result :=
  let name := "a publish subject with a wildcard is refused"
  let refused := ["orders.*", "orders.>", "orders.cr*ated", "orders.>x"]
  let noWildcard := refused.all (fun subject => isPublishSubject subject == false)
  let control := isPublishSubject "orders.created" == true
  check name
    (noWildcard && control)
    s!"refused {repr refused}"

/-- A whole-token `*` is accepted anywhere and a whole-token `>` only as the
final token; a `>` in any other position is refused. -/
def acceptsWildcardSubscriptions : IO Result :=
  let name := "a whole-token * and a final whole-token > are accepted subscription subjects"
  let accepted := ["orders.*.created", "*.orders", "orders.>", "*", ">", "orders.*"]
  let refused := ["orders.>.created", ">.orders", "orders.>.*"]
  check name
    (accepted.all (fun subject => isSubscribeSubject subject == true)
      && refused.all (fun subject => isSubscribeSubject subject == false))
    s!"accepted {repr accepted}; refused {repr refused}"

/-- An empty subject, an empty token from a leading, trailing or adjacent
period, whitespace, and a wildcard embedded in a token are all refused, while
`a.b` is the affirmative control for the same predicates. -/
def refusesMalformedTokens : IO Result :=
  let name := "empty, adjacent-dot, whitespace and embedded-wildcard tokens are refused"
  let malformed := ["", ".", "a..b", ".a", "a.", "a b", "a\tb", "a\rb",
    "a.b*c", "a.b>c", "a.*b"]
  let refused := malformed.all (fun subject =>
    isSubscribeSubject subject == false && isPublishSubject subject == false)
  let control := isSubscribeSubject "a.b" == true && isPublishSubject "a.b" == true
  check name
    (refused && control)
    s!"malformed {repr malformed}"

/-- A queue-group name is exactly one valid token: a period, whitespace or a
wildcard is not part of it. -/
def refusesInvalidQueueGroups : IO Result :=
  let name := "a queue-group name is exactly one valid token"
  let accepted := ["workers", "workers-1", "q_2"]
  let refused := ["", "a.b", "a b", "a*b", "a>b", "*.", ".a", ">", "*"]
  check name
    (accepted.all (fun name => isQueueGroup name == true)
      && refused.all (fun name => isQueueGroup name == false))
    s!"accepted {repr accepted}; refused {repr refused}"

/-- An inbox has a valid token prefix and id, spells `prefix.id.counter`
exactly, and two counters for one fixed prefix and id are distinct subjects.
The equal-counter pair is the control that the inequality assertion is
sensitive. -/
def exactInboxBytes : IO Result :=
  let name := "an inbox has a valid prefix and id, exact bytes, and distinct counters"
  let seven := inbox defaultInboxPrefix "abc" 7
  let zero := inbox "INBOX" "session42" 0
  let one := inbox "INBOX" "abc" 1
  let two := inbox "INBOX" "abc" 2
  let ten := inbox "INBOX" "abc" 10
  let same := inbox "INBOX" "abc" 5
  check name
    (isToken defaultInboxPrefix == true && isToken "session42" == true
      && seven == "INBOX.abc.7" && zero == "INBOX.session42.0"
      && one != two && two != ten && ten != one
      && same == inbox "INBOX" "abc" 5)
    s!"seven {repr seven}, zero {repr zero}, one {repr one}, two {repr two}, ten {repr ten}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ refusesWildcardPublish
  , acceptsWildcardSubscriptions
  , refusesMalformedTokens
  , refusesInvalidQueueGroups
  , exactInboxBytes
  ].mapM id

end NatsTest.Client.Subject
