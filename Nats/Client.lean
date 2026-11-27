/-
  The pure client model.

  A caller drives one `Nats.Client.Session` with its commands — publish,
  subscribe, unsubscribe, request, drain and close — with its dequeue inputs,
  with the bytes a server sends, and with the two deadlines it supplies itself:
  a request's deadline and the drain's.  A command returns either a typed
  refusal — `CommandError` for an invalid subject, queue, option or phase, and
  nothing else, so no effect exists for it to carry — or an outcome whose effect
  list is the bytes to send, the messages for a subscriber, the events, the
  request settlements and at most one close, in order.  `feed` returns a typed
  `ConnectError` when a handshake the client cannot complete is refused; every
  other frame's failure is an effect:
  one `closed` carrying the cause.  `Nats.Client.Session.run` is a different
  surface: it projects a trace of inputs onto the state each leaves behind and
  the effects in order, so a refused command or handshake contributes no effect
  there and its typed error is not part of the trace's output.  The model has no
  transport, no clock, no randomness and no `IO`; a transport that carries its
  sends and feeds its reads belongs to a later layer, and until that layer exists
  nothing here can reach a server.

  This module is the model's public entry point.  The names a caller uses are
  the ones the design settled: `Nats.Msg` for a delivered message with its
  parsed header block, `Nats.Subscription` for a subscription's bounded queue,
  `Nats.Options` for its bounds, `Nats.Event` for what the session reports
  without ending — the alias of `Nats.Client.Session.Event` declared here — and
  `Nats.RequestError` for why a request has no answer.  The
  header parser's error is `Nats.Headers.HeaderError`.  The lower-level
  `Nats.Connection.Subscription` is a different value, kept distinct on purpose:
  it is the protocol machine's sid table, not a caller's queue.

  The session itself is `Nats.Client.Session`.  A caller that reads only this
  module has the whole public surface; the invariant bundles under
  `Nats.Client.Invariants` state what the transitions preserve.
-/
import Nats.Headers
import Nats.Msg
import Nats.Subject
import Nats.Subscription
import Nats.Request
import Nats.Client.Inbound
import Nats.Client.Queue
import Nats.Client.Request
import Nats.Client.Session

namespace Nats

/-- The client's observation event: a recoverable server error in the server's
own words, a drop at a subscription's bound, or a message held outside a full
queue. -/
abbrev Event := Nats.Client.Session.Event

end Nats
