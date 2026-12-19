# The public LeanIn client's subscription and event lifecycle

Eight contracts drive the public client through controlled loopback peers and,
where the subject is the broker's own routing, one real loopback `nats-server`
2.15.3. One withdraws a subscription and requires that its returned handle
drains the messages already handed over and then reports the end, while a
still-live control subscription keeps receiving its own message and a message
the peer sends later for the withdrawn interest is not handed to the withdrawn
handle. One binds each request deadline to its own call, one keeps the
no-responders report distinct from an answer, one settles a pending request at
close, one binds each flush to its own numbered `PONG`, one waits for drain's
two gates and its deadline while refusing a close during drain, one makes an
explicit close abrupt, and one reports a typed channel-release failure after an
abrupt close without replacing the first clean terminal result. The last
requires a recoverable server report and the
core's queue-pressure event to arrive through the public `Client.nextEvent`
with their values intact.

Every action is a public `Client` or `Subscription` operation: `startOn`,
`subscribe`, `unsubscribe`, `request`, `flush`, `drain`, `nextEvent`, `close`
and `Subscription.next`. The controlled peers are loopback listeners in
`NatsTransportLeanInTest.ClientPeers` that serve only this process and record
an ordered event log at the site each event was learned. The real brokers are
one process per success contract with a temporary configuration, OS-chosen
loopback ports and the driver's own parsed trace. No scenario reaches a
network outside loopback, and no peer or broker outlives the invocation that
created it.

The driver is `NatsTransportLeanInTest.ContractClient`, built as the
non-default `nats-transport-leanin-contract-client` target. The `lifecycle`
selector prints one `CLIENT|<relation>|PASS|…` or `CLIENT|<relation>|FAIL|…`
line per relation and ends with `CLIENT|result|PASS|lifecycle` or
`CLIENT|result|FAIL|lifecycle`. It exits `0` when every relation holds, `1`
when a relation fails, and `2` when the run could not reach its observations —
a missing peer, peer event, certificate fixture, or a `nats-server` that is not
2.15.3.

Focused runs, from the repository root:

```sh
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client lifecycle'
```

`unsubscribe` closes the selected subscription's mailbox after preserving its
queued prefix, wakes a `next` already parked on it, and removes its sid from the
delivery routing. `Subscription.next` therefore returns the messages already
handed to that subscription in order and then `none`; the client and every
other subscription stay live. Closing the client ends the remaining mailboxes
the same way, after their queued prefixes.

## C6 — unsubscribe ends its own mailbox without disturbing control

- **Actor:** an application caller that starts one public TCP client,
  subscribes a queued target, an empty target and a control subject, calls
  public `Client.unsubscribe` on both targets, and reads each handle only
  through public `Subscription.next`.
- **Boundary:** public `Client.subscribe`, `Client.unsubscribe`,
  `Subscription.next`, `Client.nextEvent` and `Client.close` against a
  controlled loopback peer that parses the caller's commands.
- **Given:** the peer has parsed the accepted connection's `CONNECT`, `PING`
  and the three `SUB`s with their exact subjects and sids; it has sent one
  message for the queued target's subject followed by a `PING`, and has
  observed the caller's `PONG`, so that message provably reached the target's
  mailbox before the withdrawal; a `next` call on the empty target is already
  parked when the unsubscribe runs.
- **When:** the caller unsubscribes the queued target and the empty target,
  then calls `next` twice on the queued handle and reads the parked empty
  handle; the peer sends the control-subscription message followed by a `PING`
  after it has parsed both `UNSUB`s, and the caller then reads the control
  handle. After those observations the caller asks the peer for the later
  frame; the peer sends one message carrying the withdrawn queued subject, that
  subscription's removed sid and a distinct payload, records that the send
  completed, and stays open. The caller then waits boundedly for public
  `Client.nextEvent` to report no event, and calls `next` once more on the same
  queued handle.
- **Then:** the queued handle returns the message it received before the
  unsubscribe — its exact subject and payload, in order — and a following
  `next` returns `none` (`c6-queued-prefix`,
  `c6-unsubscribe-ends-stream`); the empty target's already-parked `next`
  returns `none` (`c6-unsubscribe-ends-stream`); the still-live control handle
  returns the peer's exact control subject and payload (`c6-control-live`); and
  after the later message and the `nextEvent` result, the same queued handle's
  `next` returns `none` rather than that message's distinct payload
  (`c6-no-late-delivery`). Each bounded read is a public `next` or `nextEvent`
  call bounded by the run's own clock, so an ended stream and a value are
  distinguishable from a read that produced neither.

**Why:** a withdrawal that only stops the transport but leaves the mailbox
open parks every later reader forever, and a withdrawal that ends every mailbox
would silently kill the subscriptions the caller did not name. Binding the
queued prefix, the end, the parked reader's wakeup, the control delivery and
the later same-subject message to the same withdrawal distinguishes those
failures, and the earlier prefix delivery is the affirmative control that this
handle did receive messages before the withdrawal. The later message carries
the withdrawn subscription's own subject and sid, so only the withdrawal stands
between it and that handle; the `nextEvent` wait is a barrier that the frame
was processed, and what is asserted is the handle's own outcome, not the reason
the core did not hand the message over or the connection's state.

## C14 — recoverable and queue-pressure events arrive through `nextEvent`

- **Actor:** an application event consumer that has started public
  `Client.startOn e config` over `Endpoint.tcp` and calls public `Client.nextEvent`.
- **Boundary:** public `Client.startOn e config`, `Client.subscribe` and `Client.nextEvent`
  against a controlled loopback peer that completes the handshake, sends the
  recoverable report, and sends one message for the subscription the caller
  makes.
- **Given:** the peer has answered the accepted connection's `INFO`,
  `CONNECT`, `PING` and `PONG`, and then sends exactly
  `-ERR 'Invalid Subject: fixture'` on that connection and keeps it open; the
  caller's next subscribe uses `queueCapacity := 1`,
  `queueByteCap := some 0` and the default `.dropNewest` policy.
- **When:** the caller reads one event with `Client.nextEvent`; on receiving
  the report it creates the subscription above, the peer parses its exact
  subject and returned sid and sends exactly one `MSG` with the nonempty body
  `pressure`, and the caller reads one more event with `Client.nextEvent`.
- **Then:** the first event is exactly
  `.some (.report "Invalid Subject: fixture")` — the wire's quoted `-ERR` text
  with the quotes removed (`c14-report-event`); the second is exactly
  `.some (.slowConsumer subscription.sid)` for the subscription the caller
  just made (`c14-slow-consumer-event`). The zero byte cap is a valid option
  because only the item capacity must be positive (`Nats/Subscription.lean`
  `Options.valid`), and the one message cannot fit, so the core arms and emits
  the pressure event on that sid (`Nats/Client/Queue.lean` `receive`).

**Why:** the client's event mailbox is the only route a caller has to a
recoverable server report or to the session's own pressure decision. Asserting
the exact `.report` value binds the wire text to the public event, while
asserting `.slowConsumer` with the returned handle's own sid binds the core's
drop report to the subscription that experienced it rather than to a
same-looking string. One nonempty message under a zero byte cap needs no
assumption about how many frames share a read.

## C8 — a request deadline settles only its own call

- **Actor:** an application caller that starts two public `Client.request`
  calls A and B against one controlled loopback peer, with payloads `c8-a` and
  `c8-b` and deadlines 300 ms and 3000 ms.
- **Boundary:** public `Client.request` and `Client.close`; the peer parses the
  requests' `SUB` and `PUB` frames, withholds A's reply, records the caller's
  `UNSUB` commands, and sends B's reply only when the run asks it to.
- **Given:** the peer has completed the handshake; its ordered log records each
  request's payload, reply inbox and sid; the run records the monotonic instant
  immediately before starting A.
- **When:** the caller starts A and B concurrently; the peer withholds A; after
  A settles the run asks the peer to send its answer on B's exact parsed inbox;
  the caller awaits B.
- **Then:** A returns `RequestResult.error .timeout` 300-550 ms after its start
  and before B is released; B returns `.ok` on B's parsed inbox with the peer's
  answer payload; and the peer records exactly one `UNSUB` for A's sid
  (`c8-timeout-binds-own-request`). A's deadline must not settle B.

**Why:** a deadline is an input for one request handle, and the session's fence
makes a second settlement a no-op. Binding the timer to A's handle and then
reading B's answer on B's own parsed inbox fails if A's timer settles B: the
first completion is then B's timeout and A's bounded observation produces no
result. The peer's `UNSUB` for A's sid is the wire evidence that the timed-out
instance, not the answered one, was withdrawn.

## C9 — noResponders stays distinct from an answer and a timeout

- **Actor:** an application caller that sends one public `Client.request` to a
  subject with no subscriber and one to a subject with a responder, and a
  second public client that subscribes as the responder.
- **Boundary:** public `Client.request`, `Client.subscribe`,
  `Subscription.next` and `Client.publish` against one real loopback
  `nats-server` 2.15.3, audited through its own trace.
- **Given:** the broker has recorded the responder's subscription before the
  caller starts either request; the no-subscriber subject has no interest on
  that broker; both requests name distinct reply inboxes allocated by their
  sessions.
- **When:** the caller starts both requests concurrently; the responder reads
  the answered request on its subscription and publishes the answer to that
  message's `reply` inbox; the caller awaits both request outcomes.
- **Then:** the no-subscriber request returns `RequestResult.error
  .noResponders`, not `.timeout` and not `.closed`; the answered control
  returns `.ok` with its own parsed reply inbox as subject and the responder's
  answer as body (`c9-no-responders`).

**Why:** the broker's status-503 response and a locally expired deadline are
different outcomes with different repairs. The same-run answered control proves
the request path is live, so a scenario that refused everything could not pass
it; mapping the 503 to timeout or closed would fail the named relation while
the answered request still succeeds.

## C10 — close settles the pending request exactly once

- **Actor:** an application caller that first completes one request control,
  starts a second public `Client.request`, and then calls public `Client.close`
  while the controlled peer withholds the second reply.
- **Boundary:** public `Client.request` and `Client.close`; the peer parses the
  requests' reply inboxes and sids, answers the control, and records the
  caller's `UNSUB` commands.
- **Given:** the peer has parsed both requests and the control has returned
  `.ok`; the second request is pending and its exact inbox and sid are in the
  peer's log.
- **When:** the caller closes the client abruptly; the peer keeps the
  connection open and sends no reply for the pending request.
- **Then:** the same pending call returns `RequestResult.error (.closed none)`
  exactly once; the already-answered control remains `.ok`; and the peer
  records an `UNSUB` for the pending request's sid
  (`c10-close-settles-pending-request`).

**Why:** a caller that closes must not leave a pending request parked forever.
The close settlement is the same instance's outcome, so binding it to the
pending call and its exact sid distinguishes it from the answered control; a
close that drops the settlement leaves the bounded public observation with no
result, while the wire `UNSUB` still shows the inbox was withdrawn.

## C11 — flush waits for its own numbered PONG

- **Actor:** an application caller that starts public `Client.flush` calls
  against one controlled loopback peer.
- **Boundary:** public `Client.flush` and `Client.close`; the peer completes the
  handshake, parses each later `PING`, records its number, and sends a `PONG`
  only when the run releases that number.
- **Given:** the peer has answered the startup `PING`; the run can observe each
  later `PING` in the peer's ordered log and release its `PONG` independently.
- **When:** the first flush starts and its `PONG` is held through a 100 ms
  pending observation, then released; a second flush with `timeoutMs := 300`
  is held and must time out; a third flush starts before the late `PONG` for
  the timed-out second number is released, and that late `PONG` must not settle
  it before its own `PONG` is released.
- **Then:** the first call stays pending until its own `PONG` and then succeeds
  (`c11-awaits-pong`); the second returns
  `ClientError.flushTimeout 300` 300-550 ms after its start
  (`c11-flush-timeout-kind`); and the third stays pending through the late
  `PONG` for the timed-out number and succeeds only after its own
  (`c11-late-pong-does-not-settle-next`).

**Why:** each flush owns one numbered acknowledgement. A waiter resolved on the
`PING` write would satisfy a result-only check while proving nothing about the
`PONG`; a timeout mapped to another error would lose the typed deadline; and a
late acknowledgement for a timed-out number that settles the next waiter would
bind the wrong call. Holding and releasing each number separately makes all
three distinctions observable in one run.

### An acknowledged flush survives a malformed frame in the same peer write

- **Actor:** an application caller that starts two public `Client.flush` calls
  with 5000 ms bounds against one controlled loopback peer.
- **Boundary:** public `Client.flush` and public `Client.waitClosedDetailed`;
  the peer completes the handshake, parses the two later `PING`s, and sends the
  acknowledgement and the malformed frame as one thirteen-byte batch.
- **Given:** the peer has answered the startup `PING`; both flush `PING`s have
  been parsed in order and neither `PONG` has been sent; both calls are still
  pending after a 100 ms observation.
- **When:** the peer sends exactly `PONG\r\nBOGUS\r\n` as one logical
  thirteen-byte write, so the first flush's acknowledgement and the malformed
  frame reach the client in that one write.
- **Then:** the first public `Client.flush` returns `.ok ()` — its own `PONG`
  is the result it observes even though the same write then carries the
  malformed frame; the second public `Client.flush` returns
  `.error (.protocol _)`; and public `Client.waitClosedDetailed` returns
  `.some (.protocol _)` (`c11-acknowledged-flush-survives-terminal`).

**Why:** a terminal branch that settles every waiter with the protocol cause
tells the caller its acknowledged flush failed even though the peer answered
it, and the second flush and the terminal cause would not distinguish that from
a correct end. Binding the first success to the flush whose `PONG` precedes the
malformed frame in the peer's one write, with the unacknowledged flush and the
terminal waiter as controls, makes the acknowledgement survive the frame that
ends the session.

## C12 — drain waits for its gates and deadline

- **Actor:** an application caller that invokes public `Client.drain` with a
  controlled peer, in a run with a pending request and in a run with no
  request.
- **Boundary:** public `Client.request`, `Client.drain` and `Client.close`; the
  peer independently gates a request reply, each drain `PING`'s `PONG`, and
  records the connection's end.
- **Given:** the peer has completed the handshake; a request-gate or deadline
  run uses a pending request with `timeoutMs := 3000`, longer than the 300 ms
  drain deadline; the peer's ordered log records each parsed `PING` number and
  the connection's end.
- **When (request gate):** drain starts with the request pending; the peer sends
  the drain `PONG` while the reply is still held; after the `PONG` send
  completes the run keeps the reply held for a bounded 100 ms observation and
  then releases the exact reply before the 300 ms deadline.
- **When (PONG gate):** a second run with no request holds the drain `PONG`,
  observes drain pending, then releases it.
- **When (deadline):** a third run holds both reply and `PONG` through a 250 ms
  pre-deadline observation; with a 300 ms deadline, the drain must return at
  the deadline.
- **When (phase):** while a drain is pending in `.draining`, the caller invokes
  public `Client.close`; the peer records whether a second drain `PING` appears;
  the original reply and `PONG` are then released.
- **Then:** in the request-gate run drain stays pending throughout the 100 ms
  after the `PONG` while the request is pending, then the request returns
  `.ok`, drain returns `.ok ()`, and the peer observes the connection's end
  (`c12-waits-for-request`); in the PONG-gate run drain stays pending while the
  `PONG` is held and returns `.ok ()` after its release
  (`c12-waits-for-pong`); in the deadline run drain returns `.ok ()` 300-550 ms
  after its start, the pending request returns
  `RequestResult.error (.closed none)`, and the peer observes the end
  (`c12-deadline-closes-cleanly`); and the phase run's close is refused as
  `ClientError.command (.phase .draining)` with no second drain `PING`, while
  releasing the original gates still completes the drain
  (`c12-close-while-draining-refused`).

**Why:** drain has two independent gates and one deadline. Completing at the
`PONG` despite a pending request strands that request; completing when the last
request settles despite an outstanding `PONG` claims an acknowledgement the
server never sent; omitting the deadline lets a silent server hold the client
forever; and accepting a close while already draining would start a second end
inside the first. Holding each gate separately makes each failure visible at
its own relation, and the peer's end event binds the clean return to the
connection actually closing.

## C13 — explicit close is abrupt

- **Actor:** an application caller that starts one public client, subscribes a
  subject, parks `Subscription.next` on the returned handle, and invokes public
  `Client.close`.
- **Boundary:** public `Client.subscribe`, `Subscription.next` and `Client.close`
  against a controlled loopback peer that keeps the connection open, sends no
  activity after the handshake, and records every parsed `PING` and the
  connection's end.
- **Given:** the peer has completed the handshake and recorded the caller's
  subscription; the peer's ordered log records the startup `PING` as
  `startup PING parsed` with no later `PING parsed N` event, so the parsed-PING
  count is exactly one (`c13-startup-ping-detector-control`);
  the parked `next` is already waiting when close runs.
- **When:** the caller closes the client while the peer withholds all further
  activity and sends no `PONG`.
- **Then:** close returns `.ok ()` promptly; the parked subscription receives
  `none`; the peer observes the connection's end; and the peer's ordered log
  records no later `PING parsed N` event, so the count is unchanged from that
  one-startup baseline (`c13-close-is-abrupt`). A pending request's cleanup `UNSUB` is allowed; the
  assertion is about the absence of a drain `PING` and further server activity,
  not about zero wire traffic.
- **Given (channel-release failure):** a second fresh client starts with the
  seam unset, subscribes a subject, parks `Subscription.next` on the returned
  handle, and the peer has parsed that subscription. Only after the public
  start returned, the run sets
  `NATS_LEANIN_CLIENT_CLOSE_TEST_MODE=inject-after-release` for this client and
  clears it in `finally`. In that mode the channel close wrapper awaits the
  real `Channel.close`; when it succeeds it reports the fixed typed
  `OperationError.transport (.io "test-injected Channel.close failure")`, and a
  real close failure is preserved unchanged. Before the close, the peer's
  ordered log records the startup `PING` as `startup PING parsed` with no later
  `PING parsed N` event, so the parsed-PING count is exactly one
  (`c13-close-failure-ping-detector-control`).
- **When (channel-release failure):** the caller invokes public `Client.close`
  while the peer withholds all further activity and sends no `PONG`.
- **Then (channel-release failure):** close returns
  `.error (.transport (.transport (.io "test-injected Channel.close
  failure")))` (`c13-close-failure-reported`); the parked subscription
  receives `none`; the peer observes the connection's end; the first
  `waitClosedDetailed` result remains the clean `.none`; and the peer's ordered
  log records no later `PING parsed N` event, so the count remains that
  one-startup baseline. The injected
  result follows an actual release, so it reports result propagation rather
  than a carrier that failed to release the socket; the same-run unset C13
  client is the positive control.

**Why (channel-release failure):** a close that released the socket but
discarded the release's failure would tell the caller the client ended cleanly
while the carrier's outcome was lost. Latching the first clean terminal result
before the release and returning the typed release failure only from the close
call keeps the terminal cause and the cleanup outcome separate; the parked
reader, peer end and unchanged `PING` count show that the close stayed abrupt.

**Why:** close is the caller's immediate end, distinct from drain. Replacing it
with a drain-style `PING`-and-wait makes the peer observe a new `PING`, leaves
the close parked behind a `PONG` the peer withholds, and delays the parked
subscription's end; binding the prompt return, the subscription's `none`, the
peer's end and the unchanged `PING` count to the same close distinguishes an
abrupt end from a drain.
