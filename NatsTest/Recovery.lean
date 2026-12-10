/-
  Checks for `Nats.Client.Recovery`: the decisions both client adapters make
  when a start fails or an established connection is lost, how many retries the
  budget allows, how long a retry waits, which pending publishes the offline
  writer admits, and in what order a replacement connection replays retained
  state.

  Nothing here opens a socket, reads a clock, samples a random source or waits:
  every decision is a total function of the configuration and the counts an
  adapter reports, so the literals below are the whole of the runtime state a
  check supplies.
-/
import Nats.Client.Recovery
import NatsTest.Harness

namespace NatsTest.Recovery

open NatsTest
open Nats.Client.Recovery

/-! ## An established loss -/

/-- Under the shared defaults an established loss is retried. -/
def establishedLossReconnectsByDefault : IO Result :=
  checkEq "an established loss reconnects under the shared defaults"
    LossDecision.reconnect (lossDecision {} false)

/-- `allowReconnect := false` keeps an established loss terminal at the loss's
own cause. -/
def establishedLossIsTerminalWhenReconnectIsDisabled : IO Result :=
  checkEq "allowReconnect = false ends an established loss with its own cause"
    LossDecision.closeTerminal (lossDecision { allowReconnect := false } false)

/-- A drain in progress is terminal even when the reconnect settings are
otherwise enabled, so it cannot be reported as a completed drain. -/
def drainIsTerminalBeforeTheReconnectChoice : IO Result :=
  checkEq "a drain in progress ends the client instead of reconnecting"
    LossDecision.closeDraining (lossDecision {} true)

/-- The drain case precedes `allowReconnect`: it does not decay into the loss's
own terminal cause. -/
def drainPrecedesTheDisableChoice : IO Result :=
  checkEq "a drain in progress is reported as the drain case even with reconnection disabled"
    LossDecision.closeDraining (lossDecision { allowReconnect := false } true)

/-- An empty budget is terminal before any attempt is made. -/
def emptyBudgetIsTerminal : IO Result :=
  checkEq "maxReconnect = 0 ends an established loss before any attempt"
    LossDecision.closeNoServers (lossDecision { maxReconnect := 0 } false)

/-! ## Attempt accounting -/

/-- The first failed retry is announced as attempt 1. -/
def firstFailedAttemptRetriesAsOne : IO Result :=
  checkEq "the first failed attempt is retried as attempt 1"
    (AttemptDecision.retry 1) (attemptFailed {} 0)

/-- A budget of three allows attempts 1, 2 and 3: the failure at attempt 2
announces attempt 3. -/
def attemptBelowTheBudgetRetries : IO Result :=
  checkEq "a failed attempt below the budget is retried as the next attempt"
    (AttemptDecision.retry 3) (attemptFailed { maxReconnect := 3 } 2)

/-- The failure at the budget's last attempt exhausts it rather than announcing
one attempt beyond the budget. -/
def attemptAtTheBudgetIsExhausted : IO Result :=
  checkEq "a failed attempt at the budget is exhausted"
    AttemptDecision.exhausted (attemptFailed { maxReconnect := 3 } 3)

/-- The shared default budget is Go's 60, so the failure at attempt 60
exhausts it. -/
def defaultBudgetExhaustsAtSixty : IO Result :=
  checkEq "the shared default budget exhausts after its sixtieth failed attempt"
    AttemptDecision.exhausted (attemptFailed {} 60)

/-- A negative budget places no bound on the attempt count. -/
def negativeBudgetIsUnlimited : IO Result :=
  checkEq "a negative budget retries past any attempt count"
    (AttemptDecision.retry 1000001) (attemptFailed { maxReconnect := -1 } 1000000)

/-- A zero budget has no attempt to make. -/
def zeroBudgetHasNoAttempt : IO Result :=
  checkEq "a zero budget reports exhaustion without announcing an attempt"
    AttemptDecision.exhausted (attemptFailed { maxReconnect := 0 } 0)

/-! ## A failed start -/

/-- Under the shared defaults a retry-eligible failed start is reported. -/
def failedStartIsReportedByDefault : IO Result :=
  checkEq "a retry-eligible failed start is reported under the shared defaults"
    InitialDecision.reportFailure (initialFailure {} true)

/-- `retryOnFailedConnect` enters the retry lifecycle for an eligible failure. -/
def failedStartRetriesWhenEnabled : IO Result :=
  checkEq "retryOnFailedConnect retries a retry-eligible failed start"
    InitialDecision.retryInitial (initialFailure { retryOnFailedConnect := true } true)

/-- The adapter's classification decides eligibility: a failure the caller can
only repair is reported even when retrying is enabled. -/
def failedStartDoesNotRetryAnIneligibleFailure : IO Result :=
  checkEq "an ineligible failed start is reported even when retrying is enabled"
    InitialDecision.reportFailure
    (initialFailure { retryOnFailedConnect := true } false)

/-- An empty retry budget reports the failed start even when retrying is
enabled. -/
def failedStartWithEmptyBudgetIsReported : IO Result :=
  checkEq "a zero retry budget reports a failed start instead of retrying"
    InitialDecision.reportFailure
    (initialFailure { retryOnFailedConnect := true, maxReconnect := 0 } true)

/-! ## The retry wait -/

/-- A plaintext carrier samples the plaintext jitter bound. -/
def plaintextJitterBound : IO Result :=
  checkEq "a plaintext carrier uses its configured jitter bound"
    (7 : Nat) (jitterBound { reconnectJitterMs := 7, reconnectJitterTlsMs := 70 } false)

/-- A verified TLS carrier samples the TLS jitter bound. -/
def tlsJitterBound : IO Result :=
  checkEq "a TLS carrier uses its configured TLS jitter bound"
    (70 : Nat) (jitterBound { reconnectJitterMs := 7, reconnectJitterTlsMs := 70 } true)

/-- The retry wait is the fixed wait plus the sampled jitter. -/
def retryWaitAddsTheSample : IO Result :=
  checkEq "the retry wait is the fixed wait plus the sampled jitter"
    (2037 : Nat) (retryDelay { reconnectWaitMs := 2000 } 37)

/-- The deadline is measured from the supplied clock reading, not from zero. -/
def retryDeadlineCountsFromNow : IO Result :=
  checkEq "the retry deadline is the current time plus the retry wait"
    (1000 + 2000 + 37 : Nat) (retryDeadline { reconnectWaitMs := 2000 } 1000 37)

/-! ## The bounded pending writer -/

/-- A pending count below the threshold admits the command. -/
def pendingBelowTheThresholdIsAdmitted : IO Result :=
  checkEq "a pending count below the threshold admits the publish"
    PendingDecision.admit (pendingDecision { reconnectBufferBytes := 10 } 9)

/-- A pending count at the threshold refuses the command: the threshold is the
pre-append count, so the command that crossed it was already admitted whole. -/
def pendingAtTheThresholdIsRefused : IO Result :=
  checkEq "a pending count at the threshold refuses the publish"
    PendingDecision.refuse (pendingDecision { reconnectBufferBytes := 10 } 10)

/-- A pending count above the threshold refuses the command. -/
def pendingAboveTheThresholdIsRefused : IO Result :=
  checkEq "a pending count above the threshold refuses the publish"
    PendingDecision.refuse (pendingDecision { reconnectBufferBytes := 10 } 11)

/-- The shared default threshold is Go's 8 MiB, so a pending count one byte
below it is admitted. -/
def defaultThresholdAdmitsJustBelow : IO Result :=
  checkEq "the shared default threshold admits a pending count one byte below it"
    PendingDecision.admit (pendingDecision {} (8 * 1024 * 1024 - 1))

/-- The shared default threshold refuses a pending count at 8 MiB. -/
def defaultThresholdRefusesAtTheBound : IO Result :=
  checkEq "the shared default threshold refuses a pending count at it"
    PendingDecision.refuse (pendingDecision {} (8 * 1024 * 1024))

/-! ## Replay order -/

/-- With buffered publications and queued flushes, the replacement connection
replays interest first, then the publications, then the flushes. -/
def replayKeepsSubscriptionsBeforePublishesAndFlushes : IO Result :=
  checkEq "a replacement replays subscriptions, then publishes, then queued flushes"
    [ReplayStep.replaySubscriptions, .writePendingPublishes, .resendQueuedFlushes]
    (replayPlan true true)

/-- With only buffered publications, the flushes step is left out rather than
kept as an empty step, and subscriptions still come first. -/
def replayOmitsAnAbsentFlushStep : IO Result :=
  checkEq "a replacement with no queued flush replays subscriptions before publishes"
    [ReplayStep.replaySubscriptions, .writePendingPublishes]
    (replayPlan true false)

/-- With only a queued flush, the publications step is left out and the
subscription still precedes it. -/
def replayOmitsAnAbsentPublishStep : IO Result :=
  checkEq "a replacement with no buffered publish replays subscriptions before the flush"
    [ReplayStep.replaySubscriptions, .resendQueuedFlushes]
    (replayPlan false true)

/-- With nothing buffered, the replacement still replays the retained
subscriptions. -/
def replayAlwaysReplaysSubscriptions : IO Result :=
  checkEq "a replacement with nothing buffered replays only its subscriptions"
    [ReplayStep.replaySubscriptions]
    (replayPlan false false)

/-- Every check in this module. -/
def run : IO (List Result) := do
  let loss ←
    [ establishedLossReconnectsByDefault
    , establishedLossIsTerminalWhenReconnectIsDisabled
    , drainIsTerminalBeforeTheReconnectChoice
    , drainPrecedesTheDisableChoice
    , emptyBudgetIsTerminal
    ].mapM id
  let attempts ←
    [ firstFailedAttemptRetriesAsOne
    , attemptBelowTheBudgetRetries
    , attemptAtTheBudgetIsExhausted
    , defaultBudgetExhaustsAtSixty
    , negativeBudgetIsUnlimited
    , zeroBudgetHasNoAttempt
    ].mapM id
  let starts ←
    [ failedStartIsReportedByDefault
    , failedStartRetriesWhenEnabled
    , failedStartDoesNotRetryAnIneligibleFailure
    , failedStartWithEmptyBudgetIsReported
    ].mapM id
  let waits ←
    [ plaintextJitterBound
    , tlsJitterBound
    , retryWaitAddsTheSample
    , retryDeadlineCountsFromNow
    ].mapM id
  let pending ←
    [ pendingBelowTheThresholdIsAdmitted
    , pendingAtTheThresholdIsRefused
    , pendingAboveTheThresholdIsRefused
    , defaultThresholdAdmitsJustBelow
    , defaultThresholdRefusesAtTheBound
    ].mapM id
  let replay ←
    [ replayKeepsSubscriptionsBeforePublishesAndFlushes
    , replayOmitsAnAbsentFlushStep
    , replayOmitsAnAbsentPublishStep
    , replayAlwaysReplaysSubscriptions
    ].mapM id
  return loss ++ attempts ++ starts ++ waits ++ pending ++ replay

end NatsTest.Recovery
