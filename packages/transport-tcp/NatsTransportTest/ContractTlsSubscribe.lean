/-
  TLS6 — two direct-TLS applications exchange an exact publication.

  Actor: two NATS applications using only the public `Nats.Transport.TCP`
  client.
  Boundary: `Nats.Transport.TCP.start`, then `Client.subscribe` and
  `Subscription.next` on one application, and `Client.publish`/`Client.flush`
  on the other.
  Given: a real TLS-required loopback `nats-server` with a certificate signed
  by a temporary authority generated for the run, and both applications'
  configuration naming the listener's loopback host, its port, and that
  authority.
  When: both applications start, A subscribes to `tls6.contract` and flushes,
  and B publishes `tls6-payload` on `tls6.contract` and flushes.
  Then: both start results are successes, the subscribe/flush calls succeed,
  and A's next message has subject exactly `tls6.contract` and payload exactly
  `tls6-payload`.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS6: a direct-TLS subscriber receives another direct-TLS client's exact message"

/-- What one `start` call produced, kept so the `Then` can assert it. -/
private inductive Started where
  | ok (client : Client)
  | refused (error : ClientError)

/-- The configuration both applications use. -/
private def configuration (broker : TlsBroker) : Config :=
  { host := broker.host
    port := broker.port
    tls := some { caFile := some broker.caFile } }

/-- Start one application and keep the result. -/
private def observeStart (broker : TlsBroker) : IO Started := do
  match ← start (configuration broker) with
  | .ok client => return .ok client
  | .error error => return .refused error

/-- The exchange after both starts: A subscribes and flushes, B publishes and
flushes, and A's next message is asserted to be exactly B's publication. -/
private def exchange (subscriber publisher : Client) : IO (Option String) := do
  let subject := "tls6.contract"
  let payload := "tls6-payload"
  match ← subscriber.subscribe subject with
  | .error error =>
    return some s!"the subscriber's subscribe failed: {error} ({repr error})"
  | .ok subscription =>
    match ← subscriber.flush 3000 with
    | .error error =>
      return some s!"the subscriber's flush failed: {error} ({repr error})"
    | .ok () =>
      match ← publisher.publish subject payload.toUTF8 with
      | .error error =>
        return some s!"the publisher's publish failed: {error} ({repr error})"
      | .ok () =>
        match ← publisher.flush 3000 with
        | .error error =>
          return some s!"the publisher's flush failed: {error} ({repr error})"
        | .ok () =>
          match ← nextWithin subscription 5000 with
          | none =>
            return some "the subscriber received no message within 5000 ms"
          | some msg =>
            if subjectText msg != subject then
              return some
                s!"the delivered subject was {repr (subjectText msg)}, not {repr subject}"
            if payloadText msg != payload then
              return some
                s!"the delivered payload was {repr (payloadText msg)}, not {repr payload}"
            return none

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    -- When: both applications start, A subscribes and flushes, and B
    -- publishes and flushes.  Their start results are retained for the Then.
    let subscriberStart ← observeStart broker
    let publisherStart ← observeStart broker
    match subscriberStart, publisherStart with
    | .refused error, .ok publisher => do
      let _ ← publisher.close
      return some s!"the subscriber application's start failed: {error} ({repr error})"
    | .refused error, .refused _ =>
      return some s!"the subscriber application's start failed: {error} ({repr error})"
    | .ok subscriber, .refused error => do
      let _ ← subscriber.close
      return some s!"the publisher application's start failed: {error} ({repr error})"
    | .ok subscriber, .ok publisher => do
      let result ← tryIO (exchange subscriber publisher)
      let _ ← subscriber.close
      let _ ← publisher.close
      match result with
      | .ok detail => return detail
      | .error failure => return some s!"the exchange raised {failure}"

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
