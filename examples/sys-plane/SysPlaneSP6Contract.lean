/-
  SP6: live account monitoring against a static system-account broker.

  Actor: a Lean application using the public `Nats.Sys.Account` helpers over
  the example's LeanIn host.
  Boundary: a real nats-server v2.15.3 loopback broker configured with
  `system_account: SYS` and accounts `SYS` (user sys) and `APP` (user app,
  JetStream enabled).  A live APP connection holds one subscription on
  `sp6.nsubs.demo`; the system connection uses the declared
  `.systemAccount "SYS"` context.
  Given: the live broker on the harness port, one system connection and one APP
  connection subscribed to `sp6.nsubs.demo`.
  When: the driver requests the APP account's `INFO`, `STATZ`, `CONNZ`, `SUBSZ`,
  `LEAFZ` and `JSZ`; sends the account-wide `PING.STATZ` from the system and APP
  connections and `PING.CONNZ` from the APP connection; asks `NSUBS` for the
  literal, wildcard and unrelated subjects and for an unknown account; sends an
  invalid account token and invalid subject; and calls the direct helpers from
  the APP connection with a declared account context and an unspecified
  context.
  Then: every direct endpoint decodes its typed response carrying APP's live
  connection and subscription; `<acc>.JSZ` is the account detail; the APP
  `PING` forms return only APP data; `NSUBS` returns the exact subscription counts
  with an unknown account ending in `.timeout`; invalid tokens and subjects are
  refused as `.invalidRequest`; the declared APP context is
  `.permissionDenied`; and the unspecified APP context observes
  `.noResponders` on a direct account subject.
-/
import SysPlaneSupport
import Nats.Sys

open Lean
open Nats.Sys
open Nats.Sys.Account
open Nats.Sys.Server

namespace SysPlaneSP6Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "sys-plane account monitoring: live account endpoints, PING forms and NSUBS report APP's connection and subscription data with typed refusals"

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := SysPlane.TransportError

/-- A system-plane client over the example's LeanIn host. -/
private abbrev SysClient := Nats.Sys.Client TransportError

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `condition` holds, naming the proposition. -/
private def checkTrue (label : String) (condition : Bool) : ExceptT String IO Unit :=
  if condition then
    pure ()
  else
    throw s!"{label}: expected true, observed false"

/-- Bind a typed client result or fail with words. -/
private def expectOk {α : Type} (label : String)
    (outcome : Except (Error TransportError) α) : ExceptT String IO α := do
  match outcome with
  | .ok value => pure value
  | .error error => throw s!"{label}: expected ok, observed {repr error}"

/-- Bind the only element of a one-element array or fail naming the size. -/
private def singleton {α : Type} (label : String) (items : Array α) :
    ExceptT String IO α :=
  match items.toList with
  | [item] => pure item
  | _ => throw s!"{label}: expected exactly one item, observed {items.size}"

/-- Bind the first element of a nonempty array or fail. -/
private def head {α : Type} (label : String) (items : Array α) :
    ExceptT String IO α :=
  match items.toList with
  | item :: _ => pure item
  | [] => throw s!"{label}: expected a nonempty array, observed empty"

/-- Whether `needle` occurs in `haystack`. -/
private def contains (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

/-- The scenario against the live broker. -/
private def exercise (systemConnection appConnection : SysPlane.Connection) :
    ExceptT String IO Unit := do
  let sysClient : SysClient := systemConnection.sys
  let appAccountClient : SysClient := SysPlane.client appConnection.tcp (.account "APP")
  let appUnspecifiedClient : SysClient := appConnection.sys

  -- Hold one live APP subscription so the account has connection and
  -- subscription data, and flush so the SUB is processed before any query.
  let _subscription ←
    match ← TransportBridge.Client.subscribe appConnection.tcp "sp6.nsubs.demo" with
    | .ok subscription => pure subscription
    | .error error => throw s!"APP subscribe failed: {error.message}"
  match ← TransportBridge.Client.flush appConnection.tcp 5000 with
  | .ok () => pure ()
  | .error error => throw s!"APP flush failed: {error.message}"

  -- Learn the server id from the IDZ broadcast.
  let idzResponders ← expectOk "broadcast IDZ" (← serverBroadcastIdz sysClient)
  checkEq "broadcast IDZ responder count" 1 idzResponders.size
  let idzResponder ← singleton "broadcast IDZ responder" idzResponders
  let serverId := idzResponder.response.id

  -- APP account INFO: the live connection, JetStream enabled, not system.
  let info ← expectOk "account INFO APP" (← accountInfo sysClient "APP")
  checkEq "account INFO account_name" "APP" info.account_name
  checkEq "account INFO expired" false info.expired
  checkEq "account INFO complete" true info.complete
  checkEq "account INFO jetstream_enabled" true info.jetstream_enabled
  checkEq "account INFO client_connections" 1 info.client_connections
  checkTrue "account INFO subscriptions >= 1" (info.subscriptions >= 1)
  checkTrue "account INFO is_system is not true" (info.is_system != some true)

  -- APP account STATZ: the forced accounts=[APP] reply holds APP's counters.
  let statz ← expectOk "account STATZ APP"
    (← accountStatz sysClient "APP" { include_unused := true })
  checkEq "account STATZ server_id" serverId statz.server_id
  checkEq "account STATZ account_statz size" 1 statz.account_statz.size
  let appStat ← singleton "account STATZ entry" statz.account_statz
  checkEq "account STATZ entry acc" "APP" appStat.acc
  checkEq "account STATZ conns" 1 appStat.conns
  checkTrue "account STATZ total_conns >= 1" (appStat.total_conns >= 1)
  checkTrue "account STATZ num_subscriptions >= 1"
    (appStat.num_subscriptions >= 1)

  -- APP account CONNZ: the one live APP client connection.
  let connz ← expectOk "account CONNZ APP" (← accountConnz sysClient "APP")
  checkEq "account CONNZ server_id" serverId connz.server_id
  checkEq "account CONNZ num_connections" 1 connz.num_connections
  checkEq "account CONNZ connections size" 1 connz.connections.size
  let connInfo ← head "account CONNZ connection" connz.connections
  checkEq "account CONNZ connection kind" (some "Client") connInfo.kind
  checkEq "account CONNZ connection ip" "127.0.0.1" connInfo.ip
  checkTrue "account CONNZ connection cid > 0" (connInfo.cid > 0)
  checkTrue "account CONNZ connection subscriptions >= 1"
    (connInfo.subscriptions >= 1)

  -- APP account SUBSZ: the forced subscription listing contains our subject.
  let subsz ← expectOk "account SUBSZ APP" (← accountSubsz sysClient "APP")
  checkEq "account SUBSZ server_id" serverId subsz.server_id
  checkTrue "account SUBSZ num_subscriptions >= 1" (subsz.num_subscriptions >= 1)
  let subList ←
    match subsz.subscriptions_list with
    | some list => pure list
    | none => throw "account SUBSZ subscriptions_list: expected some, observed none"
  let ourSub ←
    match subList.find? (fun entry => entry.subject == "sp6.nsubs.demo") with
    | some entry => pure entry
    | none =>
      throw "account SUBSZ subscription list: expected an entry for sp6.nsubs.demo"
  checkEq "account SUBSZ entry account" (some "APP") ourSub.account
  checkTrue "account SUBSZ entry cid > 0" (ourSub.cid > 0)

  -- APP account LEAFZ: no leaf connections in this fixture.
  let leafz ← expectOk "account LEAFZ APP" (← accountLeafz sysClient "APP")
  checkEq "account LEAFZ server_id" serverId leafz.server_id
  checkEq "account LEAFZ leafnodes" 0 leafz.leafnodes
  checkEq "account LEAFZ leafs size" 0 leafz.leafs.size

  -- APP account JSZ: the reply data is the account detail, not a JSInfo.
  let detail ← expectOk "account JSZ APP" (← accountJsz sysClient "APP")
  checkEq "account JSZ name" "APP" detail.name
  checkEq "account JSZ id" "APP" detail.id
  checkEq "account JSZ memory" 0 detail.memory
  checkEq "account JSZ storage" 0 detail.storage
  checkEq "account JSZ api level" 0 detail.api.level
  checkEq "account JSZ api total" 0 detail.api.total

  -- Account PING.STATZ from the system account includes APP's live data.
  let pingStatzSys ← expectOk "account PING STATZ from SYS"
    (← accountPingStatz sysClient { include_unused := true })
  checkEq "account PING STATZ from SYS responder count" 1 pingStatzSys.size
  let pingStatzSysResponder ← singleton "account PING STATZ from SYS responder"
    pingStatzSys
  checkEq "account PING STATZ from SYS responder id"
    serverId pingStatzSysResponder.serverId
  let sysAccounts := pingStatzSysResponder.response.account_statz
  let appInSys ←
    match sysAccounts.toList.find? (fun stat => stat.acc == "APP") with
    | some stat => pure stat
    | none => throw "account PING STATZ from SYS: expected an APP entry"
  checkTrue "account PING STATZ from SYS APP conns >= 1" (appInSys.conns >= 1)
  checkTrue "account PING STATZ from SYS APP num_subscriptions >= 1"
    (appInSys.num_subscriptions >= 1)

  -- Account PING.STATZ from APP is service-imported to APP's own STATZ, even
  -- from a declared .account "APP" client.
  let pingStatzApp ← expectOk "account PING STATZ from APP"
    (← accountPingStatz appAccountClient { include_unused := true })
  checkEq "account PING STATZ from APP responder count" 1 pingStatzApp.size
  let pingStatzAppResponder ← singleton "account PING STATZ from APP responder"
    pingStatzApp
  checkEq "account PING STATZ from APP responder id"
    serverId pingStatzAppResponder.serverId
  let appAccounts := pingStatzAppResponder.response.account_statz
  checkTrue "account PING STATZ from APP names only APP"
    (appAccounts.toList.all (fun stat => stat.acc == "APP"))
  let appSelf ←
    match appAccounts.toList.find? (fun stat => stat.acc == "APP") with
    | some stat => pure stat
    | none => throw "account PING STATZ from APP: expected an APP entry"
  checkTrue "account PING STATZ from APP conns >= 1" (appSelf.conns >= 1)

  -- Account PING.CONNZ from APP sees the live APP connection.
  let pingConnzApp ← expectOk "account PING CONNZ from APP"
    (← accountPingConnz appAccountClient)
  checkEq "account PING CONNZ from APP responder count" 1 pingConnzApp.size
  let pingConnzAppResponder ← singleton "account PING CONNZ from APP responder"
    pingConnzApp
  checkEq "account PING CONNZ from APP responder id"
    serverId pingConnzAppResponder.serverId
  let appConnz := pingConnzAppResponder.response
  checkEq "account PING CONNZ from APP server_id" serverId appConnz.server_id
  checkEq "account PING CONNZ from APP num_connections" 1
    appConnz.num_connections
  checkEq "account PING CONNZ from APP connections size" 1
    appConnz.connections.size

  -- NSUBS counts the live APP subscription for literal and wildcard matches
  -- and reports zero for an unrelated subject.
  let literalCount ← expectOk "NSUBS APP literal"
    (← accountNsubs sysClient { acc := "APP", subject := "sp6.nsubs.demo" })
  checkEq "NSUBS APP literal count" 1 literalCount
  let wildcardCount ← expectOk "NSUBS APP wildcard"
    (← accountNsubs sysClient { acc := "APP", subject := "sp6.nsubs.*" })
  checkEq "NSUBS APP wildcard count" 1 wildcardCount
  let zeroCount ← expectOk "NSUBS APP unrelated"
    (← accountNsubs sysClient { acc := "APP", subject := "sp6.unrelated" })
  checkEq "NSUBS APP unrelated count" 0 zeroCount

  -- An unknown account has no local connection, so the server sends no reply
  -- and the bounded request ends in .timeout.
  let fastSys : SysClient := { sysClient with timeoutMs := 500 }
  match ← accountNsubs fastSys { acc := "NOSUCH", subject := "sp6.nsubs.demo" } with
  | .error .timeout => pure ()
  | .error error =>
    throw s!"NSUBS unknown account: expected .timeout, observed {repr error}"
  | .ok _ =>
    throw "NSUBS unknown account: expected .timeout, observed ok"

  -- Invalid account tokens and subjects are refused before any exchange.
  match ← accountInfo sysClient "a.b" with
  | .error (.invalidRequest message) =>
    checkTrue "accountInfo invalid token refusal names the value"
      (contains message "a.b")
  | .error error =>
    throw s!"accountInfo invalid token: expected .invalidRequest, observed {repr error}"
  | .ok _ =>
    throw "accountInfo invalid token: expected .invalidRequest, observed ok"
  match ← accountNsubs sysClient { acc := "a.b", subject := "sp6.nsubs.demo" } with
  | .error (.invalidRequest message) =>
    checkTrue "accountNsubs invalid account refusal names the value"
      (contains message "a.b")
  | .error error =>
    throw s!"accountNsubs invalid account: expected .invalidRequest, observed {repr error}"
  | .ok _ =>
    throw "accountNsubs invalid account: expected .invalidRequest, observed ok"
  match ← accountNsubs sysClient { acc := "APP", subject := "a..b" } with
  | .error (.invalidRequest message) =>
    checkTrue "accountNsubs invalid subject refusal names the value"
      (contains message "a..b")
  | .error error =>
    throw s!"accountNsubs invalid subject: expected .invalidRequest, observed {repr error}"
  | .ok _ =>
    throw "accountNsubs invalid subject: expected .invalidRequest, observed ok"

  -- A declared non-system context is refused before any exchange.
  match ← accountInfo appAccountClient "APP" with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP accountInfo refusal names APP" (contains message "APP")
  | .error error =>
    throw s!"declared APP accountInfo: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP accountInfo: expected .permissionDenied, observed ok"
  match ← accountNsubs appAccountClient
      { acc := "APP", subject := "sp6.nsubs.demo" } with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP accountNsubs refusal names APP" (contains message "APP")
  | .error error =>
    throw s!"declared APP accountNsubs: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP accountNsubs: expected .permissionDenied, observed ok"

  -- An unspecified non-system context reaches the server, which has no direct
  -- account-subject responder in the APP account.
  match ← accountInfo appUnspecifiedClient "APP" with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP accountInfo: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP accountInfo: expected .noResponders, observed ok"
  match ← accountStatz appUnspecifiedClient "APP" with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP accountStatz: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP accountStatz: expected .noResponders, observed ok"

/-- The broker port the harness passes: the first argument, or
`NATS_SYS_PLANE_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_SYS_PLANE_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_SYS_PLANE_PORT")

/-- Run the scenario once and return the process status.  A connection or setup
failure is its own error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  let systemSpec : SysPlane.ConnectionSpec :=
    { (SysPlane.ConnectionSpec.userPassword port "sys" "syspass"
        (.systemAccount "SYS")) with
      inboxId := "sys-plane-sys" }
  let appSpec : SysPlane.ConnectionSpec :=
    { (SysPlane.ConnectionSpec.userPassword port "app" "apppass" .unspecified) with
      inboxId := "sys-plane-app" }
  match ← SysPlane.withClients systemSpec appSpec exercise with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end SysPlaneSP6Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (SysPlaneSP6Contract.run args)
