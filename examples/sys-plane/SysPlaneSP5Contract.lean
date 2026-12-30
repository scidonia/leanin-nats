/-
  SP5: live server monitoring against a static system-account broker.

  Actor: a Lean application using the public `Nats.Sys.Server` helpers over the
  example's LeanIn host.
  Boundary: a real nats-server v2.15.3 loopback broker configured with
  `system_account: SYS` and accounts `SYS` (user sys) and `APP` (user app,
  JetStream enabled).  The system connection uses the declared
  `.systemAccount "SYS"` context; the non-system connection uses the APP
  credentials.
  Given: the live broker on the port the harness passes, one system connection
  and one APP connection.
  When: the driver broadcasts `IDZ`, `VARZ`, `STATSZ` and the legacy `PING`
  subject; targets the discovered server id's `STATSZ`, `HEALTHZ`, `JSZ`,
  `CONNZ`, `SUBSZ`, `ACCOUNTZ`, `EXPVARZ`, `IPQUEUESZ`, `RAFTZ` and `PROFILEZ`;
  sends a filter that excludes the server; targets an unknown server id; sends
  an invalid `CONNZ` sort through the public raw `targetEnvelope` helper; and
  calls the server helpers from the APP connection with a declared account
  context and an unspecified context.
  Then: the broadcasts return the live server's identity and version; every
  targeted endpoint decodes its typed response with the server's id or values;
  the filter mismatch ends in `.collectionTimeout 250` inside a bounded wait
  rather than hanging; the unknown server id is `.noResponders`; the invalid
  sort is the server's typed error envelope (`code 500`, `invalid sorting
  option: bogus`); the declared APP context is `.permissionDenied` before any
  exchange; and the unspecified APP context reaches the server and observes
  `.noResponders` because the APP account has no system-subject interest.
-/
import SysPlaneSupport
import Nats.Sys

open Lean
open Nats.Sys
open Nats.Sys.Server

namespace SysPlaneSP5Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "sys-plane server monitoring: live broadcasts and targeted endpoints decode typed server data and bounded failures"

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
  let windowClient : SysClient := { sysClient with collectionWindowMs := 250 }

  -- The IDZ broadcast names the one live server.
  let idzResponders ← expectOk "broadcast IDZ" (← serverBroadcastIdz sysClient)
  checkEq "broadcast IDZ responder count" 1 idzResponders.size
  let idzResponder ← singleton "broadcast IDZ responder" idzResponders
  let idz := idzResponder.response
  checkEq "broadcast IDZ responder id equals the reply id"
    idz.id idzResponder.serverId
  checkEq "broadcast IDZ host" "127.0.0.1" idz.host
  checkTrue "broadcast IDZ name is nonempty" (!idz.name.isEmpty)
  let serverId := idz.id

  -- PING.VARZ reports the running server's identity and version.
  let varzResponders ← expectOk "broadcast VARZ" (← serverBroadcastVarz sysClient)
  checkEq "broadcast VARZ responder count" 1 varzResponders.size
  let varzResponder ← singleton "broadcast VARZ responder" varzResponders
  let varz := varzResponder.response
  checkEq "broadcast VARZ responder id" serverId varzResponder.serverId
  checkEq "broadcast VARZ server_id" serverId varz.server_id
  checkEq "broadcast VARZ server_name" idz.name varz.server_name
  checkEq "broadcast VARZ version" "2.15.3" varz.version
  checkEq "broadcast VARZ system_account" (some "SYS") varz.system_account
  checkTrue "broadcast VARZ carries the JetStream variables" varz.jetstream.isSome

  -- PING.STATSZ and the legacy PING subject both answer the bare stats reply.
  let statszResponders ← expectOk "broadcast STATSZ"
    (← serverBroadcastStatsz sysClient)
  checkEq "broadcast STATSZ responder count" 1 statszResponders.size
  let statszResponder ← singleton "broadcast STATSZ responder" statszResponders
  checkEq "broadcast STATSZ server id"
    serverId statszResponder.response.server.id
  checkEq "broadcast STATSZ responder id"
    serverId statszResponder.serverId
  let legacyResponders ← expectOk "broadcast legacy STATSZ"
    (← serverBroadcastLegacyStatsz sysClient)
  checkEq "broadcast legacy STATSZ responder count" 1 legacyResponders.size
  let legacyResponder ← singleton "broadcast legacy STATSZ responder"
    legacyResponders
  checkEq "broadcast legacy STATSZ server id"
    serverId legacyResponder.response.server.id

  -- A filter that matches the server keeps the responder; one that excludes
  -- it returns no reply and ends at the bounded collection window.
  let matched ← expectOk "filtered broadcast VARZ"
    (← serverBroadcastVarz sysClient
        { server_name := idz.name, exact_match := true })
  checkEq "filtered broadcast VARZ responder count" 1 matched.size
  let matchedResponder ← singleton "filtered broadcast VARZ responder" matched
  checkEq "filtered broadcast VARZ server id" serverId
    matchedResponder.response.server_id

  let started ← IO.monoMsNow
  let mismatch ← serverBroadcastVarz windowClient
    { server_name := "no-such-server", exact_match := true }
  let elapsed ← IO.monoMsNow
  match mismatch with
  | .error (.collectionTimeout window) =>
    checkEq "filter mismatch collection timeout window" 250 window
  | .error error =>
    throw s!"filter mismatch: expected .collectionTimeout 250, observed {repr error}"
  | .ok _ =>
    throw "filter mismatch: expected .collectionTimeout 250, observed ok"
  let waited := elapsed - started
  checkTrue "filter mismatch waited at least the collection window" (waited >= 200)
  checkTrue "filter mismatch finished inside a bounded wait" (waited < 10000)

  -- Targeted STATSZ: the bare server stats reply.
  let statsz ← expectOk "target STATSZ"
    (← serverTargetStatsz sysClient serverId)
  checkEq "target STATSZ server.id" serverId statsz.server.id
  checkEq "target STATSZ server.ver" "2.15.3" statsz.server.ver
  checkEq "target STATSZ server.jetstream" true statsz.server.jetstream
  checkTrue "target STATSZ connections >= 1" (statsz.statsz.connections >= 1)
  checkTrue "target STATSZ total_connections >= 1"
    (statsz.statsz.total_connections >= 1)
  checkTrue "target STATSZ active_accounts >= 1"
    (statsz.statsz.active_accounts >= 1)
  checkTrue "target STATSZ subscriptions >= 1" (statsz.statsz.subscriptions >= 1)

  -- Targeted HEALTHZ: the live broker reports healthy with JetStream enabled.
  let health ← expectOk "target HEALTHZ"
    (← serverTargetHealthz sysClient serverId { details := true })
  checkEq "target HEALTHZ status" "ok" health.status
  checkEq "target HEALTHZ status_code" (some 200) health.status_code

  -- Targeted JSZ: the server's JetStream statistics.
  let js ← expectOk "target JSZ" (← serverTargetJsz sysClient serverId)
  checkEq "target JSZ server_id" serverId js.server_id
  checkTrue "target JSZ not disabled" (js.disabled != some true)
  checkTrue "target JSZ accounts >= 1" (js.accounts >= 1)
  checkTrue "target JSZ API level >= 1" (js.api.level >= 1)

  -- Targeted CONNZ: this system connection is present.
  let connz ← expectOk "target CONNZ"
    (← serverTargetConnz sysClient serverId { sort := some .cid, limit := some 10 })
  checkEq "target CONNZ server_id" serverId connz.server_id
  checkTrue "target CONNZ num_connections >= 1" (connz.num_connections >= 1)
  checkTrue "target CONNZ total >= num_connections"
    (connz.total >= connz.num_connections)
  checkTrue "target CONNZ reports at least one connection"
    (connz.connections.size >= 1)
  let firstConn ← head "target CONNZ connection" connz.connections
  checkEq "target CONNZ connection kind" (some "Client") firstConn.kind
  checkTrue "target CONNZ connection subscriptions >= 1"
    (firstConn.subscriptions >= 1)

  -- Targeted SUBSZ: the server's subscriptions, including internal ones.
  let subsz ← expectOk "target SUBSZ"
    (← serverTargetSubsz sysClient serverId { subscriptions := true })
  checkEq "target SUBSZ server_id" serverId subsz.server_id
  checkTrue "target SUBSZ num_subscriptions >= 1" (subsz.num_subscriptions >= 1)
  checkTrue "target SUBSZ total >= 1" (subsz.total >= 1)
  checkTrue "target SUBSZ subscription list is present"
    subsz.subscriptions_list.isSome

  -- Targeted ACCOUNTZ for APP: the account detail for the configured account.
  let accountz ← expectOk "target ACCOUNTZ"
    (← serverTargetAccountz sysClient serverId { account := "APP" })
  checkEq "target ACCOUNTZ server_id" serverId accountz.server_id
  checkEq "target ACCOUNTZ system_account" (some "SYS") accountz.system_account
  let appDetail ←
    match accountz.account_detail with
    | some detail => pure detail
    | none => throw "target ACCOUNTZ account_detail: expected some, observed none"
  checkEq "target ACCOUNTZ account name" "APP" appDetail.account_name
  checkEq "target ACCOUNTZ account jetstream_enabled" true
    appDetail.jetstream_enabled

  -- Targeted EXPVARZ: raw expvar values of the expected JSON kinds.
  let expvarz ← expectOk "target EXPVARZ"
    (← serverTargetExpvarz sysClient serverId)
  match expvarz.memstats.getObj? with
  | .ok _ => pure ()
  | .error _ => throw "target EXPVARZ memstats: expected a JSON object"
  match expvarz.cmdline.getArr? with
  | .ok _ => pure ()
  | .error _ => throw "target EXPVARZ cmdline: expected a JSON array"

  -- Targeted IPQUEUESZ: the server's IP queues when all are requested.
  let ipqueuesz ← expectOk "target IPQUEUESZ"
    (← serverTargetIpqueuesz sysClient serverId { all := true })
  checkTrue "target IPQUEUESZ reports at least one queue"
    (ipqueuesz.entries.length >= 1)

  -- Targeted RAFTZ: a single unclustered server has no Raft groups.
  let raftz ← expectOk "target RAFTZ" (← serverTargetRaftz sysClient serverId)
  checkTrue "target RAFTZ entries are empty for a single server"
    raftz.entries.isEmpty

  -- Targeted PROFILEZ with an empty name is the instant server error status.
  let profilez ← expectOk "target PROFILEZ empty name"
    (← serverTargetProfilez sysClient serverId)
  checkEq "target PROFILEZ empty name profile" (none : Option String)
    profilez.profile
  checkEq "target PROFILEZ empty name error" "Profile name not specified"
    profilez.error

  -- An invalid CONNZ sort reached through the public raw target helper is the
  -- server's typed error envelope; the closed ConnSort type cannot express it.
  let bogusSort := Json.mkObj [("sort", Json.str "bogus")]
  let sorted ← targetEnvelope sysClient serverId .connz "connz response"
    bogusSort Connz.ofJson?
  match sorted with
  | .error (.serverError error) =>
    checkEq "invalid CONNZ sort server error code" 500 error.code
    checkEq "invalid CONNZ sort server error description"
      (some "invalid sorting option: bogus") error.description
  | .error error =>
    throw s!"invalid CONNZ sort: expected .serverError code 500, observed {repr error}"
  | .ok _ =>
    throw "invalid CONNZ sort: expected .serverError code 500, observed ok"

  -- An unknown server id has no responder.
  match ← serverTargetStatsz sysClient "NOSUCHSERVERID" with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unknown server id: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unknown server id: expected .noResponders, observed ok"

  -- A declared non-system context is refused before any exchange.
  let appDeclared : SysClient := SysPlane.client appConnection.tcp (.account "APP")
  match ← serverBroadcastVarz appDeclared with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP broadcast VARZ refusal names APP"
      (contains message "APP")
  | .error error =>
    throw s!"declared APP broadcast VARZ: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP broadcast VARZ: expected .permissionDenied, observed ok"
  match ← serverTargetVarz appDeclared serverId with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP target VARZ refusal names APP"
      (contains message "APP")
  | .error error =>
    throw s!"declared APP target VARZ: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP target VARZ: expected .permissionDenied, observed ok"

  -- An unspecified non-system context reaches the server, which has no
  -- system-subject responder in the APP account.
  let appUnspecified : SysClient := appConnection.sys
  match ← serverBroadcastVarz appUnspecified with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP broadcast VARZ: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP broadcast VARZ: expected .noResponders, observed ok"
  match ← serverTargetStatsz appUnspecified serverId with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP target STATSZ: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP target STATSZ: expected .noResponders, observed ok"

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

end SysPlaneSP5Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (SysPlaneSP5Contract.run args)
