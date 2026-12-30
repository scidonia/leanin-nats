/-
  SP7: live server control against a static system-account broker.

  Actor: a Lean application using the public `Nats.Sys.Server` control
  helpers over the example's LeanIn host.
  Boundary: a real nats-server v2.15.3 loopback broker started from a written
  config file with `system_account: SYS` and accounts `SYS` (user sys) and
  `APP` (user app, JetStream enabled).  The system connection uses the
  declared `.systemAccount "SYS"` context; the non-system connection uses the
  APP credentials.
  Given: the live config-file broker on the harness port, a system connection,
  an APP connection, and a victim APP connection started with reconnection
  disabled.
  When: the driver discovers the server id with an `IDZ` broadcast; reloads
  the server's configuration; discovers the APP connections' ids with an
  account `CONNZ` query before and after starting the victim; sends `LDM` and
  `KICK` to the victim id and observes the victim's next operation and its
  absence from `CONNZ`; sends `KICK` and `LDM` for an unknown id, `RELOAD`
  for an unknown or invalid server id; and calls all three control helpers
  from the APP connection with a declared account context and an unspecified
  context.
  Then: `RELOAD`, `LDM` and `KICK` decode the answering server's identity;
  the kicked victim connection fails its next flush and is absent from
  `CONNZ`; the unknown client id is the typed server error envelope (`code
  500`, `"no such client or leafnode id"` for `KICK`, `"no such client id"`
  for `LDM`); the unknown server id is `.noResponders` and the invalid id is
  `.invalidRequest`; the declared APP context is `.permissionDenied` before
  any exchange; and the unspecified APP context reaches the server and
  observes `.noResponders`.
-/
import SysPlaneSupport
import Nats.Sys

open Lean
open Nats.Sys
open Nats.Sys.Account
open Nats.Sys.Server

namespace SysPlaneSP7Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "sys-plane server control: live RELOAD, LDM and KICK report the server and disconnect a discovered client with typed failures"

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
private def exercise (port : Nat) (systemConnection appConnection : SysPlane.Connection) :
    ExceptT String IO Unit := do
  let sysClient : SysClient := systemConnection.sys
  let appDeclared : SysClient := SysPlane.client appConnection.tcp (.account "APP")
  let appUnspecified : SysClient := appConnection.sys

  -- Learn the running server's id from the IDZ broadcast.
  let idzResponders ← expectOk "broadcast IDZ" (← serverBroadcastIdz sysClient)
  checkEq "broadcast IDZ responder count" 1 idzResponders.size
  let idzResponder ← singleton "broadcast IDZ responder" idzResponders
  let idz := idzResponder.response
  checkEq "broadcast IDZ responder id equals the reply id"
    idz.id idzResponder.serverId
  checkTrue "broadcast IDZ name is nonempty" (!idz.name.isEmpty)
  let serverId := idz.id

  -- RELOAD re-reads the config file the broker was started with and answers
  -- the answering server's identity with no data member.
  let reloaded ← expectOk "RELOAD server" (← reload sysClient serverId)
  checkEq "RELOAD server id" serverId reloaded.server.id

  -- The APP account holds the main connection and, after it starts, the
  -- victim connection.  Learn the main connection id first.
  let before ← expectOk "account CONNZ APP before victim"
    (← accountConnz sysClient "APP" { sort := some .cid, limit := some 10 })
  checkEq "account CONNZ before server_id" serverId before.server_id
  checkEq "account CONNZ before connections size" 1 before.connections.size
  let mainConn ← head "account CONNZ before connection" before.connections
  checkEq "account CONNZ before connection kind" (some "Client") mainConn.kind
  let mainCid := mainConn.cid

  -- Start a dedicated APP victim with reconnection disabled so its
  -- disconnection after KICK is terminal.
  let victim ←
    match ← TransportBridge.start
        { host := "127.0.0.1"
          port := UInt16.ofNat port
          credential := some (.userPassword "app" (some "apppass"))
          inboxId := "sys-plane-sp7-victim"
          allowReconnect := false } with
    | .ok client => pure client
    | .error error => throw s!"victim connection failed: {error.message}"

  -- Discover the victim's connection id as the one APP connection that is
  -- not the main connection.
  let during ← expectOk "account CONNZ APP with victim"
    (← accountConnz sysClient "APP" { sort := some .cid, limit := some 10 })
  checkEq "account CONNZ with victim server_id" serverId during.server_id
  checkEq "account CONNZ with victim connections size" 2
    during.connections.size
  let victimConn ←
    match during.connections.toList.find? (fun conn => conn.cid != mainCid) with
    | some conn => pure conn
    | none => throw "account CONNZ with victim: expected a second connection"
  let victimCid := victimConn.cid
  checkTrue "account CONNZ victim cid differs from main" (victimCid != mainCid)
  checkEq "account CONNZ victim kind" (some "Client") victimConn.kind

  -- LDM on a ready protocol-1 client succeeds and names the server.
  let ldmed ← expectOk "LDM victim" (← ldm sysClient serverId { cid := victimCid })
  checkEq "LDM victim server id" serverId ldmed.server.id

  -- KICK disconnects the victim and names the server.
  let kicked ← expectOk "KICK victim"
    (← kick sysClient serverId { cid := victimCid })
  checkEq "KICK victim server id" serverId kicked.server.id

  -- The victim's next operation fails on the closed connection.
  match ← TransportBridge.Client.flush victim 1000 with
  | .error error =>
    checkTrue "KICK victim next flush fails with a message"
      (!error.message.isEmpty)
  | .ok () =>
    throw "KICK victim: expected the victim's next flush to fail, observed ok"

  -- The victim is absent from CONNZ; only the main APP connection remains.
  let after ← expectOk "account CONNZ APP after KICK"
    (← accountConnz sysClient "APP" { sort := some .cid, limit := some 10 })
  checkEq "account CONNZ after server_id" serverId after.server_id
  checkEq "account CONNZ after connections size" 1 after.connections.size
  checkEq "account CONNZ after num_connections" 1 after.num_connections
  let remaining ← head "account CONNZ after connection" after.connections
  checkEq "account CONNZ after connection cid" mainCid remaining.cid
  checkTrue "account CONNZ after excludes the victim cid"
    (!after.connections.any (fun conn => conn.cid == victimCid))

  let _ ← TransportBridge.Client.close victim

  -- Unknown client ids answer the typed server error envelope.
  match ← kick sysClient serverId { cid := 999999 } with
  | .error (.serverError error) =>
    checkEq "KICK unknown cid code" 500 error.code
    checkEq "KICK unknown cid description"
      (some "no such client or leafnode id") error.description
  | .error error =>
    throw s!"KICK unknown cid: expected .serverError code 500, observed {repr error}"
  | .ok _ =>
    throw "KICK unknown cid: expected .serverError code 500, observed ok"
  match ← ldm sysClient serverId { cid := 999999 } with
  | .error (.serverError error) =>
    checkEq "LDM unknown cid code" 500 error.code
    checkEq "LDM unknown cid description" (some "no such client id")
      error.description
  | .error error =>
    throw s!"LDM unknown cid: expected .serverError code 500, observed {repr error}"
  | .ok _ =>
    throw "LDM unknown cid: expected .serverError code 500, observed ok"

  -- An unknown server id has no responder; an invalid id is refused before
  -- any exchange.
  match ← reload sysClient "NOSUCHSERVERID" with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"RELOAD unknown server id: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "RELOAD unknown server id: expected .noResponders, observed ok"
  match ← reload sysClient "a.b" with
  | .error (.invalidRequest message) =>
    checkTrue "RELOAD invalid server id refusal names server id"
      (contains message "server id")
    checkTrue "RELOAD invalid server id refusal names the value"
      (contains message "a.b")
  | .error error =>
    throw s!"RELOAD invalid server id: expected .invalidRequest, observed {repr error}"
  | .ok _ =>
    throw "RELOAD invalid server id: expected .invalidRequest, observed ok"

  -- A declared non-system context is refused before any exchange.
  match ← reload appDeclared serverId with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP RELOAD refusal names APP" (contains message "APP")
  | .error error =>
    throw s!"declared APP RELOAD: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP RELOAD: expected .permissionDenied, observed ok"
  match ← kick appDeclared serverId { cid := mainCid } with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP KICK refusal names APP" (contains message "APP")
  | .error error =>
    throw s!"declared APP KICK: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP KICK: expected .permissionDenied, observed ok"
  match ← ldm appDeclared serverId { cid := mainCid } with
  | .error (.permissionDenied message) =>
    checkTrue "declared APP LDM refusal names APP" (contains message "APP")
  | .error error =>
    throw s!"declared APP LDM: expected .permissionDenied, observed {repr error}"
  | .ok _ =>
    throw "declared APP LDM: expected .permissionDenied, observed ok"

  -- An unspecified non-system context reaches the server, which has no
  -- system-subject responder in the APP account.
  match ← reload appUnspecified serverId with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP RELOAD: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP RELOAD: expected .noResponders, observed ok"
  match ← kick appUnspecified serverId { cid := mainCid } with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP KICK: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP KICK: expected .noResponders, observed ok"
  match ← ldm appUnspecified serverId { cid := mainCid } with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"unspecified APP LDM: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "unspecified APP LDM: expected .noResponders, observed ok"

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
    { (SysPlane.ConnectionSpec.userPassword port "app" "apppass"
        .unspecified) with
      inboxId := "sys-plane-app" }
  match ← SysPlane.withClients systemSpec appSpec
      (fun systemConnection appConnection =>
        exercise port systemConnection appConnection) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end SysPlaneSP7Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (SysPlaneSP7Contract.run args)
