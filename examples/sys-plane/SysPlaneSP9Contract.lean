/-
  SP9: live user info against a static system-account broker.

  Actor: a Lean application using the public `Nats.Sys.User` helpers over the
  example's LeanIn host.
  Boundary: a real nats-server v2.15.3 loopback broker configured with
  `system_account: SYS` and accounts `SYS` (user sys) and `APP` (user app,
  JetStream enabled).  The system connection uses the declared
  `.systemAccount "SYS"` context; the APP connection is unspecified, and an
  APP-declared client is derived from the same connection.
  Given: the live broker on the harness port and the two user/password
  connections.
  When: the driver requests `$SYS.REQ.USER.INFO` from the system connection,
  the APP connection and the APP-declared client; requests the targeted
  `$SYS.REQ.USER.<user>.INFO` form from the system and APP connections;
  and sends an invalid targeted user token.
  Then: `$SYS.REQ.USER.INFO` returns the requesting connection's identity —
  `sys` in `SYS` for the system connection and `app` in `APP` for the APP
  connection — with absent permissions, expiration and user name as this
  static fixture reports; the declared APP context is allowed and returns the
  APP identity; the targeted form from the system connection returns the
  typed `UserInfo` with empty `user` and `account` and absent optionals
  (nats-server v2.15.3 attaches the identity only through the account
  service import on `$SYS.REQ.USER.INFO`), while from the APP connection it
  is `.noResponders`; and the invalid token is `.invalidRequest` naming the
  user value before any exchange.
-/
import SysPlaneSupport
import Nats.Sys

open Lean
open Nats.Sys
open Nats.Sys.User

namespace SysPlaneSP9Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "sys-plane user info: live USER.INFO reports the requesting user and account, targeted form and refusals are typed"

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

/-- Whether `needle` occurs in `haystack`. -/
private def contains (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

/-- The scenario against the live broker. -/
private def exercise (systemConnection appConnection : SysPlane.Connection) :
    ExceptT String IO Unit := do
  let sysClient : SysClient := systemConnection.sys
  let appClient : SysClient := appConnection.sys
  let appDeclared : SysClient := SysPlane.client appConnection.tcp (.account "APP")

  let sysInfo ← expectOk "userInfo from SYS" (← userInfo sysClient)
  checkEq "userInfo from SYS record"
    ({ user := "sys", account := "SYS", account_name := some "SYS" } : UserInfo)
    sysInfo

  let appInfo ← expectOk "userInfo from APP" (← userInfo appClient)
  checkEq "userInfo from APP record"
    ({ user := "app", account := "APP", account_name := some "APP" } : UserInfo)
    appInfo

  -- User info is allowed from every declared account context; the APP
  -- connection with a declared account context sees its own identity.
  let appDeclaredInfo ← expectOk "userInfo from declared APP"
    (← userInfo appDeclared)
  checkEq "userInfo from declared APP record"
    ({ user := "app", account := "APP", account_name := some "APP" } : UserInfo)
    appDeclaredInfo

  -- A direct publish to the targeted form bypasses the account service
  -- import in nats-server v2.15.3, so the system account answers the typed
  -- UserInfo with empty identity and no optional members.
  let targetedApp ← expectOk "userInfoFor SYS APP"
    (← userInfoFor sysClient "APP")
  checkEq "userInfoFor SYS APP record"
    ({ user := "", account := "" } : UserInfo) targetedApp
  let targetedSys ← expectOk "userInfoFor SYS sys"
    (← userInfoFor sysClient "sys")
  checkEq "userInfoFor SYS sys record"
    ({ user := "", account := "" } : UserInfo) targetedSys

  -- A non-system account only imports `$SYS.REQ.USER.INFO`, not the wildcard
  -- targeted form, so its direct targeted request has no responder.
  match ← userInfoFor appClient "APP" with
  | .error .noResponders => pure ()
  | .error error =>
    throw s!"userInfoFor APP APP: expected .noResponders, observed {repr error}"
  | .ok _ =>
    throw "userInfoFor APP APP: expected .noResponders, observed ok"

  -- An invalid targeted user token is refused before any exchange.
  match ← userInfoFor sysClient "a.b" with
  | .error (.invalidRequest message) =>
    checkTrue "userInfoFor invalid user refusal names user"
      (contains message "user")
    checkTrue "userInfoFor invalid user refusal names the value"
      (contains message "a.b")
  | .error error =>
    throw s!"userInfoFor invalid user: expected .invalidRequest, observed {repr error}"
  | .ok _ =>
    throw "userInfoFor invalid user: expected .invalidRequest, observed ok"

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
  match ← SysPlane.withClients systemSpec appSpec exercise with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end SysPlaneSP9Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (SysPlaneSP9Contract.run args)
