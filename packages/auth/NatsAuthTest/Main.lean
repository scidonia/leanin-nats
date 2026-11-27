/-
  The package's check entry point.

  The pure checks need nothing but the package and run from the executable
  directly.  The live checks need two brokers — one configured for
  user/password, one for token — so the executable takes their ports as
  arguments and `scripts/test.sh` starts the brokers on free ports, waits for
  them to report ready, runs this executable, and stops them on the way out.
-/
import NatsAuth
import Nats.Connection
import NatsAuthTest.Harness
import NatsAuthTest.Credentials
import NatsAuthTest.Live

open NatsAuthTest

/-- The two broker ports the live checks talk to. -/
structure Ports where
  /-- The broker configured with a user and a password. -/
  userPassword : Nat
  /-- The broker configured with a token. -/
  token : Nat

def parsePort (flag value : String) : Except String Nat :=
  match value.toNat? with
  | some port =>
    if port > 0 && port < 65536 then .ok port
    else .error s!"{flag}: {port} is not a TCP port"
  | none => .error s!"{flag}: {repr value} is not a number"

def parseArgsGo (userPassword token : Option Nat) : List String → Except String Ports
  | [] =>
    match userPassword, token with
    | some userPassword, some token => .ok { userPassword, token }
    | none, _ => .error "missing --user-pass-port; run scripts/test.sh"
    | _, none => .error "missing --token-port; run scripts/test.sh"
  | "--user-pass-port" :: value :: rest => do
    let port ← parsePort "--user-pass-port" value
    parseArgsGo (some port) token rest
  | "--token-port" :: value :: rest => do
    let port ← parsePort "--token-port" value
    parseArgsGo userPassword (some port) rest
  | argument :: _ => .error s!"unexpected argument {repr argument}"

def parseArgs (args : List String) : Except String Ports :=
  parseArgsGo none none args

/-- Run one live scenario, turning an exception into a failed check so the
remaining scenarios still report.

This is the executable's top boundary: a socket error or an unexpected end of
the connection is the scenario's result, not a reason to lose the checks that
have not run yet. -/
def guarded (name : String) (action : IO Result) : IO Result := do
  try
    action
  catch error =>
    check name false s!"the scenario failed: {error}"

def liveResults (ports : Ports) : IO (List Result) := do
  match NatsAuth.token Credentials.tokenValue,
      NatsAuth.userPassword Credentials.userName (some Credentials.userPassword) with
  | .ok tokenCredential, .ok userPasswordCredential =>
    let tokenExchange ← guarded (Live.exchangeName "token")
      (Live.exchange "token" ports.token tokenCredential)
    let userPasswordExchange ← guarded (Live.exchangeName "user/password")
      (Live.exchange "user/password" ports.userPassword userPasswordCredential)
    let refusedToken ← guarded (Live.refusalName "a token credential on a user/password broker")
      (Live.refused "a token credential on a user/password broker" ports.userPassword tokenCredential)
    let refusedUserPassword ← guarded
      (Live.refusalName "a user/password credential on a token broker")
      (Live.refused "a user/password credential on a token broker" ports.token userPasswordCredential)
    return [tokenExchange, userPasswordExchange, refusedToken, refusedUserPassword]
  | first, second =>
    let detail :=
      (match first with
        | .error message => "token: " ++ message
        | .ok _ => "token: constructed") ++ "; " ++
      (match second with
        | .error message => "user/password: " ++ message
        | .ok _ => "user/password: constructed")
    let failed ← check "the live scenarios' credentials construct" false detail
    return [failed]

def main (args : List String) : IO UInt32 := do
  let pureResults ← NatsAuthTest.Credentials.run
  match parseArgs args with
  | .error message =>
    IO.eprintln s!"nats-auth-test: {message}"
    let _ ← summarize pureResults
    return 2
  | .ok ports =>
    let live ← liveResults ports
    let ok ← summarize (pureResults ++ live)
    if ok then
      return 0
    else
      return 1
