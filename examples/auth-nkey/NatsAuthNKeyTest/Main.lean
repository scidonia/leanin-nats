/-
  The example's entry point.

  With no arguments it runs the fake-peer scenarios, which need no broker.
  With the live flags it reads the script's generated seeds, `.creds` text and
  JWTs, and runs the live scenarios against the two real brokers:

    --nkey-port <port> --nkey-seed <file> --nkey-wrong-seed <file>
    --jwt-port <port> --creds <file> --mismatched-creds <file>
    --bearer-jwt <file> --invalid-jwt <file>
-/
import Live
import Transport
import TransportBridge

open NatsAuthNKeyTest

/-- The file paths and ports the live flags name. -/
structure Raw where
  nkeyPort : Option UInt16 := none
  jwtPort : Option UInt16 := none
  nkeySeed : Option String := none
  nkeyWrongSeed : Option String := none
  creds : Option String := none
  mismatchedCreds : Option String := none
  bearerJwt : Option String := none
  invalidJwt : Option String := none

def parsePort (flag value : String) : Except String UInt16 :=
  match value.toNat? with
  | some port =>
    if port > 0 && port < 65536 then
      .ok port.toUInt16
    else
      .error s!"{flag}: {port} is not a TCP port"
  | none => .error s!"{flag}: {repr value} is not a number"

def parse (raw : Raw) : List String → Except String Raw
  | [] => .ok raw
  | "--nkey-port" :: value :: rest => do
    let port ← parsePort "--nkey-port" value
    parse { raw with nkeyPort := some port } rest
  | "--jwt-port" :: value :: rest => do
    let port ← parsePort "--jwt-port" value
    parse { raw with jwtPort := some port } rest
  | "--nkey-seed" :: value :: rest =>
    parse { raw with nkeySeed := some value } rest
  | "--nkey-wrong-seed" :: value :: rest =>
    parse { raw with nkeyWrongSeed := some value } rest
  | "--creds" :: value :: rest =>
    parse { raw with creds := some value } rest
  | "--mismatched-creds" :: value :: rest =>
    parse { raw with mismatchedCreds := some value } rest
  | "--bearer-jwt" :: value :: rest =>
    parse { raw with bearerJwt := some value } rest
  | "--invalid-jwt" :: value :: rest =>
    parse { raw with invalidJwt := some value } rest
  | [flag] => .error s!"{flag}: missing value"
  | argument :: _ => .error s!"unexpected argument {repr argument}"

/-- Read a one-line file — a seed or a JWT — without its trailing newline. -/
def readTrim (path : String) : IO String := do
  return (← IO.FS.readFile path).trimAscii.toString

def runCli (args : List String) : IO UInt32 := do
  if args.isEmpty then
    let results ← run
    let ok ← summarize results
    return if ok then 0 else 1
  else
    match parse {} args with
    | .error message =>
      IO.eprintln s!"nats-auth-nkey-transport-test: {message}"
      return 2
    | .ok raw =>
      match raw.nkeyPort, raw.jwtPort, raw.nkeySeed, raw.nkeyWrongSeed,
          raw.creds, raw.mismatchedCreds, raw.bearerJwt, raw.invalidJwt with
      | some nkeyPort, some jwtPort, some nkeySeedFile, some nkeyWrongSeedFile,
          some credsFile, some mismatchedCredsFile, some bearerJwtFile,
          some invalidJwtFile =>
        let nkeySeed ← readTrim nkeySeedFile
        let nkeyWrongSeed ← readTrim nkeyWrongSeedFile
        let creds ← IO.FS.readFile credsFile
        let mismatchedCreds ← IO.FS.readFile mismatchedCredsFile
        let bearerJwt ← readTrim bearerJwtFile
        let invalidJwt ← readTrim invalidJwtFile
        let config : NatsAuthNKeyTest.Live.Config :=
          { nkeyPort, jwtPort, nkeySeed, nkeyWrongSeed, creds, mismatchedCreds
            bearerJwt, invalidJwt }
        let results ← NatsAuthNKeyTest.Live.run config
        let ok ← summarize results
        return if ok then 0 else 1
      | _, _, _, _, _, _, _, _ =>
        IO.eprintln "missing a live flag; run examples/auth-nkey/scripts/test.sh"
        return 2

/-- The entry point: fake-peer checks with no arguments, or the live flags. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (runCli args)
