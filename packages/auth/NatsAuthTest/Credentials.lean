/-
  Checks for the package's credential constructors and handshake helpers.

  Nothing here opens a socket: every value is a literal, and the greeting is a
  scripted `Nats.Info.Info`, so a refusal is the core's binding refusal and the
  `CONNECT` is the exact bytes the machine would put on the wire.  The live
  checks against a broker are in `NatsAuthTest.Live`.
-/
import NatsAuth
import NatsAuthTest.Harness

namespace NatsAuthTest.Credentials

open NatsAuthTest

/-! ## Fixtures -/

/-- A token, distinct from every other fixture. -/
def tokenValue : String := "s3cret-token"

/-- The user name the user/password fixture sends. -/
def userName : String := "alice"

/-- The password paired with `userName`. -/
def userPassword : String := "hunter2"

/-- A greeting that requires authentication and speaks protocol 1, which is
what a broker sends to a client it has not authenticated yet. -/
def greeting : Nats.Info.Info :=
  { serverId := some "NTEST"
    version := some "2.15.3"
    proto := some 1
    maxPayload := some 1048576
    authRequired := true }

/-- A decoded user seed, for the credential kinds this package does not sign
with.  Its key bytes are empty because no check here signs anything. -/
def seed : Nats.Auth.Seed :=
  { seedType := Nats.Auth.userSeedType, seed := ByteArray.empty }

/-! ## Tools -/

/-- Expect a credential, and that it is this `Credential` constructor. -/
def expectCredential (name : String) (expected : Nats.Connection.Credential)
    (built : Except String Nats.Connection.Credential) : IO Result :=
  match built with
  | .ok credential => checkEq name expected credential
  | .error message => check name false s!"expected a credential, got error: {message}"

/-- Expect the core's binding refusal, whose reason names `keyword`. -/
def expectRefusal {α : Type} (name : String) (keyword : String)
    (built : Except String α) : IO Result :=
  match built with
  | .error message => check name (mentions message keyword) s!"the refusal does not name {repr keyword}: {message}"
  | .ok _ => check name false "expected a refusal, got a value"

/-- Expect exactly these `CONNECT` authentication fields. -/
def expectFields (name : String) (expected : Nats.Auth.AuthFields)
    (built : Except String Nats.Auth.AuthFields) : IO Result :=
  match built with
  | .ok fields => checkEq name expected fields
  | .error message => check name false s!"expected auth fields, got error: {message}"

/-- The one `CONNECT` a successful handshake asks a transport to send. -/
def connectOf (outcome : Nats.Connection.Outcome) : Option Nats.Wire.Bytes :=
  match outcome.effects with
  | [.send bytes] => some bytes
  | _ => none

/-- Expect a handshake whose single effect is a `CONNECT` containing `expected`,
and no other authentication field this credential style does not own. -/
def expectConnect (name : String) (expected : List String) (absent : List String)
    (built : Except String Nats.Connection.Outcome) : IO Result :=
  match built with
  | .error message => check name false s!"expected a handshake, got error: {message}"
  | .ok outcome =>
    match connectOf outcome with
    | none => check name false s!"expected one send, got effects {repr outcome.effects}"
    | some bytes =>
      let text := Nats.Wire.render bytes
      check name
        (text.startsWith "CONNECT " && text.endsWith "\r\n"
          && outcome.state.phase == .connected
          && expected.all (mentions text) && !absent.any (mentions text))
        s!"expected a CONNECT carrying {repr expected} and not {repr absent}, got {repr text}"

/-! ## Constructors -/

def tokenIsConstructed : IO Result :=
  expectCredential "a token constructor yields the core's token credential"
    (.token tokenValue) (NatsAuth.token tokenValue)

def emptyTokenIsRefused : IO Result :=
  expectRefusal "a token constructor refuses an empty token" "no token was supplied"
    (NatsAuth.token "")

def userPasswordIsConstructed : IO Result :=
  expectCredential "a user/password constructor yields the core's user/password credential"
    (.userPassword userName (some userPassword))
    (NatsAuth.userPassword userName (some userPassword))

def emptyUserNameIsRefused : IO Result :=
  expectRefusal "a user/password constructor refuses an empty user name"
    "no user name was supplied" (NatsAuth.userPassword "" (some userPassword))

def missingPasswordIsRefused : IO Result :=
  expectRefusal "a user/password constructor refuses a missing password"
    "no password was supplied" (NatsAuth.userPassword userName none)

def emptyPasswordIsRefused : IO Result :=
  expectRefusal "a user/password constructor refuses an empty password"
    "the password is empty" (NatsAuth.userPassword userName (some ""))

/-! ## The signer -/

def signerRefusesToSign : IO Result :=
  match NatsAuth.signer seed "dGhpcy1pcy1hLW5vbmNl" with
  | .error message =>
    checkEq "the package's signer is the connection's noSigner" "the connection has no signer" message
  | .ok signature => check "the package's signer is the connection's noSigner" false
      s!"expected a refusal, got {repr signature}"

def startCarriesSignatureFreeWiring : IO Result :=
  let state := NatsAuth.start (.token tokenValue)
  let signerRefuses :=
    match state.signer seed "dGhpcy1pcy1hLW5vbmNl" with
    | .error _ => true
    | .ok _ => false
  check "a started connection carries the credential and the signer that refuses to sign"
    (state.credential == some (.token tokenValue) && signerRefuses)
    s!"credential {repr state.credential}"

def signingCredentialIsRefused : IO Result :=
  expectRefusal "a credential that needs a signature is refused rather than sent unsigned"
    "the connection has no signer"
    (NatsAuth.authFields (.nkey "UNKEYPUBLIC" seed) (some "dGhpcy1pcy1hLW5vbmNl"))

/-! ## `CONNECT` fields -/

def tokenFields : IO Result :=
  expectFields "a token credential binds auth_token and no other authentication field"
    [("auth_token", tokenValue)] (NatsAuth.authFields (.token tokenValue) none)

def userPasswordFields : IO Result :=
  expectFields "a user/password credential binds user and pass and no other authentication field"
    [("user", userName), ("pass", userPassword)]
    (NatsAuth.authFields (.userPassword userName (some userPassword)) none)

def fieldsIgnoreTheNonce : IO Result :=
  expectFields "the nonce is not read by a credential that signs nothing"
    [("auth_token", tokenValue)]
    (NatsAuth.authFields (.token tokenValue) (some "dGhpcy1pcy1hLW5vbmNl"))

/-! ## The handshake -/

def tokenHandshake : IO Result :=
  expectConnect "token: the greeting yields one CONNECT carrying auth_token"
    ["\"auth_token\":\"s3cret-token\""]
    ["\"sig\"", "\"user\"", "\"pass\""]
    (NatsAuth.handshake (.token tokenValue) greeting)

def userPasswordHandshake : IO Result :=
  expectConnect "user/password: the greeting yields one CONNECT carrying user and pass"
    ["\"user\":\"alice\"", "\"pass\":\"hunter2\""]
    ["\"sig\"", "\"auth_token\""]
    (NatsAuth.handshake (.userPassword userName (some userPassword)) greeting)

def handshakeRefusesUnbindableCredential : IO Result :=
  match NatsAuth.handshake (.userPassword userName none) greeting with
  | .error message =>
    check "the handshake refuses a credential the core cannot bind"
      (mentions message "no password was supplied")
      s!"the refusal does not name the missing password: {message}"
  | .ok outcome => check "the handshake refuses a credential the core cannot bind" false
      s!"expected a refusal, got {repr outcome.effects}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ tokenIsConstructed
  , emptyTokenIsRefused
  , userPasswordIsConstructed
  , emptyUserNameIsRefused
  , missingPasswordIsRefused
  , emptyPasswordIsRefused
  , signerRefusesToSign
  , startCarriesSignatureFreeWiring
  , signingCredentialIsRefused
  , tokenFields
  , userPasswordFields
  , fieldsIgnoreTheNonce
  , tokenHandshake
  , userPasswordHandshake
  , handshakeRefusesUnbindableCredential
  ].mapM id

end NatsAuthTest.Credentials
