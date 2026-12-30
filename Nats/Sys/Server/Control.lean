/-
  The server control endpoints of nats-server v2.15.3's system-account
  request/reply family.

  Every server registers three targeted control requests
  (`server/events.go`, `server/server.go`):

  * `$SYS.REQ.SERVER.<server-id>.KICK` takes `KickClientReq {cid}` and
    disconnects one client or leaf-node connection by its connection id;
  * `$SYS.REQ.SERVER.<server-id>.LDM` takes `LDMClientReq {cid}` and asks one
    client connection to enter lame duck mode when it supports it;
  * `$SYS.REQ.SERVER.<server-id>.RELOAD` takes `EventFilterOptions` (an empty
    object `{}` is valid and passes the shared filter) and reloads the server's
    configuration, which requires the server to have been started from a
    configuration file.

  The server id is one subject token: a value carrying a period, whitespace
  or a wildcard would address another subject, so it is refused as invalid
  before any exchange.  All three answer a `ServerAPIResponse` envelope whose
  success carries the answering `server` and no `data` member; a failure is
  the envelope's `error` object (`code` required, `err_code` and `description`
  optional), for example code 500 with `"no such client or leafnode id"` or
  `"no such client id"`, or the reload failure description.  The response
  decoder classifies the error member first, accepts an absent `data` on
  success, requires the success `server`, and ignores members it does not
  model.
-/
import Lean.Data.Json
import Nats.Sys.Common
import Nats.Sys.Server.Monitor

namespace Nats
namespace Sys
namespace Server

open Lean
open Nats.Sys.Decode

/-! ## Control subjects -/

/-- Build one targeted control subject
`$SYS.REQ.SERVER.<server-id>.<endpoint>` after validating the server id as a
single subject token. -/
private def controlSubject? (serverId endpoint : String) : Except String String := do
  let token ← requireToken "server id" serverId
  pure s!"$SYS.REQ.SERVER.{token}.{endpoint}"

/-- The targeted kick subject `$SYS.REQ.SERVER.<server-id>.KICK`. -/
def kickSubject? (serverId : String) : Except String String :=
  controlSubject? serverId "KICK"

/-- The targeted lame-duck-mode subject `$SYS.REQ.SERVER.<server-id>.LDM`. -/
def ldmSubject? (serverId : String) : Except String String :=
  controlSubject? serverId "LDM"

/-- The targeted configuration-reload subject
`$SYS.REQ.SERVER.<server-id>.RELOAD`. -/
def reloadSubject? (serverId : String) : Except String String :=
  controlSubject? serverId "RELOAD"

/-! ## Request models -/

/-- The `KICK` request body (`KickClientReq` in `server/events.go`): the
connection id of the client or leaf node to disconnect. -/
structure KickRequest where
  /-- The connection id to kick. -/
  cid : Nat
  deriving Repr, DecidableEq, BEq

namespace KickRequest

/-- Encode the kick body as `{"cid":…}`. -/
def toJson (request : KickRequest) : Json :=
  Json.mkObj [("cid", Lean.toJson request.cid)]

instance : ToJson KickRequest := ⟨toJson⟩

end KickRequest

/-- The `LDM` request body (`LDMClientReq` in `server/events.go`): the
connection id of the client to notify of lame duck mode. -/
structure LdmRequest where
  /-- The connection id to notify. -/
  cid : Nat
  deriving Repr, DecidableEq, BEq

namespace LdmRequest

/-- Encode the lame-duck body as `{"cid":…}`. -/
def toJson (request : LdmRequest) : Json :=
  Json.mkObj [("cid", Lean.toJson request.cid)]

instance : ToJson LdmRequest := ⟨toJson⟩

end LdmRequest

/-- The `RELOAD` request body: the shared `EventFilterOptions` that
`reloadConfig` parses (`server/events.go`).  Every member is optional, so the
empty filter encodes as `{}`. -/
abbrev ReloadRequest := EventFilterOptions

/-! ## Response model -/

/-- A successful server control result: the answering server's identity from
the `ServerAPIResponse` envelope.

The control endpoints reply no `data` member on success, so the success shape
is the envelope's `server` alone; an envelope carrying `error` is classified
as the server's refusal before the success shape is read. -/
structure ControlResult where
  /-- The answering server's identity. -/
  server : ServerInfo
  deriving Repr, DecidableEq, BEq

namespace ControlResult

/-- Decode a control reply error-first.

A present `error` member is decoded strictly as the shared `ServerError` and
returned as the server's refusal whatever else the object carries, including
whether `server` or `data` are present.  Without an `error` member the
envelope's `server` is required and decoded strictly; an absent or present
`data` member is not read, because these endpoints carry no success data.
Unknown members are ignored. -/
def decode (json : Json) : Except String (Except ServerError ControlResult) := do
  match ← decodeEnvelopeErrorFirst "control response" json with
  | .error error => pure (.error error)
  | .ok server => pure (.ok { server := server })

/-- Decode a successful control reply; a server error envelope is refused with
its code named. -/
def ofJson? (json : Json) : Except String ControlResult := do
  match ← decode json with
  | .error error =>
    throw s!"control response carries a server error: code {error.code}"
  | .ok result => pure result

/-- Decode a successful control reply from a JSON document. -/
def ofJsonString? (text : String) : Except String ControlResult :=
  Json.parse text >>= ofJson?

instance : FromJson ControlResult := ⟨ofJson?⟩

end ControlResult

/-! ## Targeted helpers -/

/-- Send one targeted control request and decode its result.

The declared system-account context is checked first, then the server id must
be one subject token; the request carries the client's `timeoutMs`.  A server
error envelope becomes `.serverError`, and a reply whose envelope or `server`
does not decode is `.malformed`. -/
private def targetControl {transportError : Type}
    (client : Client transportError) (serverId : String)
    (subject? : String → Except String String) (label : String) (body : Json) :
    IO (Except (Error transportError) ControlResult) := do
  match Client.requireSystem client with
  | .error error => return .error error
  | .ok () => pure ()
  match subject? serverId with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← Client.requestJson client label subject body with
    | .error error => return .error error
    | .ok json =>
      match ControlResult.decode json with
      | .error message => return .error (.malformed message)
      | .ok (.error error) => return .error (.serverError error)
      | .ok (.ok result) => return .ok result

/-- Kick one client or leaf-node connection by id
(`$SYS.REQ.SERVER.<server-id>.KICK`).

The request body is `{"cid":…}`; success answers the answering server's
`ControlResult` with no `data`.  An unknown connection id answers a server
error envelope with code 500 and `"no such client or leafnode id"`. -/
def kick {transportError : Type} (client : Client transportError)
    (serverId : String) (request : KickRequest) :
    IO (Except (Error transportError) ControlResult) :=
  targetControl client serverId kickSubject? "kick response" request.toJson

/-- Ask one client connection to enter lame duck mode
(`$SYS.REQ.SERVER.<server-id>.LDM`).

The request body is `{"cid":…}`; success answers the answering server's
`ControlResult` with no `data`.  The server errors with code 500 when the id is
unknown or the client does not support or is not ready for lame duck mode. -/
def ldm {transportError : Type} (client : Client transportError)
    (serverId : String) (request : LdmRequest) :
    IO (Except (Error transportError) ControlResult) :=
  targetControl client serverId ldmSubject? "ldm response" request.toJson

/-- Reload the server's configuration
(`$SYS.REQ.SERVER.<server-id>.RELOAD`).

The request body is the `EventFilterOptions` body; the default `{}` is valid
and passes the shared filter.  Success answers the answering server's
`ControlResult` with no `data`; a reload failure answers a server error
envelope with code 500.  The server must have been started from a
configuration file for the reload to read one. -/
def reload {transportError : Type} (client : Client transportError)
    (serverId : String) (options : ReloadRequest := {}) :
    IO (Except (Error transportError) ControlResult) :=
  targetControl client serverId reloadSubject? "reload response"
    options.toJson

end Server
end Sys
end Nats
