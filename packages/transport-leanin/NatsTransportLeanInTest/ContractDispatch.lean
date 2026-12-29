import Lean
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import Std.Sync.Mutex
import NatsTransport.LeanIn.Dispatch
import NatsTransport.LeanIn.Client
import NatsTransportLeanInTest.DispatchPeers

/-!
# The `transport-leanin` dispatch contract driver

The `ec` selector drives the typed two-outcome episode exit at the public
`Nats.Transport.LeanIn.Dispatch.Episode.waitClosed` boundary against a
controller loopback TCP peer: a peer-initiated clean close yields the
connection-lost-classified `ExitCause`, and a local `Episode.close` yields the
body-ended-classified cause. The two causes are parsed by constructor before
any relation is judged, so the assertion binds each run's cause to its
initiating side rather than to printed text.

The peer speaks just enough NATS for the dispatch handshake and one
subscription: it greets the connection with one `INFO`, answers the handshake
`PING` with `PONG`, records the `SUB`, and on the first connection closes the
socket cleanly once the driver releases that close. No broker or external
system is contacted; every peer listens on loopback.

The driver prints one `EC|<relation>|PASS|…` or `EC|<relation>|FAIL|…` line per
relation and ends with `EC|result|PASS|ec` or `EC|result|FAIL|ec`. It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations (a listener, a watchdog bound, a start, a
subscribe, a close, or a runtime-loop failure).
-/

namespace NatsTransportLeanInTest.ContractDispatch

open LeanIn
open Nats.Transport.LeanIn.Dispatch

/-! ## `COMPILED-LOOP` compile-time artifact inspection

The `compiled-loop` selector reports what the elaborated
`NatsTransport.LeanIn.Dispatch` module declares and references, not what its
source text says. A compile-time command inspects the elaborated environment,
runs the ten relation checks over module constants, declaration kinds, types
and expression references, and emits private literal data consumed by the
runtime selector. Comments and string literals are not constants or
expression references, so they cannot satisfy a declaration or reference
check. -/

/-! Test-only control declarations for the artifact detector's validity
relation: a real value-bearing declaration and a real value-bearing reference
to a pinned LeanIn constant, surrounded by comments and a string literal that
carry duplicate declaration text and a decoy-only declaration and reference
name. -/
namespace CompiledLoopControl

private def compiledLoopControlDeclaration : String :=
  "compiled-loop-control-declaration"

private def compiledLoopControlReference (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Task.EAsync LeanIn.Net.Error (Option ByteArray) :=
  LeanIn.Runtime.PinnedConn.recvAsync pc

-- Decoy comment text carrying the real declaration and reference names and
-- the decoy-only declaration and reference names:
-- private def compiledLoopControlDeclaration : String := "compiled-loop-control-declaration"
-- private def compiledLoopDecoyDeclaration : String := "decoy"
-- LeanIn.Runtime.PinnedConn.awaitLeaf LeanIn.Runtime.PinnedConn.recvAsync
private def compiledLoopControlNote : String :=
  "private def compiledLoopControlDeclaration : String := \"compiled-loop-control-declaration\" ; \
   private def compiledLoopDecoyDeclaration : String := \"decoy\" ; \
   LeanIn.Runtime.PinnedConn.awaitLeaf LeanIn.Runtime.PinnedConn.recvAsync"

end CompiledLoopControl

namespace CompiledLoopInspection

open Lean
open Lean.Elab.Command

private def kindTag (info : ConstantInfo) : String :=
  match info with
  | .axiomInfo _ => "axiom"
  | .defnInfo _ => "defn"
  | .thmInfo _ => "thm"
  | .opaqueInfo _ => "opaque"
  | .quotInfo _ => "quot"
  | .inductInfo _ => "induct"
  | .ctorInfo _ => "ctor"
  | .recInfo _ => "rec"

private def userName (n : Name) : Name := (privateToUserName? n).getD n

private def userComponents (n : Name) : List String :=
  (userName n).components.map toString

private def componentsPrefix (prefixComps suffixComps : List String) : Bool :=
  match prefixComps, suffixComps with
  | [], _ => true
  | p :: ps, s :: ss => p == s && componentsPrefix ps ss
  | _, [] => false

private def listHasSuffix (suffix input : List String) : Bool :=
  if suffix.length > input.length then false
  else input.drop (input.length - suffix.length) == suffix

private def constantTypeRefs (info : ConstantInfo) : List Name :=
  (info.type.getUsedConstants.toList).map userName |>.eraseDups

private def constantValueRefs (info : ConstantInfo) : List Name :=
  match info.value? true with
  | some value => (value.getUsedConstants.toList.map userName).eraseDups
  | none => []

private def entriesTypeRefs (entries : List (Name × ConstantInfo)) : List Name :=
  (entries.flatMap fun (_, info) => constantTypeRefs info).eraseDups

private def entriesValueRefs (entries : List (Name × ConstantInfo)) : List Name :=
  (entries.flatMap fun (_, info) => constantValueRefs info).eraseDups

private def moduleEntries (env : Environment) (moduleName : Name) :
    List (Name × ConstantInfo) :=
  match env.getModuleIdx? moduleName with
  | none => []
  | some idx => env.constants.toList.filter fun (n, _) =>
      env.getModuleIdxFor? n == some idx

private def memberInfo? (entries : List (Name × ConstantInfo)) (root : Name)
    (suffix : List String) : Option (Name × ConstantInfo) :=
  let targetComps := userComponents root ++ suffix
  entries.find? fun (n, _) => userComponents n == targetComps

private def userNamePath (n : Name) : String :=
  String.intercalate "." (userComponents n)

private def dispName (n : Name) : String :=
  let comps := userComponents n
  let comps :=
    match comps with
    | "Nats" :: "Transport" :: "LeanIn" :: "WorkerEngine" :: "Client" :: rest => rest
    | "Nats" :: "Transport" :: "LeanIn" :: "WorkerEngine" :: rest => rest
    | "Nats" :: "Transport" :: "LeanIn" :: rest => rest
    | "LeanIn" :: "Runtime" :: rest => rest
    | _ => comps
  String.intercalate "." comps

private def shortName (n : Name) : String :=
  match (userComponents n).reverse with
  | x :: _ => x
  | [] => toString n

private def relation (name : String) (checks : List (Bool × String)) :
    String × Bool × String :=
  (name, checks.all fun check => check.1,
    String.intercalate ", " (checks.map fun check => check.2))

private def memberKindValueCheck (label : String) (entries : List (Name × ConstantInfo))
    (root : Name) (suffix : List String) (allowedKinds : List String)
    (requireValue : Bool) : Bool × String :=
  match memberInfo? entries root suffix with
  | none => (false, s!"{label}=missing")
  | some (_, info) =>
    let kind := kindTag info
    let hasValue := (info.value? true).isSome
    if !allowedKinds.contains kind then
      (false, s!"{label}=kind-mismatch({kind},value={hasValue})")
    else if requireValue && !hasValue then
      (false, s!"{label}=no-value(kind={kind})")
    else
      let status := if requireValue then s!"present({kind},value)"
        else s!"present({kind})"
      (true, s!"{label}={status}")

private def memberInductCheck (label : String) (entries : List (Name × ConstantInfo))
    (root : Name) (suffix : List String) (requireCtorsUnder : Bool) : Bool × String :=
  match memberInfo? entries root suffix with
  | none => (false, s!"{label}=missing")
  | some (_, info) =>
    match info with
    | .inductInfo iv =>
      let ctors := iv.ctors.map userName
      if ctors.isEmpty then
        (false, s!"{label}=no-constructors(induct)")
      else if requireCtorsUnder then
        let stPrefix := userComponents (root ++ `St)
        let ctorsOk := ctors.all fun c => componentsPrefix stPrefix (userComponents c)
        if ctorsOk then (true, s!"{label}=present(induct,ctors={ctors.length})")
        else (false, s!"{label}=ctor-scope-mismatch(induct,ctors={ctors.length})")
      else
        (true, s!"{label}=present(induct,ctors={ctors.length})")
    | _ =>
      (false, s!"{label}=kind-mismatch({kindTag info},value={(info.value? true).isSome})")

private partial def stripMData : Expr → Expr
  | .mdata _ e => stripMData e
  | e => e

private partial def flattenGo (e : Expr) (args : List Expr) : Option (Expr × List Expr) :=
  match stripMData e with
  | .app f a => flattenGo f (a :: args)
  | h => some (h, args)

private def nameOfHead? (env : Environment) (h : Expr) : Option Name :=
  match stripMData h with
  | .const n _ => some (userName n)
  | .proj s i _ =>
    match Lean.getStructureInfo? env s with
    | some si => (si.fieldNames[i]?).map fun f => userName (s ++ f)
    | none => none
  | _ => none

private def flattenApp? (env : Environment) (e : Expr) : Option (Name × List Expr) :=
  match flattenGo e [] with
  | some (h, args) => (nameOfHead? env h).map fun n => (n, args)
  | none => none

private structure AppOcc where
  head : Name
  args : List Expr
  ctx : List (Option Expr)

private partial def appOccs (env : Environment) (e : Expr)
    (ctx : List (Option Expr)) : List AppOcc :=
  let e := stripMData e
  match e with
  | .app _ _ =>
    match flattenGo e [] with
    | none => []
    | some (h, args) =>
      let here := match nameOfHead? env h with
        | some n => [{ head := n, args := args, ctx := ctx }]
        | none => []
      let headOcc := match stripMData h with
        | .const _ _ => []
        | .proj _ _ x => appOccs env x ctx
        | other => appOccs env other ctx
      here ++ headOcc ++ args.flatMap fun a => appOccs env a ctx
  | .lam _ t b _ => appOccs env t ctx ++ appOccs env b (none :: ctx)
  | .forallE _ t b _ => appOccs env t ctx ++ appOccs env b (none :: ctx)
  | .letE _ t v b _ =>
    appOccs env t ctx ++ appOccs env v ctx ++ appOccs env b (some v :: ctx)
  | .proj _ _ x => appOccs env x ctx
  | _ => []

private def resolveLetArg (ctx : List (Option Expr)) (a : Expr) : Expr :=
  match stripMData a with
  | .bvar k =>
    match ctx[k]? with
    | some (some v) => v
    | _ => a
  | _ => a

private def flatName? (env : Environment) (e : Expr) : Option Name :=
  match flattenApp? env e with
  | some (h, _) => some h
  | none => none

private def hasApp (env : Environment) (head : Name) (e : Expr) : Bool :=
  (appOccs env e []).any fun o => o.head == head

private def hasAppWithArgHeadIndex (env : Environment) (head : Name)
    (argIndex : Nat) (argHead : Name) (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == head &&
    match o.args[argIndex]? with
    | some a => flatName? env (resolveLetArg o.ctx a) == some argHead
    | none => false

private def hasAppWithArgHead (env : Environment) (head argHead : Name)
    (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == head && o.args.any fun a =>
      flatName? env (resolveLetArg o.ctx a) == some argHead

private def hasAppInBranch (env : Environment) (head : Name) (branchIndex : Nat)
    (innerHead : Name) (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == head &&
    match o.args[branchIndex]? with
    | some a => hasApp env innerHead (resolveLetArg o.ctx a)
    | none => false

private def hasBranchArgHeadValue (env : Environment) (head : Name)
    (branchIndex : Nat) (innerHead argHead : Name) (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == head &&
    match o.args[branchIndex]? with
    | some a => hasAppWithArgHead env innerHead argHead (resolveLetArg o.ctx a)
    | none => false

private def hasTransportFieldLink (env : Environment) (fieldIndex : Nat)
    (innerHead : Name) (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == `LeanIn.Net.Transport.mk &&
    match o.args[fieldIndex]? with
    | some a => hasApp env innerHead (resolveLetArg o.ctx a)
    | none => false

private def hasRouteRunToConnectionBody (env : Environment) (connectionBody : Name)
    (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == `LeanIn.Runtime.PinnedConnRoute.run &&
    o.args.any (fun x =>
      flatName? env (resolveLetArg o.ctx x) == some `LeanIn.Runtime.PinnedConn.route) &&
    o.args.any (fun x =>
      match stripMData (resolveLetArg o.ctx x) with
      | .lam _ _ b _ => hasApp env connectionBody b
      | other => hasApp env connectionBody other)

private def hasConnectPinnedRunBody (env : Environment) (connectionBody : Name)
    (e : Expr) : Bool :=
  (appOccs env e []).any fun o =>
    o.head == `LeanIn.Runtime.connectPinned &&
    o.args.any fun a =>
      hasRouteRunToConnectionBody env connectionBody (resolveLetArg o.ctx a)

private def inductCtors (env : Environment) (entries : List (Name × ConstantInfo))
    (name : Name) : List Name :=
  match memberInfo? entries name [] with
  | some (_, .inductInfo iv) => iv.ctors.map userName
  | _ =>
    match env.find? name with
    | some (.inductInfo iv) => iv.ctors.map userName
    | _ => []

private def isBranchTerm (a : Expr) : Bool :=
  match stripMData a with
  | .lam _ _ _ _ => true
  | _ => false

private def branchArgsDistinct (opts : List (Option Expr)) : Bool :=
  match opts with
  | [] => false
  | some a :: rest =>
    let restOk := rest.all fun x => match x with
      | some b => a != b
      | none => false
    let tailOk := rest.all fun
      | some b => match stripMData b with
        | .lam _ _ _ _ => true
        | _ => false
      | none => false
    restOk && tailOk && match rest with
      | [] => true
      | _ =>
        let rec check (xs : List (Option Expr)) : Bool :=
          match xs with
          | [] => true
          | some b :: ys =>
            let ysOk := ys.all fun y => match y with
              | some c => b != c
              | none => false
            check ys && ysOk
          | none :: _ => false
        check rest
  | none :: _ => false

private def eliminatorBranchesCheck (env : Environment) (label : String)
    (value? : Option Expr) (elimHead : Name) (ctorOrder : List Name)
    (branchIndices : List Nat) : Bool × String :=
  let elimDisp := dispName elimHead
  match value? with
  | none => (false, s!"{label}(value-elim)->{elimDisp}=missing-member-or-value")
  | some v =>
    let occs := (appOccs env v []).filter fun o => o.head == elimHead
    let branchDetail (o : AppOcc) : List (Bool × String) :=
      (ctorOrder.zip branchIndices).zipIdx.map fun ((ctor, idx), k) =>
        let present := match o.args[idx]? with
          | some a => isBranchTerm a
          | none => false
        (present,
          s!"ctor{k}({shortName ctor})->branch{idx}=" ++
            (if present then "found" else "missing"))
    let occResult (o : AppOcc) : Bool × String :=
      let details := branchDetail o
      let opts := branchIndices.map fun idx => o.args[idx]?
      let presentOk := details.all fun d => d.1
      let distinctOk := branchArgsDistinct opts
      let ok := presentOk && distinctOk
      (ok,
        s!"{label}(value-elim)->{elimDisp}[" ++
          String.intercalate "," (details.map fun d => d.2) ++
          s!";distinct={distinctOk}]")
    match occs.find? (fun o => (occResult o).1) with
    | some o => occResult o
    | none =>
      match occs.head? with
      | some o => occResult o
      | none =>
        (false, s!"{label}(value-elim)->{elimDisp}=missing-app")

private def stepBodyMember? (entries : List (Name × ConstantInfo)) (root : Name) :
    Option (Expr × String) :=
  match memberInfo? entries root ["step"] with
  | none => none
  | some (_, info) =>
    if kindTag info == "opaque" then
      match memberInfo? entries root ["step", "_unsafe_rec"] with
      | some (_, recInfo) =>
        match recInfo.value? true with
        | some v => some (v, s!"{dispName root}.step._unsafe_rec")
        | none => none
      | none => none
    else
      match info.value? true with
      | some v => some (v, s!"{dispName root}.step")
      | none => none

private def valueAppCheck (label : String) (env : Environment) (value? : Option Expr)
    (target : Name) : Bool × String :=
  match value? with
  | none => (false, s!"{label}(value-app)->{dispName target}=missing-body")
  | some v =>
    let ok := hasApp env target v
    (ok, s!"{label}(value-app)->{dispName target}=" ++ (if ok then "found" else "missing"))

private def memberTypeRefCheck (label : String) (entries : List (Name × ConstantInfo))
    (root : Name) (ref : Name) : Bool × String :=
  match memberInfo? entries root [] with
  | none => (false, s!"{label}(type-ref)->{dispName ref}=missing-declaration")
  | some (_, info) =>
    let found := (constantTypeRefs info).contains ref
    (found, s!"{label}(type-ref)->{dispName ref}=" ++ (if found then "found" else "missing"))

private def memberValueRefCheck (label : String) (entries : List (Name × ConstantInfo))
    (root : Name) (ref : Name) : Bool × String :=
  match memberInfo? entries root [] with
  | none => (false, s!"{label}(value-ref)->{dispName ref}=missing-declaration")
  | some (_, info) =>
    let found := (constantValueRefs info).contains ref
    (found, s!"{label}(value-ref)->{dispName ref}=" ++ (if found then "found" else "missing"))

private def memberValueRefAbsentCheck (label : String) (entries : List (Name × ConstantInfo))
    (root : Name) (forbidden : List Name) : Bool × String :=
  match memberInfo? entries root [] with
  | none => (false, s!"{label}=missing-declaration")
  | some (_, info) =>
    let refs := constantValueRefs info
    let present := forbidden.filter fun ref => refs.contains ref
    let ok := present.isEmpty
    (ok, s!"{label}(value-refs-absent:" ++
      String.intercalate "," (forbidden.map fun ref => s!"{dispName ref}") ++ ")=" ++
      (if ok then "absent" else
        s!"present({String.intercalate "," (present.map dispName)})"))

private def generatedMatchHelperNames (entries : List (Name × ConstantInfo))
    (root : Name) : List Name :=
  let rootComps := userComponents root
  entries.filterMap fun (n, _) =>
    let cs := userComponents n
    if cs.length == rootComps.length + 1 && componentsPrefix rootComps cs then
      match cs.reverse with
      | last :: _ => if last.startsWith "match_" then some (userName n) else none
      | [] => none
    else
      none

private def asyncFamilyDeclChecks (entries : List (Name × ConstantInfo))
    (root : Name) (label : String) : List (Bool × String) :=
  let step := memberKindValueCheck s!"{label}.step" entries root ["step"]
    ["defn", "opaque"] true
  let stepUnsafe :=
    match memberInfo? entries root ["step"] with
    | some (_, info) =>
      if kindTag info == "opaque" then
        [ memberKindValueCheck s!"{label}.step._unsafe_rec" entries root
            ["step", "_unsafe_rec"] ["defn"] true ]
      else []
    | none => []
  [ memberKindValueCheck label entries root [] ["defn"] true,
    memberInductCheck s!"{label}.St" entries root ["St"] true,
    step ]
  ++ stepUnsafe
  ++ [ memberKindValueCheck s!"{label}.run" entries root ["run"] ["defn"] true ]

private def retiredComponents : List String :=
  ["bridgeWriter", "WriterQueue", "BridgeCommand", "ownerIO", "pinnedAsync",
    "pinnedIO", "bridgeEpisodeBody", "ownerLoop", "readLoop"]

private def distinct (xs : List String) : List String :=
  xs.foldl (fun acc x => if acc.contains x then acc else acc ++ [x]) []

private def kindBreakdown (entries : List (Name × ConstantInfo)) : String :=
  let kinds := ["defn", "opaque", "induct", "ctor", "rec", "thm", "axiom", "quot"]
  let parts := kinds.filterMap fun k =>
    let n := (entries.filter fun (_, info) => kindTag info == k).length
    if n == 0 then none else some s!"{k}={n}"
  if parts.isEmpty then "none" else String.intercalate "," parts

private def familyDirectCheck (entries : List (Name × ConstantInfo))
    (root : Name) (expectedSuffixes : List String) : Bool × String :=
  let rootComps := userComponents root
  let rootPath := userNamePath root
  let directEntries := entries.filter fun (n, _) =>
    let cs := userComponents n
    (cs == rootComps) ||
      (cs.length == rootComps.length + 1 && componentsPrefix rootComps cs)
  let deepEntries := entries.filter fun (n, _) =>
    let cs := userComponents n
    componentsPrefix rootComps cs && cs.length > rootComps.length + 1
  let directPaths := directEntries.map fun (n, _) => userNamePath n
  let expectedPaths := rootPath :: expectedSuffixes.map fun s => s!"{rootPath}.{s}"
  let unexpected := directPaths.filter fun p => !expectedPaths.contains p
  let missing := expectedPaths.filter fun p => !directPaths.contains p
  let deepDesc := s!"deep={deepEntries.length}" ++
    (if deepEntries.isEmpty then "" else s!"({kindBreakdown deepEntries})")
  if unexpected.isEmpty && missing.isEmpty then
    (true, s!"{rootPath}.direct-members=exact({expectedPaths.length},{deepDesc})")
  else
    let parts :=
      (unexpected.map fun p => s!"unexpected-direct-member={p}") ++
      (missing.map fun p => s!"missing-direct-member={p}") ++
      [deepDesc]
    (false, s!"{rootPath}.direct-members=" ++ String.intercalate "," parts)

private def requireWsMachineDeclarations (env : Environment) : CommandElabM Unit := do
  let entries := moduleEntries env `NatsTransport.LeanIn.Dispatch
  let required : List (Name × String) :=
    [ (`Nats.Transport.LeanIn.WorkerEngine.Client.wsConnectionBody, "wsConnectionBody"),
      (`Nats.Transport.LeanIn.WorkerEngine.Client.wsConnectionReader, "wsConnectionReader"),
      (`Nats.Transport.LeanIn.WorkerEngine.Channel.setupWebSocketChannel,
        "setupWebSocketChannel") ]
  let missing := required.filterMap fun (root, label) =>
    if (memberInfo? entries root []).isSome then none else some label
  if !missing.isEmpty then
    throwError s!"compiled-loop: the elaborated NatsTransport.LeanIn.Dispatch \
environment lacks required ws/wss machine declarations: {String.intercalate ", " missing}"

private def relationRows (env : Environment) :
    String × List (String × Bool × String) :=
  match env.getModuleIdx? `NatsTransport.LeanIn.Dispatch with
  | none =>
    ("module NatsTransport.LeanIn.Dispatch is not present in the elaborated environment", [])
  | some _ =>
    let entries := moduleEntries env `NatsTransport.LeanIn.Dispatch
    if entries.isEmpty then
      ("module NatsTransport.LeanIn.Dispatch has no elaborated constants", [])
    else
      let wholeTypeRefs := entriesTypeRefs entries
      let wholeValueRefs := entriesValueRefs entries

      let connectionBody := `Nats.Transport.LeanIn.WorkerEngine.Client.connectionBody
      let connectionReader := `Nats.Transport.LeanIn.WorkerEngine.Client.connectionReader
      let carrierRecv := `Nats.Transport.LeanIn.WorkerEngine.carrierRecv
      let carrierSend := `Nats.Transport.LeanIn.WorkerEngine.carrierSend
      let bridgeTransport := `Nats.Transport.LeanIn.WorkerEngine.bridgeTransport
      let bridgeSendAll := `Nats.Transport.LeanIn.WorkerEngine.bridgeSendAll
      let carrierRecvOp := `Nats.Transport.LeanIn.WorkerEngine.carrierRecvOp
      let carrierSendOp := `Nats.Transport.LeanIn.WorkerEngine.carrierSendOp
      let runEpisode := `Nats.Transport.LeanIn.WorkerEngine.Client.runEpisode
      let runReplacementEpisode :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.runReplacementEpisode
      let clientDriverLoop := `Nats.Transport.LeanIn.WorkerEngine.Client.clientDriverLoop
      let wsConnectionBody :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.wsConnectionBody
      let wsConnectionReader :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.wsConnectionReader
      let readerTurn := `Nats.Transport.LeanIn.WorkerEngine.Client.readerTurn
      let readChannelChunk := `Nats.Transport.LeanIn.WorkerEngine.readChannelChunk
      let setupEpisodeChannel :=
        `Nats.Transport.LeanIn.WorkerEngine.Channel.setupEpisodeChannel
      let setupWebSocketChannel :=
        `Nats.Transport.LeanIn.WorkerEngine.Channel.setupWebSocketChannel
      let channelAbort := `Nats.Transport.LeanIn.WorkerEngine.Channel.abort
      let readTlsPreface := `Nats.Transport.LeanIn.WorkerEngine.Channel.readTlsPreface
      let channelRead? := `Nats.Transport.LeanIn.WorkerEngine.Channel.read?
      let channelWrite := `Nats.Transport.LeanIn.WorkerEngine.Channel.write
      let channelClose := `Nats.Transport.LeanIn.WorkerEngine.Channel.close
      let channelMkTcp := `Nats.Transport.LeanIn.WorkerEngine.Channel.mkTcp
      let channelMkTls := `Nats.Transport.LeanIn.WorkerEngine.Channel.mkTls
      let channelMkWs := `Nats.Transport.LeanIn.WorkerEngine.Channel.mkWs
      let channelMkWss := `Nats.Transport.LeanIn.WorkerEngine.Channel.mkWss
      let dispatchRoute := `Nats.Transport.LeanIn.WorkerEngine.DispatchRoute
      let dispatchRouteCapture :=
        `Nats.Transport.LeanIn.WorkerEngine.DispatchRoute.capture
      let taskAsyncSpawn := `LeanIn.Task.Async.spawn
      let machineAwaitOp := `LeanIn.Async.Machine.awaitOp
      let bridge := `Nats.Transport.LeanIn.WorkerEngine.Bridge
      let recoveryDriver := `Nats.Transport.LeanIn.WorkerEngine.recoveryDriver
      let completeReplacement := `Nats.Transport.LeanIn.WorkerEngine.completeReplacement
      let attemptFailedNow := `Nats.Transport.LeanIn.WorkerEngine.attemptFailedNow
      let completeTerminal := `Nats.Transport.LeanIn.WorkerEngine.completeTerminal
      let episodeRunBodyCompleted :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.EpisodeRun.bodyCompleted
      let episodeRunSetupFailed :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.EpisodeRun.setupFailed
      let episodeRunCases :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.EpisodeRun.casesOn
      let connectionReaderSpawn :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.connectionReader.spawnWithAbort
      let wsConnectionReaderSpawn :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.wsConnectionReader.spawnWithAbort
      let runReplacementMatch6 :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.runReplacementEpisode.match_6
      let driverUnsafeRec :=
        `Nats.Transport.LeanIn.WorkerEngine.Client.clientDriverLoop._unsafe_rec
      let recvAsync := `LeanIn.Runtime.PinnedConn.recvAsync
      let awaitEagerRecvAsync := `LeanIn.Runtime.PinnedConn.awaitEagerRecvAsync
      let sendAsync := `LeanIn.Runtime.PinnedConn.sendAsync
      let awaitLeaf := `LeanIn.Runtime.PinnedConn.awaitLeaf
      let sendAll := `LeanIn.Runtime.PinnedConn.sendAll
      let routeAwaitOp := `LeanIn.Runtime.PinnedConnRoute.awaitOp
      let connectPinned := `LeanIn.Runtime.connectPinned
      let pinnedBodyExit := `LeanIn.Runtime.PinnedBodyExit
      let pinnedBodyExitCases := `LeanIn.Runtime.PinnedBodyExit.casesOn
      let readPrefaceOn := `Nats.Transport.LeanIn.Tls.readPrefaceOn
      let tlsStartOn := `Nats.Transport.LeanIn.Tls.startOn
      let streamTransport := `Nats.Transport.LeanIn.Tls.Stream.transport
      let websocketConfig := `Nats.Transport.LeanIn.WebSocket.Config
      let websocketConnect := `Nats.Transport.LeanIn.WebSocket.connect
      let websocketReadWith := `Nats.Transport.LeanIn.WebSocket.readWith?
      let channelConnect := `Nats.Transport.LeanIn.Channel.connect
      let pinnedClientTransport := `LeanIn.Net.Tcp.PinnedClient.transport
      let executor := `LeanIn.Runtime.Executor
      let taskAsync := `LeanIn.Task.Async
      let episodeRun := `Nats.Transport.LeanIn.WorkerEngine.Client.EpisodeRun
      let optionNone := `Option.none
      let optionSome := `Option.some

      let connectionBodyBody := stepBodyMember? entries connectionBody
      let wsConnectionBodyBody := stepBodyMember? entries wsConnectionBody
      let wsConnectionReaderBody := stepBodyMember? entries wsConnectionReader
      let carrierRecvBody := stepBodyMember? entries carrierRecv
      let carrierSendBody := stepBodyMember? entries carrierSend

      let r1Checks : List (Bool × String) :=
        let decls := asyncFamilyDeclChecks entries connectionBody "connectionBody"
          ++ asyncFamilyDeclChecks entries connectionReader "connectionReader"
          ++ asyncFamilyDeclChecks entries wsConnectionBody "wsConnectionBody"
          ++ asyncFamilyDeclChecks entries wsConnectionReader "wsConnectionReader"
          ++ [ memberKindValueCheck "runEpisode" entries runEpisode [] ["defn"] true,
               memberTypeRefCheck "runEpisode" entries runEpisode executor,
               memberTypeRefCheck "runEpisode" entries runEpisode taskAsync,
               memberTypeRefCheck "runEpisode" entries runEpisode episodeRun,
               memberTypeRefCheck "wsConnectionBody" entries wsConnectionBody dispatchRoute,
               memberTypeRefCheck "wsConnectionReader" entries wsConnectionReader dispatchRoute ]
        let bodyCheck :=
          match connectionBodyBody with
          | some (v, name) =>
            let ok := hasApp env connectionReaderSpawn v
            (ok, s!"{name}(value-app)->{dispName connectionReaderSpawn}=" ++
              (if ok then "found" else "missing"))
          | none => (false, "connectionBody.step(value-app)->connectionReader.spawn=missing-body")
        let wsBodySpawnCheck :=
          match wsConnectionBodyBody with
          | some (v, name) =>
            let ok := hasApp env wsConnectionReaderSpawn v
            (ok, s!"{name}(value-app)->{dispName wsConnectionReaderSpawn}=" ++
              (if ok then "found" else "missing"))
          | none => (false, "wsConnectionBody.step(value-app)->wsConnectionReader.spawn=missing-body")
        let wsBodySetupCheck :=
          match wsConnectionBodyBody with
          | some (v, name) =>
            let ok := hasApp env setupWebSocketChannel v
            (ok, s!"{name}(value-app)->{dispName setupWebSocketChannel}=" ++
              (if ok then "found" else "missing"))
          | none => (false, "wsConnectionBody.step(value-app)->setupWebSocketChannel=missing-body")
        let wsReaderCheck :=
          match wsConnectionReaderBody with
          | some (v, name) =>
            let awaitOk := hasApp env machineAwaitOp v
            let turnOk := hasApp env readerTurn v
            (awaitOk && turnOk,
              s!"{name}(value-app)->{dispName machineAwaitOp}=" ++
                (if awaitOk then "found" else "missing") ++
                s!", {name}(value-app)->{dispName readerTurn}=" ++
                (if turnOk then "found" else "missing"))
          | none => (false, "wsConnectionReader.step(value-app)->Machine.awaitOp/readerTurn=missing-body")
        let runCheck :=
          match memberInfo? entries runEpisode [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let ok := hasConnectPinnedRunBody env connectionBody v
              (ok, "runEpisode(value)->connectPinned(body=run(route,fun->connectionBody))=" ++
                (if ok then "found" else "missing"))
            | none => (false, "runEpisode(value)->connectPinned(body=run(route,fun->connectionBody))=missing-value")
          | none => (false, "runEpisode(value)->connectPinned(body=run(route,fun->connectionBody))=missing-declaration")
        let runWsSpawnCheck :=
          match memberInfo? entries runEpisode [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let spawnOk := hasAppWithArgHead env taskAsyncSpawn wsConnectionBody v
              let routeOk := (constantValueRefs info).contains dispatchRouteCapture
              let noPinnedOk := !hasConnectPinnedRunBody env wsConnectionBody v
              (spawnOk && routeOk && noPinnedOk,
                s!"runEpisode(value-app)->{dispName taskAsyncSpawn}(arg={dispName wsConnectionBody})=" ++
                  (if spawnOk then "found" else "missing") ++
                  s!", runEpisode(value-ref)->{dispName dispatchRouteCapture}=" ++
                  (if routeOk then "found" else "missing") ++
                  s!", runEpisode(value)->connectPinned(body=wsConnectionBody)=" ++
                  (if noPinnedOk then "absent" else "present"))
            | none => (false, "runEpisode(value)->wsConnectionBody.spawn=missing-value")
          | none => (false, "runEpisode(value)->wsConnectionBody.spawn=missing-declaration")
        decls ++ [ bodyCheck, wsBodySpawnCheck, wsBodySetupCheck, wsReaderCheck,
                   runCheck, runWsSpawnCheck ]

      let r2Checks : List (Bool × String) :=
        let decls := asyncFamilyDeclChecks entries carrierRecv "carrierRecv"
          ++ asyncFamilyDeclChecks entries carrierSend "carrierSend"
        let recvCheck :=
          match carrierRecvBody with
          | some (v, name) =>
            let ok := hasApp env awaitEagerRecvAsync v
            (ok, s!"{name}(value-app)->{dispName awaitEagerRecvAsync}=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"carrierRecv.step(value-app)->{dispName awaitEagerRecvAsync}=missing-body")
        let sendCheck :=
          match carrierSendBody with
          | some (v, name) =>
            let ok := hasAppWithArgHeadIndex env routeAwaitOp 3 sendAsync v
            (ok, s!"{name}(value-app)->{dispName routeAwaitOp}(op-arg={dispName sendAsync})=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"carrierSend.step._unsafe_rec(value-app)->{dispName routeAwaitOp}(op-arg={dispName sendAsync})=missing-body")
        decls ++ [ recvCheck, sendCheck ]

      let r3Checks : List (Bool × String) :=
        let decls :=
          [ memberKindValueCheck "bridgeTransport" entries bridgeTransport [] ["defn"] true,
            memberKindValueCheck "bridgeSendAll" entries bridgeSendAll [] ["defn"] true,
            memberKindValueCheck "carrierRecvOp" entries carrierRecvOp [] ["defn"] true,
            memberKindValueCheck "carrierSendOp" entries carrierSendOp [] ["defn"] true ]
        let bridgeChecks :=
          match memberInfo? entries bridgeTransport [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let recvOk := hasTransportFieldLink env 1 carrierRecvOp v
              let sendOk := hasTransportFieldLink env 2 bridgeSendAll v
              [ (recvOk, "bridgeTransport(value-field:recv)->" ++ dispName carrierRecvOp ++ "=" ++
                  (if recvOk then "found" else "missing")),
                (sendOk, "bridgeTransport(value-field:sendAll)->" ++ dispName bridgeSendAll ++ "=" ++
                  (if sendOk then "found" else "missing")) ]
            | none =>
              [ (false, s!"bridgeTransport(value-field:recv)->{dispName carrierRecvOp}=missing-value"),
                (false, s!"bridgeTransport(value-field:sendAll)->{dispName bridgeSendAll}=missing-value") ]
          | none =>
            [ (false, s!"bridgeTransport(value-field:recv)->{dispName carrierRecvOp}=missing-declaration"),
              (false, s!"bridgeTransport(value-field:sendAll)->{dispName bridgeSendAll}=missing-declaration") ]
        let sendAllCheck :=
          match memberInfo? entries bridgeSendAll [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let ok := hasApp env carrierSendOp v
              (ok, s!"bridgeSendAll(value-app)->{dispName carrierSendOp}=" ++
                (if ok then "found" else "missing"))
            | none => (false, s!"bridgeSendAll(value-app)->{dispName carrierSendOp}=missing-value")
          | none => (false, s!"bridgeSendAll(value-app)->{dispName carrierSendOp}=missing-declaration")
        let recvOpCheck :=
          match memberInfo? entries carrierRecvOp [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let ok := hasApp env carrierRecv v
              (ok, s!"carrierRecvOp(value-app)->{dispName carrierRecv}=" ++
                (if ok then "found" else "missing"))
            | none => (false, s!"carrierRecvOp(value-app)->{dispName carrierRecv}=missing-value")
          | none => (false, s!"carrierRecvOp(value-app)->{dispName carrierRecv}=missing-declaration")
        let sendOpCheck :=
          match memberInfo? entries carrierSendOp [] with
          | some (_, info) =>
            match info.value? true with
            | some v =>
              let ok := hasApp env carrierSend v
              (ok, s!"carrierSendOp(value-app)->{dispName carrierSend}=" ++
                (if ok then "found" else "missing"))
            | none => (false, s!"carrierSendOp(value-app)->{dispName carrierSend}=missing-value")
          | none => (false, s!"carrierSendOp(value-app)->{dispName carrierSend}=missing-declaration")
        decls ++ bridgeChecks ++ [ sendAllCheck, recvOpCheck, sendOpCheck ]

      let retiredDeclHits : List String :=
        entries.foldl (fun acc (n, _) =>
          let cs := userComponents n
          match retiredComponents.find? (fun r => cs.contains r) with
          | some r => acc ++ [r]
          | none => acc) []
      let retiredTypeHits : List Name :=
        wholeTypeRefs.filter fun r =>
          let cs := userComponents r
          retiredComponents.any fun rc => cs.contains rc
      let retiredValueHits : List Name :=
        wholeValueRefs.filter fun r =>
          let cs := userComponents r
          retiredComponents.any fun rc => cs.contains rc
      let extTypeCount (t : Name) :=
        (entries.filter fun (_, info) => (constantTypeRefs info).contains t).length
      let extValueCount (t : Name) :=
        (entries.filter fun (_, info) => (constantValueRefs info).contains t).length
      let retiredTypeComponents := distinct (retiredTypeHits.map fun r =>
        let cs := userComponents r
        retiredComponents.find? (fun rc => cs.contains rc) |>.getD "")
      let retiredValueComponents := distinct (retiredValueHits.map fun r =>
        let cs := userComponents r
        retiredComponents.find? (fun rc => cs.contains rc) |>.getD "")
      let r4Checks : List (Bool × String) :=
        let declNames := distinct retiredDeclHits
        [ (retiredDeclHits.isEmpty,
            s!"retired-declarations={retiredDeclHits.length}" ++
              (if retiredDeclHits.isEmpty then ""
               else s!"(components={declNames})")),
          (extTypeCount awaitLeaf == 0,
            s!"awaitLeaf(type-refs)={extTypeCount awaitLeaf}"),
          (extValueCount awaitLeaf == 0,
            s!"awaitLeaf(value-refs)={extValueCount awaitLeaf}"),
          (extTypeCount sendAll == 0,
            s!"sendAll(type-refs)={extTypeCount sendAll}"),
          (extValueCount sendAll == 0,
            s!"sendAll(value-refs)={extValueCount sendAll}"),
          (retiredTypeHits.isEmpty,
            s!"retired-local-type-refs={retiredTypeHits.length}" ++
              (if retiredTypeHits.isEmpty then ""
               else s!"(components={retiredTypeComponents})")),
          (retiredValueHits.isEmpty,
            s!"retired-local-value-refs={retiredValueHits.length}" ++
              (if retiredValueHits.isEmpty then ""
               else s!"(components={retiredValueComponents})")) ]

      let r5Checks : List (Bool × String) :=
        let refCheck (target : Name) : Bool × String :=
          let found := wholeValueRefs.contains target
          (found, s!"whole-module(value-ref)->{dispName target}=" ++
            (if found then "found" else "missing"))
        let refTypeCheck (target : Name) : Bool × String :=
          let found := wholeTypeRefs.contains target
          (found, s!"whole-module(type-ref)->{dispName target}=" ++
            (if found then "found" else "missing"))
        [ memberInductCheck "Bridge" entries bridge [] false,
          memberKindValueCheck "bridgeTransport" entries bridgeTransport [] ["defn", "opaque"] true,
          memberKindValueCheck "recoveryDriver" entries recoveryDriver [] ["defn", "opaque"] true,
          memberKindValueCheck "completeReplacement" entries completeReplacement [] ["defn", "opaque"] true,
          refCheck connectPinned,
          refCheck readPrefaceOn,
          refCheck tlsStartOn,
          refCheck websocketConnect,
          refCheck streamTransport,
          refCheck setupWebSocketChannel,
          refCheck wsConnectionBody,
          refCheck wsConnectionReaderSpawn,
          refCheck channelAbort,
          refCheck taskAsyncSpawn,
          refCheck machineAwaitOp,
          refCheck readerTurn,
          refCheck readChannelChunk,
          refCheck websocketReadWith,
          refCheck websocketConfig,
          refTypeCheck dispatchRoute ]

      let r6Checks : List (Bool × String) :=
        let decls :=
          [ memberKindValueCheck "runEpisode" entries runEpisode [] ["defn"] true,
            memberKindValueCheck "runReplacementEpisode" entries runReplacementEpisode [] ["defn"] true,
            memberKindValueCheck "clientDriverLoop" entries clientDriverLoop [] ["defn", "opaque"] true,
            memberKindValueCheck "clientDriverLoop._unsafe_rec" entries clientDriverLoop
              ["_unsafe_rec"] ["defn"] true ]
        let runEpisodeValue := (memberInfo? entries runEpisode []).bind fun (_, info) => info.value? true
        let branchCheck (o : AppOcc) (idx : Nat) (desc : String)
            (pred : Expr → Bool) : Bool × String :=
          let ok := match o.args[idx]? with
            | some a => pred a
            | none => false
          (ok, s!"{desc}=" ++ (if ok then "found" else "missing"))
        let branchResults (o : AppOcc) : List (Bool × String) :=
          [ branchCheck o 2 s!"error->{dispName episodeRunSetupFailed}"
              fun a => hasApp env episodeRunSetupFailed a,
            branchCheck o 3 s!"done->{dispName episodeRunBodyCompleted}(none)"
              fun a => hasAppWithArgHead env episodeRunBodyCompleted optionNone a,
            branchCheck o 4 s!"lost->{dispName episodeRunBodyCompleted}(some)"
              fun a => hasAppWithArgHead env episodeRunBodyCompleted optionSome a ]
        let runEpisodeMatchCandidates := generatedMatchHelperNames entries runEpisode
        let helperHasPinnedExit (candidate : Name) : Bool :=
          match (memberInfo? entries candidate []).bind fun (_, info) => info.value? true with
          | some value => hasApp env pinnedBodyExitCases value
          | none => false
        let chosenMatch : Option (Name × AppOcc) :=
          match runEpisodeValue with
          | none => none
          | some v =>
            let withCandidate := (appOccs env v []).filterMap fun o =>
              if runEpisodeMatchCandidates.contains o.head then some (o.head, o) else none
            match withCandidate.find? (fun (_, o) => (branchResults o).all (fun r => r.1)) with
            | some choice => some choice
            | none =>
              match withCandidate.find? (fun (candidate, _) => helperHasPinnedExit candidate) with
              | some choice => some choice
              | none => withCandidate.head?
        let match9Label :=
          match chosenMatch with
          | some (candidate, _) => dispName candidate
          | none => "runEpisode.match_*"
        let match9Check : Bool × String :=
          match chosenMatch with
          | some (candidate, o) =>
            let rs := branchResults o
            (rs.all fun r => r.1,
              s!"runEpisode(value-app)->{dispName candidate}[" ++
                String.intercalate "," (rs.map fun r => r.2) ++ "]")
          | none =>
            (false, "runEpisode(value-app)->runEpisode.match_*[error->EpisodeRun.setupFailed=missing,done->EpisodeRun.bodyCompleted(none)=missing,lost->EpisodeRun.bodyCompleted(some)=missing]=missing-app")
        let runEpisodeChecks : List (Bool × String) :=
          [ valueAppCheck "runEpisode" env runEpisodeValue connectPinned, match9Check ]
        let match9Value :=
          match chosenMatch with
          | some (candidate, _) =>
            (memberInfo? entries candidate []).bind fun (_, info) => info.value? true
          | none => none
        let pinnedCtorOrder := inductCtors env entries pinnedBodyExit
        let match9Elim :=
          eliminatorBranchesCheck env match9Label match9Value
            pinnedBodyExitCases pinnedCtorOrder [3, 4]
        let runReplacementValue :=
          (memberInfo? entries runReplacementEpisode []).bind fun (_, info) => info.value? true
        let runReplacementChecks : List (Bool × String) :=
          let callChecks :=
            [ valueAppCheck "runReplacementEpisode" env runReplacementValue runEpisode,
              valueAppCheck "runReplacementEpisode" env runReplacementValue recoveryDriver ]
          let match6Check :=
            match runReplacementValue with
            | none => (false, "runReplacementEpisode(value-app)->runReplacementEpisode.match_6[setupFailed->attemptFailedNow=missing,bodyCompleted->completeTerminal=missing]")
            | some v =>
              let occs := (appOccs env v []).filter fun o => o.head == runReplacementMatch6
              let branchCheck (o : AppOcc) (idx : Nat) (desc : String)
                  (pred : Expr → Bool) : Bool × String :=
                let ok := match o.args[idx]? with
                  | some a => pred a
                  | none => false
                (ok, s!"{desc}=" ++ (if ok then "found" else "missing"))
              let branchResults (o : AppOcc) : List (Bool × String) :=
                [ branchCheck o 2 s!"setupFailed->{dispName attemptFailedNow}"
                    fun a => hasApp env attemptFailedNow a,
                  branchCheck o 3 s!"bodyCompleted->{dispName completeTerminal}"
                    fun a => hasApp env completeTerminal a ]
              let occResult (o : AppOcc) : Bool × String :=
                let rs := branchResults o
                (rs.all fun r => r.1,
                  "runReplacementEpisode(value-app)->runReplacementEpisode.match_6[" ++
                    String.intercalate "," (rs.map fun r => r.2) ++ "]")
              match occs.find? (fun o => (occResult o).1) with
              | some o => occResult o
              | none =>
                match occs.head? with
                | some o => occResult o
                | none => (false, "runReplacementEpisode(value-app)->runReplacementEpisode.match_6=missing-app")
          callChecks ++ [ match6Check ]
        let match6Value :=
          (memberInfo? entries runReplacementEpisode ["match_6"]).bind fun (_, info) =>
            info.value? true
        let episodeCtorOrder := inductCtors env entries episodeRun
        let match6Elim :=
          eliminatorBranchesCheck env "runReplacementEpisode.match_6" match6Value
            episodeRunCases episodeCtorOrder [2, 3]
        let driverValue :=
          (memberInfo? entries clientDriverLoop ["_unsafe_rec"]).bind fun (_, info) =>
            info.value? true
        let driverChecks : List (Bool × String) :=
          [ valueAppCheck "clientDriverLoop._unsafe_rec" env driverValue runReplacementEpisode,
            valueAppCheck "clientDriverLoop._unsafe_rec" env driverValue driverUnsafeRec ]
        decls ++ runEpisodeChecks ++ [ match9Elim ] ++
          runReplacementChecks ++ [ match6Elim ] ++ driverChecks

      let r7Checks : List (Bool × String) :=
        let decls :=
          [ memberKindValueCheck "setupEpisodeChannel" entries setupEpisodeChannel [] ["defn"] true,
            memberKindValueCheck "setupWebSocketChannel" entries setupWebSocketChannel [] ["defn"] true,
            memberKindValueCheck "readTlsPreface" entries readTlsPreface [] ["defn"] true,
            memberKindValueCheck "Channel.read?" entries channelRead? [] ["defn"] true,
            memberKindValueCheck "Channel.write" entries channelWrite [] ["defn"] true,
            memberKindValueCheck "Channel.close" entries channelClose [] ["defn"] true,
            memberKindValueCheck "Channel.mkTcp" entries channelMkTcp [] ["defn"] true,
            memberKindValueCheck "Channel.mkTls" entries channelMkTls [] ["defn"] true,
            memberKindValueCheck "Channel.mkWs" entries channelMkWs [] ["defn"] true,
            memberKindValueCheck "Channel.mkWss" entries channelMkWss [] ["defn"] true ]
        let memberValue? (root : Name) : Option Expr :=
          (memberInfo? entries root []).bind fun (_, info) => info.value? true
        let bodyCheck :=
          match connectionBodyBody with
          | some (v, name) =>
            let ok := hasApp env setupEpisodeChannel v
            (ok, s!"{name}(value-app)->{dispName setupEpisodeChannel}=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"connectionBody.step._unsafe_rec(value-app)->{dispName setupEpisodeChannel}=missing-body")
        let wsBodySetupCheck :=
          match wsConnectionBodyBody with
          | some (v, name) =>
            let ok := hasApp env setupWebSocketChannel v
            (ok, s!"{name}(value-app)->{dispName setupWebSocketChannel}=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"wsConnectionBody.step._unsafe_rec(value-app)->{dispName setupWebSocketChannel}=missing-body")
        let wsBodyCloseCheck :=
          match wsConnectionBodyBody with
          | some (v, name) =>
            let abortOk := hasApp env channelAbort v
            let closeOk := hasApp env channelClose v
            (abortOk && closeOk,
              s!"{name}(value-app)->{dispName channelAbort}=" ++
                (if abortOk then "found" else "missing") ++
                s!", {name}(value-app)->{dispName channelClose}=" ++
                (if closeOk then "found" else "missing"))
          | none => (false, "wsConnectionBody.step(value-app)->Channel.abort/close=missing-body")
        let setupCheckParts (v : Expr) : List (Bool × String) :=
          let startOk := hasAppWithArgHeadIndex env tlsStartOn 1 bridgeTransport v
          let wsConnectAbsent := !hasApp env websocketConnect v
          let streamAbsent := !hasApp env streamTransport v
          let prefaceOk := hasApp env readTlsPreface v
          let mkTcpOk := hasApp env channelMkTcp v
          let mkTlsOk := hasApp env channelMkTls v
          let mkWsAbsent := !hasApp env channelMkWs v
          let mkWssAbsent := !hasApp env channelMkWss v
          [ (startOk, s!"setupEpisodeChannel(value-app)->{dispName tlsStartOn}(arg1={dispName bridgeTransport})=" ++ (if startOk then "found" else "missing")),
            (wsConnectAbsent, s!"setupEpisodeChannel(value-app)->{dispName websocketConnect}=" ++ (if wsConnectAbsent then "absent" else "present")),
            (streamAbsent, s!"setupEpisodeChannel(value-app)->{dispName streamTransport}=" ++ (if streamAbsent then "absent" else "present")),
            (prefaceOk, s!"setupEpisodeChannel(value-app)->{dispName readTlsPreface}=" ++ (if prefaceOk then "found" else "missing")),
            (mkTcpOk, s!"setupEpisodeChannel(value-app)->{dispName channelMkTcp}=" ++ (if mkTcpOk then "found" else "missing")),
            (mkTlsOk, s!"setupEpisodeChannel(value-app)->{dispName channelMkTls}=" ++ (if mkTlsOk then "found" else "missing")),
            (mkWsAbsent, s!"setupEpisodeChannel(value-app)->{dispName channelMkWs}=" ++ (if mkWsAbsent then "absent" else "present")),
            (mkWssAbsent, s!"setupEpisodeChannel(value-app)->{dispName channelMkWss}=" ++ (if mkWssAbsent then "absent" else "present")) ]
        let setupChecks :=
          match memberValue? setupEpisodeChannel with
          | some v => setupCheckParts v
          | none => setupCheckParts (mkConst `Unit)
        let wsSetupCheckParts (v : Expr) : List (Bool × String) :=
          let connectOk := hasApp env websocketConnect v
          let bridgeAbsent := !hasApp env bridgeTransport v
          let streamAbsent := !hasApp env streamTransport v
          let pinnedAbsent := !hasApp env connectPinned v
          let mkWsOk := hasApp env channelMkWs v
          let mkWssOk := hasApp env channelMkWss v
          [ (connectOk, s!"setupWebSocketChannel(value-app)->{dispName websocketConnect}=" ++ (if connectOk then "found" else "missing")),
            (bridgeAbsent, s!"setupWebSocketChannel(value-app)->{dispName bridgeTransport}=" ++ (if bridgeAbsent then "absent" else "present")),
            (streamAbsent, s!"setupWebSocketChannel(value-app)->{dispName streamTransport}=" ++ (if streamAbsent then "absent" else "present")),
            (pinnedAbsent, s!"setupWebSocketChannel(value-app)->{dispName connectPinned}=" ++ (if pinnedAbsent then "absent" else "present")),
            (mkWsOk, s!"setupWebSocketChannel(value-app)->{dispName channelMkWs}=" ++ (if mkWsOk then "found" else "missing")),
            (mkWssOk, s!"setupWebSocketChannel(value-app)->{dispName channelMkWss}=" ++ (if mkWssOk then "found" else "missing")) ]
        let wsSetupChecks :=
          match memberValue? setupWebSocketChannel with
          | some v => wsSetupCheckParts v
          | none => wsSetupCheckParts (mkConst `Unit)
        let wsSetupConfigRef :=
          memberValueRefCheck "setupWebSocketChannel" entries setupWebSocketChannel websocketConfig
        let prefaceCheck :=
          match memberValue? readTlsPreface with
          | some v =>
            let ok := hasAppWithArgHeadIndex env readPrefaceOn 1 bridgeTransport v
            (ok, s!"readTlsPreface(value-app)->{dispName readPrefaceOn}(arg1={dispName bridgeTransport})=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"readTlsPreface(value-app)->{dispName readPrefaceOn}(arg1={dispName bridgeTransport})=missing-value")
        let channelCheck (root : Name) (label : String) : Bool × String :=
          match memberValue? root with
          | some v =>
            let ok := hasApp env streamTransport v
            (ok, s!"{label}(value)->{dispName streamTransport}=" ++ (if ok then "found" else "missing"))
          | none => (false, s!"{label}(value)->{dispName streamTransport}=missing-value")
        let channelReadWsCheck :=
          match memberValue? channelRead? with
          | some v =>
            let ok := hasApp env websocketReadWith v
            (ok, s!"Channel.read?(value-app)->{dispName websocketReadWith}=" ++
              (if ok then "found" else "missing"))
          | none => (false, s!"Channel.read?(value-app)->{dispName websocketReadWith}=missing-value")
        let readerChainChecks :=
          [ valueAppCheck "readerTurn" env (memberValue? readerTurn) readChannelChunk,
            valueAppCheck "readChannelChunk" env (memberValue? readChannelChunk) channelRead? ]
        decls ++ [ bodyCheck, wsBodySetupCheck, wsBodyCloseCheck ] ++
          (if (memberInfo? entries setupEpisodeChannel []).isSome then setupChecks
           else setupChecks.map fun (_, d) => (false, d)) ++
          (if (memberInfo? entries setupWebSocketChannel []).isSome then wsSetupChecks
           else wsSetupChecks.map fun (_, d) => (false, d)) ++
          [ wsSetupConfigRef, prefaceCheck,
            channelCheck channelRead? "Channel.read?",
            channelReadWsCheck,
            channelCheck channelWrite "Channel.write",
            channelCheck channelClose "Channel.close" ] ++
          readerChainChecks

      let channelConnectDecls : List String :=
        entries.foldl (fun acc (n, _) =>
          if listHasSuffix ["Channel", "connect"] (userComponents n)
          then acc ++ [userNamePath n] else acc) []
      let channelConnectTypeCount := extTypeCount channelConnect
      let channelConnectValueCount := extValueCount channelConnect
      let pinnedClientTypeCount := extTypeCount pinnedClientTransport
      let pinnedClientValueCount := extValueCount pinnedClientTransport
      let r8Checks : List (Bool × String) :=
        [ (channelConnectDecls.isEmpty,
            s!"channel-connect-declarations={channelConnectDecls.length}" ++
              (if channelConnectDecls.isEmpty then ""
               else s!"(names={channelConnectDecls})")),
          (channelConnectTypeCount == 0 && channelConnectValueCount == 0,
            s!"channel-connect(type-refs={channelConnectTypeCount},value-refs={channelConnectValueCount})"),
          (pinnedClientTypeCount == 0 && pinnedClientValueCount == 0,
            s!"pinned-client-transport(type-refs={pinnedClientTypeCount},value-refs={pinnedClientValueCount})") ]

      let expectedDirectSuffixes : List String :=
        ["St", "step", "run", "runWithAbort", "spawnWithAbort",
          "spawnAwaitWithAbort", "spawn", "spawnAwait"]

      let asyncFamilyFullChecks (root : Name) (label : String) : List (Bool × String) :=
        let decls := asyncFamilyDeclChecks entries root label
        let siblings :=
          [ memberKindValueCheck s!"{label}.runWithAbort" entries root ["runWithAbort"] ["defn"] true,
            memberKindValueCheck s!"{label}.spawnWithAbort" entries root ["spawnWithAbort"] ["defn"] true,
            memberKindValueCheck s!"{label}.spawnAwaitWithAbort" entries root ["spawnAwaitWithAbort"] ["defn"] true,
            memberKindValueCheck s!"{label}.spawn" entries root ["spawn"] ["defn"] true,
            memberKindValueCheck s!"{label}.spawnAwait" entries root ["spawnAwait"] ["defn"] true ]
        let valueOfSuffix (suffix : List String) : Option Expr :=
          (memberInfo? entries root suffix).bind fun (_, info) => info.value? true
        let headCheck (memberLabel : String) (suffix : List String) (head : Name) : Bool × String :=
          let ok := match valueOfSuffix suffix with
            | some v => hasApp env head v
            | none => false
          (ok, s!"{memberLabel}(value-app)->{dispName head}=" ++
            (if ok then "found" else "missing"))
        let stepHead := root ++ `step
        let chain :=
          [ headCheck s!"{label}.run" ["run"] stepHead,
            headCheck s!"{label}.runWithAbort" ["runWithAbort"] stepHead,
            headCheck s!"{label}.spawnWithAbort" ["spawnWithAbort"] (root ++ `runWithAbort),
            headCheck s!"{label}.spawn" ["spawn"] (root ++ `spawnWithAbort),
            headCheck s!"{label}.spawnAwait" ["spawnAwait"] (root ++ `spawnAwaitWithAbort),
            headCheck label [] (root ++ `run) ]
        let direct := familyDirectCheck entries root expectedDirectSuffixes
        decls ++ siblings ++ chain ++ [ direct ]

      let r9Checks : List (Bool × String) :=
        asyncFamilyFullChecks carrierRecv "carrierRecv"
        ++ asyncFamilyFullChecks carrierSend "carrierSend"
        ++ asyncFamilyFullChecks connectionReader "connectionReader"
        ++ asyncFamilyFullChecks connectionBody "connectionBody"
        ++ asyncFamilyFullChecks wsConnectionReader "wsConnectionReader"
        ++ asyncFamilyFullChecks wsConnectionBody "wsConnectionBody"

      let controlNs : Name :=
        `NatsTransportLeanInTest.ContractDispatch.CompiledLoopControl
      let nsComps := userComponents controlNs
      let allEntries := env.constants.toList
      let controlEntries := allEntries.filter fun (n, _) =>
        componentsPrefix nsComps (userComponents n)
      let realDeclComps := nsComps ++ ["compiledLoopControlDeclaration"]
      let decoyDeclComps := nsComps ++ ["compiledLoopDecoyDeclaration"]
      let realDeclCount := (controlEntries.filter fun (n, _) =>
        userComponents n == realDeclComps).length
      let decoyDeclCount := (controlEntries.filter fun (n, _) =>
        userComponents n == decoyDeclComps).length
      let controlValueRefs := entriesValueRefs controlEntries
      let realReference := controlValueRefs.contains recvAsync
      let decoyTypeRefCount := (controlEntries.filter fun (_, info) =>
        (constantTypeRefs info).contains awaitLeaf).length
      let decoyValueRefCount := (controlEntries.filter fun (_, info) =>
        (constantValueRefs info).contains awaitLeaf).length
      let realDeclOk := realDeclCount == 1
      let decoyDeclOk := decoyDeclCount == 0
      let decoyRefOk := decoyTypeRefCount == 0 && decoyValueRefCount == 0
      let r10Checks : List (Bool × String) :=
        [ (realDeclOk,
            "real-declaration=" ++
              (if realDeclOk then "present" else s!"missing(count={realDeclCount})")),
          (decoyDeclOk,
            "decoy-declaration=" ++
              (if decoyDeclOk then "rejected" else s!"leaked(count={decoyDeclCount})")),
          (realReference,
            "real-reference(value-ref)=" ++ (if realReference then "present" else "missing")),
          (decoyRefOk,
            s!"decoy-reference(type-refs={decoyTypeRefCount},value-refs={decoyValueRefCount})"),
          (realDeclCount == 1,
            s!"duplicate-text-declaration-count={realDeclCount}") ]

      let rows :=
        [ relation "compiled-body-and-reader-present" r1Checks,
          relation "pinned-recv-send-compiled-await-present" r2Checks,
          relation "bridge-transport-uses-compiled-carriers-present" r3Checks,
          relation "writer-child-and-owner-awaitable-absent" r4Checks,
          relation "retained-artifact-controls-present" r5Checks,
          relation "typed-pinned-body-exit-consumed-by-retry-loop" r6Checks,
          relation "tls-compiled-loop-adapter-present" r7Checks,
          relation "channel-connect-and-pinned-client-transport-absent" r8Checks,
          relation "compiled-async-def-declarations-present" r9Checks,
          relation "decoy-controls-reject-comments-and-strings-present" r10Checks ]
      ("", rows)
private def stringLiteral (text : String) : String :=
  "\"" ++ String.join (text.toList.map fun char =>
    match char with
    | '"' => "\\\""
    | '\\' => "\\\\"
    | '\n' => "\\n"
    | '\r' => "\\r"
    | '\t' => "\\t"
    | other => String.singleton other) ++ "\""

private def dataDeclSources (setup : String)
    (relations : List (String × Bool × String)) : List String :=
  let rows := relations.map fun (name, holds, detail) =>
    "(" ++ stringLiteral name ++ ", " ++ (if holds then "true" else "false") ++ ", " ++
      stringLiteral detail ++ ")"
  [ "private def compiledLoopSetup : String := " ++ stringLiteral setup,
    "private def compiledLoopRelations : List (String × Bool × String) :=\n  [" ++
      String.intercalate ",\n   " rows ++ "]" ]

private def elabGeneratedDeclaration (source : String) : CommandElabM Unit := do
  let env ← getEnv
  match Parser.runParserCategory env `command source with
  | .error message =>
    throwError s!"compiled-loop literal data declaration could not be parsed: {message}"
  | .ok stx => elabCommand stx

elab "#compiledLoopArtifactData" : command => do
  let env ← getEnv
  requireWsMachineDeclarations env
  let (setup, relations) := relationRows env
  for source in dataDeclSources setup relations do
    elabGeneratedDeclaration source

end CompiledLoopInspection

#compiledLoopArtifactData

/-- The public dispatch error channel the pull take and ack operations return. -/
private abbrev PullError := Nats.Transport.LeanIn.Dispatch.Error

/-- The public pull take on the dispatch error channel. -/
private def pullTakeEAsync (subscription : PullSubscription) :
    Task.EAsync PullError (Option Nats.Msg) :=
  PullSubscription.take subscription

/-- The public pull ack on the dispatch error channel. -/
private def pullAckEAsync (subscription : PullSubscription) :
    Task.EAsync PullError Unit :=
  PullSubscription.ack subscription

/-! ## Observation lines -/

/-- One relation of the scenario's `Then`, as the driver observed it. -/
private structure Relation where
  name : String
  holds : Bool
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"EC|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Report a setup failure: the run never reached its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"EC|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Report a scenario's relations and its result line. -/
private def reportEc (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println relation.render
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"EC|result|PASS|{relations.length} relations"
  else
    IO.println s!"EC|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-! ## Parsed exit causes -/

/-- The `ExitCause` constructor one run returned, parsed by pattern match so the
relation is on the constructor and never on the error text. -/
private inductive ExitShape where
  | bodyEnded
  | connectionLost (message : String)
  | protocolFailure (reason : String)
  deriving Repr, BEq

/-- Parse the public `ExitCause` by constructor. -/
private def exitShape : ExitCause → ExitShape
  | .bodyEnded => .bodyEnded
  | .connectionLost error =>
    .connectionLost (match error with
      | .userError message => message
      | other => toString other)
  | .protocolFailure reason => .protocolFailure reason

/-- The constructor name of a parsed exit cause. -/
private def ExitShape.tag : ExitShape → String
  | .bodyEnded => "bodyEnded"
  | .connectionLost _ => "connectionLost"
  | .protocolFailure _ => "protocolFailure"

/-- Render a parsed exit cause for a relation detail. -/
private def ExitShape.render : ExitShape → String
  | .bodyEnded => "bodyEnded"
  | .connectionLost message => s!"connectionLost({message})"
  | .protocolFailure reason => s!"protocolFailure({reason})"

/-! ## The scripted loopback peer -/

/-- The server greeting the peer sends on every accepted connection. -/
private def peerInfoLine : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-dispatch-peer\"," ++
    "\"max_payload\":67108864}\r\n").toUTF8

/-- The handshake acknowledgement the peer answers a `PING` with. -/
private def peerPongLine : ByteArray := "PONG\r\n".toUTF8

/-- A controlled loopback peer for the dispatch episode. -/
private structure DispatchPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- Resolved by the driver when the first connection's peer may close. -/
  closeRelease : Task.Join Unit
  /-- The next accepted-connection id, assigned in accept order. -/
  nextCid : IO.Ref Nat

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def DispatchPeer.start : IO DispatchPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the loopback listener was bound to an IPv6 address")
  let closeRelease ← (Task.Join.new : IO (Task.Join Unit))
  let nextCid ← IO.mkRef 1
  return { listener, port, closeRelease, nextCid }

/-- Lift an `IO` action into the peer's failure channel. -/
private def peerLiftIO {ε α : Type} (act : IO α) : Task.EAsync ε α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Reveal a computation's failure as its `Except` value. -/
private def captureAs {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Await one `Join` cell on the current task's route. -/
private def awaitCell {α : Type} (cell : Task.Join α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (show Task.Async α from
    ⟨fun k ctx => Task.Join.onReady cell ctx k⟩)

/-- Resolve one `Join` cell from the current task's route, first-writer-wins. -/
private def resolveOnce (cell : Task.Join Unit) : Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (show Task.Async Unit from do
    let push ← Task.Async.push
    let _ ← Task.Async.ofIO (Task.Join.resolveFirst? cell push ())
    pure ())

/-- Split the first CRLF-terminated command line off the peer's buffer. -/
private def splitPeerLine (buffer : ByteArray) : Option (String × ByteArray) :=
  let rec scan : List UInt8 → Nat → Option Nat
    | first :: second :: rest, index =>
      if first == 13 && second == 10 then some index
      else scan (second :: rest) (index + 1)
    | _, _ => none
  match scan buffer.toList 0 with
  | none => none
  | some index =>
    some ((String.fromUTF8? (buffer.extract 0 index)).getD "",
      buffer.extract (index + 2) buffer.size)

/-- Read the client's command lines on one accepted connection, answering each
`PING` with `PONG`. On the first connection a recorded `SUB` waits for the
driver's release and then closes the socket cleanly; later connections read
until the client closes. -/
private partial def DispatchPeer.readCommands (p : DispatchPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (cid : Nat) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      DispatchPeer.readCommands p hooks conn cid rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      DispatchPeer.readCommands p hooks conn cid rest
    else if line.startsWith "SUB " then
      if cid == 1 then do
        awaitCell p.closeRelease
        Runtime.Io.closeWait conn
        pure ()
      else
        DispatchPeer.readCommands p hooks conn cid rest
    else
      DispatchPeer.readCommands p hooks conn cid rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      DispatchPeer.readCommands p hooks conn cid (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet, answer the handshake and read the
client's commands. -/
private def DispatchPeer.serveConnection (p : DispatchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (cid : Nat) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  DispatchPeer.readCommands p hooks conn cid ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task so
the accept loop remains live across the scenario's two episodes. -/
private partial def DispatchPeer.serve (p : DispatchPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let cid ← peerLiftIO (p.nextCid.modifyGet fun id => (id, id + 1))
  let _ ← Task.MonadAsync.spawn (DispatchPeer.serveConnection p hooks conn cid)
  DispatchPeer.serve p hooks

/-! ## Public-call helpers and the watchdog -/

/-- Run one public dispatch operation under a watchdog that turns a hang into a
setup failure; the watchdog is never a relation. -/
private def withWatchdog {ε α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync ε α) : Task.EAsync IO.Error (Option (Except ε α)) :=
  Task.EAsync.ofAsync
    (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) a)

/-- Run one public dispatch operation, reporting a watchdog expiry or a typed
`Dispatch.Error` as a setup failure. -/
private def boundedDispatch {α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) : Task.EAsync IO.Error α := do
  match ← withWatchdog clock a with
  | none =>
    throw (IO.userError "the dispatch operation did not complete within the watchdog bound")
  | some (.ok value) => pure value
  | some (.error error) =>
    throw (IO.userError s!"the dispatch operation failed: {Nats.Transport.LeanIn.Dispatch.Error.message error}")

/-! ## `EC` — typed two-outcome episode exit -/

/-- The configuration every episode uses: the scenario peer's loopback address
and a recovery policy whose established loss is terminal rather than a redial,
so the peer-initiated close is observed deterministically without elapsed time. -/
private def ecConfig (peer : DispatchPeer) : Config :=
  { address := Runtime.loopback peer.port
    recovery := { allowReconnect := false } }

/-- Run both exit sub-runs against the one peer and return the parsed causes. -/
private def ecBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : DispatchPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (DispatchPeer.serve peer hooks)
  let config := ecConfig peer
  -- (a) A fresh episode, handshake and subscribe, then the peer closes cleanly.
  let episodeA ← boundedDispatch clock (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sid ← boundedDispatch clock
    (Episode.subscribe episodeA "dispatch.ec.subject")
  resolveOnce peer.closeRelease
  let causeA ← boundedDispatch clock (Episode.waitClosed episodeA)
  -- (b) A fresh episode whose connection the caller ends with public close.
  let episodeB ← boundedDispatch clock (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _ ← boundedDispatch clock (Episode.close episodeB)
  let causeB ← boundedDispatch clock (Episode.waitClosed episodeB)
  let shapeA := exitShape causeA
  let shapeB := exitShape causeB
  let peerCleanClose : Relation :=
    { name := "peer-clean-close-connection-lost",
      holds := match shapeA with | .connectionLost _ => true | _ => false,
      detail := s!"the peer-initiated clean close produced {shapeA.render}; expected connectionLost" }
  let localClose : Relation :=
    { name := "local-close-body-ended",
      holds := match shapeB with | .bodyEnded => true | _ => false,
      detail := s!"the local Episode.close produced {shapeB.render}; expected bodyEnded" }
  let distinctCauses : Relation :=
    { name := "distinct-exit-cause-constructors",
      holds := shapeA.tag != shapeB.tag,
      detail := s!"the peer-initiated close was {shapeA.tag}, the local close was {shapeB.tag}" }
  pure [peerCleanClose, localClose, distinctCauses]

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is
a setup failure with its scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- The `ec` selector. -/
private def runEc : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← DispatchPeer.start
          let body : Task.EAsync IO.Error (List Relation) := ecBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "EC"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => setupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportEc relations

/-! ## `AR` — abandoned-read rule compliance on the public delivery surface -/

/-- The subject the scripted peer delivers messages on. -/
private def arSubject : String := "dispatch.ar.subject"

/-- The number of sequence-numbered frames the peer sends in total. -/
private def arFrameCount : Nat := 6

/-- The number of frames the peer sends before the control-gated tail. -/
private def arFirstBatch : Nat := 2

/-- The sequence payloads the peer sends, in wire order: `"1"` through `"6"`. -/
private def arSentPayloads : List String :=
  (List.range arFrameCount).map (fun index => toString (index + 1))

/-- One `MSG` frame for a payload sequence number, with its byte-length body. -/
private def arFrameLine (subject sid payload : String) : ByteArray :=
  let body := payload.toUTF8
  ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString body.size ++ "\r\n").toUTF8
    ++ body ++ "\r\n".toUTF8

/-- Subscription A's subject for AR Case 2, the ungated wake-race case. -/
private def arWakeSubjectA : String := "dispatch.ar.ungated.a"

/-- Subscription B's subject for AR Case 2. -/
private def arWakeSubjectB : String := "dispatch.ar.ungated.b"

/-- The two back-to-back ungated payloads the peer sends for A once both
subscriptions are registered. -/
private def arWakeFirstPayloads : List String := ["ar-wake-1", "ar-wake-2"]

/-- The trailing payload the peer writes for A before the flush `PONG`, giving
the case a delivery event that settles after release in both the delivered and
the lost outcome. -/
private def arWakeSentinel : String := "ar-wake-end"

/-- The full sequence the peer sends for A: the ungated pair followed by the
trailing sentinel written on the flush gate. -/
private def arWakeSentPayloads : List String :=
  arWakeFirstPayloads ++ [arWakeSentinel]

/-- Parse a `SUB` command line into its subject and sid. -/
private def arWakeParseSub (line : String) : Option (String × String) :=
  match (line.splitOn " ").filter (fun token => !token.isEmpty) with
  | "SUB" :: subject :: rest =>
    match rest.getLast? with
    | some sid => some (subject, sid)
    | none => none
  | _ => none

/-- What the peer itself observed while gating the stream: the first batch it
wrote, whether it observed the client's flush `PING`, and how many tail frames it
released after that gate. -/
private structure ArPeerState where
  firstBatchSent : Nat := 0
  gateOpened : Bool := false
  tailFramesSent : Nat := 0

/-- A controlled loopback peer for the AR scenario. -/
private structure ArPeer where
  listener : Runtime.Listener
  port : UInt16
  state : Std.Mutex ArPeerState

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def ArPeer.start : IO ArPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the AR loopback listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : ArPeerState)
  return { listener, port, state }

/-- Write each payload's `MSG` frame in order, one whole frame per send. -/
private partial def ArPeer.sendFrames (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (subject sid : String) : List String → Task.EAsync IO.Error Unit
  | [] => pure ()
  | payload :: rest => do
    let _ ← Runtime.Conn.send conn hooks (arFrameLine subject sid payload)
    ArPeer.sendFrames hooks conn subject sid rest

/-- Read the client's command lines for both AR cases. The handshake `PING` is
answered with `PONG`. Case 1: once the `SUB` has been recorded, the peer writes
the first frame batch and gates the tail on a later client `PING` (the separate
public flush control reaching the wire), writing the tail frames and then the
flush's `PONG`. Case 2: once both subscriptions are registered the peer writes
A's first two frames ungated and back-to-back; on the flush `PING` it writes
A's trailing sentinel frame and then the `PONG`. -/
private partial def ArPeer.readCommands (p : ArPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sid? : Option String) (gateCrossed : Bool)
    (uSidA? uSidB? : Option String) (uFirstSent uSentinelSent : Bool)
    (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      ArPeer.readCommands p hooks conn sid? gateCrossed
        uSidA? uSidB? uFirstSent uSentinelSent rest
    else if line == "PING" then
      match sid? with
      | some sid =>
        if gateCrossed then do
          let _ ← Runtime.Conn.send conn hooks peerPongLine
          ArPeer.readCommands p hooks conn (some sid) true
            uSidA? uSidB? uFirstSent uSentinelSent rest
        else do
          let _ ← peerLiftIO (p.state.atomically do
            let st ← get
            set { st with gateOpened := true })
          let tail := arSentPayloads.drop arFirstBatch
          ArPeer.sendFrames hooks conn arSubject sid tail
          let _ ← peerLiftIO (p.state.atomically do
            let st ← get
            set { st with tailFramesSent := st.tailFramesSent + tail.length })
          let _ ← Runtime.Conn.send conn hooks peerPongLine
          ArPeer.readCommands p hooks conn (some sid) true
            uSidA? uSidB? uFirstSent uSentinelSent rest
      | none =>
        match uSidA?, uSidB? with
        | some aSid, some _ =>
          if uFirstSent && !uSentinelSent then do
            let _ ← Runtime.Conn.send conn hooks
              (arFrameLine arWakeSubjectA aSid arWakeSentinel)
            let _ ← Runtime.Conn.send conn hooks peerPongLine
            ArPeer.readCommands p hooks conn none gateCrossed
              uSidA? uSidB? uFirstSent true rest
          else do
            let _ ← Runtime.Conn.send conn hooks peerPongLine
            ArPeer.readCommands p hooks conn none gateCrossed
              uSidA? uSidB? uFirstSent uSentinelSent rest
        | _, _ => do
          let _ ← Runtime.Conn.send conn hooks peerPongLine
          ArPeer.readCommands p hooks conn none gateCrossed
            uSidA? uSidB? uFirstSent uSentinelSent rest
    else if line.startsWith "SUB " then
      match sid?, arWakeParseSub line with
      | some existing, _ =>
        ArPeer.readCommands p hooks conn (some existing) gateCrossed
          uSidA? uSidB? uFirstSent uSentinelSent rest
      | none, some (subject, sid) =>
        if subject == arSubject then do
          let first := arSentPayloads.take arFirstBatch
          ArPeer.sendFrames hooks conn arSubject sid first
          let _ ← peerLiftIO (p.state.atomically do
            let st ← get
            set { st with firstBatchSent := first.length })
          ArPeer.readCommands p hooks conn (some sid) false
            uSidA? uSidB? uFirstSent uSentinelSent rest
        else if subject == arWakeSubjectA then
          ArPeer.readCommands p hooks conn none gateCrossed
            (some sid) uSidB? uFirstSent uSentinelSent rest
        else if subject == arWakeSubjectB then
          match uSidA? with
          | some aSid =>
            if !uFirstSent then do
              ArPeer.sendFrames hooks conn arWakeSubjectA aSid arWakeFirstPayloads
              ArPeer.readCommands p hooks conn none gateCrossed
                uSidA? (some sid) true uSentinelSent rest
            else
              ArPeer.readCommands p hooks conn none gateCrossed
                uSidA? (some sid) uFirstSent uSentinelSent rest
          | none =>
            ArPeer.readCommands p hooks conn none gateCrossed
              uSidA? (some sid) uFirstSent uSentinelSent rest
        else
          ArPeer.readCommands p hooks conn none gateCrossed
            uSidA? uSidB? uFirstSent uSentinelSent rest
      | none, none =>
        ArPeer.readCommands p hooks conn none gateCrossed
          uSidA? uSidB? uFirstSent uSentinelSent rest
    else
      ArPeer.readCommands p hooks conn sid? gateCrossed
        uSidA? uSidB? uFirstSent uSentinelSent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      ArPeer.readCommands p hooks conn sid? gateCrossed
        uSidA? uSidB? uFirstSent uSentinelSent (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def ArPeer.serveConnection (p : ArPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  ArPeer.readCommands p hooks conn none false none none false false ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def ArPeer.serve (p : ArPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (ArPeer.serveConnection p hooks conn)
  ArPeer.serve p hooks

/-- The test-owned delivery recorder: each delivered payload's sequence text,
appended under this mutex, plus the cells the driver awaits for the first batch
and for the full sequence. -/
private structure ArRecorder where
  mutex : Std.Mutex (List String)
  firstBatch : Task.Join Unit
  allDelivered : Task.Join Unit

/-- Create the delivery recorder. -/
private def ArRecorder.new : IO ArRecorder := do
  let mutex ← Std.Mutex.new ([] : List String)
  let firstBatch ← (Task.Join.new : IO (Task.Join Unit))
  let allDelivered ← (Task.Join.new : IO (Task.Join Unit))
  return { mutex, firstBatch, allDelivered }

/-- The bound subscription's delivery handler: record each message's payload
sequence text under the test-owned mutex, announcing the first batch once it is
recorded and the full sequence once it is recorded. -/
private def arHandler (recorder : ArRecorder) : DeliveryHandler := fun message =>
  show LeanIn.Task.Async Unit from do
    let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
    let (firstNow, allNow) ← LeanIn.Task.Async.ofIO
      (recorder.mutex.atomically do
        let entries ← get
        let entries := entries ++ [payload]
        set entries
        pure (entries.length == arFirstBatch, entries.length == arFrameCount))
    let push ← LeanIn.Task.Async.push
    if firstNow then
      let _ ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolveFirst? recorder.firstBatch push ())
      pure ()
    else pure ()
    if allNow then
      let _ ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolveFirst? recorder.allDelivered push ())
      pure ()
    else pure ()

/-- Lift an `IO` action into the scenario's error channel. -/
private def arLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Await one observation cell under the watchdog bound; the watchdog only
turns a hang into a setup failure and is never a relation. -/
private def arAwaitBounded {α : Type} (clock : Runtime.Clock)
    (cell : Task.Join α) (label : String) : Task.EAsync IO.Error α := do
  match ← withWatchdog clock (awaitCell cell) with
  | none =>
    throw (IO.userError s!"ContractDispatch: the {label} did not complete within the watchdog bound")
  | some (.ok value) => pure value
  | some (.error error) => throw error

/-- Build the AR relations from the recorded deliveries, the control-time
sample, and the peer's own gate state. -/
private def arRelations (delivered : List String) (deliveredBeforeControl : Nat)
    (peerState : ArPeerState) : List Relation :=
  let sent := arSentPayloads
  let countOk := delivered.length == sent.length
  let sequenceOk := delivered == sent
  let gateOk := deliveredBeforeControl == arFirstBatch &&
    peerState.gateOpened &&
    peerState.tailFramesSent == sent.length - arFirstBatch
  [ { name := "all-frames-delivered",
      holds := countOk,
      detail := s!"delivered {delivered.length} of {sent.length} frames; delivered \
{repr delivered}, sent {repr sent}" },
    { name := "delivered-sequence-equals-sent-sequence",
      holds := sequenceOk,
      detail := s!"delivered sequence {repr delivered}; sent sequence {repr sent}" },
    { name := "midstream-control-gate-crossed",
      holds := gateOk,
      detail := s!"delivered {deliveredBeforeControl} frames before the flush control was \
submitted; peer gate opened = {peerState.gateOpened}, tail frames sent after gate = \
{peerState.tailFramesSent}" } ]

/-- The AR Case-1 scenario body: subscribe with a bound handler, receive the
first batch, submit a public flush control from a separate task, receive the
gated tail, and judge the delivered sequence and the mid-stream control
crossing. -/
private def arCase1Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : ArPeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let recorder ← arLiftIO ArRecorder.new
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode arSubject (arHandler recorder)
      SubscriptionAffinity.bound)
  let _ ← arAwaitBounded clock recorder.firstBatch "first frame batch"
  let deliveredBeforeControl ← arLiftIO
    (recorder.mutex.atomically do
      let entries ← get
      pure entries.length)
  let flushTask ← Task.MonadAsync.spawn
    (boundedDispatch clock (Episode.flush episode))
  let _ ← arAwaitBounded clock recorder.allDelivered "tail frame delivery"
  match ← withWatchdog clock (Task.Async.await flushTask) with
  | none =>
    throw (IO.userError
      "ContractDispatch: the separate flush control did not complete within the watchdog bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error
  let delivered ← arLiftIO
    (recorder.mutex.atomically do
      let entries ← get
      pure entries)
  let peerState ← arLiftIO
    (peer.state.atomically do
      let st ← get
      pure st)
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (arRelations delivered deliveredBeforeControl peerState)

/-! ### AR Case 2 — an ungated frame sent across the wake race -/

/-- Decode recorded payloads as their UTF-8 text for sequence comparison. -/
private def arWakeDecode (payloads : List ByteArray) : List String :=
  payloads.map (fun payload => (String.fromUTF8? payload).getD "")

/-- A's handler in the ungated-frame case: records each delivery; on the first
payload it parks on the gate, and on the trailing sentinel it resolves
`streamDone` and returns. -/
private def arWakeParkingHandler (gate : NatsTransportLeanInTest.DispatchPeers.ParkGate)
    (log : Std.Mutex (List Nats.Msg)) (streamDone : Task.Join Unit) :
    DeliveryHandler := fun message =>
  show LeanIn.Task.Async Unit from do
    let _ ← NatsTransportLeanInTest.DispatchPeers.recordingHandler log message
    let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
    if payload == arWakeSentinel then do
      let push ← LeanIn.Task.Async.push
      let _ ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolveFirst? streamDone push ())
      pure ()
    else if payload == (arWakeFirstPayloads.getD 0 "") then
      gate.park
    else pure ()

/-- Build the AR ungated-frame relations: one-in-flight held at park, and the
recorded sequence after release matching the full sent sequence. -/
private def arWakeRelations (deliveredBefore : List String)
    (deliveredAfter : List String) : List Relation :=
  let sent := arWakeSentPayloads
  let first := arWakeFirstPayloads.take 1
  [ { name := "one-in-flight-held-while-parked",
      holds := deliveredBefore == first,
      detail := s!"before release A had delivered {repr deliveredBefore}; expected only the \
first frame {repr first}" },
    { name := "ungated-frame-not-lost-across-wake",
      holds := deliveredAfter == sent,
      detail := s!"after release A delivered {repr deliveredAfter}; sent sequence {repr sent}" } ]

/-- The AR Case-2 scenario body: two bound subscriptions, A's handler parked on
the first ungated frame, the second ungated frame written back-to-back with it,
a public flush control racing the parked read, then A released and its recorded
sequence compared with the full sent sequence. -/
private def arCase2Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (gate : NatsTransportLeanInTest.DispatchPeers.ParkGate) (peer : ArPeer)
    (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let logA ← arLiftIO (Std.Mutex.new ([] : List Nats.Msg))
  let logB ← arLiftIO (Std.Mutex.new ([] : List Nats.Msg))
  let streamDone ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sidA ← boundedDispatch clock
    (Episode.subscribeWithHandler episode arWakeSubjectA
      (arWakeParkingHandler gate logA streamDone) SubscriptionAffinity.bound)
  let _sidB ← boundedDispatch clock
    (Episode.subscribeWithHandler episode arWakeSubjectB
      (NatsTransportLeanInTest.DispatchPeers.recordingHandler logB)
      SubscriptionAffinity.bound)
  let _ ← arAwaitBounded clock gate.entered "parked handler entry"
  let beforeBytes ← arLiftIO
    (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logA)
  let flushTask ← Task.MonadAsync.spawn
    (boundedDispatch clock (Episode.flush episode))
  match ← withWatchdog clock (Task.Async.await flushTask) with
  | none =>
    throw (IO.userError
      "ContractDispatch: the AR ungated flush control did not complete within the watchdog bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate)
  let _ ← arAwaitBounded clock streamDone "resumed A stream completion"
  let afterBytes ← arLiftIO
    (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logA)
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (arWakeRelations (arWakeDecode beforeBytes) (arWakeDecode afterBytes))

/-- The AR scenario body: Case 1 then Case 2 against independent episodes and
peers. -/
private def arBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : ArPeer) (wakeGate : NatsTransportLeanInTest.DispatchPeers.ParkGate)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (ArPeer.serve peer hooks)
  let case1 ← arCase1Body executor peer clock
  let case2 ← arCase2Body executor wakeGate peer clock
  pure (case1 ++ case2)

/-- Report the AR relations with `AR|` lines and the result line. -/
private def reportAr (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"AR|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"AR|result|PASS|{relations.length} relations"
  else
    IO.println s!"AR|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an AR setup failure: the run never reached its observations. -/
private def arSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"AR|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `ar` selector. -/
private def runAr : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← ArPeer.start
          let wakeGate ← NatsTransportLeanInTest.DispatchPeers.ParkGate.new
          let body : Task.EAsync IO.Error (List Relation) :=
            arBody executor peer wakeGate hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "AR"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => arSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportAr relations

/-! ## `HA` — a parked handler releases the connection lane -/

/-- The subject subscription A receives on. -/
private def haSubjectA : String := "dispatch.ha.a"

/-- The subject subscription B receives on. -/
private def haSubjectB : String := "dispatch.ha.b"

/-- The sequence-numbered payloads the peer sends for subscription A, in wire
order. -/
private def haPayloadsA : List String := ["ha-a-1", "ha-a-2"]

/-- The payloads the peer sends for subscription B after A's handler parks. -/
private def haPayloadsB : List String := ["ha-b-1", "ha-b-2"]

/-- Parse a `SUB` command line into its subject and sid. -/
private def haParseSub (line : String) : Option (String × String) :=
  match (line.splitOn " ").filter (fun token => !token.isEmpty) with
  | "SUB" :: subject :: rest =>
    match rest.getLast? with
    | some sid => some (subject, sid)
    | none => none
  | _ => none

/-- A controlled loopback peer for the HA scenario. It answers the handshake,
sends the two A frames when A's subscription appears, and releases the B frames
only after A's handler has entered its parked downstream. -/
private structure HaPeer where
  listener : Runtime.Listener
  port : UInt16
  /-- Resolved by A's handler as it enters `ParkGate.park`. -/
  entered : Task.Join Unit

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HaPeer.start (entered : Task.Join Unit) : IO HaPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the HA loopback listener was bound to an IPv6 address")
  return { listener, port, entered }

/-- Write each payload's `MSG` frame in order, one whole frame per send. -/
private partial def HaPeer.sendFrames (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (subject sid : String) : List String → Task.EAsync IO.Error Unit
  | [] => pure ()
  | payload :: rest => do
    let _ ← Runtime.Conn.send conn hooks (arFrameLine subject sid payload)
    HaPeer.sendFrames hooks conn subject sid rest

/-- Read the client's command lines. The handshake `PING` is answered with
`PONG`. Once both subscriptions are registered the peer writes A's first frame;
the first `PING` after that (the public flush control) awaits A's `entered` cell
and only then writes A's second frame and B's frames before its `PONG`, so the
sibling frames follow the observed park and do not race a control wake. -/
private partial def HaPeer.readCommands (p : HaPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sidA? sidB? : Option String) (aFirstSent tailSent : Bool)
    (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
    else if line == "PING" then
      match sidA?, sidB? with
      | some aSid, some bSid =>
        if !tailSent then do
          let _ ← awaitCell p.entered
          HaPeer.sendFrames hooks conn haSubjectA aSid (haPayloadsA.drop 1)
          HaPeer.sendFrames hooks conn haSubjectB bSid haPayloadsB
          let _ ← Runtime.Conn.send conn hooks peerPongLine
          HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent true rest
        else do
          let _ ← Runtime.Conn.send conn hooks peerPongLine
          HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
      | _, _ => do
        let _ ← Runtime.Conn.send conn hooks peerPongLine
        HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
    else if line.startsWith "SUB " then
      match haParseSub line with
      | some (subject, sid) =>
        if subject == haSubjectA then
          HaPeer.readCommands p hooks conn (some sid) sidB? aFirstSent tailSent rest
        else if subject == haSubjectB then
          match sidA? with
          | some aSid =>
            if !aFirstSent then do
              HaPeer.sendFrames hooks conn haSubjectA aSid (haPayloadsA.take 1)
              HaPeer.readCommands p hooks conn sidA? (some sid) true tailSent rest
            else
              HaPeer.readCommands p hooks conn sidA? (some sid) aFirstSent tailSent rest
          | none =>
            HaPeer.readCommands p hooks conn sidA? (some sid) aFirstSent tailSent rest
        else
          HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
      | none => HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
    else
      HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      HaPeer.readCommands p hooks conn sidA? sidB? aFirstSent tailSent (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def HaPeer.serveConnection (p : HaPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  HaPeer.readCommands p hooks conn none none false false ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HaPeer.serve (p : HaPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (HaPeer.serveConnection p hooks conn)
  HaPeer.serve p hooks

/-- Subscription A's handler: record the delivery with the shared recording
handler, record the delivery step's executing thread id, resolve
`secondDelivered` once the second message is recorded, and park on the gate. The
parked handler computation suspends without blocking the owner lane. -/
private def haParkingHandler (gate : NatsTransportLeanInTest.DispatchPeers.ParkGate)
    (log : Std.Mutex (List Nats.Msg))
    (threads : NatsTransportLeanInTest.DispatchPeers.ThreadLog)
    (secondDelivered : Task.Join Unit) :
    DeliveryHandler := fun message =>
  show LeanIn.Task.Async Unit from do
    let _ ← NatsTransportLeanInTest.DispatchPeers.recordingHandler log message
    let _ ← LeanIn.Task.Async.ofIO
      (NatsTransportLeanInTest.DispatchPeers.ThreadLog.record threads)
    let count ← LeanIn.Task.Async.ofIO
      (log.atomically do
        let entries ← get
        pure entries.length)
    if count >= 2 then
      let push ← LeanIn.Task.Async.push
      let _ ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolveFirst? secondDelivered push ())
      pure ()
    else pure ()
    gate.park

/-- Subscription B's handler: record the delivery with the shared recording
handler, record the delivery step's executing thread id, and resolve `reached`
once the first delivery is recorded. -/
private def haSiblingHandler (log : Std.Mutex (List Nats.Msg))
    (threads : NatsTransportLeanInTest.DispatchPeers.ThreadLog)
    (reached : Task.Join Unit) : DeliveryHandler := fun message =>
  show LeanIn.Task.Async Unit from do
    let _ ← NatsTransportLeanInTest.DispatchPeers.recordingHandler log message
    let _ ← LeanIn.Task.Async.ofIO
      (NatsTransportLeanInTest.DispatchPeers.ThreadLog.record threads)
    let hit : Bool ← LeanIn.Task.Async.ofIO
      (log.atomically do
        let entries ← get
        pure (entries.length >= 1))
    if hit == true then
      let push ← LeanIn.Task.Async.push
      let _ ← LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolveFirst? reached push ())
      pure ()
    else pure ()

/-- Build the HA relations from the deliveries sampled while A was parked, the
deliveries recorded after the release, and the recorded handler and owner thread
ids. -/
private def haRelations (aBefore : List ByteArray) (bBefore : List ByteArray)
    (flushCompleted : Bool) (aAfter : List ByteArray) (ownerTid : Nat)
    (handlerTidsA handlerTidsB : List Nat) : List Relation :=
  let aSent : List ByteArray := haPayloadsA.map (fun payload => payload.toUTF8)
  let bSent : List ByteArray := haPayloadsB.map (fun payload => payload.toUTF8)
  let bProgressed := !bBefore.isEmpty && bBefore.all (fun payload => bSent.contains payload)
  let siblingOk := bProgressed && flushCompleted
  let oneInFlightOk := aBefore == aSent.take 1
  let resumedOk := aAfter == aSent
  let recorded := handlerTidsA ++ handlerTidsB
  let allOnWorker := recorded.all (fun tid => tid == ownerTid)
  let onWorkerOk := !handlerTidsA.isEmpty && !handlerTidsB.isEmpty && allOnWorker
  [ { name := "sibling-progress-during-park",
      holds := siblingOk,
      detail := s!"while A was parked, B recorded {bBefore.length} deliveries \
(payloads in sent set = {bProgressed}) and the public flush completed = {flushCompleted}" },
    { name := "one-in-flight-held",
      holds := oneInFlightOk,
      detail := s!"before release A had recorded {repr aBefore}; expected only the first \
message {repr (aSent.take 1)}" },
    { name := "resumed-after-release",
      holds := resumedOk,
      detail := s!"after release A recorded {repr aAfter}; expected the sent sequence {repr aSent}" },
    { name := "handler-steps-on-connection-worker",
      holds := onWorkerOk,
      detail := s!"recorded handler step thread ids A = {repr handlerTidsA}, \
B = {repr handlerTidsB}; connection worker thread id = {ownerTid}; every recorded handler step \
equals the connection worker thread = {allOnWorker}" } ]

/-- The HA scenario body: subscribe A (parking handler) and B (recording
handler), wait for A's park, run B's deliveries and a public flush while A is
parked, sample A's deliveries, release A, and observe its second delivery. -/
private def haBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (gate : NatsTransportLeanInTest.DispatchPeers.ParkGate)
    (peer : HaPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HaPeer.serve peer hooks)
  let logA ← arLiftIO (Std.Mutex.new ([] : List Nats.Msg))
  let logB ← arLiftIO (Std.Mutex.new ([] : List Nats.Msg))
  let threadsA ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ThreadLog.new
  let threadsB ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ThreadLog.new
  let secondDelivered ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let bDelivered ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let ownerTid ← arLiftIO NatsTransportLeanInTest.DispatchPeers.currentThreadId
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sidA ← boundedDispatch clock
    (Episode.subscribeWithHandler episode haSubjectA
      (haParkingHandler gate logA threadsA secondDelivered) SubscriptionAffinity.bound)
  let _sidB ← boundedDispatch clock
    (Episode.subscribeWithHandler episode haSubjectB
      (haSiblingHandler logB threadsB bDelivered)
      SubscriptionAffinity.bound)
  let _ ← arAwaitBounded clock gate.entered "parked handler entry"
  let flushTask ← Task.MonadAsync.spawn
    (boundedDispatch clock (Episode.flush episode))
  let _ ← arAwaitBounded clock bDelivered "sibling delivery"
  match ← withWatchdog clock (Task.Async.await flushTask) with
  | none =>
    throw (IO.userError
      "ContractDispatch: the HA flush control did not complete within the watchdog bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error
  let aBefore ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logA)
  let bBefore ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logB)
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate)
  let _ ← arAwaitBounded clock secondDelivered "resumed delivery"
  let aAfter ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logA)
  let handlerTidsA ← arLiftIO
    (NatsTransportLeanInTest.DispatchPeers.ThreadLog.recorded threadsA)
  let handlerTidsB ← arLiftIO
    (NatsTransportLeanInTest.DispatchPeers.ThreadLog.recorded threadsB)
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (haRelations aBefore bBefore true aAfter ownerTid handlerTidsA handlerTidsB)

/-- Report the HA relations with `HA|` lines and the result line. -/
private def reportHa (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HA|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HA|result|PASS|{relations.length} relations"
  else
    IO.println s!"HA|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HA setup failure: the run never reached its observations. -/
private def haSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HA|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `ha` selector. -/
private def runHa : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let gate ← NatsTransportLeanInTest.DispatchPeers.ParkGate.new
          let peer ← HaPeer.start gate.entered
          let body : Task.EAsync IO.Error (List Relation) :=
            haBody executor gate peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "HA"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => haSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHa relations

/-! ## `HB` — a blocking handler occupies its own connection worker -/

/-- Subscription A's subject for the blocking-handler scenario. -/
private def hbSubjectA : String := "dispatch.hb.a"

/-- Subscription B's subject on the same worker connection as A. -/
private def hbSubjectB : String := "dispatch.hb.b"

/-- Subscription C's subject on the separate control worker's connection. -/
private def hbControlSubject : String := "dispatch.hb.control"

/-- The payload sequence the peer sends for subscription A. -/
private def hbPayloadsA : List String := ["hb-a-1", "hb-a-2"]

/-- The payload sequence the peer sends for subscription B. -/
private def hbPayloadsB : List String := ["hb-b-1", "hb-b-2"]

/-- The payload the peer sends for the control subscription C. -/
private def hbControlPayloads : List String := ["hb-c-1"]

/-- The paced bound for the sibling and control samples taken while A is
blocked; expiry leaves the sampled values to the relations. -/
private def hbPacingBoundMs : Nat := 3000

/-- Decode recorded payloads as their UTF-8 text for sequence comparison. -/
private def hbDecode (payloads : List ByteArray) : List String :=
  payloads.map (fun payload => (String.fromUTF8? payload).getD "")

/-- The address and recovery policy every HB episode uses. -/
private def hbConfig (port : UInt16) : Config :=
  { address := Runtime.loopback port
    recovery := { allowReconnect := false } }

/-- Lift a public dispatch operation onto the driver's `IO.Error` channel. -/
private def hbLiftDispatch {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) :
    Task.EAsync IO.Error α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error =>
      .error (IO.userError (Nats.Transport.LeanIn.Dispatch.Error.message error))) ctx') ctx⟩

/-- Resolve a join cell through the supplied route. -/
private def hbResolveWith {α : Type} (cell : Task.Join α)
    (push : LeanIn.Task.Item → BaseIO Unit) (value : α) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (show LeanIn.Task.Async Unit from do
    let _ ← Task.Async.ofIO (Task.Join.resolveFirst? cell push value)
    pure ())

/-- Latched success/failure of one task-owned gate. -/
private def hbResolvePlain {α : Type} (cell : Task.Join α)
    (push : LeanIn.Task.Item → BaseIO Unit) (value : α) : IO Unit := do
  let _ ← Task.Join.resolveFirst? cell push value
  pure ()

/-- A controlled loopback peer for the HB scenario. It serves two connections:
connection A carries subscriptions A and B, and connection C carries the
control subscription. It greets each connection, answers the handshake, sends
A's first frame once both A-subject subscriptions are recorded, awaits A's
blocking entry, then writes B's frames and A's second frame on connection A
and the control frame on connection C and resolves `framesSent`. -/
private structure HbPeer where
  listener : Runtime.Listener
  port : UInt16
  /-- Resolved by A's handler as it enters the blocking gate. -/
  entered : Task.Join Unit
  /-- Resolved by the peer after it writes the post-entry frames. -/
  framesSent : Task.Join Unit
  /-- Resolved by the control connection after it writes its frame. -/
  controlFrameSent : Task.Join Unit

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HbPeer.start (entered framesSent : Task.Join Unit) : IO HbPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the HB loopback listener was bound to an IPv6 address")
  let controlFrameSent ← (Task.Join.new : IO (Task.Join Unit))
  return { listener, port, entered, framesSent, controlFrameSent }

/-- Read the client's command lines on one accepted connection. The A
connection records the A and B subscription ids, sends A's first frame once
both are present, awaits A's blocking entry, writes B's frames and A's second
frame, awaits the control connection's frame, and resolves `framesSent`. The
control connection waits for A's blocking entry, writes the control frame, and
resolves `controlFrameSent`. -/
private partial def HbPeer.readCommands (p : HbPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sidA? sidB? sidC? : Option String)
    (aFirstSent tailSent cSent : Bool) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent rest
    else if line.startsWith "SUB " then
      match haParseSub line with
      | some (subject, sid) =>
        if subject == hbSubjectA then
          if tailSent then
            HbPeer.readCommands p hooks conn (some sid) sidB? sidC? aFirstSent tailSent cSent rest
          else
            match sidB? with
            | some bSid => do
              let _ ← HaPeer.sendFrames hooks conn hbSubjectA sid (hbPayloadsA.take 1)
              let _ ← awaitCell p.entered
              let _ ← HaPeer.sendFrames hooks conn hbSubjectB bSid hbPayloadsB
              let _ ← HaPeer.sendFrames hooks conn hbSubjectA sid (hbPayloadsA.drop 1)
              let _ ← awaitCell p.controlFrameSent
              let _ ← resolveOnce p.framesSent
              HbPeer.readCommands p hooks conn (some sid) sidB? sidC? true true cSent rest
            | none =>
              HbPeer.readCommands p hooks conn (some sid) sidB? sidC? aFirstSent tailSent cSent rest
        else if subject == hbSubjectB then
          if tailSent then
            HbPeer.readCommands p hooks conn sidA? (some sid) sidC? aFirstSent tailSent cSent rest
          else
            match sidA? with
            | some aSid => do
              let _ ← HaPeer.sendFrames hooks conn hbSubjectA aSid (hbPayloadsA.take 1)
              let _ ← awaitCell p.entered
              let _ ← HaPeer.sendFrames hooks conn hbSubjectB sid hbPayloadsB
              let _ ← HaPeer.sendFrames hooks conn hbSubjectA aSid (hbPayloadsA.drop 1)
              let _ ← awaitCell p.controlFrameSent
              let _ ← resolveOnce p.framesSent
              HbPeer.readCommands p hooks conn sidA? (some sid) sidC? true true cSent rest
            | none =>
              HbPeer.readCommands p hooks conn sidA? (some sid) sidC? aFirstSent tailSent cSent rest
        else if subject == hbControlSubject then
          if cSent then
            HbPeer.readCommands p hooks conn sidA? sidB? (some sid) aFirstSent tailSent cSent rest
          else do
            let _ ← awaitCell p.entered
            let _ ← HaPeer.sendFrames hooks conn hbControlSubject sid hbControlPayloads
            let _ ← resolveOnce p.controlFrameSent
            HbPeer.readCommands p hooks conn sidA? sidB? (some sid) aFirstSent tailSent true rest
        else
          HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent rest
      | none =>
        HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent rest
    else
      HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      HbPeer.readCommands p hooks conn sidA? sidB? sidC? aFirstSent tailSent cSent
        (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def HbPeer.serveConnection (p : HbPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  HbPeer.readCommands p hooks conn none none none false false false ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HbPeer.serve (p : HbPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (HbPeer.serveConnection p hooks conn)
  HbPeer.serve p hooks

/-- Subscription A's handler: record each delivered message, announce entry
through `push` and busy-wait on the blocking gate for the first payload, and
resolve `resumed` after the wait returns. It also resolves `secondDelivered`
once both A payloads have been recorded. -/
private def hbHandlerA (gate : NatsTransportLeanInTest.DispatchPeers.SpinGate)
    (push : LeanIn.Task.Item → BaseIO Unit) (log : Std.Mutex (List Nats.Msg))
    (resumed secondDelivered : Task.Join Unit) : DeliveryHandler :=
  fun message =>
    show LeanIn.Task.Async Unit from do
      let _ ← NatsTransportLeanInTest.DispatchPeers.recordingHandler log message
      let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
      if payload == (hbPayloadsA.getD 0 "") then do
        NatsTransportLeanInTest.DispatchPeers.SpinGate.spin gate push
        let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? resumed push ())
        pure ()
      let count ← LeanIn.Task.Async.ofIO
        (log.atomically do
          let entries ← get
          pure entries.length)
      if count >= hbPayloadsA.length then
        let _ ← LeanIn.Task.Async.ofIO
          (LeanIn.Task.Join.resolveFirst? secondDelivered push ())
        pure ()
      else pure ()

/-- Worker A's program: start one episode on the worker's executor, register
the blocking subscription A and the sibling subscription B on that same
connection, signal setup, wait for the driver's finish signal, then close. -/
private def hbWorkerAProgram (executor : Sched.Executor LeanIn.Task.Item 1024)
    (port : UInt16) (gate : NatsTransportLeanInTest.DispatchPeers.SpinGate)
    (pushM : LeanIn.Task.Item → BaseIO Unit)
    (logA logB : Std.Mutex (List Nats.Msg))
    (aResumed aSecond bDelivered : Task.Join Unit)
    (setupCell : Task.Join (Except String Unit))
    (finishCell : Task.Join Unit)
    (hostDone : Task.Join (Except String Unit)) : Task.EAsync IO.Error Unit := do
  try
    let episode ← hbLiftDispatch
      (Nats.Transport.LeanIn.Dispatch.start executor (hbConfig port))
    let _sidA ← hbLiftDispatch
      (Episode.subscribeWithHandler episode hbSubjectA
        (hbHandlerA gate pushM logA aResumed aSecond)
        SubscriptionAffinity.bound)
    let _sidB ← hbLiftDispatch
      (Episode.subscribeWithHandler episode hbSubjectB
        (NatsTransportLeanInTest.DispatchPeers.recordingHandlerReachingPush logB 2
          bDelivered pushM)
        SubscriptionAffinity.bound)
    hbResolveWith setupCell pushM (.ok ())
    let _ ← awaitCell finishCell
    let _ ← hbLiftDispatch (Episode.close episode)
    let _ ← hbLiftDispatch (Episode.waitClosed episode)
    hbResolveWith hostDone pushM (.ok ())
  catch error =>
    hbResolveWith setupCell pushM (.error (toString error))
    hbResolveWith hostDone pushM (.error (toString error))

/-- Worker C's program: start one episode on the control worker's executor,
register the control subscription C, signal setup, wait for the driver's
finish signal, then close. -/
private def hbWorkerCProgram (executor : Sched.Executor LeanIn.Task.Item 1024)
    (port : UInt16)
    (pushM : LeanIn.Task.Item → BaseIO Unit)
    (logC : Std.Mutex (List Nats.Msg))
    (cDelivered : Task.Join Unit)
    (setupCell : Task.Join (Except String Unit))
    (finishCell : Task.Join Unit)
    (hostDone : Task.Join (Except String Unit)) : Task.EAsync IO.Error Unit := do
  try
    let episode ← hbLiftDispatch
      (Nats.Transport.LeanIn.Dispatch.start executor (hbConfig port))
    let _sidC ← hbLiftDispatch
      (Episode.subscribeWithHandler episode hbControlSubject
        (NatsTransportLeanInTest.DispatchPeers.recordingHandlerReachingPush logC 1
          cDelivered pushM)
        SubscriptionAffinity.bound)
    hbResolveWith setupCell pushM (.ok ())
    let _ ← awaitCell finishCell
    let _ ← hbLiftDispatch (Episode.close episode)
    let _ ← hbLiftDispatch (Episode.waitClosed episode)
    hbResolveWith hostDone pushM (.ok ())
  catch error =>
    hbResolveWith setupCell pushM (.error (toString error))
    hbResolveWith hostDone pushM (.error (toString error))

/-- Run one worker host program on its own dedicated carrier thread and
executor, resolving the setup and host-done cells with the error when the
carrier loop fails. -/
private def hbHostEntry (executor : Sched.Executor LeanIn.Task.Item 1024)
    (setupCell hostDone : Task.Join (Except String Unit))
    (push : LeanIn.Task.Item → BaseIO Unit)
    (program : Task.EAsync IO.Error Unit) : IO Unit := do
  let outcome : Except IO.Error Unit ←
    try
      Runtime.withCarrierLoop fun loop =>
        Runtime.runOn loop executor program
    catch error => pure (.error error)
  match outcome with
  | .ok () => pure ()
  | .error error =>
    hbResolvePlain setupCell push (.error (toString error))
    hbResolvePlain hostDone push (.error (toString error))

/-- Wait bounded on an observation cell, returning whether it resolved within
the pacing bound. Used for the sibling and control samples taken while A is
blocked, where an unresolved cell is the behavior under observation rather
than a setup failure. -/
private def hbWaitPaced {α : Type} (clock : Runtime.Clock) (cell : Task.Join α) :
    Task.EAsync IO.Error Bool := do
  let action : Task.EAsync IO.Error α := awaitCell cell
  let raced : Task.EAsync IO.Error (Option (Except IO.Error α)) :=
    Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat hbPacingBoundMs) action)
  match ← raced with
  | none => pure false
  | some (.ok _) => pure true
  | some (.error error) => throw error

/-- Await one worker host's setup cell under the watchdog bound. -/
private def hbAwaitSetup (clock : Runtime.Clock)
    (cell : Task.Join (Except String Unit)) (label : String) :
    Task.EAsync IO.Error Unit := do
  match ← withWatchdog clock (awaitCell cell) with
  | none => throw (IO.userError
      s!"ContractDispatch: the HB {label} episode setup did not complete within the watchdog bound")
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error message)) => throw (IO.userError
      s!"ContractDispatch: the HB {label} episode setup failed: {message}")
  | some (.error error) => throw error

/-- Await one worker host's close completion under the watchdog bound. -/
private def hbAwaitHostClose (clock : Runtime.Clock)
    (cell : Task.Join (Except String Unit)) (label : String) :
    Task.EAsync IO.Error Unit := do
  match ← withWatchdog clock (awaitCell cell) with
  | none => throw (IO.userError
      s!"ContractDispatch: the HB {label} episode close did not complete within the watchdog bound")
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error message)) => throw (IO.userError
      s!"ContractDispatch: the HB {label} episode close failed: {message}")
  | some (.error error) => throw error

/-- Build the HB relations from the samples taken while A's blocking handler
was held and the delivery state after release. -/
private def hbRelations (sampledB sampledC : List String)
    (aResumedBefore aSecondBefore cCompletedBefore : Bool)
    (bPaced cPaced : Bool)
    (finalA finalB finalC : List String)
    (aResumedAfter aSecondAfter cCompletedAfter : Bool) : List Relation :=
  let aHeld := !aResumedBefore && !aSecondBefore
  let siblingBlocked := sampledB.isEmpty && aHeld
  let aAndBAfter := aResumedAfter && aSecondAfter &&
    finalA == hbPayloadsA && finalB == hbPayloadsB
  let workerLocalOk := siblingBlocked && aAndBAfter
  let controlDuringBlock := sampledC == hbControlPayloads && cCompletedBefore && aHeld
  let controlAfter := finalC == sampledC && aResumedAfter && aSecondAfter &&
    cCompletedAfter
  let crossWorkerOk := controlDuringBlock && controlAfter
  [ { name := "worker-local-sibling-blocked-during-block",
      holds := workerLocalOk,
      detail := s!"while A was blocked: B recorded {repr sampledB} (pacing wait resolved = \
{bPaced}), A resumed = {aResumedBefore}, A second delivery = {aSecondBefore}; after release: \
A resumed = {aResumedAfter}, A second delivery = {aSecondAfter}, A recorded {repr finalA}, \
B recorded {repr finalB}; expected B empty and A incomplete while blocked, then A \
{repr hbPayloadsA} and B {repr hbPayloadsB}" },
    { name := "cross-worker-progress-during-block",
      holds := crossWorkerOk,
      detail := s!"while A was blocked: C recorded {repr sampledC} (pacing wait resolved = \
{cPaced}), C completion cell resolved = {cCompletedBefore}, A resumed = {aResumedBefore}, \
A second delivery = {aSecondBefore}; after release: C recorded {repr finalC}, C completion \
cell resolved = {cCompletedAfter}, A resumed = {aResumedAfter}, A second delivery = \
{aSecondAfter}; expected C {repr hbControlPayloads} while A is incomplete and the same C \
delivery after A completes" } ]

/-- The HB scenario body, driven on the peer-and-driver executor: start the
peer, await both worker setups and A's blocking entry, sample B's deliveries
and C's delivery while A is held, release A, await resumption, A's second
delivery, B's deliveries and C's delivery, close both workers, and report. -/
private def hbBody (peer : HbPeer)
    (gate : NatsTransportLeanInTest.DispatchPeers.SpinGate)
    (pushA pushC : LeanIn.Task.Item → BaseIO Unit)
    (logA logB logC : Std.Mutex (List Nats.Msg))
    (aResumed aSecond bDelivered cDelivered : Task.Join Unit)
    (setupA setupC : Task.Join (Except String Unit))
    (finishA finishC : Task.Join Unit)
    (hostDoneA hostDoneC : Task.Join (Except String Unit))
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HbPeer.serve peer hooks)
  let _ ← hbAwaitSetup clock setupA "worker A"
  let _ ← hbAwaitSetup clock setupC "worker C"
  let _ ← arAwaitBounded clock gate.entered "blocking handler entry"
  let _ ← arAwaitBounded clock peer.framesSent "peer frame send"
  let bPaced ← hbWaitPaced clock bDelivered
  let cPaced ← hbWaitPaced clock cDelivered
  let sampledB ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logB)
  let sampledC ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logC)
  let aResumedBefore ← arLiftIO (do
    let value? ← Task.Join.value? aResumed
    pure value?.isSome)
  let aSecondBefore ← arLiftIO (do
    let value? ← Task.Join.value? aSecond
    pure value?.isSome)
  let cCompletedBefore ← arLiftIO (do
    let value? ← Task.Join.value? cDelivered
    pure value?.isSome)
  let _ ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.SpinGate.release gate)
  let _ ← arAwaitBounded clock aResumed "blocking handler resumption"
  let _ ← arAwaitBounded clock aSecond "A second delivery"
  let _ ← arAwaitBounded clock bDelivered "B delivery after release"
  let _ ← arAwaitBounded clock cDelivered "C delivery after release"
  let finalA ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logA)
  let finalB ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logB)
  let finalC ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logC)
  let aResumedAfter ← arLiftIO (do
    let value? ← Task.Join.value? aResumed
    pure value?.isSome)
  let aSecondAfter ← arLiftIO (do
    let value? ← Task.Join.value? aSecond
    pure value?.isSome)
  let cCompletedAfter ← arLiftIO (do
    let value? ← Task.Join.value? cDelivered
    pure value?.isSome)
  let _ ← hbResolveWith finishA pushA ()
  let _ ← hbResolveWith finishC pushC ()
  let _ ← hbAwaitHostClose clock hostDoneA "worker A"
  let _ ← hbAwaitHostClose clock hostDoneC "worker C"
  pure (hbRelations (hbDecode sampledB) (hbDecode sampledC)
    aResumedBefore aSecondBefore cCompletedBefore bPaced cPaced
    (hbDecode finalA) (hbDecode finalB) (hbDecode finalC)
    aResumedAfter aSecondAfter cCompletedAfter)

/-- Report the HB relations with `HB|` lines and the result line. -/
private def reportHb (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HB|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HB|result|PASS|{relations.length} relations"
  else
    IO.println s!"HB|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HB setup failure: the run never reached its observations. -/
private def hbSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HB|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Wait for a host thread's task, ignoring its reported outcome; setup and
close outcomes travel through their join cells. -/
private def hbAwaitHostTask (task : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  match ← IO.wait task with
  | .ok () => pure ()
  | .error _ => pure ()

/-- The `hb` selector. -/
private def runHb : IO UInt32 := do
  let executorM ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let executorA ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let executorC ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let gate ← NatsTransportLeanInTest.DispatchPeers.SpinGate.new
  let logA ← Std.Mutex.new ([] : List Nats.Msg)
  let logB ← Std.Mutex.new ([] : List Nats.Msg)
  let logC ← Std.Mutex.new ([] : List Nats.Msg)
  let aResumed ← (Task.Join.new : IO (Task.Join Unit))
  let aSecond ← (Task.Join.new : IO (Task.Join Unit))
  let bDelivered ← (Task.Join.new : IO (Task.Join Unit))
  let cDelivered ← (Task.Join.new : IO (Task.Join Unit))
  let framesSent ← (Task.Join.new : IO (Task.Join Unit))
  let setupA ← (Task.Join.new : IO (Task.Join (Except String Unit)))
  let setupC ← (Task.Join.new : IO (Task.Join (Except String Unit)))
  let finishA ← (Task.Join.new : IO (Task.Join Unit))
  let finishC ← (Task.Join.new : IO (Task.Join Unit))
  let hostDoneA ← (Task.Join.new : IO (Task.Join (Except String Unit)))
  let hostDoneC ← (Task.Join.new : IO (Task.Join (Except String Unit)))
  let pushM := Runtime.sharedPush executorM
  let pushA := Runtime.sharedPush executorA
  let pushC := Runtime.sharedPush executorC
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loopM => do
          let peer ← HbPeer.start gate.entered framesSent
          let hostTaskA ← IO.asTask
            (hbHostEntry executorA setupA hostDoneA pushM
              (hbWorkerAProgram executorA peer.port gate pushM logA logB
                aResumed aSecond bDelivered setupA finishA hostDoneA))
            _root_.Task.Priority.dedicated
          let hostTaskC ← IO.asTask
            (hbHostEntry executorC setupC hostDoneC pushM
              (hbWorkerCProgram executorC peer.port pushM logC cDelivered
                setupC finishC hostDoneC))
            _root_.Task.Priority.dedicated
          let relationsOutcome : Except IO.Error (List Relation) ←
            try
              let result ← Runtime.runOn loopM executorM
                (hbBody peer gate pushA pushC logA logB logC
                  aResumed aSecond bDelivered cDelivered
                  setupA setupC finishA finishC hostDoneA hostDoneC hooks clock)
              hbAwaitHostTask hostTaskA
              hbAwaitHostTask hostTaskC
              pure result
            catch error =>
              NatsTransportLeanInTest.DispatchPeers.SpinGate.release gate
              hbResolvePlain finishA pushA ()
              hbResolvePlain finishC pushC ()
              hbAwaitHostTask hostTaskA
              hbAwaitHostTask hostTaskC
              pure (Except.error error)
          pure relationsOutcome
      finally
        stopRuntime "HB"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hbSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHb relations

/-! ## `HC` — a pull receiver resumes on the caller's carrier -/

/-- The subject the scripted peer delivers the pull frames on. -/
private def hcSubject : String := "dispatch.hc.subject"

/-- The sequence-numbered payloads the peer sends, in wire order: `"1"` and
`"2"`. -/
private def hcSentPayloads : List String := ["1", "2"]

/-- A controlled loopback peer for the HC scenario: it greets, answers the
handshake, and writes the two sequence-numbered frames once the pull
subscription's `SUB` is recorded. -/
private structure HcPeer where
  listener : Runtime.Listener
  port : UInt16

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HcPeer.start : IO HcPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the HC loopback listener was bound to an IPv6 address")
  return { listener := listener, port := port }

/-- Write each payload's `MSG` frame in order, one whole frame per send. -/
private partial def hcSendFrames (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (sid : String) : List String → Task.EAsync IO.Error Unit
  | [] => pure ()
  | payload :: rest => do
    let _ ← Runtime.Conn.send conn hooks (arFrameLine hcSubject sid payload)
    hcSendFrames hooks conn sid rest

/-- Read the client's command lines. The handshake `PING` is answered with
`PONG`; when the pull subscription's `SUB` is recorded the peer writes both
scripted frames, and it keeps reading until the client closes. -/
private partial def hcReadCommands (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (sent : Bool) (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      hcReadCommands hooks conn sent rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      hcReadCommands hooks conn sent rest
    else if line.startsWith "SUB " then
      match arWakeParseSub line with
      | some (subject, sid) =>
        if subject == hcSubject && !sent then do
          hcSendFrames hooks conn sid hcSentPayloads
          hcReadCommands hooks conn true rest
        else
          hcReadCommands hooks conn sent rest
      | none => hcReadCommands hooks conn sent rest
    else hcReadCommands hooks conn sent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      hcReadCommands hooks conn sent (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def hcServeConnection (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  hcReadCommands hooks conn false ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HcPeer.serve (p : HcPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (hcServeConnection hooks conn)
  HcPeer.serve p hooks

/-- Park the caller's computation in `PullSubscription.take` under the watchdog
setup bound; the watchdog turns a hang into a setup failure and is never a
relation. -/
private def hcTakeBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error (Option Nats.Msg) := do
  let action : Task.EAsync IO.Error (Option Nats.Msg) :=
    hbLiftDispatch (pullTakeEAsync subscription)
  match ← withWatchdog clock action with
  | none =>
    throw (IO.userError
      "ContractDispatch: the HC pull take did not complete within the watchdog bound")
  | some (.ok message?) => pure message?
  | some (.error error) => throw error

/-- Acknowledge one pulled message under the watchdog setup bound. -/
private def hcAckBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error Unit := do
  let action : Task.EAsync IO.Error Unit :=
    hbLiftDispatch (pullAckEAsync subscription)
  match ← withWatchdog clock action with
  | none =>
    throw (IO.userError
      "ContractDispatch: the HC pull ack did not complete within the watchdog bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error

/-- The caller's pull loop: take each scripted frame, record the executing thread
id immediately after the parked take returns, record the payload, and
acknowledge before the next take. -/
private partial def hcPullFrames (clock : Runtime.Clock) (subscription : PullSubscription)
    (remaining : Nat) (afterTids : List Nat) (received : List String) :
    Task.EAsync IO.Error (List Nat × List String) := do
  if remaining == 0 then
    pure (afterTids, received)
  else do
    let message? ← hcTakeBounded clock subscription
    match message? with
    | some message =>
      let afterTid ← arLiftIO NatsTransportLeanInTest.DispatchPeers.currentThreadId
      let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
      hcAckBounded clock subscription
      hcPullFrames clock subscription (remaining - 1)
        (afterTids ++ [afterTid]) (received ++ [payload])
    | none =>
      throw (IO.userError
        "ContractDispatch: the HC pull home closed before delivering the scripted frames")

/-- Build the HC relation: the caller's executing thread id before the first
parked take equals the thread id recorded after each received message. -/
private def hcRelations (beforeTid : Nat) (afterTids : List Nat)
    (received : List String) : List Relation :=
  let allTids := beforeTid :: afterTids
  let sameTid := allTids.all (fun tid => tid == beforeTid)
  let enoughFrames := afterTids.length == hcSentPayloads.length
  [ { name := "pull-resumes-on-caller-carrier",
      holds := enoughFrames && sameTid,
      detail := s!"caller thread id before first take = {beforeTid}; after each received \
message = {repr afterTids}; delivered payloads = {repr received}" } ]

/-- The HC scenario body: start one episode, subscribe with the public pull
home, record the caller's thread id before the first take, run the two-frame
pull loop, and close. -/
private def hcBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : HcPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HcPeer.serve peer hooks)
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let subscription ← boundedDispatch clock
    (Episode.subscribePull episode hcSubject)
  let beforeTid ← arLiftIO NatsTransportLeanInTest.DispatchPeers.currentThreadId
  let (afterTids, received) ← hcPullFrames clock subscription
    hcSentPayloads.length [] []
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (hcRelations beforeTid afterTids received)

/-- Report the HC relations with `HC|` lines and the result line. -/
private def reportHc (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HC|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HC|result|PASS|{relations.length} relations"
  else
    IO.println s!"HC|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HC setup failure: the run never reached its observations. -/
private def hcSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HC|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `hc` selector. -/
private def runHc : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← HcPeer.start
          let body : Task.EAsync IO.Error (List Relation) :=
            hcBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "HC"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hcSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHc relations

/-! ## `HW` — the not-yet-scheduled window applies the bounded-with-drop policy -/

/-- The subject the HW subscription receives on. -/
private def hwSubject : String := "dispatch.hw.subject"

/-- The bounded queue capacity carried by the subscription's `Nats.Options`. -/
private def hwQueueCapacity : Nat := 2

/-- The number of sequence-numbered messages the peer delivers: N > k. -/
private def hwMessageCount : Nat := 5

/-- The sequence-numbered payloads the peer delivers, in wire order. -/
private def hwPayloads : List String :=
  (List.range hwMessageCount).map (fun index => s!"hw-{index + 1}")

/-- One `MSG` frame batch for the delivered payloads, in wire order. -/
private def hwFrameBatch (subject sid : String) (payloads : List String) : ByteArray :=
  payloads.foldl (fun acc payload => acc ++ arFrameLine subject sid payload) ByteArray.empty

/-- Resolve the peer's recorded subscription sid from its own read loop. -/
private def hwResolveSid (cell : Task.Join String) (sid : String) : Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (show Task.Async Unit from do
    let push ← Task.Async.push
    let _ ← Task.Async.ofIO (Task.Join.resolveFirst? cell push sid)
    pure ())

/-- A controlled loopback peer for the HW scenario: it greets, answers the
handshake, records the subscription's `SUB` sid, and once that `SUB` is observed
writes all N `MSG` frames in one whole buffer before answering any later flush
`PING`. -/
private structure HwPeer where
  listener : Runtime.Listener
  port : UInt16
  /-- Resolved with the sid the peer read from the subscription's `SUB`. -/
  sidCell : Task.Join String

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HwPeer.start : IO HwPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the HW loopback listener was bound to an IPv6 address")
  let sidCell ← (Task.Join.new : IO (Task.Join String))
  return { listener := listener, port := port, sidCell := sidCell }

/-- Read the client's command lines. `PING` is answered with `PONG`; on the
`SUB` for the HW subject the peer records the sid and writes all N `MSG` frames
in one buffer. -/
private partial def HwPeer.readCommands (p : HwPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      HwPeer.readCommands p hooks conn rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      HwPeer.readCommands p hooks conn rest
    else if line.startsWith "SUB " then
      match arWakeParseSub line with
      | some (subject, sid) =>
        if subject == hwSubject then do
          let _ ← Runtime.Conn.send conn hooks (hwFrameBatch subject sid hwPayloads)
          hwResolveSid p.sidCell sid
          HwPeer.readCommands p hooks conn rest
        else
          HwPeer.readCommands p hooks conn rest
      | none => HwPeer.readCommands p hooks conn rest
    else
      HwPeer.readCommands p hooks conn rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      HwPeer.readCommands p hooks conn (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def HwPeer.serveConnection (p : HwPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  HwPeer.readCommands p hooks conn ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HwPeer.serve (p : HwPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (HwPeer.serveConnection p hooks conn)
  HwPeer.serve p hooks

/-- Park the caller's computation in `PullSubscription.take` under the watchdog
setup bound; the watchdog turns a hang into a setup failure and is never a
relation. -/
private def hwTakeBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error (Option Nats.Msg) := do
  let action : Task.EAsync IO.Error (Option Nats.Msg) :=
    hbLiftDispatch (pullTakeEAsync subscription)
  match ← withWatchdog clock action with
  | none =>
    throw (IO.userError
      "ContractDispatch: the HW pull take did not complete within the watchdog bound")
  | some (.ok message?) => pure message?
  | some (.error error) => throw error

/-- Acknowledge one pulled message under the watchdog setup bound. -/
private def hwAckBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error Unit := do
  let action : Task.EAsync IO.Error Unit :=
    hbLiftDispatch (pullAckEAsync subscription)
  match ← withWatchdog clock action with
  | none =>
    throw (IO.userError
      "ContractDispatch: the HW pull ack did not complete within the watchdog bound")
  | some (.ok ()) => pure ()
  | some (.error error) => throw error

/-- The caller's take/ack loop for the retained messages: take one message,
record its payload, and acknowledge it before the next take. A closed home ends
the loop with the payloads already taken. -/
private partial def hwPullRetained (clock : Runtime.Clock) (subscription : PullSubscription)
    (remaining : Nat) (received : List String) :
    Task.EAsync IO.Error (List String) := do
  if remaining == 0 then
    pure received
  else do
    let message? ← hwTakeBounded clock subscription
    match message? with
    | some message =>
      let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
      hwAckBounded clock subscription
      hwPullRetained clock subscription (remaining - 1) (received ++ [payload])
    | none => pure received

/-- Build the HW relations from the subscription observation taken before the
first take and the payloads the take/ack loop delivered. -/
private def hwRelations (sid : String) (observed : Option SubscriptionObservation)
    (pulled : List String) : List Relation :=
  let k := hwQueueCapacity
  let n := hwMessageCount
  let retainedExpected := hwPayloads.take k
  let droppedExpected := hwPayloads.drop k
  let droppedAbsent := droppedExpected.all (fun payload => !pulled.contains payload)
  let deliverOk := pulled == retainedExpected && droppedAbsent
  match observed with
  | none =>
    [ { name := "retained-set-bounded", holds := false,
        detail := s!"observeSubscription {repr sid} returned none" },
      { name := "drops-counted", holds := false,
        detail := s!"observeSubscription {repr sid} returned none; expected received={n}, \
dropped={n - k}, slowConsumer reported" },
      { name := "retained-deliver-in-order-after-start", holds := deliverOk,
        detail := s!"take loop delivered {repr pulled}; expected retained sequence \
{repr retainedExpected}; dropped payloads {repr droppedExpected} absent = {droppedAbsent}" } ]
  | some obs =>
    let boundedOk := obs.sid == sid && obs.queued == k && obs.queued <= k &&
      obs.delivered == 0 && !obs.inFlight && !obs.blocked
    let dropsOk := obs.sid == sid && obs.received == n && obs.dropped == n - k &&
      obs.slowConsumer && obs.slowConsumerReports >= 1
    [ { name := "retained-set-bounded", holds := boundedOk,
        detail := s!"sid {repr obs.sid} (subscribed {repr sid}): queued={obs.queued}, \
inFlight={obs.inFlight}, delivered={obs.delivered}, blocked={obs.blocked}; policy capacity k={k}" },
      { name := "drops-counted", holds := dropsOk,
        detail := s!"sid {repr obs.sid}: received={obs.received}, dropped={obs.dropped}, \
expected dropped = N-k = {n - k} with received = N = {n}; slowConsumer={obs.slowConsumer}, \
slowConsumerReports={obs.slowConsumerReports}" },
      { name := "retained-deliver-in-order-after-start", holds := deliverOk,
        detail := s!"take loop delivered {repr pulled}; expected retained sequence \
{repr retainedExpected}; dropped payloads {repr droppedExpected} absent = {droppedAbsent}" } ]

/-- The HW scenario body: start one episode, subscribe the caller-owned pull
home under a bounded-with-drop policy (capacity k, `dropNewest`) with no
receiver, let the peer deliver N > k numbered messages, flush so every arrival
is applied before sampling, observe the subscription before the first take,
then take and acknowledge the retained messages in wire order and close. -/
private def hwBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : HwPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HwPeer.serve peer hooks)
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let options : Nats.Options :=
    { queueCapacity := hwQueueCapacity, queuePolicy := .dropNewest }
  let subscription ← boundedDispatch clock
    (Episode.subscribePull episode hwSubject none options)
  let sid ← arAwaitBounded clock peer.sidCell "peer subscription sid"
  let _ ← boundedDispatch clock (Episode.flush episode)
  let observed ← boundedDispatch clock (Episode.observeSubscription episode sid)
  let pulled ← hwPullRetained clock subscription hwQueueCapacity []
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (hwRelations sid observed pulled)

/-- Report the HW relations with `HW|` lines and the result line. -/
private def reportHw (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HW|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HW|result|PASS|{relations.length} relations"
  else
    IO.println s!"HW|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HW setup failure: the run never reached its observations. -/
private def hwSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HW|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `hw` selector. -/
private def runHw : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← HwPeer.start
          let body : Task.EAsync IO.Error (List Relation) :=
            hwBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "HW"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hwSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHw relations

/-! ## `HF` — per-home fault scoping and keep-serving on the public delivery surface -/

/-- Subscription A's subject, the faulting home. -/
private def hfSubjectA : String := "dispatch.hf.a"

/-- Subscription B's subject, the recording sibling home. -/
private def hfSubjectB : String := "dispatch.hf.b"

/-- The controlled error A's handler raises on every delivered message. -/
private def hfFaultText : String := "transport-leanin controlled dispatch fault"

/-- The first message the peer sends for A. -/
private def hfPayloadsA1 : List String := ["hf-a-1"]

/-- The second message the peer sends for A. -/
private def hfPayloadsA2 : List String := ["hf-a-2"]

/-- The third message the peer sends for A. -/
private def hfPayloadsA3 : List String := ["hf-a-3"]

/-- The fourth message the peer sends for A, the final in-flight probe. -/
private def hfPayloadsA4 : List String := ["hf-a-4"]

/-- The first pair of messages the peer sends for B. -/
private def hfPayloadsBFirst : List String := ["hf-b-1", "hf-b-2"]

/-- The second pair of messages the peer sends for B. -/
private def hfPayloadsBSecond : List String := ["hf-b-3", "hf-b-4"]

/-- Every payload the peer sends for B, in wire order. -/
private def hfPayloadsB : List String := hfPayloadsBFirst ++ hfPayloadsBSecond

/-- A controlled loopback peer for the HF scenario. It sends A's first frame
once both subscriptions are registered; each later flush `PING` releases the
next wave (A's second frame, B's first pair, A's third with B's second pair,
then A's fourth) before its `PONG`. -/
private structure HfPeer where
  listener : Runtime.Listener
  port : UInt16

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HfPeer.start : IO HfPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the HF loopback listener was bound to an IPv6 address")
  return { listener := listener, port := port }

/-- Read the client's command lines. The handshake `PING` is answered with
`PONG`; once both subscriptions are recorded A's first frame is written; each
later flush `PING` writes the next peer-gated wave before its `PONG`. -/
private partial def HfPeer.readCommands (p : HfPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sidA? sidB? : Option String) (initialSent : Bool)
    (flushes : Nat) (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes rest
    else if line == "PING" then
      match sidA?, sidB? with
      | some aSid, some bSid =>
        let _ ← match flushes with
          | 0 =>
            HaPeer.sendFrames hooks conn hfSubjectA aSid hfPayloadsA2
          | 1 =>
            HaPeer.sendFrames hooks conn hfSubjectB bSid hfPayloadsBFirst
          | 2 => do
            let _ ← HaPeer.sendFrames hooks conn hfSubjectA aSid hfPayloadsA3
            HaPeer.sendFrames hooks conn hfSubjectB bSid hfPayloadsBSecond
          | 3 =>
            HaPeer.sendFrames hooks conn hfSubjectA aSid hfPayloadsA4
          | _ => pure ()
        let _ ← Runtime.Conn.send conn hooks peerPongLine
        HfPeer.readCommands p hooks conn sidA? sidB? initialSent (flushes + 1) rest
      | _, _ =>
        let _ ← Runtime.Conn.send conn hooks peerPongLine
        HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes rest
    else if line.startsWith "SUB " then
      match haParseSub line with
      | some (subject, sid) =>
        if subject == hfSubjectA then
          if !initialSent then
            match sidB? with
            | some _ => do
              let _ ← HaPeer.sendFrames hooks conn hfSubjectA sid hfPayloadsA1
              HfPeer.readCommands p hooks conn (some sid) sidB? true flushes rest
            | none =>
              HfPeer.readCommands p hooks conn (some sid) sidB? initialSent flushes rest
          else
            HfPeer.readCommands p hooks conn (some sid) sidB? initialSent flushes rest
        else if subject == hfSubjectB then
          match sidA? with
          | some aSid =>
            if !initialSent then do
              let _ ← HaPeer.sendFrames hooks conn hfSubjectA aSid hfPayloadsA1
              HfPeer.readCommands p hooks conn sidA? (some sid) true flushes rest
            else
              HfPeer.readCommands p hooks conn sidA? (some sid) initialSent flushes rest
          | none =>
            HfPeer.readCommands p hooks conn sidA? (some sid) initialSent flushes rest
        else
          HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes rest
      | none => HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes rest
    else
      HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      HfPeer.readCommands p hooks conn sidA? sidB? initialSent flushes (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read the client's
commands. -/
private def HfPeer.serveConnection (p : HfPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  HfPeer.readCommands p hooks conn none none false 0 ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HfPeer.serve (p : HfPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (HfPeer.serveConnection p hooks conn)
  HfPeer.serve p hooks

/-- A's handler: each delivered message takes the next per-delivery gate, parks
on it (announcing entry), resolves the matching throw signal, then raises the
controlled fault. A handler therefore faults on every message it is delivered
and never completes a delivery successfully. -/
private def hfFaultingHandler (gates : List NatsTransportLeanInTest.DispatchPeers.ParkGate)
    (signals : List (Task.Join Unit)) (index : IO.Ref Nat) : DeliveryHandler :=
  fun _message =>
    show LeanIn.Task.Async Unit from do
      let i ← LeanIn.Task.Async.ofIO (index.modifyGet fun n => (n, n + 1))
      match gates[i]?, signals[i]? with
      | some gate, some signal =>
        let _ ← gate.park
        let push ← LeanIn.Task.Async.push
        let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? signal push ())
        LeanIn.Task.Async.ofIO (throw (IO.userError hfFaultText) : IO Unit)
      | _, _ =>
        LeanIn.Task.Async.ofIO (throw (IO.userError hfFaultText) : IO Unit)

/-- Resolve each milestone cell whose delivery threshold has been reached. -/
private def hfResolveMilestones (milestones : List (Nat × Task.Join Unit))
    (count : Nat) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  for (threshold, cell) in milestones do
    if count >= threshold then
      let _ ← LeanIn.Task.Join.resolveFirst? cell push ()
      pure ()

/-- B's handler: records each delivered message in the test log and resolves
the delivery-count milestones the sample points await. -/
private def hfSiblingHandler (log : Std.Mutex (List Nats.Msg))
    (milestones : List (Nat × Task.Join Unit)) : DeliveryHandler :=
  fun message =>
    show LeanIn.Task.Async Unit from do
      let count ← LeanIn.Task.Async.ofIO (log.atomically do
        let entries ← get
        let next := entries ++ [message]
        set next
        pure next.length)
      let push ← LeanIn.Task.Async.push
      let _ ← LeanIn.Task.Async.ofIO (hfResolveMilestones milestones count push)
      pure ()

/-- Whether an observation binds the expected fault count and typed fault to
the subscribed A sid. -/
private def hfFaultObservationOk (aSid : String)
    (obs : Option SubscriptionObservation) (expected : Nat) : Bool :=
  match obs with
  | none => false
  | some o =>
    o.sid == aSid && o.faults == expected &&
      match o.lastFault with
      | some fault => fault.sid == aSid && fault.message == hfFaultText
      | none => false

/-- Render one subscription observation for a relation detail. -/
private def hfSummarizeObservation (obs : Option SubscriptionObservation) : String :=
  match obs with
  | none => "none"
  | some o =>
    let faultText := match o.lastFault with
      | some fault => s!"some(sid={repr fault.sid}, message={repr fault.message})"
      | none => "none"
    s!"sid={repr o.sid}, received={o.received}, delivered={o.delivered}, faults={o.faults}, lastFault={faultText}"

/-- Build the HF relations from the successive A observations, the B delivery
samples taken while A faulted, and the count of completed public flushes. -/
private def hfRelations (aSid : String)
    (obs1 obsSib1 obs2 obs3 : Option SubscriptionObservation)
    (bAt1 bAt2 : List String) (flushesCompleted : Nat) : List Relation :=
  let faultsOk :=
    hfFaultObservationOk aSid obs1 1 &&
    hfFaultObservationOk aSid obs2 2 &&
    hfFaultObservationOk aSid obs3 3
  let siblingOk :=
    bAt1 == hfPayloadsBFirst && bAt2 == hfPayloadsB &&
    hfFaultObservationOk aSid obsSib1 1 &&
    hfFaultObservationOk aSid obs2 2
  let keepServingOk := match obs1, obs2, obs3 with
    | some o1, some o2, some o3 =>
      o1.sid == aSid && o2.sid == aSid && o3.sid == aSid &&
      o1.faults >= 1 && o2.faults > o1.faults && o3.faults > o2.faults &&
      o1.received == 2 && o2.received == 3 && o3.received == 4 &&
      o1.delivered == 2 && o2.delivered == 3 && o3.delivered == 4
    | _, _, _ => false
  let connectionOk := flushesCompleted == 4 && match obs1, obs2, obs3 with
    | some _, some _, some _ => faultsOk
    | _, _, _ => false
  [ { name := "faults-typed-and-scoped",
      holds := faultsOk,
      detail := s!"A sid={repr aSid}; expected faults [1, 2, 3] with lastFault sid={repr aSid} \
message={repr hfFaultText}; observed: 1) {hfSummarizeObservation obs1}; 2) \
{hfSummarizeObservation obs2}; 3) {hfSummarizeObservation obs3}" },
    { name := "sibling-flows-during-faults",
      holds := siblingOk,
      detail := s!"B expected {repr hfPayloadsBFirst} then {repr hfPayloadsB}; recorded \
{repr bAt1} at A fault 1 ({hfSummarizeObservation obsSib1}) and {repr bAt2} at A fault 2 \
({hfSummarizeObservation obs2})" },
    { name := "keep-serving-after-faults",
      holds := keepServingOk,
      detail := s!"A expected received and delivered [2, 3, 4] across faults [1, 2, 3]; \
observed 1) {hfSummarizeObservation obs1}; 2) {hfSummarizeObservation obs2}; 3) \
{hfSummarizeObservation obs3}" },
    { name := "connection-stays-live",
      holds := connectionOk,
      detail := s!"{flushesCompleted} public Episode.flush controls completed while A's handler \
faulted; observed 1) {hfSummarizeObservation obs1}; 2) {hfSummarizeObservation obs2}; 3) \
{hfSummarizeObservation obs3}" } ]

/-- The HF scenario body: subscribe A (gate-then-fault handler) and B
(recording handler), drive peer-gated waves through the public flush control,
sample A's subscription observation after each recorded fault with the next
handler parked before it faults, sample B's deliveries while A is faulted, then
release the final handler and close. -/
private def hfBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : HfPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HfPeer.serve peer hooks)
  let gate1 ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ParkGate.new
  let gate2 ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ParkGate.new
  let gate3 ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ParkGate.new
  let gate4 ← arLiftIO NatsTransportLeanInTest.DispatchPeers.ParkGate.new
  let signal1 ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let signal2 ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let signal3 ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let signal4 ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let bMilestoneTwo ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let bMilestoneFour ← arLiftIO (Task.Join.new : IO (Task.Join Unit))
  let logB ← arLiftIO (Std.Mutex.new ([] : List Nats.Msg))
  let aIndex ← arLiftIO (IO.mkRef (0 : Nat))
  let handlerA := hfFaultingHandler [gate1, gate2, gate3, gate4]
    [signal1, signal2, signal3, signal4] aIndex
  let handlerB := hfSiblingHandler logB [(2, bMilestoneTwo), (4, bMilestoneFour)]
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let aSid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode hfSubjectA handlerA SubscriptionAffinity.bound)
  let _bSid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode hfSubjectB handlerB SubscriptionAffinity.bound)
  let _ ← arAwaitBounded clock gate1.entered "A first handler entry"
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate1)
  let _ ← boundedDispatch clock (Episode.flush episode)
  let _ ← arAwaitBounded clock gate2.entered "A second handler entry after fault 1"
  let obs1 ← boundedDispatch clock (Episode.observeSubscription episode aSid)
  let _ ← boundedDispatch clock (Episode.flush episode)
  let _ ← arAwaitBounded clock bMilestoneTwo "B deliveries during fault 1"
  let bBytes1 ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logB)
  let bAt1 := arWakeDecode bBytes1
  let obsSib1 ← boundedDispatch clock (Episode.observeSubscription episode aSid)
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate2)
  let _ ← boundedDispatch clock (Episode.flush episode)
  let _ ← arAwaitBounded clock gate3.entered "A third handler entry after fault 2"
  let _ ← arAwaitBounded clock bMilestoneFour "B deliveries during fault 2"
  let bBytes2 ← arLiftIO (NatsTransportLeanInTest.DispatchPeers.recordedPayloads logB)
  let bAt2 := arWakeDecode bBytes2
  let obs2 ← boundedDispatch clock (Episode.observeSubscription episode aSid)
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate3)
  let _ ← boundedDispatch clock (Episode.flush episode)
  let _ ← arAwaitBounded clock gate4.entered "A fourth handler entry after fault 3"
  let obs3 ← boundedDispatch clock (Episode.observeSubscription episode aSid)
  let _ ← Task.EAsync.ofAsync
    (NatsTransportLeanInTest.DispatchPeers.ParkGate.releaseFromTask gate4)
  let _ ← arAwaitBounded clock signal4 "A fourth handler throw"
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure (hfRelations aSid obs1 obsSib1 obs2 obs3 bAt1 bAt2 4)

/-- Report the HF relations with `HF|` lines and the result line. -/
private def reportHf (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HF|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HF|result|PASS|{relations.length} relations"
  else
    IO.println s!"HF|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HF setup failure: the run never reached its observations. -/
private def hfSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HF|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `hf` selector. -/
private def runHf : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← HfPeer.start
          let body : Task.EAsync IO.Error (List Relation) :=
            hfBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "HF"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hfSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHf relations

/-! ## `HQ` — queue-group distribution over a real loopback broker -/

/-- The broker version every broker observation is pinned to. -/
private def hqPinnedBrokerVersion : String := "nats-server: v2.15.3"

/-- Check the broker binary version the harness pins. -/
private def hqCheckBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"HQ|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == hqPinnedBrokerVersion then return true
  IO.eprintln s!"HQ|setup|nats-server reports {version}; the scenario is pinned to \
{hqPinnedBrokerVersion}"
  return false

/-- A running loopback broker, its debug/trace log and the way to stop it. -/
private structure HqBroker where
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The server's debug/trace log. -/
  log : IO String
  /-- Stop the server and reap the child. Idempotent. -/
  stop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def hqIsAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- The port in the first URL that begins with `marker`, from a ports file. -/
private def hqPortAfter (ports : String) (marker : String) : Option UInt16 :=
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile hqIsAsciiDigit
    match (String.ofList digits).toNat? with
    | some port => if port < 65536 then some port.toUInt16 else none
    | none => none
  | _ => none

/-- The server configuration: a loopback wildcard port and the trace log. -/
private def hqBrokerConfiguration (logFile : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\n" ++
    "debug: true\ntrace: true\nlog_file: \"" ++ logFile.toString ++ "\"\n"

/-- Poll the broker's exit at 50 ms intervals for at most `fuel` steps. -/
private partial def brokerAwaitExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (fuel : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => pure true
  | none =>
    if fuel == 0 then pure false
    else do
      IO.sleep 50
      brokerAwaitExit child (fuel - 1)

/-- The broker log content for a timeout diagnostic; unreadable logs are named. -/
private def readLogForTimeout (logFile : System.FilePath) : IO String := do
  try
    IO.FS.readFile logFile
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => pure s!"<cannot read broker log {logFile}: {error}>"

/-- Wait for the server's ports file, then read the listener's port from it using
`marker`. A present-but-partial ports file is retried until the deadline; a
timeout reports the ports file content and the broker log. -/
private partial def hqWaitForPort {cfg : IO.Process.StdioConfig}
    (directory : System.FilePath) (logFile : System.FilePath)
    (child : IO.Process.Child cfg) (marker : String) : Nat → IO UInt16
  | 0 => do
    let logText ← readLogForTimeout logFile
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL within the \
deadline: {ports}\nbroker log:\n{logText}")
    | none =>
      throw (IO.userError s!"nats-server did not write a ports file within the deadline\n\
broker log:\n{logText}")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match hqPortAfter ports marker with
      | some port => return port
      | none =>
        match ← child.tryWait with
        | some code =>
          throw (IO.userError s!"nats-server exited with status {code} before writing a \
{marker} URL in its ports file: {ports}")
        | none =>
          IO.sleep 20
          hqWaitForPort directory logFile child marker fuel
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        hqWaitForPort directory logFile child marker fuel

/-- Run `action` against a freshly started loopback broker and stop the broker
afterwards however the action ends. -/
private def withHqBroker {α : Type} (action : HqBroker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (hqBrokerConfiguration logFile)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← hqWaitForPort directory logFile child "nats://127.0.0.1:" 1500
      action { port, log, stop }
    finally
      stop

/-! ### Broker trace parsing -/

/-- One traced command, with the connection id the server named it by. -/
private structure HqTraceRow where
  /-- The accepted connection id. -/
  cid : Nat
  /-- The command text after the connection id, client tag removed. -/
  text : String

/-- Drop the quoted client tag a line carries after the connection id. -/
private def hqDropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- One trace line's accepted-connection id and command text. -/
private def hqParseTraceRow (line : String) : Option HqTraceRow :=
  match line.splitOn " - cid:" with
  | _ :: rest :: _ =>
    match rest.splitOn " - " with
    | idText :: tail =>
      match idText.toNat? with
      | some cid => some { cid, text := hqDropClientTag (String.intercalate " - " tail) }
      | none => none
    | [] => none
  | _ => none

/-- The server's log lines, each bound to the connection id it names. -/
private def hqTraceRows (log : String) : List HqTraceRow :=
  (log.splitOn "\n").filterMap hqParseTraceRow

/-- One parsed `SUB`: the accepted connection it arrived on, the subject it
names, and its queue group when the frame declares one. -/
private structure HqSubscribeRow where
  /-- The accepted connection the server parsed the subscribe on. -/
  cid : Nat
  /-- The subject field. -/
  subject : String
  /-- The queue-group field, when the frame declares one. -/
  queueGroup : Option String

/-- Split on spaces, dropping the empty fields a run of spaces would otherwise
contribute. -/
private def hqSpaceTokens (text : String) : List String :=
  (text.splitOn " ").filter fun token => !token.isEmpty

/-- The subject, optional queue group, and sid fields of one subscribe line. -/
private def hqSubscribeFields (cid : Nat) (tokens : List String) :
    Option HqSubscribeRow :=
  match tokens with
  | [subject, _sid] => some { cid, subject, queueGroup := none }
  | [subject, queueGroup, _sid] => some { cid, subject, queueGroup := some queueGroup }
  | _ => none

/-- The subscription a trace line records, when the line is an inbound
subscribe. -/
private def hqSubscribeRow (row : HqTraceRow) : Option HqSubscribeRow :=
  match row.text.dropPrefix? "<<- [SUB " with
  | some inner =>
    match inner.dropSuffix? "]" with
    | some fields => hqSubscribeFields row.cid (hqSpaceTokens fields.toString)
    | none => none
  | none => none

/-! ### Scenario configuration -/

/-- The one subject and one queue group both dispatch episodes subscribe. -/
private def hqSubject : String := "dispatch.hq.subject"

/-- The queue group both episode subscriptions name. -/
private def hqQueueGroup : String := "dispatch-hq-group"

/-- Member A's per-connection marker subject, used to bind its traced `SUB`. -/
private def hqMarkerA : String := "dispatch.hq.member.a"

/-- Member B's per-connection marker subject, used to bind its traced `SUB`. -/
private def hqMarkerB : String := "dispatch.hq.member.b"

/-- The ordered payloads the caller publishes. -/
private def hqSentPayloads : List String :=
  (List.range 20).map (fun index => s!"hq-{index + 1}")

/-- The driver's bound on carrier establishment, subscription and close. -/
private def hqBoundMs : Nat := 15000

/-- The driver's pacing bound on the union of member deliveries. -/
private def hqDeliveryBoundMs : Nat := 10000

/-! ### Polling helper for promise bounds -/

/-- Poll a promise's result task to an absolute monotone deadline in
milliseconds. `none` is the deadline winning; the run uses this only as a setup
bound, never to decide that an event happened. -/
private partial def hqPollPromise {α : Type} (waiting : _root_.Task (Option α))
    (deadline : Nat) : IO (Option α) := do
  if ← IO.hasFinished waiting then
    IO.wait waiting
  else if (← IO.monoMsNow) ≥ deadline then
    pure none
  else
    IO.sleep 5
    hqPollPromise waiting deadline

/-- Wait for a promise's resolution bounded by an absolute deadline. -/
private def hqAwaitPromiseBefore {α : Type} (deadline : Nat)
    (promise : IO.Promise α) : IO (Option α) :=
  hqPollPromise (IO.Promise.result? promise) deadline

/-! ### Member and caller carriers -/

/-- A handle whose cell one side awaits and the other resolves. -/
private def hqNewTask (α : Type) : IO (LeanIn.Task.Task α) := do
  let cell ← LeanIn.Task.Join.new (α := α)
  let token ← LeanIn.Task.Cancel.new
  pure ⟨cell, token⟩

/-- Reveal a client computation's typed failure as its `Except` value on the
driver's `IO.Error` channel. -/
private def hqCaptureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Start one member's episode, subscribe it to the shared subject and queue
group through the public episode surface, subscribe a marker subject on the same
connection so the broker trace can bind that member's connection, and flush so
the broker has parsed both `SUB` frames before readiness resolves. -/
private def hqMemberSetup {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (clock : Runtime.Clock) (port : UInt16) (handler : DeliveryHandler)
    (sharedSubject markerSubject queueGroup : String) :
    Task.EAsync IO.Error Episode := do
  let config : Config :=
    { address := Runtime.loopback port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sharedSid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode sharedSubject handler SubscriptionAffinity.bound
      (queueGroup := some queueGroup))
  let _markerSid ← boundedDispatch clock (Episode.subscribe episode markerSubject)
  let _ ← boundedDispatch clock (Episode.flush episode)
  pure episode

/-- Close one member's episode through the public close and waitClosed routes. -/
private def hqMemberClose (clock : Runtime.Clock) (episode : Episode) :
    Task.EAsync IO.Error Unit := do
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure ()

/-- Run one member carrier: start its episode and queue-group subscription on
its own persistent carrier loop, report readiness, wait for the driver's finish
signal, then close the episode and report the close outcome. -/
private def hqMemberRun {cap : Nat} (tag : String) (port : UInt16)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (handler : DeliveryHandler) (sharedSubject markerSubject queueGroup : String)
    (finish : LeanIn.Task.Task Unit)
    (ready : IO.Promise (Except String Unit))
    (closed : IO.Promise (Except String Unit)) : IO Unit := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let readySent ← IO.mkRef false
  let reportReady (result : Except String Unit) : IO Unit := do
    if !(← readySent.get) then
      readySent.set true
      IO.Promise.resolve result ready
  let outcome : Except String Unit ← try
      Runtime.withCarrierLoop fun loop => do
        let setup ← Runtime.runOn loop executor
          (hqMemberSetup executor clock port handler sharedSubject markerSubject queueGroup)
        match setup with
        | .error error => pure (Except.error s!"{tag}: {error}")
        | .ok episode => do
          reportReady (.ok ())
          let _ ← Runtime.runOn loop executor (LeanIn.Task.Async.await finish)
          let closeResult ← Runtime.runOn loop executor (hqMemberClose clock episode)
          match closeResult with
          | .ok () => pure (.ok ())
          | .error error => pure (.error s!"{tag}: the close step failed: {error}")
    catch error => pure (Except.error s!"{tag}: the carrier loop failed: {error}")
  match outcome with
  | .ok () => IO.Promise.resolve (.ok ()) closed
  | .error message =>
    reportReady (.error message)
    IO.Promise.resolve (.error message) closed

/-- The caller's public connection and its short-lived client handle. -/
private structure HqCaller where
  connection : Nats.Transport.LeanIn.Connection
  client : Nats.Transport.LeanIn.Client

/-- Start the caller's public connection and client handle on its own carrier
loop. -/
private def hqCallerStart {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (port : UInt16) :
    Task.EAsync IO.Error HqCaller := do
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000,
      inboxId := "dispatch-hq-caller", allowReconnect := false }
  match ← hqCaptureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error =>
    throw (IO.userError s!"the caller connection did not start: {error.message}")
  | .ok connection =>
    match ← hqCaptureClient (Nats.Transport.LeanIn.Connection.client connection {}) with
    | .error error =>
      throw (IO.userError s!"the caller client handle was refused: {error.message}")
    | .ok client => pure { connection, client }

/-- Publish the ordered payloads on the caller client handle in order, flush so
the broker has parsed every `PUB`, then close the caller connection. -/
private def hqCallerPublish (caller : HqCaller) (subject : String)
    (payloads : List String) : Task.EAsync IO.Error Unit := do
  for payload in payloads do
    match ← hqCaptureClient
        (Nats.Transport.LeanIn.Client.publish caller.client subject payload.toUTF8) with
    | .error error =>
      throw (IO.userError s!"the caller publish failed: {error.message}")
    | .ok () => pure ()
  match ← hqCaptureClient (Nats.Transport.LeanIn.Connection.flush caller.connection 5000) with
  | .error error => throw (IO.userError s!"the caller flush failed: {error.message}")
  | .ok () => pure ()
  match ← hqCaptureClient (Nats.Transport.LeanIn.Connection.close caller.connection) with
  | .error error => throw (IO.userError s!"the caller close failed: {error.message}")
  | .ok () => pure ()

/-- Run the caller carrier: start the public client, report readiness, publish
the ordered payloads and flush and close, reporting the outcome to `done`. -/
private def hqCallerRun {cap : Nat} (port : UInt16)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (subject : String) (payloads : List String)
    (started : IO.Promise (Except String Unit))
    (done : IO.Promise (Except String Unit)) : IO Unit := do
  let startedSent ← IO.mkRef false
  let reportStarted (result : Except String Unit) : IO Unit := do
    if !(← startedSent.get) then
      startedSent.set true
      IO.Promise.resolve result started
  let outcome : Except String Unit ← try
      Runtime.withCarrierLoop fun loop => do
        let startResult ← Runtime.runOn loop executor (hqCallerStart executor port)
        match startResult with
        | .error error =>
          let message := s!"the caller carrier failed: {error}"
          reportStarted (.error message)
          pure (Except.error message)
        | .ok caller => do
          reportStarted (.ok ())
          let publishResult ← Runtime.runOn loop executor
            (hqCallerPublish caller subject payloads)
          match publishResult with
          | .ok () => pure (.ok ())
          | .error error => pure (.error s!"the caller carrier failed: {error}")
    catch error =>
      let message := s!"the caller carrier failed: {error}"
      reportStarted (.error message)
      pure (Except.error message)
  match outcome with
  | .ok () => IO.Promise.resolve (.ok ()) done
  | .error message => IO.Promise.resolve (.error message) done

/-! ### Relations -/

/-- Whether `delivered` is a subsequence of `sent` in `sent`'s order. -/
private def hqIsSubsequenceOf (sent : List String) (delivered : List String) : Bool :=
  match delivered with
  | [] => true
  | head :: tail =>
    match sent.dropWhile (fun item => item != head) with
    | [] => false
    | _ :: rest => hqIsSubsequenceOf rest tail

/-- Render one traced subscription. -/
private def hqRenderSubscribe (row : HqSubscribeRow) : String :=
  let group := match row.queueGroup with
    | some name => repr name
    | none => "none"
  s!"SUB {repr row.subject} with queue group {group} on connection {row.cid}"

/-- Build the HQ relations from both members' recorded payload sequences and the
broker's traced subscriptions. -/
private def hqRelations (deliveredA deliveredB : List String)
    (subscriptions : List HqSubscribeRow) : List Relation :=
  let sent := hqSentPayloads
  let combined := deliveredA ++ deliveredB
  let missing := sent.filter (fun payload => !combined.contains payload)
  let duplicated := sent.filter (fun payload =>
    (combined.filter (fun item => item == payload)).length > 1)
  let unexpected := combined.filter (fun item => !sent.contains item)
  let exactOk :=
    combined.length == sent.length &&
    sent.all (fun payload => (combined.filter (fun item => item == payload)).length == 1) &&
    combined.all (fun item => sent.contains item)
  let orderA := hqIsSubsequenceOf sent deliveredA
  let orderB := hqIsSubsequenceOf sent deliveredB
  let orderOk := orderA && orderB
  let markerCids (marker : String) : List Nat :=
    (subscriptions.filter (fun row => row.subject == marker)).map (fun row => row.cid)
  let sharedRows := subscriptions.filter (fun row => row.subject == hqSubject)
  let cidsA := markerCids hqMarkerA
  let cidsB := markerCids hqMarkerB
  let subsOk :=
    match cidsA, cidsB with
    | [cidA], [cidB] =>
      cidA != cidB &&
        sharedRows.length == 2 &&
        sharedRows.all (fun row => row.queueGroup == some hqQueueGroup) &&
        (sharedRows.filter (fun row => row.cid == cidA)).length == 1 &&
        (sharedRows.filter (fun row => row.cid == cidB)).length == 1
    | _, _ => false
  let renderSubs : String :=
    match subscriptions with
    | [] => "no traced subscriptions"
    | _ => String.intercalate "; " (subscriptions.map hqRenderSubscribe)
  [ { name := "group-distribution-exactly-once",
      holds := exactOk,
      detail := s!"sent {sent.length} payloads; member A delivered {deliveredA.length} \
{repr deliveredA}, member B delivered {deliveredB.length} {repr deliveredB}; union length \
{combined.length}, missing {repr missing}, duplicated {repr duplicated}, unexpected \
{repr unexpected}" },
    { name := "per-member-order-preserved",
      holds := orderOk,
      detail := s!"member A delivered {repr deliveredA} (subsequence of sent = {orderA}); \
member B delivered {repr deliveredB} (subsequence of sent = {orderB}); sent order {repr sent}" },
    { name := "group-on-both-members-subs",
      holds := subsOk,
      detail := s!"traced subscriptions: {renderSubs}; member A marker {repr hqMarkerA} \
connections {repr cidsA}, member B marker {repr hqMarkerB} connections {repr cidsB}; expected \
exactly one shared subject {repr hqSubject} SUB per member connection, each carrying queue group \
{repr hqQueueGroup}, on distinct connections" } ]

/-- Run the HQ scenario against one real loopback broker: two dedicated member
carriers each start a dispatch episode and subscribe the shared subject and
queue group through the public episode surface, a third dedicated carrier hosts
the public caller client that publishes the ordered payloads, and the driver
waits bounded for the union of member deliveries before reading the broker trace. -/
private def hqScenario (broker : HqBroker) : IO (List Relation) := do
  let executorA ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let executorB ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let callerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let logA ← Std.Mutex.new ([] : List String)
  let logB ← Std.Mutex.new ([] : List String)
  let total ← Std.Mutex.new (0 : Nat)
  let complete ← IO.Promise.new (α := Unit)
  let target := hqSentPayloads.length
  let handlerA :=
    NatsTransportLeanInTest.DispatchPeers.recordingGroupHandler logA total target complete
  let handlerB :=
    NatsTransportLeanInTest.DispatchPeers.recordingGroupHandler logB total target complete
  let finishA ← hqNewTask Unit
  let finishB ← hqNewTask Unit
  let readyA ← IO.Promise.new (α := Except String Unit)
  let readyB ← IO.Promise.new (α := Except String Unit)
  let closedA ← IO.Promise.new (α := Except String Unit)
  let closedB ← IO.Promise.new (α := Except String Unit)
  let carrierA ← IO.asTask
    (hqMemberRun "member A" broker.port executorA handlerA hqSubject hqMarkerA hqQueueGroup
      finishA readyA closedA)
    _root_.Task.Priority.dedicated
  let carrierB ← IO.asTask
    (hqMemberRun "member B" broker.port executorB handlerB hqSubject hqMarkerB hqQueueGroup
      finishB readyB closedB)
    _root_.Task.Priority.dedicated
  let readyDeadline := (← IO.monoMsNow) + hqBoundMs
  let readyOutcomeA ← hqAwaitPromiseBefore readyDeadline readyA
  let readyOutcomeB ← hqAwaitPromiseBefore readyDeadline readyB
  let requireReady (tag : String) (outcome : Option (Except String Unit)) : IO Unit := do
    match outcome with
    | some (.ok ()) => pure ()
    | some (.error message) => throw (IO.userError s!"{tag}: {message}")
    | none => throw (IO.userError s!"{tag}: the episode did not subscribe within the bound")
  requireReady "member A" readyOutcomeA
  requireReady "member B" readyOutcomeB
  let callerStarted ← IO.Promise.new (α := Except String Unit)
  let callerDone ← IO.Promise.new (α := Except String Unit)
  let callerTask ← IO.asTask
    (hqCallerRun broker.port callerExecutor hqSubject hqSentPayloads callerStarted callerDone)
    _root_.Task.Priority.dedicated
  let startedDeadline := (← IO.monoMsNow) + hqBoundMs
  let startedOutcome ← hqAwaitPromiseBefore startedDeadline callerStarted
  match startedOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the caller: {message}")
  | none => throw (IO.userError "the caller client did not start within the bound")
  let doneDeadline := (← IO.monoMsNow) + hqBoundMs
  let doneOutcome ← hqAwaitPromiseBefore doneDeadline callerDone
  match doneOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the caller: {message}")
  | none => throw (IO.userError "the caller did not publish within the bound")
  let deliveryDeadline := (← IO.monoMsNow) + hqDeliveryBoundMs
  let _completed ← hqAwaitPromiseBefore deliveryDeadline complete
  let deliveredA ← NatsTransportLeanInTest.DispatchPeers.recordedPayloadTexts logA
  let deliveredB ← NatsTransportLeanInTest.DispatchPeers.recordedPayloadTexts logB
  LeanIn.Task.Join.resolve finishA.cell (Runtime.sharedPush executorA) ()
  LeanIn.Task.Join.resolve finishB.cell (Runtime.sharedPush executorB) ()
  let closeDeadline := (← IO.monoMsNow) + hqBoundMs
  let closedOutcomeA ← hqAwaitPromiseBefore closeDeadline closedA
  let closedOutcomeB ← hqAwaitPromiseBefore closeDeadline closedB
  let requireClosed (tag : String) (outcome : Option (Except String Unit)) : IO Unit := do
    match outcome with
    | some (.ok ()) => pure ()
    | some (.error message) => throw (IO.userError s!"{tag}: {message}")
    | none => throw (IO.userError s!"{tag}: the episode did not close within the bound")
  requireClosed "member A" closedOutcomeA
  requireClosed "member B" closedOutcomeB
  match ← IO.wait carrierA with
  | .error error => throw (IO.userError s!"the member A carrier failed: {error}")
  | .ok () => pure ()
  match ← IO.wait carrierB with
  | .error error => throw (IO.userError s!"the member B carrier failed: {error}")
  | .ok () => pure ()
  match ← IO.wait callerTask with
  | .error error => throw (IO.userError s!"the caller carrier failed: {error}")
  | .ok () => pure ()
  let rows := hqTraceRows (← broker.log)
  let subscriptions := rows.filterMap hqSubscribeRow
  pure (hqRelations deliveredA deliveredB subscriptions)

/-- Report the HQ relations with `HQ|` lines and the result line. -/
private def reportHq (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HQ|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HQ|result|PASS|{relations.length} relations"
  else
    IO.println s!"HQ|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HQ setup failure: the run never reached its observations. -/
private def hqSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HQ|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `hq` selector. -/
private def runHq : IO UInt32 := do
  unless ← hqCheckBrokerVersion do return 2
  let outcome : Except IO.Error (List Relation) ← try
      let relations ← withHqBroker fun broker => hqScenario broker
      pure (Except.ok relations)
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hqSetupFailure s!"hq: {error}"
  | .ok relations => reportHq relations

/-! ## `HD` — end-to-end publish/delivery order over a real loopback broker -/

/-- Check the broker binary version the harness pins, tagged for `hd`. -/
private def hdCheckBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"HD|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == hqPinnedBrokerVersion then return true
  IO.eprintln s!"HD|setup|nats-server reports {version}; the scenario is pinned to \
{hqPinnedBrokerVersion}"
  return false

/-- The one subject the episode subscribes and the caller publishes to. -/
private def hdSubject : String := "dispatch.hd.subject"

/-- The N = 50 ordered payloads the caller pipelines. -/
private def hdSentPayloads : List String :=
  (List.range 50).map (fun index => s!"hd-{index + 1}")

/-- The driver's bound on carrier establishment, subscription and close. -/
private def hdBoundMs : Nat := 15000

/-- The driver's bounded wait for the recording to complete. -/
private def hdDeliveryBoundMs : Nat := 10000

/-- Start the episode on its dedicated carrier, subscribe one subject through
the public bound-handler surface, and flush so the broker has parsed the `SUB`
before the caller publishes. Returns the episode and the subscription's sid. -/
private def hdEpisodeSetup {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (clock : Runtime.Clock) (port : UInt16) (handler : DeliveryHandler) :
    Task.EAsync IO.Error (Episode × String) := do
  let config : Config :=
    { address := Runtime.loopback port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let sid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode hdSubject handler SubscriptionAffinity.bound)
  let _ ← boundedDispatch clock (Episode.flush episode)
  pure (episode, sid)

/-- Close the episode through the public close and waitClosed routes. -/
private def hdEpisodeClose (clock : Runtime.Clock) (episode : Episode) :
    Task.EAsync IO.Error Unit := do
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure ()

/-- Render the post-unsubscribe observation for a relation detail. The closed
state is informational: the relation still judges the recorded sequence. -/
private def hdRenderObservation : Option SubscriptionObservation → String
  | none => "none"
  | some obs =>
    s!"some(sid={repr obs.sid}, queued={obs.queued}, received={obs.received}, \
delivered={obs.delivered}, inFlight={obs.inFlight}, faults={obs.faults})"

/-- Withdraw the subscription through the public unsubscribe route and read the
owner-held observation afterwards. -/
private def hdWithdraw (clock : Runtime.Clock) (episode : Episode) (sid : String) :
    Task.EAsync IO.Error String := do
  let _ ← boundedDispatch clock (Episode.unsubscribe episode sid)
  let observed ← boundedDispatch clock (Episode.observeSubscription episode sid)
  pure (hdRenderObservation observed)

/-- Run the episode carrier: establish the bound subscription on its own
persistent carrier loop, report readiness, wait for the driver's withdraw
signal, unsubscribe and report the post-unsubscribe observation, wait for the
driver's finish signal, then close the episode and report the close outcome. -/
private def hdEpisodeRun {cap : Nat} (tag : String) (port : UInt16)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (handler : DeliveryHandler)
    (withdraw : LeanIn.Task.Task Unit)
    (withdrawn : IO.Promise (Except String String))
    (finish : LeanIn.Task.Task Unit)
    (ready : IO.Promise (Except String Unit))
    (closed : IO.Promise (Except String Unit)) : IO Unit := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let readySent ← IO.mkRef false
  let reportReady (result : Except String Unit) : IO Unit := do
    if !(← readySent.get) then
      readySent.set true
      IO.Promise.resolve result ready
  let outcome : Except String Unit ← try
      Runtime.withCarrierLoop fun loop => do
        let setup ← Runtime.runOn loop executor
          (hdEpisodeSetup executor clock port handler)
        match setup with
        | .error error => pure (Except.error s!"{tag}: {error}")
        | .ok (episode, sid) => do
          reportReady (.ok ())
          let _ ← Runtime.runOn loop executor (LeanIn.Task.Async.await withdraw)
          let withdrawResult ← Runtime.runOn loop executor (hdWithdraw clock episode sid)
          match withdrawResult with
          | .error error =>
              let message := s!"{tag}: the unsubscribe step failed: {error}"
              IO.Promise.resolve (.error message) withdrawn
              pure (Except.error message)
          | .ok observed => do
              IO.Promise.resolve (.ok observed) withdrawn
              let _ ← Runtime.runOn loop executor (LeanIn.Task.Async.await finish)
              let closeResult ← Runtime.runOn loop executor (hdEpisodeClose clock episode)
              match closeResult with
              | .ok () => pure (.ok ())
              | .error error => pure (.error s!"{tag}: the close step failed: {error}")
    catch error => pure (Except.error s!"{tag}: the carrier loop failed: {error}")
  match outcome with
  | .ok () => IO.Promise.resolve (.ok ()) closed
  | .error message =>
    reportReady (.error message)
    IO.Promise.resolve (.error message) closed

/-- Build the HD relations from the subscription's recorded payload sequence
and the post-unsubscribe observation detail. -/
private def hdRelations (delivered : List String) (observed : String) : List Relation :=
  let sent := hdSentPayloads
  let orderOk := delivered == sent
  let missing := sent.filter (fun payload => !delivered.contains payload)
  let duplicated := sent.filter (fun payload =>
    (delivered.filter (fun item => item == payload)).length > 1)
  let unexpected := delivered.filter (fun item => !sent.contains item)
  let perPayloadOnce :=
    sent.all (fun payload => (delivered.filter (fun item => item == payload)).length == 1)
  let onceOk :=
    perPayloadOnce && missing.isEmpty && duplicated.isEmpty && unexpected.isEmpty &&
      delivered.length == sent.length
  [ { name := "end-to-end-order-preserved",
      holds := orderOk,
      detail := s!"sent sequence {repr sent} ({sent.length} payloads); delivered sequence \
{repr delivered} ({delivered.length} payloads); delivered equals sent = {orderOk}" },
    { name := "exactly-once-delivery",
      holds := onceOk,
      detail := s!"sent {sent.length} payloads, recorded {delivered.length}; every sent payload \
recorded exactly once = {perPayloadOnce}; missing {repr missing}, duplicated {repr duplicated}, \
unexpected {repr unexpected}; observeSubscription after unsubscribe returned {observed}" } ]

/-- Wrap the recording group handler so the completing delivery resolves
`returned` once the handler body has returned. The resolve fires only after the
call that reaches `target` returns, so an earlier delivery cannot satisfy the
wait. -/
private def hdRecordingHandlerReturned
    (log : Std.Mutex (List String)) (total : Std.Mutex Nat) (target : Nat)
    (complete : IO.Promise Unit) (returned : IO.Promise Unit) : DeliveryHandler :=
  let inner :=
    NatsTransportLeanInTest.DispatchPeers.recordingGroupHandler log total target complete
  fun message => do
    inner message
    let reached : Bool ← Task.Async.ofIO (total.atomically do
      let current ← get
      pure (current >= target))
    if reached then
      Task.Async.ofIO (do
        let _ ← IO.Promise.resolve () returned
        pure ())
    else pure ()

/-- Run the HD scenario against one real loopback broker: one dedicated episode
carrier subscribes a bound recording handler, one dedicated caller carrier
pipelines the 50 ordered publishes with one final flush, and after the recording
completes the driver closes the subscription through public `Episode.unsubscribe`,
awaits the completing handler's return, samples the recorded payloads, and only
then closes the episode. -/
private def hdScenario (broker : HqBroker) : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let callerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let log ← Std.Mutex.new ([] : List String)
  let total ← Std.Mutex.new (0 : Nat)
  let complete ← IO.Promise.new (α := Unit)
  let returned ← IO.Promise.new (α := Unit)
  let handler :=
    hdRecordingHandlerReturned log total hdSentPayloads.length complete returned
  let withdraw ← hqNewTask Unit
  let withdrawn ← IO.Promise.new (α := Except String String)
  let finish ← hqNewTask Unit
  let ready ← IO.Promise.new (α := Except String Unit)
  let closed ← IO.Promise.new (α := Except String Unit)
  let carrier ← IO.asTask
    (hdEpisodeRun "episode" broker.port executor handler withdraw withdrawn finish ready closed)
    _root_.Task.Priority.dedicated
  let readyDeadline := (← IO.monoMsNow) + hdBoundMs
  let readyOutcome ← hqAwaitPromiseBefore readyDeadline ready
  match readyOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the episode: {message}")
  | none => throw (IO.userError "the episode did not subscribe within the bound")
  let callerStarted ← IO.Promise.new (α := Except String Unit)
  let callerDone ← IO.Promise.new (α := Except String Unit)
  let callerTask ← IO.asTask
    (hqCallerRun broker.port callerExecutor hdSubject hdSentPayloads callerStarted callerDone)
    _root_.Task.Priority.dedicated
  let startedDeadline := (← IO.monoMsNow) + hdBoundMs
  let startedOutcome ← hqAwaitPromiseBefore startedDeadline callerStarted
  match startedOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the caller: {message}")
  | none => throw (IO.userError "the caller client did not start within the bound")
  let doneDeadline := (← IO.monoMsNow) + hdBoundMs
  let doneOutcome ← hqAwaitPromiseBefore doneDeadline callerDone
  match doneOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the caller: {message}")
  | none => throw (IO.userError "the caller did not publish within the bound")
  let deliveryDeadline := (← IO.monoMsNow) + hdDeliveryBoundMs
  let completed ← hqAwaitPromiseBefore deliveryDeadline complete
  LeanIn.Task.Join.resolve withdraw.cell (Runtime.sharedPush executor) ()
  let withdrawDeadline := (← IO.monoMsNow) + hdBoundMs
  let withdrawOutcome ← hqAwaitPromiseBefore withdrawDeadline withdrawn
  let observed ← match withdrawOutcome with
    | some (.ok observed) => pure observed
    | some (.error message) => throw (IO.userError s!"the episode: {message}")
    | none => throw (IO.userError "the unsubscribe did not complete within the bound")
  if completed.isSome then
    let returnedDeadline := (← IO.monoMsNow) + hdBoundMs
    let returnedOutcome ← hqAwaitPromiseBefore returnedDeadline returned
    match returnedOutcome with
    | some () => pure ()
    | none => throw (IO.userError "the completing handler did not return within the bound")
  else pure ()
  let delivered ← NatsTransportLeanInTest.DispatchPeers.recordedPayloadTexts log
  LeanIn.Task.Join.resolve finish.cell (Runtime.sharedPush executor) ()
  let closeDeadline := (← IO.monoMsNow) + hdBoundMs
  let closedOutcome ← hqAwaitPromiseBefore closeDeadline closed
  match closedOutcome with
  | some (.ok ()) => pure ()
  | some (.error message) => throw (IO.userError s!"the episode: {message}")
  | none => throw (IO.userError "the episode did not close within the bound")
  match ← IO.wait carrier with
  | .error error => throw (IO.userError s!"the episode carrier failed: {error}")
  | .ok () => pure ()
  match ← IO.wait callerTask with
  | .error error => throw (IO.userError s!"the caller carrier failed: {error}")
  | .ok () => pure ()
  pure (hdRelations delivered observed)

/-- Report the HD relations with `HD|` lines and the result line. -/
private def reportHd (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HD|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HD|result|PASS|{relations.length} relations"
  else
    IO.println s!"HD|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report an HD setup failure: the run never reached its observations. -/
private def hdSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HD|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `hd` selector. -/
private def runHd : IO UInt32 := do
  unless ← hdCheckBrokerVersion do return 2
  let outcome : Except IO.Error (List Relation) ← try
      let relations ← withHqBroker fun broker => hdScenario broker
      pure (Except.ok relations)
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hdSetupFailure s!"hd: {error}"
  | .ok relations => reportHd relations

/-! ## `HOFF` — the public bounded data/control handoff surface -/

/-- A test-owned strict owner wake route: records each incoming wake item in the
test cell and accepts it; the shared fallback is a no-op. -/
private def hoffWakeTarget (recorded : Std.Mutex (List LeanIn.Task.Item)) :
    LeanIn.Runtime.LaneHandoff.WakeTarget :=
  { ownerPush := some (fun item => do
      recorded.atomically do
        modify fun items => items ++ [item]
      pure .accepted)
    fallback := fun _ => pure () }

/-- Lift an `IO` action into the driver's failing layer. -/
private def hoffIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Lift a `BaseIO` action into the driver's failing layer. -/
private def hoffBase {α : Type} (act : BaseIO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO (liftM act))

/-- A fresh string handoff of the given capacities with the test owner wake
target attached once. -/
private def hoffHandoff (dataCapacity controlCapacity : Nat) :
    Task.EAsync IO.Error (Handoff String String) := do
  let recorded ← hoffBase (Std.Mutex.new ([] : List LeanIn.Task.Item))
  let handoff ← hoffIO
    (Handoff.new dataCapacity controlCapacity : IO (Handoff String String))
  let target := hoffWakeTarget recorded
  hoffIO (Handoff.attachOwner handoff target)
  pure handoff

/-- Run an already-built `Task.Async` computation in the driver's failing layer. -/
private def hoffAsync {α : Type} (a : Task.Async α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync a

/-- Await a spawned task handle in the driver's failing layer. -/
private def hoffAwaitTask {α : Type} (handle : Task.Task α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.await handle)

/-- Run `a`'s step and resolve `started` only after that step has been submitted
(entered; parked or returned), so a waiter observes the submission already made. -/
private def hoffSignalAfterSubmit {α : Type} (started : Task.Join Unit)
    (a : Task.Async α) : Task.Async α :=
  ⟨fun k ctx => do
    a.step k ctx
    let _ ← Task.Join.resolveFirst? started ctx.resume ()
    pure ()⟩

/-- Render an offer outcome by constructor. -/
private def hoffOfferTag : LeanIn.Runtime.LaneHandoff.OfferOutcome → String
  | .accepted => "accepted"
  | .full => "full"
  | .closed => "closed"

/-- Render a finish outcome by constructor. -/
private def hoffFinishTag : LeanIn.Runtime.LaneHandoff.FinishOutcome → String
  | .settled => "settled"
  | .notSealed => "notSealed"
  | .blocked => "blocked"

/-- Render a close phase by constructor. -/
private def hoffPhaseTag : LeanIn.Runtime.LaneHandoff.ClosePhase → String
  | .open => "open"
  | .closing => "closing"
  | .closed => "closed"

/-- Bind a data-batch take outcome to the exact item sequence it carries. -/
private def hoffBatchIs (expected : List String)
    (outcome : LeanIn.Runtime.LaneHandoff.BatchOutcome String) : Bool :=
  match outcome with
  | .batch items => items == expected
  | _ => false

/-- Render a data-batch take outcome by constructor. -/
private def hoffBatchTag
    (outcome : LeanIn.Runtime.LaneHandoff.BatchOutcome String) : String :=
  match outcome with
  | .batch items => s!"batch {repr items}"
  | .empty => "empty"
  | .closed => "closed"

/-- Bind a control take outcome to the exact item it carries. -/
private def hoffTakeIsItem (expected : String)
    (outcome : LeanIn.Runtime.LaneHandoff.TakeOutcome String) : Bool :=
  match outcome with
  | .item value => value == expected
  | _ => false

/-- Render a control take outcome by constructor. -/
private def hoffTakeTag
    (outcome : LeanIn.Runtime.LaneHandoff.TakeOutcome String) : String :=
  match outcome with
  | .item value => s!"item {repr value}"
  | .empty => "empty"
  | .closed => "closed"

/-- Scenario `hoff-offer`: full and sealed offers refuse or park with their
typed outcome. -/
private def hoffOfferBody : Task.EAsync IO.Error (List Relation) := do
  let h ← hoffHandoff 1 1
  let d1 : String := "d1"
  let d2 : String := "d2"
  let c1 : String := "c1"
  let c2 : String := "c2"
  let dataAccepted ← hoffBase (Handoff.tryOffer h d1)
  let dataFull ← hoffBase (Handoff.tryOffer h d2)
  let controlAccepted ← hoffBase (Handoff.tryOfferControl h c1)
  let controlFull ← hoffBase (Handoff.tryOfferControl h c2)
  hoffIO (Handoff.sealData h)
  let d3 : String := "d3"
  let dataSealed ← hoffBase (Handoff.tryOffer h d3)
  hoffIO (Handoff.sealControl h)
  let c3 : String := "c3"
  let controlSealed ← hoffBase (Handoff.tryOfferControl h c3)
  let hBlock ← hoffHandoff 1 1
  let bd1 : String := "d1"
  let bd2 : String := "d2"
  let blockSeed ← hoffBase (Handoff.tryOffer hBlock bd1)
  let started ← hoffIO (Task.Join.new : IO (Task.Join Unit))
  let blockedOffer : Task.Async LeanIn.Runtime.LaneHandoff.OfferOutcome :=
    Handoff.offer hBlock bd2
  let blockedTask ← Task.MonadAsync.spawn
    (hoffAsync (hoffSignalAfterSubmit started blockedOffer))
  let _ ← awaitCell started
  let pendingBeforeTake ← hoffIO (Task.Join.value? blockedTask.cell)
  let firstTake ← hoffIO (Handoff.takeDataBatch hBlock 1)
  let blockedRaw : Except IO.Error LeanIn.Runtime.LaneHandoff.OfferOutcome ←
    hoffAwaitTask blockedTask
  let blockedOutcome ← match blockedRaw with
    | .ok outcome => pure outcome
    | .error error => throw error
  let secondTake ← hoffIO (Handoff.takeDataBatch hBlock 1)
  let hSealed ← hoffHandoff 1 1
  hoffIO (Handoff.sealData hSealed)
  hoffIO (Handoff.sealControl hSealed)
  let sd : String := "d4"
  let sc : String := "c4"
  let sealedBlocking ← hoffAsync (Handoff.offer hSealed sd)
  let sealedBlockingControl ← hoffAsync (Handoff.offerControl hSealed sc)
  let sealedDataCount ← hoffBase (Handoff.dataCount hSealed)
  let sealedControlCount ← hoffBase (Handoff.controlCount hSealed)
  pure [
    { name := "offer-data-accepted",
      holds := dataAccepted == .accepted,
      detail := s!"tryOffer {repr d1} returned {hoffOfferTag dataAccepted}" },
    { name := "offer-data-full-refused",
      holds := dataFull == .full,
      detail := s!"tryOffer {repr d2} into the full data ring returned {hoffOfferTag dataFull}" },
    { name := "offer-control-accepted",
      holds := controlAccepted == .accepted,
      detail := s!"tryOfferControl {repr c1} returned {hoffOfferTag controlAccepted}" },
    { name := "offer-control-full-refused",
      holds := controlFull == .full,
      detail := s!"tryOfferControl {repr c2} into the full control ring returned \
{hoffOfferTag controlFull}" },
    { name := "sealed-data-offer-closed",
      holds := dataSealed == .closed,
      detail := s!"tryOffer {repr d3} after sealData returned {hoffOfferTag dataSealed}" },
    { name := "sealed-control-offer-closed",
      holds := controlSealed == .closed,
      detail := s!"tryOfferControl {repr c3} after sealControl returned \
{hoffOfferTag controlSealed}" },
    { name := "blocking-offer-parked-until-take",
      holds := blockSeed == .accepted && pendingBeforeTake.isNone &&
        hoffBatchIs [bd1] firstTake,
      detail := s!"seed tryOffer {repr bd1} returned {hoffOfferTag blockSeed}; \
blocking offer pending before take = {pendingBeforeTake.isNone}; first take = \
{hoffBatchTag firstTake}" },
    { name := "blocking-offer-resumes-accepted",
      holds := blockedOutcome == .accepted,
      detail := s!"blocking offer {repr bd2} settled {hoffOfferTag blockedOutcome}" },
    { name := "blocking-offer-queues-taken-item",
      holds := hoffBatchIs [bd2] secondTake,
      detail := s!"take after the blocking offer returned {hoffBatchTag secondTake}; \
expected batch [{repr bd2}]" },
    { name := "sealed-blocking-offer-closed",
      holds := sealedBlocking == .closed,
      detail := s!"blocking offer on the sealed handoff returned \
{hoffOfferTag sealedBlocking}" },
    { name := "sealed-blocking-control-offer-closed",
      holds := sealedBlockingControl == .closed,
      detail := s!"blocking control offer on the sealed handoff returned \
{hoffOfferTag sealedBlockingControl}" },
    { name := "sealed-blocking-offers-enqueue-nothing",
      holds := sealedDataCount == 0 && sealedControlCount == 0,
      detail := s!"sealed handoff counts data = {sealedDataCount}, control = \
{sealedControlCount}" } ]

/-- Scenario `hoff-inflight`: owner takes charge in-flight and settling
restores the accounting. -/
private def hoffInflightBody : Task.EAsync IO.Error (List Relation) := do
  let h ← hoffHandoff 2 2
  let d1 : String := "d1"
  let c1 : String := "c1"
  let dataOffer ← hoffBase (Handoff.tryOffer h d1)
  let controlOffer ← hoffBase (Handoff.tryOfferControl h c1)
  let inFlightBefore ← hoffBase (Handoff.inFlight h)
  let dataBefore ← hoffBase (Handoff.dataCount h)
  let controlBefore ← hoffBase (Handoff.controlCount h)
  let dataTake ← hoffIO (Handoff.takeDataBatch h 1)
  let controlTake ← hoffIO (Handoff.takeControl h)
  let inFlightAfterTakes ← hoffBase (Handoff.inFlight h)
  let dataAfterTakes ← hoffBase (Handoff.dataCount h)
  let controlAfterTakes ← hoffBase (Handoff.controlCount h)
  let settledOne ← hoffBase (Handoff.settleInFlight h 1)
  let inFlightOne ← hoffBase (Handoff.inFlight h)
  let settledTwo ← hoffBase (Handoff.settleInFlight h 1)
  let inFlightTwo ← hoffBase (Handoff.inFlight h)
  let settledThree ← hoffBase (Handoff.settleInFlight h 1)
  let inFlightThree ← hoffBase (Handoff.inFlight h)
  let dataFinal ← hoffBase (Handoff.dataCount h)
  let controlFinal ← hoffBase (Handoff.controlCount h)
  pure [
    { name := "inflight-takes-return-items",
      holds := dataOffer == .accepted && controlOffer == .accepted &&
        hoffBatchIs [d1] dataTake && hoffTakeIsItem c1 controlTake,
      detail := s!"offers data {hoffOfferTag dataOffer} / control \
{hoffOfferTag controlOffer}; data take = {hoffBatchTag dataTake}; control take = \
{hoffTakeTag controlTake}" },
    { name := "inflight-takes-charge-two",
      holds := inFlightBefore == 0 && dataBefore == 1 && controlBefore == 1 &&
        inFlightAfterTakes == 2 && dataAfterTakes == 0 && controlAfterTakes == 0,
      detail := s!"before: inFlight = {inFlightBefore}, data = {dataBefore}, control = \
{controlBefore}; after takes: inFlight = {inFlightAfterTakes}, data = {dataAfterTakes}, \
control = {controlAfterTakes}" },
    { name := "inflight-first-settle-returns-one",
      holds := settledOne == 1 && inFlightOne == settledOne,
      detail := s!"settleInFlight 1 returned {settledOne}; inFlight after = {inFlightOne}" },
    { name := "inflight-second-settle-returns-zero",
      holds := settledTwo == 0 && inFlightTwo == settledTwo,
      detail := s!"settleInFlight 1 returned {settledTwo}; inFlight after = {inFlightTwo}" },
    { name := "inflight-extra-settle-stays-zero",
      holds := settledThree == 0 && inFlightThree == 0,
      detail := s!"extra settleInFlight 1 returned {settledThree}; inFlight after = \
{inFlightThree}" },
    { name := "inflight-settled-state-empty",
      holds := dataFinal == 0 && controlFinal == 0 && inFlightThree == 0,
      detail := s!"settled state: inFlight = {inFlightThree}, data = {dataFinal}, control = \
{controlFinal}" } ]

/-- Whether a data-batch take observed a closed handoff. -/
private def hoffBatchIsClosed
    (outcome : LeanIn.Runtime.LaneHandoff.BatchOutcome String) : Bool :=
  match outcome with
  | .closed => true
  | _ => false

/-- Whether a control take observed a closed handoff. -/
private def hoffTakeIsClosed
    (outcome : LeanIn.Runtime.LaneHandoff.TakeOutcome String) : Bool :=
  match outcome with
  | .closed => true
  | _ => false

/-- Render an owner-ready outcome by constructor. -/
private def hoffOwnerReadyTag : LeanIn.Runtime.LaneHandoff.OwnerReady → String
  | .work => "work"
  | .sealed => "sealed"
  | .closed => "closed"

/-- Run one `IO` action and report whether it completed without throwing. -/
private def hoffIOOk (act : IO Unit) : Task.EAsync IO.Error Bool :=
  hoffIO (do
    try
      act
      pure true
    catch _ => pure false)

/-- Read a test-owned counter cell in the driver's failing layer. -/
private def hoffReadCount (cell : Std.Mutex Nat) : Task.EAsync IO.Error Nat :=
  hoffBase (cell.atomically do
    let count ← get
    pure count)

/-- A strict test owner route that records and executes each wake item with
`fireWith 0` and accepts it; its fallback increments a counter that must stay
zero. -/
private def hoffOwnerWakeTarget (pushCount fallbackCount : Std.Mutex Nat) :
    LeanIn.Runtime.LaneHandoff.WakeTarget :=
  { ownerPush := some (fun item => do
      pushCount.atomically do
        modify fun count => count + 1
      let _ ← EIO.toBaseIO (item.fireWith 0)
      pure .accepted)
    fallback := fun _ =>
      fallbackCount.atomically do
        modify fun count => count + 1 }

/-- Scenario `hoff-drain`: each `drainSettled` dependency is the sole blocker
on a fresh handoff. -/
private def hoffDrainBody : Task.EAsync IO.Error (List Relation) := do
  -- (a) data cut open only
  let hDataCut ← hoffHandoff 1 1
  hoffIO (Handoff.sealControl hDataCut)
  let aControl : String := "c1"
  let aControlTry ← hoffBase (Handoff.tryOfferControl hDataCut aControl)
  let aDrain ← hoffBase (Handoff.drainSettled hDataCut)
  let aFinish ← hoffBase (Handoff.finish hDataCut)
  let aDataCount ← hoffBase (Handoff.dataCount hDataCut)
  let aControlCount ← hoffBase (Handoff.controlCount hDataCut)
  let aInFlight ← hoffBase (Handoff.inFlight hDataCut)
  -- (b) control cut open only
  let hControlCut ← hoffHandoff 1 1
  hoffIO (Handoff.sealData hControlCut)
  let bData : String := "d1"
  let bDataTry ← hoffBase (Handoff.tryOffer hControlCut bData)
  let bDrain ← hoffBase (Handoff.drainSettled hControlCut)
  let bFinish ← hoffBase (Handoff.finish hControlCut)
  let bDataCount ← hoffBase (Handoff.dataCount hControlCut)
  let bControlCount ← hoffBase (Handoff.controlCount hControlCut)
  let bInFlight ← hoffBase (Handoff.inFlight hControlCut)
  -- (c) data count 1 sole blocker
  let hDataCount ← hoffHandoff 1 1
  let cData : String := "d1"
  let cOffer ← hoffBase (Handoff.tryOffer hDataCount cData)
  hoffIO (Handoff.sealData hDataCount)
  hoffIO (Handoff.sealControl hDataCount)
  let cExtraData : String := "d2"
  let cExtraControl : String := "c2"
  let cDataSealed ← hoffBase (Handoff.tryOffer hDataCount cExtraData)
  let cControlSealed ← hoffBase (Handoff.tryOfferControl hDataCount cExtraControl)
  let cDrain ← hoffBase (Handoff.drainSettled hDataCount)
  let cFinish ← hoffBase (Handoff.finish hDataCount)
  let cDataAfter ← hoffBase (Handoff.dataCount hDataCount)
  let cControlAfter ← hoffBase (Handoff.controlCount hDataCount)
  let cInFlight ← hoffBase (Handoff.inFlight hDataCount)
  -- (d) control count 1 sole blocker
  let hControlCount ← hoffHandoff 1 1
  let dControl : String := "c1"
  let dOffer ← hoffBase (Handoff.tryOfferControl hControlCount dControl)
  hoffIO (Handoff.sealData hControlCount)
  hoffIO (Handoff.sealControl hControlCount)
  let dExtraData : String := "d1"
  let dExtraControl : String := "c2"
  let dDataSealed ← hoffBase (Handoff.tryOffer hControlCount dExtraData)
  let dControlSealed ← hoffBase (Handoff.tryOfferControl hControlCount dExtraControl)
  let dDrain ← hoffBase (Handoff.drainSettled hControlCount)
  let dFinish ← hoffBase (Handoff.finish hControlCount)
  let dDataAfter ← hoffBase (Handoff.dataCount hControlCount)
  let dControlAfter ← hoffBase (Handoff.controlCount hControlCount)
  let dInFlight ← hoffBase (Handoff.inFlight hControlCount)
  -- (e) inFlight 1 sole blocker
  let hInFlight ← hoffHandoff 1 1
  let eData : String := "d1"
  let eOffer ← hoffBase (Handoff.tryOffer hInFlight eData)
  hoffIO (Handoff.sealData hInFlight)
  hoffIO (Handoff.sealControl hInFlight)
  let eExtraData : String := "d2"
  let eExtraControl : String := "c1"
  let eDataSealed ← hoffBase (Handoff.tryOffer hInFlight eExtraData)
  let eControlSealed ← hoffBase (Handoff.tryOfferControl hInFlight eExtraControl)
  let eTake ← hoffIO (Handoff.takeDataBatch hInFlight 1)
  let eDrain ← hoffBase (Handoff.drainSettled hInFlight)
  let eFinish ← hoffBase (Handoff.finish hInFlight)
  let eDataAfter ← hoffBase (Handoff.dataCount hInFlight)
  let eControlAfter ← hoffBase (Handoff.controlCount hInFlight)
  let eInFlight ← hoffBase (Handoff.inFlight hInFlight)
  -- (f) all satisfied: settled predicate holds in closing phase; finish closes
  let hSettled ← hoffHandoff 1 1
  let fData : String := "d1"
  let fControl : String := "c1"
  let fOffer ← hoffBase (Handoff.tryOffer hSettled fData)
  hoffIO (Handoff.sealData hSettled)
  hoffIO (Handoff.sealControl hSettled)
  let fDataSealed ← hoffBase (Handoff.tryOffer hSettled fData)
  let fControlSealed ← hoffBase (Handoff.tryOfferControl hSettled fControl)
  let fTake ← hoffIO (Handoff.takeDataBatch hSettled 1)
  let fSettle ← hoffBase (Handoff.settleInFlight hSettled 1)
  let fDrain ← hoffBase (Handoff.drainSettled hSettled)
  let fPhase ← hoffBase (Handoff.phase hSettled)
  let fDataAfter ← hoffBase (Handoff.dataCount hSettled)
  let fControlAfter ← hoffBase (Handoff.controlCount hSettled)
  let fInFlight ← hoffBase (Handoff.inFlight hSettled)
  let fFinish ← hoffBase (Handoff.finish hSettled)
  let fPhaseAfter ← hoffBase (Handoff.phase hSettled)
  let fDrainRepeat ← hoffBase (Handoff.drainSettled hSettled)
  let fDataFinal ← hoffBase (Handoff.dataCount hSettled)
  let fControlFinal ← hoffBase (Handoff.controlCount hSettled)
  let fInFlightFinal ← hoffBase (Handoff.inFlight hSettled)
  pure [
    { name := "drain-data-cut-open-sole-blocker",
      holds := aControlTry == .closed && !aDrain && aFinish == .notSealed &&
        aDataCount == 0 && aControlCount == 0 && aInFlight == 0,
      detail := s!"control sealed probe = {hoffOfferTag aControlTry}; drainSettled = {aDrain}, \
finish = {hoffFinishTag aFinish}, data = {aDataCount}, control = {aControlCount}, inFlight = \
{aInFlight}" },
    { name := "drain-control-cut-open-sole-blocker",
      holds := bDataTry == .closed && !bDrain && bFinish == .notSealed &&
        bDataCount == 0 && bControlCount == 0 && bInFlight == 0,
      detail := s!"data sealed probe = {hoffOfferTag bDataTry}; drainSettled = {bDrain}, finish \
= {hoffFinishTag bFinish}, data = {bDataCount}, control = {bControlCount}, inFlight = \
{bInFlight}" },
    { name := "drain-data-count-sole-blocker",
      holds := cOffer == .accepted && cDataSealed == .closed && cControlSealed == .closed &&
        !cDrain && cFinish == .blocked &&
        cDataAfter == 1 && cControlAfter == 0 && cInFlight == 0,
      detail := s!"data offer = {hoffOfferTag cOffer}; sealed probes data = \
{hoffOfferTag cDataSealed}, control = {hoffOfferTag cControlSealed}; drainSettled = {cDrain}, \
finish = {hoffFinishTag cFinish}, data = {cDataAfter}, control = {cControlAfter}, inFlight = \
{cInFlight}" },
    { name := "drain-control-count-sole-blocker",
      holds := dOffer == .accepted && dDataSealed == .closed && dControlSealed == .closed &&
        !dDrain && dFinish == .blocked &&
        dDataAfter == 0 && dControlAfter == 1 && dInFlight == 0,
      detail := s!"control offer = {hoffOfferTag dOffer}; sealed probes data = \
{hoffOfferTag dDataSealed}, control = {hoffOfferTag dControlSealed}; drainSettled = {dDrain}, \
finish = {hoffFinishTag dFinish}, data = {dDataAfter}, control = {dControlAfter}, inFlight = \
{dInFlight}" },
    { name := "drain-inflight-sole-blocker",
      holds := eOffer == .accepted && eDataSealed == .closed && eControlSealed == .closed &&
        hoffBatchIs [eData] eTake && !eDrain && eFinish == .blocked &&
        eDataAfter == 0 && eControlAfter == 0 && eInFlight == 1,
      detail := s!"data offer = {hoffOfferTag eOffer}; sealed probes data = \
{hoffOfferTag eDataSealed}, control = {hoffOfferTag eControlSealed}; take = \
{hoffBatchTag eTake}; drainSettled = {eDrain}, finish = {hoffFinishTag eFinish}, data = \
{eDataAfter}, control = {eControlAfter}, inFlight = {eInFlight}" },
    { name := "drain-settled-phase-closing",
      holds := fOffer == .accepted && fDataSealed == .closed && fControlSealed == .closed &&
        hoffBatchIs [fData] fTake && fSettle == 0 && fDrain && fPhase == .closing &&
        fDataAfter == 0 && fControlAfter == 0 && fInFlight == 0,
      detail := s!"data offer = {hoffOfferTag fOffer}; sealed probes data = \
{hoffOfferTag fDataSealed}, control = {hoffOfferTag fControlSealed}; take = \
{hoffBatchTag fTake}; settle = {fSettle}; drainSettled = {fDrain}, phase = \
{hoffPhaseTag fPhase}, data = {fDataAfter}, control = {fControlAfter}, inFlight = {fInFlight}" },
    { name := "drain-finish-settled-closes-phase",
      holds := fFinish == .settled && fPhaseAfter == .closed &&
        fDataFinal == 0 && fControlFinal == 0 && fInFlightFinal == 0,
      detail := s!"finish = {hoffFinishTag fFinish}, phase after finish = \
{hoffPhaseTag fPhaseAfter}, data = {fDataFinal}, control = {fControlFinal}, inFlight = \
{fInFlightFinal}" },
    { name := "drain-settled-repeat-read",
      holds := fDrainRepeat,
      detail := s!"repeat drainSettled returned {fDrainRepeat}" } ]

/-- Scenario `hoff-owner`: strict owner attachment and typed owner wake. -/
private def hoffOwnerBody : Task.EAsync IO.Error (List Relation) := do
  let hInvalid ← hoffIO (Handoff.new 1 1 : IO (Handoff String String))
  let noOwner : LeanIn.Runtime.LaneHandoff.WakeTarget :=
    LeanIn.Runtime.LaneHandoff.WakeTarget.shared (fun _ => pure ())
  let invalidAttachOk ← hoffIOOk (Handoff.attachOwner hInvalid noOwner)
  let invalidItem : String := "x"
  let invalidOffer ← hoffBase (Handoff.tryOffer hInvalid invalidItem)
  let invalidTake ← hoffIO (Handoff.takeDataBatch hInvalid 1)
  let hOwner ← hoffIO (Handoff.new 1 1 : IO (Handoff String String))
  let pushCount ← hoffBase (Std.Mutex.new (0 : Nat))
  let fallbackCount ← hoffBase (Std.Mutex.new (0 : Nat))
  let secondPushCount ← hoffBase (Std.Mutex.new (0 : Nat))
  let secondFallbackCount ← hoffBase (Std.Mutex.new (0 : Nat))
  let validTarget := hoffOwnerWakeTarget pushCount fallbackCount
  let secondTarget := hoffOwnerWakeTarget secondPushCount secondFallbackCount
  let firstAttachOk ← hoffIOOk (Handoff.attachOwner hOwner validTarget)
  let secondAttachOk ← hoffIOOk (Handoff.attachOwner hOwner secondTarget)
  let pushesAfterAttach ← hoffReadCount pushCount
  let fallbackAfterAttach ← hoffReadCount fallbackCount
  let secondPushesAfterAttach ← hoffReadCount secondPushCount
  let secondFallbackAfterAttach ← hoffReadCount secondFallbackCount
  let started ← hoffIO (Task.Join.new : IO (Task.Join Unit))
  let awaitTask ← Task.MonadAsync.spawn
    (hoffAsync (hoffSignalAfterSubmit started (Handoff.awaitOwner hOwner)))
  let _ ← awaitCell started
  let wakeItem : String := "w1"
  let wakeOffer ← hoffBase (Handoff.tryOffer hOwner wakeItem)
  let workRaw : Except IO.Error LeanIn.Runtime.LaneHandoff.OwnerReady ←
    hoffAwaitTask awaitTask
  let workOutcome ← match workRaw with
    | .ok outcome => pure outcome
    | .error error => throw error
  let pushesAfterWake ← hoffReadCount pushCount
  let fallbackAfterWake ← hoffReadCount fallbackCount
  let secondPushesAfterWake ← hoffReadCount secondPushCount
  let secondFallbackAfterWake ← hoffReadCount secondFallbackCount
  let takenWake ← hoffIO (Handoff.takeDataBatch hOwner 1)
  let settledWake ← hoffBase (Handoff.settleInFlight hOwner 1)
  hoffIO (Handoff.sealData hOwner)
  hoffIO (Handoff.sealControl hOwner)
  let sealedOutcome ← hoffAsync (Handoff.awaitOwner hOwner)
  let fallbackAfterSeal ← hoffReadCount fallbackCount
  let secondPushesAfterSeal ← hoffReadCount secondPushCount
  let secondFallbackAfterSeal ← hoffReadCount secondFallbackCount
  hoffIO (Handoff.destroy hOwner)
  let closedOutcome ← hoffAsync (Handoff.awaitOwner hOwner)
  let closedPhase ← hoffBase (Handoff.phase hOwner)
  let fallbackFinal ← hoffReadCount fallbackCount
  let secondPushesFinal ← hoffReadCount secondPushCount
  let secondFallbackFinal ← hoffReadCount secondFallbackCount
  pure [
    { name := "attach-refuses-missing-owner-route",
      holds := !invalidAttachOk && invalidOffer == .accepted &&
        hoffBatchIs [invalidItem] invalidTake,
      detail := s!"attachOwner with ownerPush = none threw = {!invalidAttachOk}; handoff \
remained usable: tryOffer = {hoffOfferTag invalidOffer}, take = {hoffBatchTag invalidTake}" },
    { name := "attach-refuses-second-target",
      holds := firstAttachOk && !secondAttachOk && pushesAfterAttach == 0 &&
        fallbackAfterAttach == 0 && secondPushesAfterAttach == 0 &&
        secondFallbackAfterAttach == 0,
      detail := s!"first attach succeeded = {firstAttachOk}; second distinct attach threw = \
{!secondAttachOk}; first ownerPush = {pushesAfterAttach}, second ownerPush = \
{secondPushesAfterAttach}; first fallback = {fallbackAfterAttach}, second fallback = \
{secondFallbackAfterAttach}" },
    { name := "owner-wake-resumes-work-strict",
      holds := wakeOffer == .accepted && workOutcome == .work &&
        pushesAfterWake == 1 && secondPushesAfterWake == 0 &&
        fallbackAfterWake == 0 && secondFallbackAfterWake == 0,
      detail := s!"tryOffer = {hoffOfferTag wakeOffer}; awaitOwner returned \
{hoffOwnerReadyTag workOutcome}; first ownerPush = {pushesAfterWake}, second ownerPush = \
{secondPushesAfterWake}; first fallback = {fallbackAfterWake}, second fallback = \
{secondFallbackAfterWake}" },
    { name := "owner-await-sealed-after-drain",
      holds := hoffBatchIs [wakeItem] takenWake && settledWake == 0 &&
        sealedOutcome == .sealed && fallbackAfterSeal == 0 &&
        secondPushesAfterSeal == 0 && secondFallbackAfterSeal == 0,
      detail := s!"take = {hoffBatchTag takenWake}; settle = {settledWake}; awaitOwner after \
seal returned {hoffOwnerReadyTag sealedOutcome}; second ownerPush = {secondPushesAfterSeal}; \
first fallback = {fallbackAfterSeal}, second fallback = {secondFallbackAfterSeal}" },
    { name := "owner-await-closed-after-destroy",
      holds := closedOutcome == .closed && closedPhase == .closed &&
        fallbackFinal == 0 && secondPushesFinal == 0 && secondFallbackFinal == 0,
      detail := s!"destroy then awaitOwner returned {hoffOwnerReadyTag closedOutcome}; phase = \
{hoffPhaseTag closedPhase}; second ownerPush = {secondPushesFinal}; first fallback = \
{fallbackFinal}, second fallback = {secondFallbackFinal}" } ]

/-- Scenario `hoff-destroy`: destroying a populated handoff closes it, releases
residual payloads, refuses new offers, and wakes a parked producer `.closed`. -/
private def hoffDestroyBody : Task.EAsync IO.Error (List Relation) := do
  let h ← hoffHandoff 1 1
  let d1 : String := "d1"
  let d2 : String := "d2"
  let c1 : String := "c1"
  let residualData ← hoffBase (Handoff.tryOffer h d1)
  let residualControl ← hoffBase (Handoff.tryOfferControl h c1)
  let started ← hoffIO (Task.Join.new : IO (Task.Join Unit))
  let blockedOffer : Task.Async LeanIn.Runtime.LaneHandoff.OfferOutcome :=
    Handoff.offer h d2
  let blockedTask ← Task.MonadAsync.spawn
    (hoffAsync (hoffSignalAfterSubmit started blockedOffer))
  let _ ← awaitCell started
  let pendingBefore ← hoffIO (Task.Join.value? blockedTask.cell)
  let countsBeforeData ← hoffBase (Handoff.dataCount h)
  let countsBeforeControl ← hoffBase (Handoff.controlCount h)
  hoffIO (Handoff.destroy h)
  let phaseAfterDestroy ← hoffBase (Handoff.phase h)
  let countsAfterData ← hoffBase (Handoff.dataCount h)
  let countsAfterControl ← hoffBase (Handoff.controlCount h)
  let d3 : String := "d3"
  let c2 : String := "c2"
  let offerAfter ← hoffBase (Handoff.tryOffer h d3)
  let controlOfferAfter ← hoffBase (Handoff.tryOfferControl h c2)
  let countsAfterOfferData ← hoffBase (Handoff.dataCount h)
  let countsAfterOfferControl ← hoffBase (Handoff.controlCount h)
  let takeDataAfter ← hoffIO (Handoff.takeDataBatch h 1)
  let takeControlAfter ← hoffIO (Handoff.takeControl h)
  let blockedRaw : Except IO.Error LeanIn.Runtime.LaneHandoff.OfferOutcome ←
    hoffAwaitTask blockedTask
  let blockedOutcome ← match blockedRaw with
    | .ok outcome => pure outcome
    | .error error => throw error
  let repeatDestroyOk ← hoffIOOk (Handoff.destroy h)
  let phaseAfterRepeat ← hoffBase (Handoff.phase h)
  let countsRepeatData ← hoffBase (Handoff.dataCount h)
  let countsRepeatControl ← hoffBase (Handoff.controlCount h)
  pure [
    { name := "destroy-refuses-new-offers-and-empty-counts",
      holds := residualData == .accepted && residualControl == .accepted &&
        phaseAfterDestroy == .closed &&
        offerAfter == .closed && controlOfferAfter == .closed &&
        countsAfterOfferData == 0 && countsAfterOfferControl == 0,
      detail := s!"residual offers data = {hoffOfferTag residualData}, control = \
{hoffOfferTag residualControl}; destroy phase = {hoffPhaseTag phaseAfterDestroy}; post-destroy \
offers data = {hoffOfferTag offerAfter}, control = {hoffOfferTag controlOfferAfter}; counts \
data = {countsAfterOfferData}, control = {countsAfterOfferControl}" },
    { name := "destroy-takes-observe-closed",
      holds := hoffBatchIsClosed takeDataAfter && hoffTakeIsClosed takeControlAfter &&
        countsAfterData == 0 && countsAfterControl == 0,
      detail := s!"post-destroy data take = {hoffBatchTag takeDataAfter}, control take = \
{hoffTakeTag takeControlAfter}; counts data = {countsAfterData}, control = \
{countsAfterControl}" },
    { name := "destroy-settles-parked-offer-closed",
      holds := pendingBefore.isNone && blockedOutcome == .closed &&
        countsBeforeData == 1 && countsBeforeControl == 1,
      detail := s!"before destroy: data = {countsBeforeData}, control = \
{countsBeforeControl}, parked offer pending = {pendingBefore.isNone}; parked offer settled \
{hoffOfferTag blockedOutcome}" },
    { name := "destroy-idempotent-closed",
      holds := repeatDestroyOk && phaseAfterRepeat == .closed &&
        countsRepeatData == 0 && countsRepeatControl == 0,
      detail := s!"repeat destroy succeeded = {repeatDestroyOk}; phase = \
{hoffPhaseTag phaseAfterRepeat}; counts data = {countsRepeatData}, control = \
{countsRepeatControl}" } ]

/-- Run the handoff scenarios sequentially on the same runtime. -/
private def hoffBody : Task.EAsync IO.Error (List Relation) := do
  let offerRelations ← hoffOfferBody
  let inflightRelations ← hoffInflightBody
  let drainRelations ← hoffDrainBody
  let ownerRelations ← hoffOwnerBody
  let destroyRelations ← hoffDestroyBody
  pure (offerRelations ++ inflightRelations ++ drainRelations ++ ownerRelations ++
    destroyRelations)

/-- Report the HOFF relations with `HOFF|` lines and the result line. -/
private def reportHoff (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"HOFF|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"HOFF|result|PASS|{relations.length} relations"
  else
    IO.println s!"HOFF|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report a HOFF setup failure: the run never reached its observations. -/
private def hoffSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"HOFF|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Run one HOFF scenario body on a single-worker executor and report its
relations. -/
private def runHoffSelector (tag : String) (body : Task.EAsync IO.Error (List Relation)) :
    IO UInt32 := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          Runtime.runOn loop executor body
      finally
        stopRuntime tag
    catch error => pure (Except.error error)
  match outcome with
  | .error error => hoffSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportHoff relations

/-- The `hoff` selector. -/
private def runHoff : IO UInt32 :=
  runHoffSelector "HOFF" hoffBody

/-- The `hoff-owner` selector. -/
private def runHoffOwner : IO UInt32 :=
  runHoffSelector "HOFF-OWNER" hoffOwnerBody

/-- The `hoff-destroy` selector. -/
private def runHoffDestroy : IO UInt32 :=
  runHoffSelector "HOFF-DESTROY" hoffDestroyBody

/-! ## `SHARED` — shared-affinity delivery over the public episode surface -/

/-- The one subject the shared subscription names. -/
private def sharedSubject : String := "dispatch.shared.subject"

/-- The number of sequence-numbered frames the peer sends. -/
private def sharedFrameCount : Nat := 6

/-- The sequence payloads the peer sends for the shared subscription. -/
private def sharedSentPayloads : List String :=
  (List.range sharedFrameCount).map (fun index => s!"shared-{index + 1}")

/-- The bounded wait for the six deliveries to be recorded. -/
private def sharedDeliveryBoundMs : Nat := 10000

/-- The bounded re-read interval for the post-delivery observation. -/
private def sharedObserveRetryMs : Nat := 5

/-- The number of bounded observation re-read attempts. -/
private def sharedObserveAttempts : Nat := 100

/-- A controlled loopback peer for the SHARED scenario: handshakes, and on the
observed shared-subject `SUB` event writes all N frames for that sid. -/
private structure SharedPeer where
  listener : Runtime.Listener
  port : UInt16

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def SharedPeer.start : IO SharedPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the SHARED loopback listener was bound to an IPv6 address")
  pure { listener, port }

/-- Read the client's command lines: answer the handshake `PING` with `PONG`
and, on the first shared-subject `SUB`, write all N frames for its sid. -/
private partial def SharedPeer.readCommands (p : SharedPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sent : Bool) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      SharedPeer.readCommands p hooks conn sent rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      SharedPeer.readCommands p hooks conn sent rest
    else if line.startsWith "SUB " then
      match haParseSub line with
      | some (subject, sid) =>
        if subject == sharedSubject && !sent then do
          let _ ← HaPeer.sendFrames hooks conn sharedSubject sid sharedSentPayloads
          SharedPeer.readCommands p hooks conn true rest
        else
          SharedPeer.readCommands p hooks conn sent rest
      | none => SharedPeer.readCommands p hooks conn sent rest
    else
      SharedPeer.readCommands p hooks conn sent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      SharedPeer.readCommands p hooks conn sent (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read commands. -/
private def SharedPeer.serveConnection (p : SharedPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  SharedPeer.readCommands p hooks conn false ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def SharedPeer.serve (p : SharedPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (SharedPeer.serveConnection p hooks conn)
  SharedPeer.serve p hooks

/-- The test-owned delivery recorder: each delivered payload's text appended
under this mutex, plus the completion cell the driver awaits at N. -/
private structure SharedRecorder where
  mutex : Std.Mutex (List String)
  complete : Task.Join Unit

/-- Create the delivery recorder. -/
private def SharedRecorder.new : IO SharedRecorder := do
  let mutex ← Std.Mutex.new ([] : List String)
  let complete ← (Task.Join.new : IO (Task.Join Unit))
  pure { mutex, complete }

/-- The shared subscription's delivery handler: append each delivered payload
under the test-owned mutex and resolve `complete` once the recorded count
reaches `target`. -/
private def sharedHandler (recorder : SharedRecorder) (target : Nat) : DeliveryHandler :=
  fun message =>
    show LeanIn.Task.Async Unit from do
      let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
      let completeNow ← LeanIn.Task.Async.ofIO
        (recorder.mutex.atomically do
          let entries ← get
          let entries := entries ++ [payload]
          set entries
          pure (entries.length == target))
      if completeNow then do
        let push ← LeanIn.Task.Async.push
        let _ ← LeanIn.Task.Async.ofIO
          (LeanIn.Task.Join.resolveFirst? recorder.complete push ())
        pure ()
      else pure ()

/-- Lift an `IO` action into the driver's failing layer. -/
private def sharedLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Await the handler completion cell under a bounded wait; expiry reports
`false` and leaves the recorded sample to be judged by the relation. -/
private def sharedAwaitCompletionBounded (clock : Runtime.Clock)
    (cell : Task.Join Unit) : Task.EAsync IO.Error Bool := do
  let action : Task.EAsync IO.Error Unit := awaitCell cell
  let raced : Task.EAsync IO.Error (Option (Except IO.Error Unit)) :=
    Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat sharedDeliveryBoundMs) action)
  match ← raced with
  | none => pure false
  | some (.ok ()) => pure true
  | some (.error error) => throw error

/-- Run one public dispatch operation under the watchdog bound, capturing a
typed failure or expiry as an assertion outcome rather than a setup error. -/
private def sharedRunBounded {α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) (label : String) :
    Task.EAsync IO.Error (Except String α) := do
  match ← withWatchdog clock a with
  | none => pure (.error s!"the {label} did not complete within the watchdog bound")
  | some (.ok value) => pure (.ok value)
  | some (.error error) =>
    pure (.error s!"the {label} failed: {Nats.Transport.LeanIn.Dispatch.Error.message error}")

/-- Re-read the public subscription observation boundedly until its counts
settle at the full delivery set; expiry leaves the last sample judged by the
relation. -/
private partial def sharedObserveUntilBounded (clock : Runtime.Clock) (episode : Episode)
    (sid : String) (remaining : Nat) :
    Task.EAsync IO.Error (Except String (Option SubscriptionObservation)) := do
  let outcome ← sharedRunBounded clock (Episode.observeSubscription episode sid)
    "subscription observation"
  match outcome with
  | .ok (some obs) =>
    if obs.sid == sid && obs.received == sharedFrameCount &&
        obs.delivered == sharedFrameCount && obs.dropped == 0 && obs.queued == 0 then
      pure outcome
    else if remaining == 0 then
      pure outcome
    else do
      let pause : Task.EAsync IO.Error Unit := Task.EAsync.ofAsync
        (Runtime.Time.sleep clock
          (Std.Time.Millisecond.Offset.ofNat sharedObserveRetryMs))
      pause
      sharedObserveUntilBounded clock episode sid (remaining - 1)
  | _ => pure outcome

/-- Build the SHARED relations from the final recorded deliveries, the public
flush outcome, the subscription observation and the public close/waitClosed
outcome. -/
private def sharedRelations (sid : String) (delivered : List String)
    (flushOutcome : Except String Unit)
    (observedOutcome : Except String (Option SubscriptionObservation))
    (closeOutcome : Except String Unit)
    (closedOutcome : Except String ExitCause) : List Relation :=
  let sent := sharedSentPayloads
  let n := sharedFrameCount
  let countInDelivered (payload : String) : Nat :=
    (delivered.filter (fun item => item == payload)).length
  let perPayloadOnce := sent.all (fun payload => countInDelivered payload == 1)
  let missing := sent.filter (fun payload => countInDelivered payload == 0)
  let duplicated := sent.filter (fun payload => countInDelivered payload > 1)
  let unexpected := delivered.filter (fun item => !sent.contains item)
  let multisetOk := perPayloadOnce && missing.isEmpty && duplicated.isEmpty &&
    unexpected.isEmpty && delivered.length == sent.length
  let observationOk := match observedOutcome with
    | .ok (some obs) =>
      obs.sid == sid && obs.received == n && obs.delivered == n &&
        obs.dropped == 0 && obs.queued == 0
    | _ => false
  let observationDetail := match observedOutcome with
    | .ok (some obs) =>
      s!"sid {repr obs.sid} (subscribed {repr sid}), received={obs.received}, \
delivered={obs.delivered}, dropped={obs.dropped}, queued={obs.queued}, inFlight={obs.inFlight}"
    | .ok none => s!"observeSubscription {repr sid} returned none"
    | .error message => message
  let flushOk := match flushOutcome with
    | .ok () => true
    | .error _ => false
  let flushDetail := match flushOutcome with
    | .ok () => "the public episode flush completed"
    | .error message => message
  let bodyEnded := match closedOutcome with
    | .ok cause => match exitShape cause with | .bodyEnded => true | _ => false
    | .error _ => false
  let closeOk := match closeOutcome with
    | .ok () => bodyEnded
    | .error _ => false
  let closeDetail := match closeOutcome, closedOutcome with
    | .ok (), .ok cause =>
      s!"close completed; waitClosed returned {(exitShape cause).render}"
    | .error message, _ => message
    | .ok (), .error message => message
  [ { name := "shared-delivery-multiset-equals-sent",
      holds := multisetOk,
      detail := s!"sent {sent.length} payloads {repr sent}; final recorded {delivered.length} \
{repr delivered}; every sent payload recorded exactly once = \
{perPayloadOnce}; missing {repr missing}, duplicated {repr duplicated}, unexpected {repr unexpected}" },
    { name := "shared-observation-counts",
      holds := observationOk,
      detail := s!"expected sid {repr sid}, received={n}, delivered={n}, dropped=0, queued=0; \
observed: {observationDetail}" },
    { name := "shared-flush-completes",
      holds := flushOk,
      detail := flushDetail },
    { name := "shared-close-body-ended",
      holds := closeOk,
      detail := closeDetail } ]

/-- The SHARED scenario body: start one episode, subscribe one subject with the
shared affinity, wait boundedly for the initial completion and a public flush,
boundedly observe the quiescent counts, close, and only then take the final
recorded payload multiset. -/
private def sharedBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : SharedPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (SharedPeer.serve peer hooks)
  let recorder ← sharedLiftIO SharedRecorder.new
  let handler := sharedHandler recorder sharedFrameCount
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let sid ← boundedDispatch clock
    (Episode.subscribeWithHandler episode sharedSubject handler SubscriptionAffinity.shared)
  let _ ← sharedAwaitCompletionBounded clock recorder.complete
  let flushOutcome ← sharedRunBounded clock (Episode.flush episode)
    "public episode flush"
  let observedOutcome ← sharedObserveUntilBounded clock episode sid sharedObserveAttempts
  let closeOutcome ← sharedRunBounded clock (Episode.close episode) "episode close"
  let closedOutcome ← match closeOutcome with
    | .ok () => sharedRunBounded clock (Episode.waitClosed episode) "episode waitClosed"
    | .error message => pure (.error message)
  let delivered ← sharedLiftIO (recorder.mutex.atomically do
    let entries ← get
    pure entries)
  pure (sharedRelations sid delivered flushOutcome observedOutcome closeOutcome
    closedOutcome)

/-- Report the SHARED relations with `SHARED|` lines and the result line. -/
private def reportShared (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"SHARED|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"SHARED|result|PASS|{relations.length} relations"
  else
    IO.println s!"SHARED|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-- Report a SHARED setup failure: the run never reached its observations. -/
private def sharedSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"SHARED|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The `shared` selector. -/
private def runShared : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← SharedPeer.start
          let body : Task.EAsync IO.Error (List Relation) :=
            sharedBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "SHARED"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => sharedSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportShared relations

/-! ## `WORKER-SOURCE` — retirement/source conformance over the owned sources -/

/-- The three owned source files the detector reads relative to the package
root. -/
private def workerSourceServicePath : String := "NatsTransport/LeanIn/Service.lean"
private def workerSourceClientPath : String := "NatsTransport/LeanIn/Connection.lean"
private def workerSourceClientHandlePath : String := "NatsTransport/LeanIn/Client.lean"
private def workerSourceDispatchPath : String := "NatsTransport/LeanIn/Dispatch.lean"

/-- Read one source file, turning an IO failure into a setup message. -/
private def workerSourceReadSource (path : String) : IO (Except String String) := do
  try
    pure (.ok (← IO.FS.readFile path))
  catch error =>
    pure (.error s!"cannot read {path}: {error}")

/-- Count literal occurrences of `needle` in `text`. -/
private def workerSourceOccurrences (text needle : String) : Nat :=
  if needle.isEmpty then 0 else (text.splitOn needle).length - 1

/-- The source slice after `startMarker` and before `endMarker`, when both occur. -/
private def workerSourceBetween (text startMarker endMarker : String) : Option String :=
  match text.splitOn startMarker with
  | _ :: afterStart :: _ =>
    match afterStart.splitOn endMarker with
    | beforeEnd :: _ => some beforeEnd
    | [] => none
  | _ => none

/-- Literal occurrence counts for one token set. -/
private def workerSourceCounts (text : String) (needles : List String) :
    List (String × Nat) :=
  needles.map (fun needle => (needle, workerSourceOccurrences text needle))

/-- Render per-literal counts for one token set. -/
private def workerSourceRenderCounts (counts : List (String × Nat)) : String :=
  String.intercalate ", " (counts.map fun entry => s!"{repr entry.1}={entry.2}")

/-- Build an absence relation from one file's literal counts. -/
private def workerSourceAbsentRelation (name file : String) (text : String)
    (needles : List String) : Relation :=
  let counts := workerSourceCounts text needles
  { name := name,
    holds := counts.all (fun entry => entry.2 == 0),
    detail := s!"{file}: {workerSourceRenderCounts counts}" }

/-- Check one file's retained anchors and render the counts. -/
private def workerSourcePresentCheck (file : String) (text : String)
    (anchors : List String) : Bool × String :=
  let counts := workerSourceCounts text anchors
  (counts.all (fun entry => entry.2 > 0),
   s!"{file}: {workerSourceRenderCounts counts}")

/-- Build a retained-anchor relation from one file's literal counts. -/
private def workerSourcePresentRelation (name file : String) (text : String)
    (anchors : List String) : Relation :=
  let (holds, detail) := workerSourcePresentCheck file text anchors
  { name := name, holds := holds, detail := detail }

/-- The `worker-source` selector: reads the three owned source files and checks
that the retired scaffolding is absent while the retained facades, routes,
public client operations and worker-connection entry anchors are present on the
same literal detector. -/
private def runWorkerSource : IO UInt32 := do
  let serviceResult ← workerSourceReadSource workerSourceServicePath
  let clientResult ← workerSourceReadSource workerSourceClientPath
  let clientHandleResult ← workerSourceReadSource workerSourceClientHandlePath
  let dispatchResult ← workerSourceReadSource workerSourceDispatchPath
  match serviceResult, clientResult, clientHandleResult, dispatchResult with
  | .ok service, .ok connection, .ok client, .ok dispatch => do
    let clientEngineAnchors :=
      ["namespace Nats.Transport.LeanIn",
        "def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)", "namespace Testing",
        "def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)",
        "def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)",
        "def verifyWorker", "def closeAll", "def drainAll"]
    let clientHandleEntryAnchors := ["def client (connection : Connection)"]
    let dispatchEntryAnchors :=
      ["namespace Nats.Transport.LeanIn.WorkerEngine",
        "def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)",
        "Runtime.connectPinned", "currentOwnerLane?",
        "private structure LaneEntry", "connection : Option Client",
        "private def registerLaneConnection", "private def selectLaneConnection",
        "selectLaneConnection current", "registerLaneConnection tableId client",
        "publicationAllowed : IO Bool := pure true",
        "LeanIn.Task.Async.ofIO batch.publicationAllowed"]
    let serviceEntryAnchors := ["Client.registerHandler", "Client.unregisterHandler"]
    let (clientEntryOk, clientEntryDetail) :=
      workerSourcePresentCheck "Connection.lean" connection clientEngineAnchors
    let (clientHandleEntryOk, clientHandleEntryDetail) :=
      workerSourcePresentCheck "Client.lean" client clientHandleEntryAnchors
    let (dispatchEntryOk, dispatchEntryDetail) :=
      workerSourcePresentCheck "Dispatch.lean" dispatch dispatchEntryAnchors
    let (serviceEntryOk, serviceEntryDetail) :=
      workerSourcePresentCheck "Service.lean" service serviceEntryAnchors
    let relations : List Relation :=
      [ workerSourceAbsentRelation "service-route-scaffolding-absent" "Service.lean"
          service ["Sched.Executor.new", "CarrierLoop.new", "ServiceHandlerPool",
            "ResponderTeardown", "Dispatch.startWithHooks", "Episode"],
        workerSourceAbsentRelation "client-old-engine-absent" "Client.lean" client
          ["Channel.connect", "Mailbox", "OwnerCommand", "OwnerEvent", "ReplayCell",
            "private structure Engine"],
        workerSourceAbsentRelation "client-start-retired" "Client.lean" client
          ["def start (", "def startWithFetchClock (config",
            "def startWithRecoveryClock (config"],
        workerSourceAbsentRelation "dispatch-worker-pool-absent" "Dispatch.lean" dispatch
          ["ExternalWorker", "ParkedLane", "SharedPool", "ensureSharedPool", "stopSharedPool",
            "readyWorkerIndex", "sharedTeardown", "takeWorkerCleanupFailure",
            "takeWorkerCleanupFaults", "armWorkerCleanupFailure"],
        workerSourceAbsentRelation "dispatch-channel-mailbox-dial-absent" "Dispatch.lean"
          dispatch ["HandlerMailbox", "HandlerMailboxState", "handlerMailboxWorkerLoop",
            "Task.Sync.Channel", "Std.Condvar", "wakeOwnerSlot", "wakeReturnOwner",
            "slot : Std.Mutex (Option Nats.Msg)", "slot : Std.Mutex (Option SharedOffer)",
            "PinnedClient.transport", "Channel.connect"],
        workerSourcePresentRelation "retained-dispatch-facade-anchors-present" "Dispatch.lean"
          dispatch ["namespace Nats.Transport.LeanIn.Dispatch", "def Handoff", "def Episode",
            "namespace Episode", "def waitClosed (episode : Episode)", "def PullSubscription",
            "namespace PullSubscription"],
        workerSourcePresentRelation "retained-service-route-anchors-present" "Service.lean"
          service ["namespace Service", "Service.start",
            "Nats.Service.Session.step"],
        workerSourcePresentRelation "retained-client-public-anchors-present" "Client.lean"
          client ["namespace Nats.Transport.LeanIn", "def close (client : Client)",
            "def request (client : Client)"],
        { name := "engine-entry-anchors-present",
          holds := clientEntryOk && clientHandleEntryOk && dispatchEntryOk && serviceEntryOk,
          detail := s!"{clientEntryDetail}; {clientHandleEntryDetail}; {dispatchEntryDetail}; \
{serviceEntryDetail}" } ]
    for relation in relations do
      IO.println s!"WORKER-SOURCE|{relation.name}|\
{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
    let failed := relations.filter (fun relation => !relation.holds)
    if failed.isEmpty then
      IO.println s!"WORKER-SOURCE|result|PASS|{relations.length} relations"
    else
      IO.println s!"WORKER-SOURCE|result|FAIL|{failed.length} of {relations.length} relations failed"
    (← IO.getStdout).flush
    return if failed.isEmpty then 0 else 1
  | _, _, _, _ => do
    let message := match serviceResult, clientResult, clientHandleResult, dispatchResult with
      | .error message, _, _, _ => message
      | _, .error message, _, _ => message
      | _, _, .error message, _ => message
      | _, _, _, .error message => message
      | _, _, _, _ => "cannot read the owned source files"
    IO.eprintln s!"WORKER-SOURCE|setup|{message}"
    (← IO.getStdout).flush
    return 2

/-! ## `COMPILED-LOOP` — elaborated `NatsTransport.LeanIn.Dispatch` artifact -/

/-- The compiled-loop relation names in reporting order. -/
private def compiledLoopRelationNames : List String :=
  [ "compiled-body-and-reader-present",
    "pinned-recv-send-compiled-await-present",
    "bridge-transport-uses-compiled-carriers-present",
    "writer-child-and-owner-awaitable-absent",
    "retained-artifact-controls-present",
    "typed-pinned-body-exit-consumed-by-retry-loop",
    "tls-compiled-loop-adapter-present",
    "channel-connect-and-pinned-client-transport-absent",
    "compiled-async-def-declarations-present",
    "decoy-controls-reject-comments-and-strings-present" ]

/-- The `compiled-loop` selector: consumes the literal relation records the
compile-time inspection of the elaborated `NatsTransport.LeanIn.Dispatch`
environment produced, reports one line per relation and the result line, and
exits `0` when all relations hold, `1` when one fails, or `2` when the
compile-time inspection produced a setup error or malformed data. -/
private def runCompiledLoop : IO UInt32 := do
  if !compiledLoopSetup.isEmpty then
    IO.eprintln s!"COMPILED-LOOP|setup|{compiledLoopSetup}"
    (← IO.getStdout).flush
    return 2
  let relationData := compiledLoopRelations
  if relationData.map (fun row => row.1) != compiledLoopRelationNames then
    IO.eprintln "COMPILED-LOOP|setup|compiled-loop literal relation data is absent or malformed"
    (← IO.getStdout).flush
    return 2
  let relations : List Relation :=
    relationData.map fun (name, holds, detail) =>
      { name := name, holds := holds, detail := detail }
  for relation in relations do
    IO.println s!"COMPILED-LOOP|{relation.name}|\
{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter fun relation => !relation.holds
  if failed.isEmpty then
    IO.println s!"COMPILED-LOOP|result|PASS|{relations.length} relations"
  else
    IO.println s!"COMPILED-LOOP|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-! ## `COMPILED-LOCAL` — compiled local-dispatch machines over `Dispatch.lean` source -/

/-- The `compiled-local` selector: reads `NatsTransport/LeanIn/Dispatch.lean` and
checks that the compiled establishment, effect-walk, finish, waiter, handler,
fetch and pull dispatch machines and their call bindings are present, that the
retired owner-path CPS partial-def loops are absent, and that retained
local-dispatch controls are present, all on the same literal detector. -/
private def runCompiledLocal : IO UInt32 := do
  match ← workerSourceReadSource workerSourceDispatchPath with
  | .error message => do
    IO.eprintln s!"COMPILED-LOCAL|setup|{message}"
    (← IO.getStdout).flush
    return 2
  | .ok dispatch => do
    let setupEpisodeSlice := workerSourceBetween dispatch
      "private def setupEpisodeChannel (setup : EpisodeSetup) (bridge : Bridge) :"
      "/-- Map the WebSocket adapter's establishment stages"
    let oldWsBridgeCounts := workerSourceCounts dispatch
      ["WebSocket.connect bridgeTransport",
       "WebSocket.connect (Tls.Stream.transport stream)"]
    let sliceFound := setupEpisodeSlice.isSome
    let sliceText := setupEpisodeSlice.getD ""
    let sliceWsConnect := workerSourceOccurrences sliceText "WebSocket.connect"
    let sliceMkTcp := workerSourceOccurrences sliceText "mkTcp"
    let sliceMkTls := workerSourceOccurrences sliceText "mkTls"
    let sliceTlsStart := workerSourceOccurrences sliceText "Tls.startOn bridgeTransport bridge"
    let sliceReadPreface := workerSourceOccurrences sliceText "readTlsPreface"
    let legacyAbsent := oldWsBridgeCounts.all (fun entry => entry.2 == 0)
    let setupSeparated := sliceFound && sliceWsConnect == 0 &&
      sliceMkTcp > 0 && sliceMkTls > 0 && sliceTlsStart > 0 && sliceReadPreface > 0
    let relations : List Relation :=
      [ workerSourcePresentRelation "compiled-establishment-effect-finish-machines-present"
          "Dispatch.lean" dispatch
          ["private async def executeEffectsWith (c : Unit)",
            "private async def awaitGreeting (channel : Channel)",
            "private async def awaitPong (channel : Channel)",
            "private async def replayReplacement (client : Client)",
            "private async def finishOwner (client : Client)",
            "private async def failRequestWaiters (c : Unit)",
            "private async def failFlushWaiters (c : Unit)",
            "private async def resolveFlushWaiters (c : Unit)",
            "private async def closePullMailboxes (c : Unit)"],
        workerSourcePresentRelation "compiled-handler-dispatch-machines-present"
          "Dispatch.lean" dispatch
          ["private async def writeHandlerPublications (client : Client)",
            "private async def runHandlerDispatcher (client : Client)"],
        workerSourcePresentRelation "compiled-fetch-pull-dispatch-machines-present"
          "Dispatch.lean" dispatch
          ["private async def fetchDrain (subscription : Subscription)",
            "private async def fetchReceive (client : Client)",
            "private async def drainSid (client : Client)",
            "private async def drainInterestsFrom (client : Client)",
            "private async def pumpPullsFrom (client : Client)"],
        workerSourcePresentRelation "compiled-local-machine-calls-present"
          "Dispatch.lean" dispatch
          ["unwrapTask (failRequestWaiters () push causeText settle.requests)",
            "unwrapTask (failFlushWaiters () push failure settle.flushes)",
            "unwrapTask (resolveFlushWaiters () push",
            "unwrapTask (closePullMailboxes () push state.pulls)",
            "await (executeEffectsWith.run () push .flushConnectionClosed (some client)",
            "unwrapTyped (awaitGreeting channel push events state)",
            "unwrapTyped (awaitPong channel push events state)",
            "unwrapTask (replayReplacement client push channel engine plan)",
            "await (drainSid.run client push engine interest.subscription.sid)",
            "unwrapTask (drainInterestsFrom client push engine engine.session.interests)",
            "unwrapTask (pumpPullsFrom client push engine engine.pulls)",
            "unwrapTask (finishOwner client push engine)",
            "await (fetchDrain.run subscription push state)",
            "unwrapTask (fetchReceive client push subscription deadline state)",
            "unwrapTask (writeHandlerPublications client route batch batch.publications)",
            "unwrapTask (runHandlerDispatcher client push mailbox stopped handler)"],
        workerSourceAbsentRelation "owner-path-cps-partial-defs-absent"
          "Dispatch.lean" dispatch
          ["private partial def executeEffectsWith",
            "private partial def awaitGreeting",
            "private partial def awaitPong",
            "private partial def drainSid",
            "private partial def drainInterestsFrom",
            "private partial def pumpPullsFrom",
            "private partial def finishOwner",
            "private partial def fetchDrain",
            "private partial def fetchReceive",
            "private partial def writeHandlerPublications",
            "private partial def runHandlerDispatcher",
            "private partial def failRequestWaiters",
            "private partial def failFlushWaiters",
            "private partial def resolveFlushWaiters",
            "private partial def closePullMailboxes",
            "private partial def bridgeWriter",
            "private partial def readLoop",
            "private partial def ownerLoop",
            "let rec replay"],
        workerSourcePresentRelation "retained-local-dispatch-controls-present"
          "Dispatch.lean" dispatch
          ["private partial def Mailbox.take {α : Type} (mailbox : Mailbox α)",
            "private partial def ResultCell.await {α : Type} (cell : ResultCell α)",
            "private partial def ReplayCell.await {α : Type} (cell : ReplayCell α)",
            "private partial def recv {α : Type} (queue : OwnerQueue α)",
            "private partial def releasePermits (ready : LeanIn.Task.Sync.Semaphore)",
            "private partial def unresolvedRequests : List RequestWaiter → IO (List RequestWaiter)",
            "private partial def countPingsFrom (bytes : ByteArray) (index count : Nat) : Nat",
            "private partial def awaitReleased (clock : LeanIn.Runtime.Clock) (remaining : Nat)",
            "private partial def holdLoop (clock : LeanIn.Runtime.Clock) (remaining : Nat)",
            "private def recoveryDriver (client : Client) (attempt : Nat)",
            "private def completeReplacement (client : Client) (engine : Engine)",
            "Tls.readPrefaceOn bridgeTransport bridge",
            "Tls.startOn bridgeTransport bridge",
            "namespace Nats.Transport.LeanIn.WorkerEngine",
            "def Episode"],
        workerSourcePresentRelation "compiled-ws-owner-reader-machines-present"
          "Dispatch.lean" dispatch
          ["private async def wsConnectionReader (route : DispatchRoute) (client : Client)",
            "private async def wsConnectionBody (push : LeanIn.Task.Item → BaseIO Unit)",
            "private def setupWebSocketChannel (setup : EpisodeSetup) :",
            "LeanIn.Task.Async.spawn",
            "(wsConnectionBody push route client engineCell setup record)",
            "await (LeanIn.Async.Machine.awaitOp route (Channel.setupWebSocketChannel setup))",
            "await (wsConnectionReader.spawn push readerRoute client epoch channel)",
            "await (LeanIn.Async.Machine.awaitOp route (readerTurn client epoch channel carried))",
            "WebSocket.connect wsConfig setup.hooks setup.clock wireStop",
            "WebSocket.Config"],
        { name := "ws-legacy-bridge-setup-absent",
          holds := legacyAbsent && setupSeparated,
          detail := s!"Dispatch.lean: {workerSourceRenderCounts oldWsBridgeCounts}, \
setupEpisodeChannel found={sliceFound}, setupEpisodeChannel.WebSocket.connect={sliceWsConnect}, \
setupEpisodeChannel.mkTcp={sliceMkTcp}, setupEpisodeChannel.mkTls={sliceMkTls}, \
setupEpisodeChannel.Tls.startOn bridgeTransport bridge={sliceTlsStart}, \
setupEpisodeChannel.readTlsPreface={sliceReadPreface}" } ]
    for relation in relations do
      IO.println s!"COMPILED-LOCAL|{relation.name}|\
{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
    let failed := relations.filter (fun relation => !relation.holds)
    if failed.isEmpty then
      IO.println s!"COMPILED-LOCAL|result|PASS|{relations.length} relations"
    else
      IO.println s!"COMPILED-LOCAL|result|FAIL|{failed.length} of {relations.length} relations failed"
    (← IO.getStdout).flush
    return if failed.isEmpty then 0 else 1

/-! ## Handshake peer fixture for the return-queued scenario -/

/-- A controlled loopback peer for the RETURN-QUEUED scenario: completes the
handshake and keeps the connection open until the episode closes. -/
private structure HandshakePeer where
  listener : Runtime.Listener
  port : UInt16

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def HandshakePeer.start : IO HandshakePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError
        "ContractDispatch: the handshake peer loopback listener was bound to an IPv6 address")
  pure { listener, port }

/-- Read the client's command lines: answer the handshake `PING` with `PONG`
and keep reading until the client closes. -/
private partial def HandshakePeer.readCommands (p : HandshakePeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      HandshakePeer.readCommands p hooks conn rest
    else
      HandshakePeer.readCommands p hooks conn rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      HandshakePeer.readCommands p hooks conn (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet with `INFO` and read commands. -/
private def HandshakePeer.serveConnection (p : HandshakePeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  HandshakePeer.readCommands p hooks conn ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task. -/
private partial def HandshakePeer.serve (p : HandshakePeer)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (HandshakePeer.serveConnection p hooks conn)
  HandshakePeer.serve p hooks

/-! ## `PULL-CLOSE` — accepted pull delivery remains readable after unsubscribe or close -/

private def pullCloseSubject : String := "dispatch.pull-close.subject"
private def pullClosePayload : String := "pull-close-accepted-payload"
private def pullCloseObserveAttempts : Nat := 1000
private def pullCloseObserveRetryMs : Nat := 5

private def pullCloseLiftAsync {α : Type} (a : Task.Async α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync a

private def pullCloseLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

private def pullCloseAwait {α : Type} (cell : Task.Join α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (show Task.Async α from
    ⟨fun k ctx => Task.Join.onReady cell ctx k⟩)

private structure PullClosePeer where
  listener : Runtime.Listener
  port : UInt16
  payload : String
  sidCells : Std.Mutex (List (Task.Join String))
  sendGates : Std.Mutex (List (Task.Join Unit))

private def pullCloseFrameLine (subject sid payload : String) : ByteArray :=
  let body := payload.toUTF8
  ("MSG " ++ subject ++ " " ++ sid ++ " " ++ toString body.size ++ "\r\n").toUTF8
    ++ body ++ "\r\n".toUTF8

private def pullCloseResolveSid (cell : Task.Join String) (sid : String) :
    Task.Async Unit :=
  show Task.Async Unit from do
    let push ← Task.Async.push
    let _ ← Task.Async.ofIO (Task.Join.resolveFirst? cell push sid)
    pure ()

private def PullClosePeer.start (payload : String) : IO PullClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the PULL-CLOSE loopback listener was bound to an IPv6 address")
  let sidCells ← Std.Mutex.new ([] : List (Task.Join String))
  let sendGates ← Std.Mutex.new ([] : List (Task.Join Unit))
  pure { listener, port, payload, sidCells, sendGates }

private def PullClosePeer.registerCells (p : PullClosePeer) :
    IO (Task.Join String × Task.Join Unit) := do
  let sidCell ← (Task.Join.new : IO (Task.Join String))
  let sendGate ← (Task.Join.new : IO (Task.Join Unit))
  p.sidCells.atomically do
    modify fun cells => cells ++ [sidCell]
  p.sendGates.atomically do
    modify fun gates => gates ++ [sendGate]
  pure (sidCell, sendGate)

private def PullClosePeer.takeSidCell (p : PullClosePeer) : IO (Option (Task.Join String)) :=
  p.sidCells.atomically do
    let cells ← get
    match cells with
    | [] => pure none
    | cell :: rest =>
      set rest
      pure (some cell)

private def PullClosePeer.takeSendGate (p : PullClosePeer) : IO (Option (Task.Join Unit)) :=
  p.sendGates.atomically do
    let gates ← get
    match gates with
    | [] => pure none
    | gate :: rest =>
      set rest
      pure (some gate)

private partial def PullClosePeer.readCommands (p : PullClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (sent : Bool) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      PullClosePeer.readCommands p hooks conn sent rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      PullClosePeer.readCommands p hooks conn sent rest
    else if line.startsWith "SUB " then
      match arWakeParseSub line with
      | some (subject, sid) =>
        if subject == pullCloseSubject && !sent then do
          let cell? ← pullCloseLiftIO (PullClosePeer.takeSidCell p)
          let gate? ← pullCloseLiftIO (PullClosePeer.takeSendGate p)
          match cell?, gate? with
          | some cell, some gate => do
            let _ ← pullCloseLiftAsync (pullCloseResolveSid cell sid)
            let _ ← pullCloseAwait gate
            let _ ← Runtime.Conn.send conn hooks (pullCloseFrameLine subject sid p.payload)
            PullClosePeer.readCommands p hooks conn true rest
          | _, _ => PullClosePeer.readCommands p hooks conn true rest
        else
          PullClosePeer.readCommands p hooks conn sent rest
      | none => PullClosePeer.readCommands p hooks conn sent rest
    else
      PullClosePeer.readCommands p hooks conn sent rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      PullClosePeer.readCommands p hooks conn sent (buffer ++ bytes)
    | .error _ => pure ()

private def PullClosePeer.serveConnection (p : PullClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  PullClosePeer.readCommands p hooks conn false ByteArray.empty

private partial def PullClosePeer.serve (p : PullClosePeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (PullClosePeer.serveConnection p hooks conn)
  PullClosePeer.serve p hooks

/-- Prime the public pull take's readiness: its first step announces readiness
and parks, then signals `started`; the caller cancels this parked task while
delivery is still gated so the owner later buffers the accepted message. -/
private def pullClosePrimeTake (subscription : PullSubscription) (started : Task.Join Unit) :
    Task.Async Unit :=
  ⟨fun _ ctx => do
      (PullSubscription.take subscription).step (fun _ _ => pure ()) ctx
      let _ ← Task.Join.resolveFirst? started ctx.resume ()
      pure ()⟩

private def pullCloseRunBounded {α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) (label : String) :
    Task.EAsync IO.Error (Except String α) := do
  match ← withWatchdog clock a with
  | none => pure (.error s!"the {label} did not complete within the watchdog bound")
  | some (.ok value) => pure (.ok value)
  | some (.error error) =>
    pure (.error s!"the {label} failed: {Nats.Transport.LeanIn.Dispatch.Error.message error}")

private partial def pullCloseObserveUntilBounded (clock : Runtime.Clock) (episode : Episode)
    (sid : String) (remaining : Nat) :
    Task.EAsync IO.Error (Except String (Option SubscriptionObservation)) := do
  let outcome ← pullCloseRunBounded clock (Episode.observeSubscription episode sid)
    "subscription observation"
  match outcome with
  | .ok (some obs) =>
    if obs.sid == sid && obs.received == 1 && obs.delivered == 1 &&
        obs.queued == 0 && obs.inFlight then
      pure outcome
    else if remaining == 0 then
      pure outcome
    else do
      let pause : Task.EAsync IO.Error Unit := pullCloseLiftAsync
        (Runtime.Time.sleep clock
          (Std.Time.Millisecond.Offset.ofNat pullCloseObserveRetryMs))
      pause
      pullCloseObserveUntilBounded clock episode sid (remaining - 1)
  | _ => pure outcome

private def pullCloseTakeBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error (Except String (Option Nats.Msg)) := do
  let action : Task.EAsync PullError (Option Nats.Msg) :=
    pullTakeEAsync subscription
  match ← withWatchdog clock action with
  | none => pure (.error "the pull take did not complete within the watchdog bound")
  | some (.ok message?) => pure (.ok message?)
  | some (.error error) =>
    pure (.error s!"the pull take failed: \
{Nats.Transport.LeanIn.Dispatch.Error.message error}")

private def pullCloseAckBounded (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error (Except String Unit) := do
  let action : Task.EAsync PullError Unit :=
    pullAckEAsync subscription
  match ← withWatchdog clock action with
  | none => pure (.error "the pull ack did not complete within the watchdog bound")
  | some (.ok ()) => pure (.ok ())
  | some (.error error) =>
    pure (.error s!"the pull ack failed: \
{Nats.Transport.LeanIn.Dispatch.Error.message error}")

private def pullCloseAckOk (outcome : Except String Unit) : Bool :=
  match outcome with
  | .ok () => true
  | .error _ => false

private def pullCloseAckDetail (outcome : Except String Unit) : String :=
  match outcome with
  | .ok () => "ack completed"
  | .error message => message

private def pullCloseObservedOk (sid : String) (flushOutcome : Except String Unit)
    (observedOutcome : Except String (Option SubscriptionObservation)) : Bool :=
  let flushOk := match flushOutcome with
    | .ok () => true
    | .error _ => false
  let obsOk := match observedOutcome with
    | .ok (some obs) =>
      obs.sid == sid && obs.received == 1 && obs.delivered == 1 &&
        obs.queued == 0 && obs.inFlight
    | _ => false
  flushOk && obsOk

private def pullCloseObservedDetail (sid : String) (flushOutcome : Except String Unit)
    (observedOutcome : Except String (Option SubscriptionObservation)) : String :=
  let flushDetail := match flushOutcome with
    | .ok () => "flush completed"
    | .error message => message
  let obsDetail := match observedOutcome with
    | .ok (some obs) =>
      s!"sid {repr obs.sid} (subscribed {repr sid}), received={obs.received}, \
delivered={obs.delivered}, queued={obs.queued}, inFlight={obs.inFlight}"
    | .ok none => s!"observeSubscription {repr sid} returned none"
    | .error message => message
  s!"{flushDetail}; observation: {obsDetail}"

private def pullClosePayloadOk (payload : String)
    (outcome : Except String (Option Nats.Msg)) : Bool :=
  match outcome with
  | .ok (some message) => message.payload.toByteArray == payload.toUTF8
  | _ => false

private def pullClosePayloadDetail (payload : String)
    (outcome : Except String (Option Nats.Msg)) : String :=
  match outcome with
  | .ok (some message) =>
    s!"take returned some message with payload bytes {repr message.payload.toByteArray} \
(expected {repr payload.toUTF8})"
  | .ok none => "take returned none"
  | .error message => message

private def pullCloseNoneOk (outcome : Except String (Option Nats.Msg)) : Bool :=
  match outcome with
  | .ok none => true
  | _ => false

private def pullCloseNoneDetail (outcome : Except String (Option Nats.Msg)) : String :=
  match outcome with
  | .ok none => "following take returned none"
  | .ok (some _) => "following take returned some message"
  | .error message => message

private def pullCloseTakeThenAck (clock : Runtime.Clock) (subscription : PullSubscription) :
    Task.EAsync IO.Error ((Except String (Option Nats.Msg)) × (Except String Unit)) := do
  let firstTake ← pullCloseTakeBounded clock subscription
  let ackOutcome ← match firstTake with
    | .ok (some _) => pullCloseAckBounded clock subscription
    | _ => pure (.error "ack skipped because the first take did not return a payload")
  pure (firstTake, ackOutcome)

private def pullCloseFollowingTake (clock : Runtime.Clock) (subscription : PullSubscription)
    (ackOutcome : Except String Unit) :
    Task.EAsync IO.Error (Except String (Option Nats.Msg)) := do
  if pullCloseAckOk ackOutcome then
    pullCloseTakeBounded clock subscription
  else
    pure (.error "following take skipped because ack did not complete")

private def pullCloseObserveAccepted (clock : Runtime.Clock) (episode : Episode)
    (subscription : PullSubscription) (sid : String) (sendGate : Task.Join Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) :
    Task.EAsync IO.Error (Except String Unit × Except String (Option SubscriptionObservation)) := do
  let started ← pullCloseLiftIO (Task.Join.new : IO (Task.Join Unit))
  let primeTask ← Task.MonadAsync.spawn
    (pullCloseLiftAsync (pullClosePrimeTake subscription started))
  let _ ← pullCloseAwait started
  let _ ← pullCloseLiftIO
    (LeanIn.Task.Task.cancel primeTask (fun _ => pure ()) (.ok ()))
  let _ ← pullCloseLiftIO (Task.Join.resolveFirst? sendGate push ())
  let flushOutcome ← pullCloseRunBounded clock (Episode.flush episode) "public episode flush"
  let observedOutcome ← pullCloseObserveUntilBounded clock episode sid pullCloseObserveAttempts
  pure (flushOutcome, observedOutcome)

private def pullCloseCaseA {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PullClosePeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let (sidCell, sendGate) ← pullCloseLiftIO (PullClosePeer.registerCells peer)
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let subscription ← boundedDispatch clock
    (Episode.subscribePull episode pullCloseSubject)
  let sid ← pullCloseAwait sidCell
  let (flushOutcome, observedOutcome) ←
    pullCloseObserveAccepted clock episode subscription sid sendGate
      (Runtime.sharedPush executor)
  let acceptedOk := pullCloseObservedOk sid flushOutcome observedOutcome
  let acceptedDetail := pullCloseObservedDetail sid flushOutcome observedOutcome
  let _ ← boundedDispatch clock (PullSubscription.unsubscribe subscription)
  let (firstTake, ackOutcome) ← pullCloseTakeThenAck clock subscription
  let secondTake ← pullCloseFollowingTake clock subscription ackOutcome
  let _ ← boundedDispatch clock (Episode.close episode)
  let _ ← boundedDispatch clock (Episode.waitClosed episode)
  pure [
    { name := "unsubscribe-delivery-accepted",
      holds := acceptedOk,
      detail := acceptedDetail },
    { name := "unsubscribe-take-returns-payload",
      holds := pullClosePayloadOk pullClosePayload firstTake,
      detail := pullClosePayloadDetail pullClosePayload firstTake },
    { name := "unsubscribe-ack-completes",
      holds := pullCloseAckOk ackOutcome,
      detail := pullCloseAckDetail ackOutcome },
    { name := "unsubscribe-next-take-none",
      holds := pullCloseAckOk ackOutcome && pullCloseNoneOk secondTake,
      detail := s!"{pullCloseAckDetail ackOutcome}; {pullCloseNoneDetail secondTake}" } ]

private def pullCloseCaseB {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PullClosePeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let (sidCell, sendGate) ← pullCloseLiftIO (PullClosePeer.registerCells peer)
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let subscription ← boundedDispatch clock
    (Episode.subscribePull episode pullCloseSubject)
  let sid ← pullCloseAwait sidCell
  let (flushOutcome, observedOutcome) ←
    pullCloseObserveAccepted clock episode subscription sid sendGate
      (Runtime.sharedPush executor)
  let acceptedOk := pullCloseObservedOk sid flushOutcome observedOutcome
  let acceptedDetail := pullCloseObservedDetail sid flushOutcome observedOutcome
  let closeOutcome ← pullCloseRunBounded clock (Episode.close episode) "episode close"
  let closedOutcome ← match closeOutcome with
    | .ok () => pullCloseRunBounded clock (Episode.waitClosed episode) "episode waitClosed"
    | .error message => pure (.error message)
  let closedOk := match closeOutcome, closedOutcome with
    | .ok (), .ok cause => match exitShape cause with | .bodyEnded => true | _ => false
    | _, _ => false
  let closedDetail := match closeOutcome, closedOutcome with
    | .ok (), .ok cause =>
      s!"close completed; waitClosed returned {(exitShape cause).render}"
    | .error message, _ => message
    | .ok (), .error message => message
  let (firstTake, ackOutcome) ← pullCloseTakeThenAck clock subscription
  let secondTake ← pullCloseFollowingTake clock subscription ackOutcome
  pure [
    { name := "episode-close-delivery-accepted",
      holds := acceptedOk && closedOk,
      detail := s!"{acceptedDetail}; {closedDetail}" },
    { name := "episode-close-take-returns-payload",
      holds := pullClosePayloadOk pullClosePayload firstTake,
      detail := pullClosePayloadDetail pullClosePayload firstTake },
    { name := "episode-close-ack-completes",
      holds := pullCloseAckOk ackOutcome,
      detail := pullCloseAckDetail ackOutcome },
    { name := "episode-close-next-take-none",
      holds := pullCloseAckOk ackOutcome && pullCloseNoneOk secondTake,
      detail := s!"{pullCloseAckDetail ackOutcome}; {pullCloseNoneDetail secondTake}" } ]

private def pullCloseBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PullClosePeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (PullClosePeer.serve peer hooks)
  let relationsA ← pullCloseCaseA executor peer clock
  let relationsB ← pullCloseCaseB executor peer clock
  pure (relationsA ++ relationsB)

private def reportPullClose (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"PULL-CLOSE|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"PULL-CLOSE|result|PASS|{relations.length} relations"
  else
    IO.println s!"PULL-CLOSE|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

private def pullCloseSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"PULL-CLOSE|setup|{message}"
  (← IO.getStdout).flush
  return 2

private def runPullClose : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 1
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← PullClosePeer.start pullClosePayload
          let body : Task.EAsync IO.Error (List Relation) :=
            pullCloseBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "PULL-CLOSE"
    catch error => pure (Except.error error)
  match outcome with
    | .error error => pullCloseSetupFailure s!"the scenario computation failed: {error}"
    | .ok relations => reportPullClose relations

/-! ## `PULL-WORKER` - pull take/ack are worker-bound and refuse off-worker or unbound callers -/

/-- The exact payload the scripted loopback peer delivers for the pull-worker
relations. The fixture listens on the existing pull peer subject. -/
private def pullWorkerPayload : String := "pull-worker-accepted-payload"

/-- The per-operation watchdog bound; a bound expiry leaves its value to the
relation and is never an elapsed assertion. -/
private def pullWorkerWatchdogMs : Nat := 5000

/-- The bounded polling steps used while waiting for the peer to record the
subscription sid. -/
private def pullWorkerSidWaitSteps : Nat := 5000

/-- The units of drive used while stepping an operation under a synthetic
unbound context. -/
private def pullWorkerUnboundFuel : Nat := 500

/-- Lift an IO action into the driver's `IO.Error` channel. -/
private def pullWorkerLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- A worker lane with its own single-worker executor and persistent carrier
loop, driven on a dedicated OS thread. Submitted actions run as tasks on that
lane, so every public operation fired from a job carries that worker's lane
identity. -/
private structure PullWorkerJob where
  run : Runtime.Executor 1024 → Task.EAsync IO.Error Unit

private structure PullWorkerLaneState where
  jobs : List PullWorkerJob := []
  stopping : Bool := false

private structure PullWorkerLane where
  state : Std.Mutex PullWorkerLaneState
  wake : LeanIn.Task.Sync.Semaphore
  task : _root_.Task (Except IO.Error Unit)
  executor : Runtime.Executor 1024

private partial def pullWorkerLaneServer (state : Std.Mutex PullWorkerLaneState)
    (wake : LeanIn.Task.Sync.Semaphore)
    (executor : Runtime.Executor 1024) : Task.Async Unit := do
  let _ ← LeanIn.Task.Sync.Semaphore.acquire wake
  let (jobs, stopping) ← Task.Async.ofIO (state.atomically do
    let current ← get
    set { current with jobs := [] }
    pure (current.jobs, current.stopping))
  for job in jobs do
    let _ ← LeanIn.Task.Async.spawn (job.run executor)
    pure ()
  if stopping then pure ()
  else pullWorkerLaneServer state wake executor

private def pullWorkerLaneProgram (state : Std.Mutex PullWorkerLaneState)
    (wake : LeanIn.Task.Sync.Semaphore)
    (ready : IO.Promise (Except IO.Error (Runtime.Executor 1024))) : IO Unit := do
  try
    Runtime.withCarrierLoop fun loop => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 1
      IO.Promise.resolve (.ok executor) ready
      Runtime.runOn loop executor (pullWorkerLaneServer state wake executor)
  catch error =>
    IO.Promise.resolve (.error error) ready
    pure ()

private def PullWorkerLane.start (tag : String) : IO PullWorkerLane := do
  let state ← Std.Mutex.new ({} : PullWorkerLaneState)
  let wake ← LeanIn.Task.Sync.Semaphore.new 0
  let ready ← IO.Promise.new (α := Except IO.Error (Runtime.Executor 1024))
  let task ← IO.asTask (pullWorkerLaneProgram state wake ready) _root_.Task.Priority.dedicated
  match ← IO.wait ready.result? with
  | some (.ok executor) => pure { state, wake, task, executor }
  | some (.error error) =>
    throw (IO.userError s!"{tag}: the worker lane could not start: {error}")
  | none => throw (IO.userError s!"{tag}: the worker lane published no readiness")

private def pullWorkerCaptureLane {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

private def PullWorkerLane.submit {α : Type} (lane : PullWorkerLane)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let promise ← IO.Promise.new (α := Except IO.Error α)
  let job : PullWorkerJob :=
    { run := fun executor => do
        let result ← pullWorkerCaptureLane (action executor)
        pullWorkerLiftIO (IO.Promise.resolve result promise) }
  lane.state.atomically do
    let current ← get
    set { current with jobs := current.jobs ++ [job] }
  LeanIn.Task.Sync.Semaphore.release lane.wake (Runtime.sharedPush lane.executor)
  match ← IO.wait promise.result? with
  | some result => pure result
  | none => pure (.error (IO.userError "a pull-worker lane job completed without a result"))

private def PullWorkerLane.stop (lane : PullWorkerLane) : IO Unit := do
  lane.state.atomically do
    let current ← get
    set { current with stopping := true }
  LeanIn.Task.Sync.Semaphore.release lane.wake (Runtime.sharedPush lane.executor)
  match ← IO.wait lane.task with
  | .ok () => pure ()
  | .error error => throw error

private def pullWorkerLaneRun {α : Type} (lane : PullWorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) : IO α := do
  match ← lane.submit action with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error}")

/-- Run one scenario body with the requested number of independent worker lanes
and stop every lane afterwards. -/
private def withPullWorkerLanes {α : Type} (tag : String) (count : Nat)
    (body : List PullWorkerLane → IO α) : IO α := do
  let rec startLanes : Nat → List PullWorkerLane → IO (List PullWorkerLane)
    | 0, lanes => pure lanes.reverse
    | n + 1, lanes => do
      let lane ← PullWorkerLane.start s!"{tag} worker {n + 1}"
      startLanes n (lane :: lanes)
  let lanes ← startLanes count []
  try
    body lanes
  finally
    for lane in lanes do
      let _ ← try PullWorkerLane.stop lane catch _ => pure ()

/-- The outcome of one bounded pull operation: `none` is a watchdog bound
expiry, `some (.ok value)` a returned value, and `some (.error error)` the
operation's typed refusal. -/
private abbrev PullWorkerOutcome (α : Type) :=
  Option (Except PullError α)

/-- Run one public pull operation under a bounded watchdog. -/
private def pullWorkerBounded {α : Type} (clock : Runtime.Clock)
    (action : Task.EAsync PullError α) :
    Task.EAsync IO.Error (PullWorkerOutcome α) :=
  Task.EAsync.ofAsync
    (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat pullWorkerWatchdogMs) action)

private def pullWorkerWrongWorker {α : Type}
    (outcome : PullWorkerOutcome α) : Bool :=
  match outcome with
  | some (.error .wrongWorker) => true
  | _ => false

private def pullWorkerUnbound {α : Type}
    (outcome : PullWorkerOutcome α) : Bool :=
  match outcome with
  | some (.error .workerUnbound) => true
  | _ => false

private def pullWorkerTakeOk (payload : String)
    (outcome : PullWorkerOutcome (Option Nats.Msg)) : Bool :=
  match outcome with
  | some (.ok (some message)) =>
    message.payload.toByteArray == payload.toUTF8
  | _ => false

private def pullWorkerTakeNoneOk
    (outcome : PullWorkerOutcome (Option Nats.Msg)) : Bool :=
  match outcome with
  | some (.ok none) => true
  | _ => false

private def pullWorkerAckOk (outcome : PullWorkerOutcome Unit) : Bool :=
  match outcome with
  | some (.ok ()) => true
  | _ => false

private def pullWorkerRenderMessage? (value : Option Nats.Msg) : String :=
  match value with
  | none => "none"
  | some message => s!"some payload bytes {repr message.payload.toByteArray}"

private def pullWorkerRenderOutcome {α : Type} (render : α → String)
    (outcome : PullWorkerOutcome α) : String :=
  match outcome with
  | none => "no result within the watchdog bound"
  | some (.ok value) => s!"ok {render value}"
  | some (.error error) =>
    s!"error ({Nats.Transport.LeanIn.Dispatch.Error.message error})"

private def pullWorkerObservedOk (expectedSid : String)
    (outcome : Except String (Option SubscriptionObservation)) : Bool :=
  match outcome with
  | .ok (some obs) =>
    obs.sid == expectedSid && obs.received == 1 && obs.delivered == 1 &&
      obs.queued == 0 && obs.inFlight
  | _ => false

private def pullWorkerObservedDetail (expectedSid : String)
    (outcome : Except String (Option SubscriptionObservation)) : String :=
  match outcome with
  | .ok (some obs) =>
    s!"sid {repr obs.sid} (subscribed {repr expectedSid}), received={obs.received}, \
delivered={obs.delivered}, queued={obs.queued}, inFlight={obs.inFlight}"
  | .ok none => s!"observeSubscription {repr expectedSid} returned none"
  | .error message => message

/-- Poll a Join cell until it holds a value or the bounded steps expire. -/
private partial def pullWorkerAwaitJoin {α : Type} (tag : String) (cell : Task.Join α)
    (remaining : Nat) : IO α := do
  match ← Task.Join.value? cell with
  | some value => pure value
  | none =>
    if remaining == 0 then
      throw (IO.userError
        s!"{tag}: the pull peer did not record the subscription sid within the bound")
    else do
      IO.sleep 2
      pullWorkerAwaitJoin tag cell (remaining - 1)

/-- Drive the items a synthetic unbound context's push route holds until the
operation reports its value or the bounded fuel expires. -/
private partial def pullWorkerDriveUnbound {α : Type}
    (pending : Std.Mutex (List Task.Item))
    (result : Std.Mutex (Option (Except PullError α)))
    (fuel : Nat) :
    IO (Option (Except PullError α)) := do
  match ← result.atomically do return (← get) with
  | some value => pure (some value)
  | none =>
    if fuel == 0 then pure none
    else do
      let items ← pending.atomically do
        let items ← get
        set ([] : List Task.Item)
        pure items
      if items.isEmpty then do
        IO.sleep 1
        pullWorkerDriveUnbound pending result (fuel - 1)
      else do
        for item in items do
          try item.fire catch _ => pure ()
        pullWorkerDriveUnbound pending result fuel

/-- Step one public pull operation under a public `Task.Ctx.unbound` context
carrying no worker lane identity, using a harness-local push route to drive any
resumed steps. -/
private def pullWorkerRunUnbound {α : Type}
    (action : Task.EAsync PullError α) : IO (PullWorkerOutcome α) := do
  let cancel ← Task.Cancel.new
  let pending ← Std.Mutex.new ([] : List Task.Item)
  let result ← Std.Mutex.new (none : Option (Except PullError α))
  let push : Task.Item → BaseIO Unit := fun item => do
    pending.atomically do
      let items ← get
      set (items ++ [item])
  let ctx := Task.Ctx.unbound cancel push
  let record : Except PullError α → Task.Ctx → IO Unit :=
    fun value _ => result.atomically do set (some value)
  try
    action.step record ctx
  catch error =>
    throw (IO.userError s!"the unbound pull operation raised {error}")
  pullWorkerDriveUnbound pending result pullWorkerUnboundFuel

/-- One fresh episode, scripted peer and accepted pull delivery on worker A. -/
private structure PullWorkerSession where
  episode : Episode
  subscription : PullSubscription
  sid : String
  acceptedOk : Bool
  acceptedDetail : String

/-- Start one fresh scripted loopback peer on its host lane, start one episode
and pull subscription on worker A, confirm the accepted delivery through public
flush and observation, and return the session. -/
private def pullWorkerOpen (laneA host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (tag : String) :
    IO PullWorkerSession := do
  let peer ← pullWorkerLaneRun host s!"{tag} peer start" (fun _ =>
    pullWorkerLiftIO (PullClosePeer.start pullWorkerPayload))
  let (sidCell, sendGate) ← PullClosePeer.registerCells peer
  let _ ← pullWorkerLaneRun host s!"{tag} peer serve" (fun _ =>
    Task.MonadAsync.spawn (PullClosePeer.serve peer hooks))
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← pullWorkerLaneRun laneA s!"{tag} episode start" (fun executor =>
    boundedDispatch clock (Nats.Transport.LeanIn.Dispatch.start executor config))
  let subscription ← pullWorkerLaneRun laneA s!"{tag} subscribe pull" (fun _ =>
    boundedDispatch clock (Episode.subscribePull episode pullCloseSubject))
  let sid ← pullWorkerAwaitJoin s!"{tag} peer sid" sidCell pullWorkerSidWaitSteps
  let (flushOutcome, observedOutcome) ←
    pullWorkerLaneRun laneA s!"{tag} accepted delivery" (fun _ =>
      pullCloseObserveAccepted clock episode subscription sid sendGate
        (Runtime.sharedPush host.executor))
  let acceptedOk := pullCloseObservedOk sid flushOutcome observedOutcome
  let acceptedDetail := pullCloseObservedDetail sid flushOutcome observedOutcome
  pure { episode, subscription, sid, acceptedOk, acceptedDetail }

private def pullWorkerClose (laneA : PullWorkerLane) (clock : Runtime.Clock)
    (tag : String) (episode : Episode) : IO Unit := do
  let _ ← pullWorkerLaneRun laneA s!"{tag} episode close" (fun _ =>
    boundedDispatch clock (Episode.close episode))
  let _ ← pullWorkerLaneRun laneA s!"{tag} episode waitClosed" (fun _ =>
    boundedDispatch clock (Episode.waitClosed episode))
  pure ()

private def pullWorkerObserve (laneA : PullWorkerLane) (clock : Runtime.Clock)
    (tag : String) (episode : Episode) (sid : String) :
    IO (Except String (Option SubscriptionObservation)) :=
  pullWorkerLaneRun laneA tag (fun _ =>
    pullCloseRunBounded clock (Episode.observeSubscription episode sid)
      "subscription observation")

private def pullWorkerRelation1 (laneA laneB host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) : IO Relation := do
  let tag := "PULL-WORKER"
  let session ← pullWorkerOpen laneA host hooks clock tag
  let offTake ← pullWorkerLaneRun laneB tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  let onTake ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  pullWorkerClose laneA clock tag session.episode
  let offRefused := pullWorkerWrongWorker offTake
  let onOk := pullWorkerTakeOk pullWorkerPayload onTake
  pure
    { name := "pull-off-worker-take-refused",
      holds := session.acceptedOk && offRefused && onOk,
      detail := s!"accepted: {session.acceptedDetail}; take on worker B returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? offTake}; take on worker A returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? onTake} (expected wrongWorker refusal on B \
and the accepted payload on A)" }

private def pullWorkerRelation2 (laneA laneB host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) : IO Relation := do
  let tag := "PULL-WORKER"
  let session ← pullWorkerOpen laneA host hooks clock tag
  let takeOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  let offAck ← pullWorkerLaneRun laneB tag (fun _ =>
    pullWorkerBounded clock (pullAckEAsync session.subscription))
  let observed ← pullWorkerObserve laneA clock tag session.episode session.sid
  let ackOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullAckEAsync session.subscription))
  let unsub ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (PullSubscription.unsubscribe session.subscription))
  let nextTake ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  pullWorkerClose laneA clock tag session.episode
  let takeOk := pullWorkerTakeOk pullWorkerPayload takeOnA
  let offRefused := pullWorkerWrongWorker offAck
  let observedOk := pullWorkerObservedOk session.sid observed
  let ackOk := pullWorkerAckOk ackOnA
  let unsubOk := pullWorkerAckOk unsub
  let nextNone := pullWorkerTakeNoneOk nextTake
  pure
    { name := "pull-off-worker-ack-refused",
      holds := session.acceptedOk && takeOk && offRefused && observedOk &&
        ackOk && unsubOk && nextNone,
      detail := s!"accepted: {session.acceptedDetail}; take on A returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? takeOnA}; ack on worker B returned \
{pullWorkerRenderOutcome (fun (_ : Unit) => "()") offAck} (expected wrongWorker refusal); \
observation after the off-worker ack: {pullWorkerObservedDetail session.sid observed}; \
ack on A returned {pullWorkerRenderOutcome (fun (_ : Unit) => "()") ackOnA}; \
unsubscribe returned {pullWorkerRenderOutcome (fun (_ : Unit) => "()") unsub}; \
following take returned {pullWorkerRenderOutcome pullWorkerRenderMessage? nextTake}" }

private def pullWorkerRelation3 (laneA laneB host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) : IO Relation := do
  let tag := "PULL-WORKER"
  let _ := laneB
  let session ← pullWorkerOpen laneA host hooks clock tag
  let unboundTake ← pullWorkerRunUnbound (pullTakeEAsync session.subscription)
  let onTake ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  pullWorkerClose laneA clock tag session.episode
  let refused := pullWorkerUnbound unboundTake
  let onOk := pullWorkerTakeOk pullWorkerPayload onTake
  pure
    { name := "pull-unbound-take-refused",
      holds := session.acceptedOk && refused && onOk,
      detail := s!"accepted: {session.acceptedDetail}; unbound take returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? unboundTake} (expected error workerUnbound); \
take on worker A returned {pullWorkerRenderOutcome pullWorkerRenderMessage? onTake}" }

private def pullWorkerRelation4 (laneA laneB host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) : IO Relation := do
  let tag := "PULL-WORKER"
  let _ := laneB
  let session ← pullWorkerOpen laneA host hooks clock tag
  let takeOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  let unboundAck ← pullWorkerRunUnbound (pullAckEAsync session.subscription)
  let observed ← pullWorkerObserve laneA clock tag session.episode session.sid
  let ackOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullAckEAsync session.subscription))
  let unsub ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (PullSubscription.unsubscribe session.subscription))
  let nextTake ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  pullWorkerClose laneA clock tag session.episode
  let takeOk := pullWorkerTakeOk pullWorkerPayload takeOnA
  let refused := pullWorkerUnbound unboundAck
  let observedOk := pullWorkerObservedOk session.sid observed
  let ackOk := pullWorkerAckOk ackOnA
  let unsubOk := pullWorkerAckOk unsub
  let nextNone := pullWorkerTakeNoneOk nextTake
  pure
    { name := "pull-unbound-ack-refused",
      holds := session.acceptedOk && takeOk && refused && observedOk &&
        ackOk && unsubOk && nextNone,
      detail := s!"accepted: {session.acceptedDetail}; take on A returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? takeOnA}; unbound ack returned \
{pullWorkerRenderOutcome (fun (_ : Unit) => "()") unboundAck} (expected error workerUnbound); \
observation after the unbound ack: {pullWorkerObservedDetail session.sid observed}; \
ack on A returned {pullWorkerRenderOutcome (fun (_ : Unit) => "()") ackOnA}; \
unsubscribe returned {pullWorkerRenderOutcome (fun (_ : Unit) => "()") unsub}; \
following take returned {pullWorkerRenderOutcome pullWorkerRenderMessage? nextTake}" }

private def pullWorkerRelation5 (laneA laneB host : PullWorkerLane)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) : IO Relation := do
  let tag := "PULL-WORKER"
  let _ := laneB
  let session ← pullWorkerOpen laneA host hooks clock tag
  let takeOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  let ackOnA ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullAckEAsync session.subscription))
  let unsub ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (PullSubscription.unsubscribe session.subscription))
  let nextTake ← pullWorkerLaneRun laneA tag (fun _ =>
    pullWorkerBounded clock (pullTakeEAsync session.subscription))
  pullWorkerClose laneA clock tag session.episode
  let takeOk := pullWorkerTakeOk pullWorkerPayload takeOnA
  let ackOk := pullWorkerAckOk ackOnA
  let unsubOk := pullWorkerAckOk unsub
  let nextNone := pullWorkerTakeNoneOk nextTake
  pure
    { name := "pull-on-worker-take-ack-preserved",
      holds := session.acceptedOk && takeOk && ackOk && unsubOk && nextNone,
      detail := s!"accepted: {session.acceptedDetail}; take on A returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? takeOnA}; ack on A returned \
{pullWorkerRenderOutcome (fun (_ : Unit) => "()") ackOnA}; unsubscribe returned \
{pullWorkerRenderOutcome (fun (_ : Unit) => "()") unsub}; following take returned \
{pullWorkerRenderOutcome pullWorkerRenderMessage? nextTake}" }

private def reportPullWorker (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"PULL-WORKER|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"PULL-WORKER|result|PASS|{relations.length} relations"
  else
    IO.println s!"PULL-WORKER|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

private def pullWorkerSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"PULL-WORKER|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Run one relation with a fresh peer-host lane, so its scripted loopback
peer binds its own listener on a fresh carrier loop. -/
private def withPullWorkerHost {α : Type} (tag : String)
    (body : PullWorkerLane → IO α) : IO α := do
  let host ← PullWorkerLane.start s!"{tag} peer host"
  try
    body host
  finally
    let _ ← try PullWorkerLane.stop host catch _ => pure ()

private def runPullWorker : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let outcome : Except IO.Error (List Relation) ←
    try
      let relations ← withPullWorkerLanes "PULL-WORKER" 2 fun lanes =>
        match lanes with
        | [laneA, laneB] => do
          let r1 ← withPullWorkerHost "PULL-WORKER" fun host =>
            pullWorkerRelation1 laneA laneB host hooks clock
          let r2 ← withPullWorkerHost "PULL-WORKER" fun host =>
            pullWorkerRelation2 laneA laneB host hooks clock
          let r3 ← withPullWorkerHost "PULL-WORKER" fun host =>
            pullWorkerRelation3 laneA laneB host hooks clock
          let r4 ← withPullWorkerHost "PULL-WORKER" fun host =>
            pullWorkerRelation4 laneA laneB host hooks clock
          let r5 ← withPullWorkerHost "PULL-WORKER" fun host =>
            pullWorkerRelation5 laneA laneB host hooks clock
          pure [r1, r2, r3, r4, r5]
        | _ => throw (IO.userError "PULL-WORKER: expected two worker lanes")
      pure (Except.ok relations)
    catch error => pure (Except.error error)
  match outcome with
    | .error error => pullWorkerSetupFailure s!"the scenario computation failed: {error}"
    | .ok relations => reportPullWorker relations

/-! ## `RETURN-QUEUED` - public return admission and control liveness while a batch is held -/

private def returnQueuedSubject : String := "dispatch.return-queued.publication"
private def returnQueuedPayload : String := "return-queued-payload"
private def returnQueuedBoundMs : Nat := 5000

private def returnQueuedLiftAsync {α : Type} (a : Task.Async α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync a

private def returnQueuedLiftIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

private def returnQueuedOnReady {α : Type} (cell : Task.Join α) : Task.Async α :=
  show Task.Async α from
    ⟨fun k ctx => Task.Join.onReady cell ctx k⟩

private def returnQueuedWaitBounded {α : Type} (clock : Runtime.Clock) (boundMs : Nat)
    (cell : Task.Join α) : Task.EAsync IO.Error (Option α) := do
  let action : Task.EAsync IO.Error α :=
    Task.EAsync.ofAsync (returnQueuedOnReady cell)
  let raced : Task.EAsync IO.Error (Option (Except IO.Error α)) :=
    Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat boundMs) action)
  match ← raced with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error _) => pure none

private inductive ReturnQueuedOpResult (α : Type) where
  | completed (value : α)
  | timedOut
  | typedError (message : String)

private def returnQueuedOpBounded {α : Type} (clock : Runtime.Clock) (boundMs : Nat)
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) (label : String) :
    Task.EAsync IO.Error (ReturnQueuedOpResult α) := do
  let raced : Task.EAsync IO.Error
      (Option (Except Nats.Transport.LeanIn.Dispatch.Error α)) :=
    Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat boundMs) a)
  match ← raced with
  | none => pure .timedOut
  | some (.ok value) => pure (.completed value)
  | some (.error error) =>
      pure (.typedError
        s!"{label}: {Nats.Transport.LeanIn.Dispatch.Error.message error}")

private def returnQueuedOpResultTag {α : Type} :
    ReturnQueuedOpResult α -> String
  | .completed _ => "ok"
  | .timedOut => "bound-expiry"
  | .typedError message => s!"typed-error({message})"

private def returnQueuedUnitTag {α : Type} : ReturnQueuedOpResult α -> String :=
  returnQueuedOpResultTag

private def returnQueuedCellTag {α : Type} (value? : Option α) : String :=
  match value? with
  | some _ => "resolved"
  | none => "unresolved"

private def returnQueuedResolve (cell : Task.Join Unit)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let _ ← Task.Join.resolveFirst? cell push ()

private def returnQueuedAppend (mutex : Std.Mutex (List String)) (entry : String) : IO Unit := do
  mutex.atomically do
    let entries ← get
    set (entries ++ [entry])
    pure ()

private def returnQueuedCompletion (secondDone : Task.Join Unit)
    (orderMutex : Std.Mutex (List String))
    (push : LeanIn.Task.Item → BaseIO Unit) :
    IO (Option (List ReturnPublication)) := do
  returnQueuedResolve secondDone push
  returnQueuedAppend orderMutex "second"
  pure none

private def returnQueuedCleanup (clock : Runtime.Clock) (episode : Episode) :
    Task.EAsync IO.Error Unit := do
  let _ ← returnQueuedOpBounded clock returnQueuedBoundMs
    (Episode.close episode) "cleanup episode close"
  let _ ← returnQueuedOpBounded clock returnQueuedBoundMs
    (Episode.waitClosed episode) "cleanup episode waitClosed"
  pure ()

private def returnQueuedBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : HandshakePeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (HandshakePeer.serve peer hooks)
  let config : Config :=
    { address := Runtime.loopback peer.port
      recovery := { allowReconnect := false } }
  let episode ← boundedDispatch clock
    (Nats.Transport.LeanIn.Dispatch.start executor config)
  let push : LeanIn.Task.Item → BaseIO Unit := Runtime.sharedPush executor
  let batchEntered ← returnQueuedLiftIO (Task.Join.new : IO (Task.Join Unit))
  let releaseGate ← returnQueuedLiftIO (Task.Join.new : IO (Task.Join Unit))
  let firstCommit ← returnQueuedLiftIO (Task.Join.new : IO (Task.Join Unit))
  let secondDone ← returnQueuedLiftIO (Task.Join.new : IO (Task.Join Unit))
  let orderMutex ← returnQueuedLiftIO (Std.Mutex.new ([] : List String))
  let firstPublication : ReturnPublication :=
    { subject := returnQueuedSubject, payload := returnQueuedPayload.toUTF8 }
  let beforePublication : Task.Async Unit :=
    show Task.Async Unit from
      ⟨fun k ctx => do
        let _ ← Task.Join.resolveFirst? batchEntered push ()
        Task.Join.onReady releaseGate ctx k⟩
  let firstItem : ReturnItem :=
    { correlation := .pending 1,
      publications := [firstPublication],
      outcome := .ack,
      commit := (do
        returnQueuedResolve firstCommit push
        returnQueuedAppend orderMutex "first"),
      beforePublication := beforePublication }
  let secondItem : ReturnItem :=
    { correlation := .pending 2,
      publications := [],
      outcome := .completion (returnQueuedCompletion secondDone orderMutex push) }
  let _ ← boundedDispatch clock (Episode.sendReturn episode firstItem)
  match ← returnQueuedWaitBounded clock returnQueuedBoundMs batchEntered with
  | some () => pure ()
  | none =>
      throw (IO.userError
        "RETURN-QUEUED: the first return batch did not enter while waiting for release")
  let secondSendOutcome ← returnQueuedOpBounded clock returnQueuedBoundMs
    (Episode.sendReturn episode secondItem) "second Episode.sendReturn"
  let flushOutcome ← returnQueuedOpBounded clock returnQueuedBoundMs
    (Episode.flush episode) "Episode.flush before release"
  let secondDoneBefore ← returnQueuedLiftIO (Task.Join.value? secondDone)
  let firstCommitBefore ← returnQueuedLiftIO (Task.Join.value? firstCommit)
  let _ ← returnQueuedLiftIO (Task.Join.resolveFirst? releaseGate push ())
  let controlsLive := match flushOutcome with
    | .completed () => true
    | _ => false
  let firstCommitAfter ← if controlsLive then
      returnQueuedWaitBounded clock returnQueuedBoundMs firstCommit
    else
      returnQueuedLiftIO (Task.Join.value? firstCommit)
  let secondDoneAfter ← if controlsLive then
      returnQueuedWaitBounded clock returnQueuedBoundMs secondDone
    else
      returnQueuedLiftIO (Task.Join.value? secondDone)
  let order ← returnQueuedLiftIO
    (orderMutex.atomically do
      let entries ← get
      pure entries)
  returnQueuedCleanup clock episode
  let secondAdmitted := match secondSendOutcome with
    | .completed () => true
    | _ => false
  let notProcessedBefore := secondDoneBefore.isNone && firstCommitBefore.isNone
  let processedAfter := firstCommitBefore.isNone && secondDoneBefore.isNone &&
    firstCommitAfter.isSome && secondDoneAfter.isSome && order == ["first", "second"]
  pure [
    { name := "second-return-admitted-before-release",
      holds := secondAdmitted,
      detail := s!"second Episode.sendReturn while held = \
{returnQueuedUnitTag secondSendOutcome}" },
    { name := "episode-controls-live-with-queued-return",
      holds := controlsLive,
      detail := s!"public Episode.flush while held and a second return was offered = \
{returnQueuedUnitTag flushOutcome}" },
    { name := "second-return-not-processed-before-release",
      holds := notProcessedBefore,
      detail := s!"before release: second completion cell = \
{returnQueuedCellTag secondDoneBefore}, first commit cell = {returnQueuedCellTag firstCommitBefore}" },
    { name := "queued-return-processed-after-release",
      holds := processedAfter,
      detail := s!"after release: first commit = {returnQueuedCellTag firstCommitAfter}, \
second completion = {returnQueuedCellTag secondDoneAfter}, observed order = {repr order}; \
before release they were {returnQueuedCellTag firstCommitBefore} and \
{returnQueuedCellTag secondDoneBefore}" } ]

private def reportReturnQueued (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println s!"RETURN-QUEUED|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"RETURN-QUEUED|result|PASS|{relations.length} relations"
  else
    IO.println s!"RETURN-QUEUED|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

private def returnQueuedSetupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"RETURN-QUEUED|setup|{message}"
  (← IO.getStdout).flush
  return 2

private def runReturnQueued : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← HandshakePeer.start
          let body : Task.EAsync IO.Error (List Relation) :=
            returnQueuedBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "RETURN-QUEUED"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => returnQueuedSetupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportReturnQueued relations

end NatsTransportLeanInTest.ContractDispatch

open NatsTransportLeanInTest.ContractDispatch

/-- The driver's entry point: a named selector runs that one scenario. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | ["ec"] => runEc
  | ["ar"] => runAr
  | ["ha"] => runHa
  | ["hb"] => runHb
  | ["hc"] => runHc
  | ["hw"] => runHw
  | ["hf"] => runHf
  | ["hq"] => runHq
  | ["hd"] => runHd
  | ["hoff"] => runHoff
  | ["shared"] => runShared
  | ["worker-source"] => runWorkerSource
  | ["compiled-loop"] => runCompiledLoop
  | ["compiled-local"] => runCompiledLocal
  | ["hoff-owner"] => runHoffOwner
  | ["hoff-destroy"] => runHoffDestroy
  | ["pull-close"] => runPullClose
  | ["pull-worker"] => runPullWorker
  | ["return-queued"] => runReturnQueued
  | selector => do
    IO.eprintln s!"EC|setup|unknown selector {selector}"
    return 2
