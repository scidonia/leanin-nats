/-
  The cluster pool: address parsing and deterministic server preference.

  This module is pure data and total functions: no socket, no clock, no IO.  A
  transport reads `Nats.Info.Info.connectUrls` and parses each entry with
  `parseAddress?`, keeps both the advertised addresses and the configured seeds
  in a `Pool`, and asks `Pool.nextAfter` which known server to try next.

  `Pool.known` places the advertised addresses before the configured seeds, so
  an advertisement wins over a seed when both name the same address and the
  configured seeds remain as a fallback; `dedupe` keeps the first occurrence of
  an address and preserves the order it arrived in.

  The core itself never dials or follows an address.  This module only decides
  what a transport that does would choose.
-/
namespace Nats
namespace Cluster

/-- A server address: a host and a decimal port.

The host keeps the text it was parsed from — without the brackets of a
bracketed IPv6 literal — and the port is a number in `1..65535`. -/
structure Address where
  host : String
  port : UInt16
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Whether a character is an ASCII decimal digit. -/
private def isDigitChar (char : Char) : Bool :=
  let code := char.toNat
  code ≥ 0x30 && code ≤ 0x39

/-- Whether a character may appear in a host name: printable ASCII other than
the brackets used by the bracketed IPv6 form. -/
private def isHostChar (char : Char) : Bool :=
  let code := char.toNat
  code ≥ 0x21 && code ≤ 0x7E && char != '[' && char != ']'

/-- A port from its decimal digits: non-empty, ASCII digits only, and `1..65535`.
The value is accumulated as a `Nat` and checked before it is narrowed, so a long
digit string cannot wrap into a small port. -/
private def parsePort? (text : String) : Option UInt16 :=
  let digits := text.toList
  if digits.isEmpty || !digits.all isDigitChar then
    none
  else
    let value := digits.foldl (fun acc char => acc * 10 + (char.toNat - 0x30)) 0
    if value ≥ 1 && value ≤ 65535 then
      some value.toUInt16
    else
      none

/-- Parse the bracketed `[v6]:port` form: the text before `]` is a non-empty
host — colons allowed — and the text after it starts with `:`. -/
private def parseBracketed? (text : String) : Option Address :=
  match text.splitOn "]" with
  | [bracketed, suffix] =>
    match bracketed.toList with
    | '[' :: innerChars =>
      let host := String.ofList innerChars
      match suffix.toList with
      | ':' :: portChars =>
        match parsePort? (String.ofList portChars) with
        | some port =>
          if host.isEmpty || !innerChars.all isHostChar then none
          else some { host, port }
        | none => none
      | _ => none
    | _ => none
  | _ => none

/-- Parse the unbracketed `host:port` form: exactly one colon, with a non-empty
host and a valid port. -/
private def parseHostPort? (text : String) : Option Address :=
  match text.splitOn ":" with
  | [host, portText] =>
    match parsePort? portText with
    | some port =>
      if host.isEmpty || !host.toList.all isHostChar then none
      else some { host, port }
    | none => none
  | _ => none

/-- Parse an advertised `connect_urls` entry or seed text into an `Address`.

Two forms are accepted:

* `[v6]:port` — a bracketed host, non-empty, whose inner text may contain
  colons (an IPv6 literal), followed by `:` and the port;
* `host:port` — a non-empty host without colons, split at its only colon.

In both forms the port is decimal ASCII digits in `1..65535` and the host is
printable ASCII with no whitespace or control characters.  A missing or extra
colon, an empty host or port, a non-ASCII or control character, a leading sign
and a port outside the range all return `none`. -/
def parseAddress? (text : String) : Option Address :=
  match text.toList with
  | '[' :: _ => parseBracketed? text
  | _ => parseHostPort? text

/-- Whether `address` occurs in `addresses`. -/
private def containsAddress (address : Address) : List Address → Bool
  | [] => false
  | candidate :: rest =>
    if candidate == address then true else containsAddress address rest

/-- Keep the first occurrence of each address, preserving list order. -/
def dedupe (addresses : List Address) : List Address :=
  let rec go (seen : List Address) : List Address → List Address
    | [] => []
    | address :: rest =>
      if containsAddress address seen then go seen rest
      else address :: go (address :: seen) rest
  go [] addresses

/-- The servers known to a connection: the latest advertised addresses and the
configured seeds.

`advertised` is the most recent `INFO.connect_urls` list, deduplicated; `seeds`
is the configured list, deduplicated.  An empty advertised list means the server
advertised nothing; the seeds are still known. -/
structure Pool where
  seeds : List Address := []
  advertised : List Address := []
  deriving Repr, BEq, DecidableEq, Inhabited

/-- Every known server in preference order: the advertised addresses first,
then the configured seeds, with duplicates collapsed to their first occurrence.

An advertised address therefore wins over a seed naming the same address, and
the seeds remain the fallback when the advertisement drops a server. -/
def Pool.known (pool : Pool) : List Address :=
  dedupe (pool.advertised ++ pool.seeds)

/-- A pool holding only the configured seeds, deduplicated in configured
order. -/
def Pool.fromSeeds (seeds : List Address) : Pool :=
  { seeds := dedupe seeds }

/-- Record a new advertisement: the latest list replaces the retained advertised
addresses (deduplicated in advertisement order), while the configured seeds
remain.  An advertisement of `[]` therefore leaves only the seeds known. -/
def Pool.observeAdvertised (pool : Pool) (advertised : List Address) : Pool :=
  { pool with advertised := dedupe advertised }

/-- The element immediately after the first occurrence of `address`, or `none`
when `address` is absent or is the last entry. -/
private def successor? (address : Address) : List Address → Option Address
  | [] => none
  | candidate :: rest =>
    if candidate == address then
      match rest with
      | next :: _ => some next
      | [] => none
    else
      successor? address rest

/-- The next known server to try after `current`: the cyclic successor of
`current` in `Pool.known`, preferring a server other than the current one when
another is known.

* An empty known pool has no next server.
* With no current server, or a current server that is not in the pool, the
  first known server is chosen.
* A sole known server succeeds itself; otherwise the last known server wraps to
  the first. -/
def Pool.nextAfter (pool : Pool) (current : Option Address) : Option Address :=
  match pool.known with
  | [] => none
  | head :: _ =>
    match current with
    | none => some head
    | some address =>
      match successor? address pool.known with
      | some next => some next
      | none => some head

end Cluster
end Nats
