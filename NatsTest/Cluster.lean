/-
  Checks for `Nats.Cluster`: address parsing, ordered deduplication, the known
  server order over advertised addresses and configured seeds, latest
  advertisement replacement, and deterministic next-server selection.

  Nothing here opens a socket or reads a clock; every function is pure data.
-/
import Nats.Cluster
import NatsTest.Harness

namespace NatsTest.Cluster

open NatsTest
open Nats.Cluster

/-- An address spelled for a check. -/
def addr (host : String) (port : UInt16) : Address := { host, port }

/-! ## Address parsing -/

def parseAddressReadsHostAndPort : IO Result :=
  let name := "parseAddress? reads a host:port address"
  check name
    (parseAddress? "127.0.0.1:4222" == some (addr "127.0.0.1" 4222)
      && parseAddress? "broker.example:80" == some (addr "broker.example" 80)
      && parseAddress? "host:1" == some (addr "host" 1)
      && parseAddress? "host:65535" == some (addr "host" 65535))
    s!"127 {repr (parseAddress? "127.0.0.1:4222")}, example {repr (parseAddress? "broker.example:80")}, one {repr (parseAddress? "host:1")}, max {repr (parseAddress? "host:65535")}"

def parseAddressReadsBracketedIpv6 : IO Result :=
  let name := "parseAddress? reads a bracketed IPv6 literal and its port"
  check name
    (parseAddress? "[::1]:4222" == some (addr "::1" 4222)
      && parseAddress? "[2001:db8::1]:65535" == some (addr "2001:db8::1" 65535))
    s!"loopback {repr (parseAddress? "[::1]:4222")}, example {repr (parseAddress? "[2001:db8::1]:65535")}"

def parseAddressRejectsMalformedForms : IO Result :=
  let name := "parseAddress? rejects malformed addresses"
  let bad :=
    [ "", "host", ":4222", "host:", "host:0", "host:65536", "host:+80",
      "host:-1", "host:1:2", "::1:4222", "[]:4222", "[::1]4222",
      "host:4222 ", "host :4222", "ho st:4222", "host\t:4222",
      "hôst:4222", "host:１２３", "host:4x22", "host:00000"
    ]
  let accepted := bad.filter (fun text => (parseAddress? text).isSome)
  check name accepted.isEmpty s!"these were accepted: {repr accepted}"

/-! ## Deduplication -/

def dedupeKeepsFirstOccurrenceInOrder : IO Result :=
  let a := addr "a" 1
  let b := addr "b" 2
  let c := addr "c" 3
  let name := "dedupe keeps the first occurrence in order"
  let got := dedupe [a, b, a, c, b]
  check name
    (got == [a, b, c] && dedupe ([] : List Address) == [])
    s!"got {repr got}"

/-! ## The pool -/

def poolKnownPutsAdvertisedBeforeSeedsDeduped : IO Result :=
  let seed1 := addr "seed1" 4222
  let seed2 := addr "seed2" 4223
  let adv1 := addr "adv1" 4222
  let adv2 := addr "adv2" 4223
  let pool : Pool := { seeds := [seed1, seed1, seed2], advertised := [adv1, seed2, adv1, adv2] }
  let name := "Pool.known lists advertised addresses before seeds, deduplicated"
  check name
    (pool.known == [adv1, seed2, adv2, seed1])
    s!"got {repr pool.known}"

def poolFromSeedsKeepsConfiguredOrder : IO Result :=
  let a := addr "a" 1
  let b := addr "b" 2
  let pool := Pool.fromSeeds [a, b, a]
  let name := "Pool.fromSeeds deduplicates the seeds in configured order"
  check name
    (pool.seeds == [a, b] && pool.advertised == [] && pool.known == [a, b])
    s!"seeds {repr pool.seeds}, advertised {repr pool.advertised}, known {repr pool.known}"

def poolObserveAdvertisedReplacesAdvertisedAndKeepsSeeds : IO Result :=
  let seed := addr "seed" 4222
  let old := addr "old" 4222
  let fresh := addr "new" 4223
  let pool := (Pool.fromSeeds [seed]).observeAdvertised [old, old]
  let updated := pool.observeAdvertised [fresh]
  let cleared := updated.observeAdvertised []
  let name := "observeAdvertised replaces the advertised list and retains the seeds"
  check name
    (pool.known == [old, seed]
      && updated.seeds == [seed] && updated.advertised == [fresh]
      && updated.known == [fresh, seed]
      && cleared.advertised == [] && cleared.known == [seed])
    s!"first {repr pool.known}, updated {repr updated}, cleared {repr cleared}"

/-! ## Next-server selection -/

def nextAfterOnEmptyPoolIsNone : IO Result :=
  let name := "nextAfter on an empty pool has no server"
  let pool : Pool := {}
  check name
    (pool.nextAfter none == none && pool.nextAfter (some (addr "a" 1)) == none)
    s!"none {repr (pool.nextAfter none)}, some {repr (pool.nextAfter (some (addr "a" 1)))}"

def nextAfterWithoutCurrentChoosesHead : IO Result :=
  let a := addr "a" 1
  let b := addr "b" 2
  let c := addr "c" 3
  let pool := Pool.fromSeeds [a, b, c]
  let name := "nextAfter chooses the head when there is no current server"
  check name (pool.nextAfter none == some a) s!"got {repr (pool.nextAfter none)}"

def nextAfterFromAbsentCurrentChoosesHead : IO Result :=
  let a := addr "a" 1
  let b := addr "b" 2
  let outside := addr "outside" 9
  let pool := Pool.fromSeeds [a, b]
  let name := "nextAfter chooses the head when the current server is absent"
  check name
    (pool.nextAfter (some outside) == some a)
    s!"got {repr (pool.nextAfter (some outside))}"

def nextAfterFollowsCyclicOrder : IO Result :=
  let a := addr "a" 1
  let b := addr "b" 2
  let c := addr "c" 3
  let pool := Pool.fromSeeds [a, b, c]
  let name := "nextAfter follows the cyclic successor and wraps to the head"
  check name
    (pool.nextAfter (some a) == some b
      && pool.nextAfter (some b) == some c
      && pool.nextAfter (some c) == some a)
    s!"a->{repr (pool.nextAfter (some a))}, b->{repr (pool.nextAfter (some b))}, c->{repr (pool.nextAfter (some c))}"

def nextAfterWithSoleEntryReturnsIt : IO Result :=
  let a := addr "sole" 4222
  let pool := Pool.fromSeeds [a]
  let name := "nextAfter with a sole known server returns that server"
  check name
    (pool.nextAfter (some a) == some a && pool.nextAfter none == some a)
    s!"some {repr (pool.nextAfter (some a))}, none {repr (pool.nextAfter none)}"

def nextAfterWalksAdvertisedThenSeeds : IO Result :=
  let seed := addr "seed" 4222
  let adv1 := addr "adv1" 4222
  let adv2 := addr "adv2" 4223
  let pool := (Pool.fromSeeds [seed]).observeAdvertised [adv1, adv2]
  let name := "nextAfter walks advertised addresses before the seeds"
  check name
    (pool.nextAfter (some adv2) == some seed
      && pool.nextAfter (some seed) == some adv1)
    s!"adv2->{repr (pool.nextAfter (some adv2))}, seed->{repr (pool.nextAfter (some seed))}"

/-! ## Every check -/

def run : IO (List Result) :=
  [ parseAddressReadsHostAndPort
  , parseAddressReadsBracketedIpv6
  , parseAddressRejectsMalformedForms
  , dedupeKeepsFirstOccurrenceInOrder
  , poolKnownPutsAdvertisedBeforeSeedsDeduped
  , poolFromSeedsKeepsConfiguredOrder
  , poolObserveAdvertisedReplacesAdvertisedAndKeepsSeeds
  , nextAfterOnEmptyPoolIsNone
  , nextAfterWithoutCurrentChoosesHead
  , nextAfterFromAbsentCurrentChoosesHead
  , nextAfterFollowsCyclicOrder
  , nextAfterWithSoleEntryReturnsIt
  , nextAfterWalksAdvertisedThenSeeds
  ].mapM id

end NatsTest.Cluster
