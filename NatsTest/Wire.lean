/-
  Checks for `Nats.Wire`: the byte strings each command encodes to, and the
  frames each server byte string decodes to, including the incomplete and
  malformed inputs a real socket produces.
-/
import Nats.Wire
import NatsTest.Harness

namespace NatsTest.Wire

open Nats.Wire

/-- A string's bytes, spelled the way a check reads its expectation. -/
def bytes (s : String) : Bytes := s.toUTF8

/-- Render a decode result for a failure message, without relying on a `Repr`
instance for the whole result type. -/
def showResult : Except String (Option (ServerMessage × Bytes)) → String
  | .ok none => "none (frame incomplete)"
  | .ok (some (frame, rest)) => s!"{repr frame}, {rest.size} bytes left over"
  | .error message => s!"error: {message}"

/-- Report whether two byte strings are equal, rendering both when they are not.
`Bytes` prints through `Nats.Wire.render`, so a mismatch shows the frame's own
text with its CRLFs visible. -/
def checkBytes (name : String) (expected actual : Bytes) : IO Result :=
  checkEq name expected actual

/-- Expect a decode error: the buffer cannot become a frame however many bytes
arrive next. -/
def checkError (name : String) (buf : Bytes) : IO Result :=
  match Nats.Wire.decode buf with
  | .error _ => check name true
  | .ok result => check name false s!"expected an error, got {showResult (.ok result)}"

/-- Expect an incomplete frame: more bytes may complete it. -/
def checkIncomplete (name : String) (buf : Bytes) : IO Result :=
  match Nats.Wire.decode buf with
  | .ok none => check name true
  | .ok (some _) => check name false "expected an incomplete frame, got a whole one"
  | .error message => check name false s!"expected an incomplete frame, got error: {message}"

/-! ## Encoding -/

def encodeConnect : IO Result :=
  checkBytes "CONNECT carries its options object verbatim"
    (bytes "CONNECT {\"verbose\":false}\r\n")
    (encode (.connect "{\"verbose\":false}"))

def encodePubWithoutReply : IO Result :=
  checkBytes "PUB without a reply-to counts its payload in bytes"
    (bytes "PUB subject 5\r\nhello\r\n")
    (encode (.pub "subject" none (bytes "hello")))

def encodePubWithReply : IO Result :=
  checkBytes "PUB with a reply-to names it between the subject and the length"
    (bytes "PUB subject reply.here 2\r\nhi\r\n")
    (encode (.pub "subject" (some "reply.here") (bytes "hi")))

def encodePubPayloadWithCrlf : IO Result :=
  checkBytes "PUB takes its payload by length, so a CRLF inside it is payload"
    (bytes "PUB subject 4\r\na\r\nb\r\n")
    (encode (.pub "subject" none (bytes "a\r\nb")))

def encodeHpub : IO Result :=
  checkBytes "HPUB reports the header size and the header-plus-payload total"
    (bytes "HPUB subject 12 14\r\nNATS/1.0\r\n\r\nhi\r\n")
    (encode (.hpub "subject" none (bytes "NATS/1.0\r\n\r\n") (bytes "hi")))

def encodeSub : IO Result :=
  checkBytes "SUB puts the queue group between the subject and the subscription id"
    (bytes "SUB subject workers 2\r\n")
    (encode (.sub "subject" (some "workers") "2"))

def encodeSubWithoutQueue : IO Result :=
  checkBytes "SUB without a queue group names only the subject and the id"
    (bytes "SUB subject 2\r\n")
    (encode (.sub "subject" none "2"))

def encodeUnsub : IO Result :=
  checkBytes "UNSUB with a limit appends the delivered-message count"
    (bytes "UNSUB 2 10\r\n")
    (encode (.unsub "2" (some 10)))

def encodeUnsubWithoutLimit : IO Result :=
  checkBytes "UNSUB without a limit names only the subscription id"
    (bytes "UNSUB 2\r\n")
    (encode (.unsub "2" none))

def encodePingPong : IO (List Result) :=
  [ checkBytes "PING is a bare header line" (bytes "PING\r\n") (encode .ping)
  , checkBytes "PONG is a bare header line" (bytes "PONG\r\n") (encode .pong)
  ].mapM id

/-! ## Decoding -/

def decodeMsgWithoutReply : IO Result :=
  match Nats.Wire.decode (bytes "MSG foo 1 5\r\nhello\r\n") with
  | .ok (some (.msg m, rest)) =>
    check "MSG without a reply-to decodes subject, id and payload"
      (m.subject == viewOfString "foo" && m.sid == viewOfString "1" && m.replyTo == none
        && m.payload == viewOfString "hello" && rest.size == 0)
      s!"decoded {repr m}, {rest.size} bytes left over"
  | result => check "MSG without a reply-to decodes subject, id and payload" false
      s!"unexpected {showResult result}"

def decodeMsgWithReply : IO Result :=
  match Nats.Wire.decode (bytes "MSG foo 1 reply.here 2\r\nhi\r\n") with
  | .ok (some (.msg m, rest)) =>
    check "MSG with a reply-to decodes the reply subject between id and length"
      (m.subject == viewOfString "foo" && m.sid == viewOfString "1"
        && m.replyTo == some (viewOfString "reply.here")
        && m.payload == viewOfString "hi" && rest.size == 0)
      s!"decoded {repr m}, {rest.size} bytes left over"
  | result => check "MSG with a reply-to decodes the reply subject between id and length" false
      s!"unexpected {showResult result}"

def decodePayloadWithCrlf : IO Result :=
  match Nats.Wire.decode (bytes "MSG foo 1 4\r\na\r\nb\r\n") with
  | .ok (some (.msg m, rest)) =>
    check "MSG takes its payload by length, so a CRLF inside it is payload"
      (m.payload == viewOfString "a\r\nb" && rest.size == 0)
      s!"decoded payload {repr m.payload}, {rest.size} bytes left over"
  | result => check "MSG takes its payload by length, so a CRLF inside it is payload" false
      s!"unexpected {showResult result}"

def decodeHmsg : IO Result :=
  match Nats.Wire.decode (bytes "HMSG foo 1 12 14\r\nNATS/1.0\r\n\r\nhi\r\n") with
  | .ok (some (.hmsg m, rest)) =>
    check "HMSG cuts the body at its header size"
      (m.subject == viewOfString "foo" && m.sid == viewOfString "1" && m.replyTo == none
        && m.header == viewOfString "NATS/1.0\r\n\r\n"
        && m.payload == viewOfString "hi" && rest.size == 0)
      s!"decoded {repr m}, {rest.size} bytes left over"
  | result => check "HMSG cuts the body at its header size" false
      s!"unexpected {showResult result}"

def decodeHmsgWithReply : IO Result :=
  match Nats.Wire.decode (bytes "HMSG foo 1 reply.here 12 14\r\nNATS/1.0\r\n\r\nhi\r\n") with
  | .ok (some (.hmsg m, rest)) =>
    check "HMSG with a reply-to keeps the reply subject and both body halves"
      (m.replyTo == some (viewOfString "reply.here")
        && m.header == viewOfString "NATS/1.0\r\n\r\n"
        && m.payload == viewOfString "hi" && rest.size == 0)
      s!"decoded {repr m}, {rest.size} bytes left over"
  | result => check "HMSG with a reply-to keeps the reply subject and both body halves" false
      s!"unexpected {showResult result}"

def decodeControlFrames : IO (List Result) :=
  [ (match Nats.Wire.decode (bytes "PING\r\n") with
    | .ok (some (.ping, rest)) => check "PING decodes to a ping" (rest.size == 0) "bytes left over"
    | result => check "PING decodes to a ping" false s!"unexpected {showResult result}")
  , (match Nats.Wire.decode (bytes "PONG\r\n") with
    | .ok (some (.pong, rest)) => check "PONG decodes to a pong" (rest.size == 0) "bytes left over"
    | result => check "PONG decodes to a pong" false s!"unexpected {showResult result}")
  , (match Nats.Wire.decode (bytes "+OK\r\n") with
    | .ok (some (.ok, rest)) => check "+OK decodes to an acknowledgement" (rest.size == 0) "bytes left over"
    | result => check "+OK decodes to an acknowledgement" false s!"unexpected {showResult result}")
  ].mapM id

def decodeInfo : IO Result :=
  match Nats.Wire.decode (bytes "INFO {\"server_id\":\"abc\"}\r\n") with
  | .ok (some (.info json, rest)) =>
    check "INFO passes its options object through unparsed"
      (json == "{\"server_id\":\"abc\"}" && rest.size == 0)
      s!"decoded {repr json}, {rest.size} bytes left over"
  | result => check "INFO passes its options object through unparsed" false
      s!"unexpected {showResult result}"

def decodeErr : IO Result :=
  match Nats.Wire.decode (bytes "-ERR 'Unknown Protocol Operation'\r\n") with
  | .ok (some (.err message, rest)) =>
    check "-ERR reports the server's text without its quotes"
      (message == "Unknown Protocol Operation" && rest.size == 0)
      s!"decoded {repr message}, {rest.size} bytes left over"
  | result => check "-ERR reports the server's text without its quotes" false
      s!"unexpected {showResult result}"

def decodeTwoFrames : IO Result :=
  match Nats.Wire.decode (bytes "PING\r\nMSG foo 1 2\r\nhi\r\n") with
  | .ok (some (.ping, rest)) =>
    match Nats.Wire.decode rest with
    | .ok (some (.msg m, tail)) =>
      check "a second frame decodes from the first frame's remainder"
        (m.subject == viewOfString "foo" && m.payload == viewOfString "hi" && tail.size == 0)
        s!"decoded {repr m}, {tail.size} bytes left over"
    | result => check "a second frame decodes from the first frame's remainder" false
        s!"second decode gave {showResult result}"
  | result => check "a second frame decodes from the first frame's remainder" false
      s!"first decode gave {showResult result}"

/-! ## Incomplete and malformed input -/

def decodeIncompleteHeader : IO Result :=
  checkIncomplete "a header line without its CRLF is incomplete, not malformed"
    (bytes "MSG foo 1")

def decodeIncompleteBody : IO Result := do
  let whole := bytes "MSG foo 1 4\r\na\r\nb\r\n"
  checkIncomplete "a body one byte short of its terminator is incomplete"
    (whole.extract 0 (whole.size - 1))

def decodeUnterminatedBody : IO Result :=
  checkError "a body whose terminator is not CRLF is malformed, not incomplete"
    (bytes "MSG foo 1 5\r\nhelloXX")

def decodeUnknownFrame : IO Result :=
  checkError "an unknown op is malformed" (bytes "BOGUS stuff\r\n")

def decodeHmsgShorterThanHeader : IO Result :=
  checkError "an HMSG whose total is smaller than its header is malformed"
    (bytes "HMSG foo 1 12 5\r\nhi\r\n")

/-! ## Message ownership -/

/-- A frame's bytes, spelled the way the ownership checks read a message's
backing array. -/
def frameBytes (s : String) : Bytes := s.toUTF8

/-- The read the ownership checks decode: a plain message, a message with a
reply subject and a body containing CRLF, a message with a header block, and a
message that has not finished arriving. -/
def ownedRead : Bytes :=
  frameBytes "MSG orders.created 7 5\r\nhello\r\n"
    ++ frameBytes "MSG orders.created 7 reply.here 4\r\na\r\nb\r\n"
    ++ frameBytes "HMSG orders.created 7 33 38\r\nNATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\nAAAAA\r\n"
    ++ frameBytes "MSG orders.created 7 4\r\nab"

/-- Whether `view` is the range of `owner` the frame lays a field out at. -/
def isRangeOf (owner : Bytes) (view : View) (start stop : Nat) : Bool :=
  view.byteArray == owner && view.start == start && view.stop == stop

/-- The ownership read did not decode into the three whole messages and the
incomplete suffix the checks below expect. -/
def ownershipReadMismatch : IO (List Result) := do
  let result ← check "the ownership read decodes into three whole messages" false
    "the decoder did not return the expected message sequence"
  return [result]

/-- Decode the ownership read and check that each completed message owns its
whole frame, that every field is a range of that frame, and that the incomplete
suffix stays in the read. -/
def decodeSliceOwnsMessages : IO (List Result) := do
  let read := ownedRead
  let readView := viewOfBytes read
  let firstFrame := frameBytes "MSG orders.created 7 5\r\nhello\r\n"
  let secondFrame := frameBytes "MSG orders.created 7 reply.here 4\r\na\r\nb\r\n"
  let thirdFrame :=
    frameBytes "HMSG orders.created 7 33 38\r\nNATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\nAAAAA\r\n"
  match decodeSlice readView with
  | .ok (some (.msg m1, rest1)) =>
    match decodeSlice rest1.1 with
    | .ok (some (.msg m2, rest2)) =>
      match decodeSlice rest2.1 with
      | .ok (some (.hmsg m3, rest3)) =>
        match decodeSlice rest3.1, m2.replyTo with
        | .ok none, some reply =>
          let owners :=
            [m1.subject.byteArray, m1.sid.byteArray, m1.payload.byteArray,
             m2.subject.byteArray, m2.sid.byteArray, reply.byteArray, m2.payload.byteArray,
             m3.subject.byteArray, m3.sid.byteArray, m3.header.byteArray,
             m3.payload.byteArray]
          let control := readView.byteArray == read
          let shared ← check
            "the read view shares the read buffer, and no completed message does"
            (control && owners.all (fun backing => backing != read))
            "a completed message's backing is still the read buffer"
          let whole ← check "each completed message's backing holds exactly its whole frame"
            (m1.subject.byteArray == firstFrame && m1.sid.byteArray == firstFrame
              && m1.payload.byteArray == firstFrame
              && m2.subject.byteArray == secondFrame && m2.sid.byteArray == secondFrame
              && reply.byteArray == secondFrame && m2.payload.byteArray == secondFrame
              && m3.subject.byteArray == thirdFrame && m3.sid.byteArray == thirdFrame
              && m3.header.byteArray == thirdFrame && m3.payload.byteArray == thirdFrame)
            "a field's backing is not its message's frame"
          let ranges ← check "every message field is a range of its message's frame"
            (isRangeOf firstFrame m1.subject 4 18 && isRangeOf firstFrame m1.sid 19 20
              && isRangeOf firstFrame m1.payload 24 29
              && isRangeOf secondFrame m2.subject 4 18 && isRangeOf secondFrame m2.sid 19 20
              && isRangeOf secondFrame reply 21 31
              && isRangeOf secondFrame m2.payload 35 39
              && isRangeOf thirdFrame m3.subject 5 19 && isRangeOf thirdFrame m3.sid 20 21
              && isRangeOf thirdFrame m3.header 29 62
              && isRangeOf thirdFrame m3.payload 62 67)
            "a field is not the expected range of its frame"
          let kept ← check
            "a completed message keeps its bytes and the incomplete frame stays in the read"
            (m1.payload.toByteArray == frameBytes "hello"
              && m2.payload.toByteArray == frameBytes "a\r\nb"
              && reply.toByteArray == frameBytes "reply.here"
              && m3.header.toByteArray == frameBytes "NATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\n"
              && m3.payload.toByteArray == frameBytes "AAAAA"
              && rest3.1.byteArray == read && rest3.1.start == 141
              && rest3.1.stop == 167 && rest3.1.size == 26)
            "a message lost its bytes or the remainder left the read"
          return [shared, whole, ranges, kept]
        | _, _ => ownershipReadMismatch
      | _ => ownershipReadMismatch
    | _ => ownershipReadMismatch
  | _ => ownershipReadMismatch

/-- Every check in this module. -/
def run : IO (List Result) := do
  let single ←
    [ encodeConnect
    , encodePubWithoutReply
    , encodePubWithReply
    , encodePubPayloadWithCrlf
    , encodeHpub
    , encodeSub
    , encodeSubWithoutQueue
    , encodeUnsub
    , encodeUnsubWithoutLimit
    , decodeMsgWithoutReply
    , decodeMsgWithReply
    , decodePayloadWithCrlf
    , decodeHmsg
    , decodeHmsgWithReply
    , decodeInfo
    , decodeErr
    , decodeTwoFrames
    , decodeIncompleteHeader
    , decodeIncompleteBody
    , decodeUnterminatedBody
    , decodeUnknownFrame
    , decodeHmsgShorterThanHeader
    ].mapM id
  let controls ← decodeControlFrames
  let pings ← encodePingPong
  let ownership ← decodeSliceOwnsMessages
  return single ++ pings ++ controls ++ ownership

end NatsTest.Wire
