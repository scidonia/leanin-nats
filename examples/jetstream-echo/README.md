# JetStream echo

A server and a client that exchange one message over a JetStream stream and a
durable pull consumer: the client submits work, the server pulls it, echoes the
text to an inbox the payload names, and acknowledges the delivery.

`examples/echo/` is the ordinary request/reply echo; here the two sides do not
meet on a subscription — the work is stored in a stream and pulled by a durable
consumer, so work published after the stream exists waits there while the
worker is down and is delivered to it when it runs. The other worked JetStream
examples build on different parts of the same base layer:
`examples/jetstream-kv/` supplies the key-value bucket client and its fourteen
live scenarios (KV1–KV14), and `examples/jetstream-object/` supplies the
object-store client and its fourteen contracts (JO1–JO14).

## What the pair shows

- **The stream is the route to the worker.** The client publishes on
  `echo.requests`, which the stream `ECHO` has stored; the worker pulls from the
  durable consumer `echo-worker` rather than subscribing. The server's first
  start creates the stream (`echo.>` subjects, limits retention, file storage)
  and the consumer (explicit acknowledgement, `all` delivery, the same filter, no
  delivery subject), each only when the server's `INFO` request answers 404, so
  a restart reuses them.
- **One delivery at a time.** The worker asks for a batch of one with a
  one-second server wait (`pullRequest`), echoes and acknowledges it, and only
  then asks again, so it never holds work it has not finished with.
- **The acknowledgement is ordered after the echo.** A delivery whose echo
  publication fails is `-NAK`ed and delivered again; a payload the worker cannot
  decode is `+TERM`inated rather than acknowledged, because there is nothing to
  echo and a silent acknowledgement would lose it.

## The two addresses of a delivery

A JetStream delivery carries two addresses, and the example keeps them apart:

- the delivery's `subject` is where the stream stored the message;
- the delivery's `reply` subject is the consumer's **acknowledgement** address.
  The worker publishes `+ACK` there, and nothing else is read from it.

The answer therefore travels in the payload. The client subscribes to its own
inbox first and submits
`{"reply": "_INBOX.jetstream.echo.<tick>", "body": "<text>"}`; the worker echoes
the body to the inbox the payload names and acknowledges on the delivery's own
`reply` subject. A worker that echoed to the delivery's reply subject would
publish into the acknowledgement address, and the caller would wait on an inbox
it had told nobody about.

## Running it

The commands are run from the repository root unless a step says otherwise, and
they expect the flake's shell, which supplies `nats-server`.

1. Build the pair. The example is its own Lake package, so it builds from its own
   directory:

   ```bash
   cd examples/jetstream-echo
   nix develop -c lake build
   ```

2. In a second terminal, from the repository root, start a JetStream broker with
   a store directory of its own. The directory is
   created first, sits outside the repository, and is what the stream and
   consumer state live in, so removing it starts over:

   ```bash
   store="${TMPDIR:-/tmp}/jetstream-echo-store"
   mkdir -p "$store"
   nix develop -c nats-server -js -sd "$store"
   ```

   The broker listens on `4222` and prints `Server is ready`; leave it running.

3. In a second terminal, run the worker. Its only argument is the port, which
   defaults to `4222`; it prints one line saying which stream and consumer it
   serves and then waits for work:

   ```bash
   cd examples/jetstream-echo
   nix develop -c ./.lake/build/bin/jetstream-echo-server
   ```

4. In a third terminal, submit one payload and print the echo. The first argument
   is the text to echo (default `hello, jetstream`) and the second the port:

   ```bash
   cd examples/jetstream-echo
   nix develop -c ./.lake/build/bin/jetstream-echo-client "7 x 3 = 21"
   ```

   The client prints the echoed text on stdout and its progress on stderr, and
   exits `0`. It waits five seconds for the echo; no echo in that time is
   reported on stderr with exit code `1`.

5. Stop the worker with Ctrl-C, and the broker the same way. The stream and the
   durable consumer live in the store directory the broker was given: restarting
   the pair against the same store reuses them, and the consumer resumes from
   where it left off.

## The isolated scenarios

`scripts/test.sh` runs one of three scenarios without a broker of your own: it
starts `nats-server` on a kernel-chosen loopback port with a temporary store
directory, builds the package, runs the selected driver, and removes the broker,
its log and the store on exit. No argument keeps the round trip, which is what an
existing invocation gets; `JE2` and `JE3` select the other two, and a selector
that names no scenario exits `2`. From the repository root:

```bash
nix develop -c bash examples/jetstream-echo/scripts/test.sh        # JE1
nix develop -c bash examples/jetstream-echo/scripts/test.sh JE2    # JE2
nix develop -c bash examples/jetstream-echo/scripts/test.sh JE3    # JE3
```

| scenario | driver | what a passing run shows |
| --- | --- | --- |
| JE1, the round trip | `JetStreamEchoContract.lean` | the echo arrives on the inbox the published payload named with that payload's body, the client prints it, and the same consumer reports no pending acknowledgement — after a control that made that same field report a pending delivery |
| JE2, terminal malformed work | `JetStreamEchoTermContract.lean` | the malformed delivery's own reply-to subject carries the complete body `+TERM`, the item's post-settlement `num_redelivered` reading does not exceed a settled control baseline taken on the same consumer, and a following valid item is echoed and acknowledged with nothing pending |
| JE3, failed echo publication and redelivery | `JetStreamEchoNakContract.lean` | the first delivery's own reply-to subject carries the complete body `-NAK`, the one stored item is delivered twice with `delivered.consumer_seq = 2` and `delivered.stream_seq = ack_floor.stream_seq = 1`, and the retry's echo reaches the inbox the payload names before the consumer settles it with nothing pending |

Each prints `== nats-server: v2.15.3` for the broker it started and one `PASS`
line, and a failure prints `FAIL` with the observed values and exits `1`; a run
also fails when the selected driver is absent, so an advertised route cannot pass
as a build-only success. A scenario's broker claims are scoped to that server
version and that store directory.

JE2 and JE3 run the broker with `-DV` and read its protocol trace, so their
acknowledgements are short complete bodies: `+TERM` and `-NAK` fit the traced
length, and a traced body counts only when its declared size matches the decoded
one. The trace is the local broker's own log; no other host is contacted.

JE3 needs a worker whose first echo publication fails, so the package has a
second, non-default server: `jetstream-echo-fault-server`. It runs the same
`JetStreamEchoWorker` receive and settlement path as `jetstream-echo-server`,
substituting only the echo publisher — its first call returns a local example
bridge error (`TransportBridge.ClientError`, an alias of `ConnectionError`)
before any `PUB`, and every later call goes through the real `Client.publish`.
The `-NAK`, the redelivery and the `+ACK` are the production
path's. It is not a default target, so a plain `lake build` does not produce it
and `scripts/test.sh JE3` builds it by name; the ordinary server has no fault
switch.

The workspace gate (`scripts/check.sh`) builds both server binaries and runs all
three as separate steps:

- `examples/jetstream-echo: live round trip`
- `examples/jetstream-echo: terminal malformed work (JE2)`
- `examples/jetstream-echo: failed echo publication and redelivery (JE3)`

## See also

- `JetStreamEchoWorker.lean` for the stream and consumer the worker ensures, its
  one-item pull, and the echo-then-settle order that both server entry points
  share.
- `tests/` for the three contracts this example states — the round trip, terminal
  malformed work, and the failed echo publication recovered by redelivery.
- `Nats/JetStream/Ack/Protocol.lean` for the acknowledgement subjects and bodies,
  including why the reply subject is the acknowledgement address.
- `Nats/JetStream/Fetch.lean` and `Nats/JetStream/Fetch/Receive.lean` for the
  pull request's options, its typed statuses, and the pure receive machine this
  worker's fetch drives.
- `packages/transport-leanin/NatsTransport/LeanIn/Client.lean` for `Client.fetch`
  and `Client.publish`, and `packages/transport-leanin/tests/` for the
  contracts that pin them.
- `examples/jetstream-kv/README.md` and `examples/jetstream-object/README.md`
  for the key-value and object-store layers built on the same base layer.
