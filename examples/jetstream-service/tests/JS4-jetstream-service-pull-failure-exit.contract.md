# A broker-ended transport exits the pull server nonzero and reports the transport's cause on stderr

- **Actor:** a service supervisor that runs the scenario through
  `nix develop -c bash examples/jetstream-service/scripts/test.sh JS4` and
  observes the actual pull-server command-line child the harness starts.
- **Boundary:** the actual `jetstream-service-pull-server` process. The
  observable surfaces are that process's exit status and the transport-end
  diagnostic it writes on stderr, against the isolated local real broker the
  harness starts. No library API is the subject here.
- **Given:** the harness starts a fresh `nats-server` (v2.15.3) on a
  kernel-chosen loopback port with its own temporary store and no protocol
  trace, builds the example package, launches the built
  `.lake/build/bin/jetstream-service-pull-server` against that broker, and
  passes the broker's process id in `NATS_JETSTREAM_SERVICE_BROKER_PID`. The
  driver waits for the ready line the executable flushes on stdout once the
  stream and the durable pull consumer are ensured.
- **When:** after that ready line, the driver sends `SIGKILL` to the broker
  process named by the harness.
- **Then:** the child's exit status is asserted first and must be nonzero. Only
  after a nonzero status is stderr asserted to carry the service's
  transport-end diagnostic whose cause is the exact literal
  `the peer closed the connection`, so unrelated stderr text carrying the same
  words does not satisfy the relation.

**Why:** a transport end that carries a failure cause must not be reported as
successful service completion. Asserting the status before the diagnostic is
what makes a run that prints the cause but exits `0` fail on the status rather
than pass on the text.

On the tested normal post-ready serving path, `servePull` returns without
closing the client; the startup-error branches do close it, but they are outside
this scenario. The runtime's `.closed none` end is reached only by a
caller-owned `Connection.close` (which closes the core `Session`), so it is not
reached through the tested command-line path and is not executed or asserted
here.

## Fixture

`JetStreamServiceJS4Contract.lean` is the scenario driver. It receives the
broker's port as its first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and
the broker process id in `NATS_JETSTREAM_SERVICE_BROKER_PID`.

The driver starts the built pull-server executable against the broker, reads the
ready line it flushes, and only then sends `SIGKILL` to the broker process named
by the harness. It waits a bounded time for the child to exit and asserts the
exit status first, so a causeful end reported as a successful completion fails
on that status. Only after a nonzero status does it read stderr: each line is
trimmed, the lines carrying the service's transport-end diagnostic are
collected, and every reported cause must be the exact literal `the server
closed the connection`.

No fake stands in for any part of this scenario: the pull-server process and the
broker are real.

`scripts/test.sh` starts the isolated broker itself with `nats-server -a
127.0.0.1 -p -1 -js -sd <temporary store>` and no `-DV`, reads the broker's
client port from its startup output, and passes that port to the driver as the
first argument and in `NATS_JETSTREAM_SERVICE_PORT`, and for JS4 the broker's
process id in `NATS_JETSTREAM_SERVICE_BROKER_PID`. The store directory and the
broker are removed by the script's exit trap, and every child is stopped and
reaped. Each run uses a fresh broker and store.

## Running

From the repository root:

    nix develop -c bash examples/jetstream-service/scripts/test.sh JS4

The scenario is verified against `nats-server: v2.15.3` as provided by the
flake's shell; the transport-end cause is scoped to that observed server
version. A passing run prints one `PASS` line and exits `0`. A pull server that
does not print its ready line, that does not exit within the deadline, that
exits `0` after the broker is killed, or whose stderr carries no transport-end
diagnostic or a cause that is not `the peer closed the connection` prints
`FAIL` with the observed values and exits `1`.
