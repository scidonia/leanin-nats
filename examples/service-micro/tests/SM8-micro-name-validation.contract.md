# Invalid service names are refused with their rule message

### SM8 — Invalid service names are refused with their rule message

- **Actor:** a service integrator configuring a micro service.
- **Boundary:** the public `Nats.Service.Micro.build` configuration call.
- **Given:** a definition with version `"1.0.0"`, no endpoints and a clock the
  fixture supplies; for each refusal vector, the same definition with `name`
  set to the empty string, 65 `a` characters, `"has space"`, `"has.dot"`,
  `"has/slash"` or `"name$"`; for each acceptance control, the same definition
  with `name` set to `"a"`, `"a_b-C9"` or 64 `a` characters.
- **When:** the integrator calls `Micro.build` on each definition.
- **Then:** each invalid name returns `Except.error` whose
  `Micro.BuildError.message` is exactly
  `s!"the service name {name} must be 1 to 64 characters from [A-Za-z0-9_-]"`;
  each boundary-valid name returns `Except.ok` for a micro service subscribed to
  the nine default subjects.

**Why:** the service name is part of the identity every discovery response
reports, and an empty, over-long or punctuation-bearing name cannot be carried
through the protocol's identity rules. Refusal must be bound to the configured
name and its rule rather than to any failure, so a caller can report or branch
on the condition; the acceptance controls change only the name and establish
that the same definition still builds when the name is at or inside the
boundary.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the configured
definition, the scripted clock, and the exact-message refusal and nine-subject
acceptance relations. No broker, connection or external service is involved.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM8

A passing run prints one `PASS SM8 …` line and exits 0; a failing run prints one
`FAIL SM8 …` line naming the observation and exits 1.
