# The typed service-error parser binds ADR-32 error headers

### SM17 — The typed service-error parser binds ADR-32 error headers

- **Actor:** a service consumer holding a response's optional header block and
  invoking the public typed parser.
- **Boundary:** the public
  `Nats.Service.parseServiceError : Option Headers.HeaderBlock → Except
  ServiceErrorParseError ServiceError` call. The parser is pure, so the
  consumer's invocation is the external boundary and no broker is needed.
- **Given:** response header blocks of two kinds. Positive blocks are
  `formatErrorHeaders` output for code `400` with description `"bad request"`,
  code `500` with description `"contract handler refused the invocation"`, code
  `-7` with description `"no such endpoint"`, and code `0` with description
  `"zero"`; and literal blocks carrying an empty description with code `400`,
  the JSON-bearing description `{"kind":"invalid"}` with code `400`, the UTF-8
  description `invalid café — name` with code `500`, and a block carrying an
  unrelated `X-Trace` field beside the two error fields with code `500` and
  description `"handler failed"`. Negative blocks are absent headers (`none`),
  an empty header block, an unrelated-only block with `X-Trace`, a
  description-only block, a code-only block, a block with two description
  fields (both with a code and with no code), a block with two code fields
  (both with a description and with no description), a valid description with
  each code text `"abc"`, `"+400"`, `""`, `" 400"`, `"400 "`, `"-"`, `"1.5"`
  and `"4e2"`, and a block whose description bytes are the single non-UTF-8
  byte `0xFF` with valid code `"500"`.
- **When:** the consumer invokes `parseServiceError` on each header block in
  the same run.
- **Then:** each positive block returns `Except.ok` carrying a `ServiceError`
  whose `code` equals the block's code and whose `description` equals the
  block's description exactly, including the empty, JSON-bearing and UTF-8
  descriptions, with the unrelated extra field ignored and negative and zero
  codes preserved; each negative block returns `Except.error` equal to its
  exact typed constructor: `notServiceError` for absent, empty and
  unrelated-only headers; `missingCode` for description-only;
  `missingDescription` for code-only; `duplicateDescription` for two
  description fields including the case with no code; `duplicateCode` for two
  code fields including the case with no description; `invalidCode` for every
  malformed code text; and `invalidDescription` for the non-UTF-8 description
  bytes. The positive controls run in the same scenario, so the parser
  decodes valid blocks before the distinct typed refusals are asserted.

**Why:** a consumer needs the ADR-32 service error as a typed value to branch
on the code and report the description, and needs distinct typed refusals to
tell absent, partial, duplicated and malformed headers apart. Binding the
parsed code and description to each block's own header values, and asserting
the exact typed constructor rather than any error or message text, prevents a
parser that only recognizes tokens or collapses failure modes from passing.

## Fixture

`examples/service-micro/tests/MicroServiceContract.lean` — the positive and
negative header blocks, the formatter-produced blocks, and the parsed relations.
The scenario is config-only: it starts no broker, no connection and no external
service, and constructs every block deterministically in the fixture.

## Running

From the repository root, with the flake's toolchain:

    nix develop -c bash examples/service-micro/scripts/test.sh SM17

The harness builds the example and runs the scenario driver without starting a
broker; `fixed` is the only mode. A passing run prints one `PASS SM17 …` line
and exits 0; a failing run prints one `FAIL SM17 …` line naming the observation
and exits 1.
