# WebSocket carriers on sc-http-lean

> **Historical record.** This page records the WebSocket carrier migration as
> it was planned; it is not a current-state description. The repository now
> pins LeanIn v0.9.2 at `10f532be87525381cd681fff1012ebaab7b8757b` with the
> inherited `sc_tls` v0.6.0, and the `leanintls` wording below describes the
> earlier carrier. Current transport details, selectors and TLS coverage are in
> `packages/transport-leanin/README.md`.

Both WebSocket transports currently drive third-party WebSocket clients: `packages/transport-ws`
uses the pinned `leanws` release, and `packages/transport-leanin` uses LeanIn's `Net.WebSocket`.
Both are replaced with `scidonia/sc-http-lean` v0.4.0:

- `transport-ws` uses `packages/websocket-std`, the packaged client over `TransportStd`. It owns
  resolution, TCP, TLS and the upgrade, and it keeps the TLS-versus-upgrade error split the
  transport reports.
- `transport-leanin` keeps its LeanIn TCP and `leanintls` carrier and drives the runtime-free
  `Http.WebSocket.Message` layer (frame accumulation, reassembly, message and fragment bounds,
  UTF-8 validation, close parsing) over it. It also owns the HTTP upgrade, rendered and validated
  with `Http.WebSocket.Handshake` and parsed with `Http.Wire.parseResponseHead`. Keeping the
  carrier is what preserves its stop/deadline read contracts; the packaged LeanIn client does not
  offer per-read controls (`sc-http-lean#43`).

Either way, an upgraded connection is never pooled.

## Integration

- Collector: `leanin-transports`, based on `37dc3ca98711b373e4426c213c7ab27619f95ec9`.
- Landing: direct branch merge into the collector.
- CI is advisory; the local gate is the evidence.
- `sc-http-lean` is pinned to the `v0.4.0` tag; the flake lock records the resolved revision.

## Items

| Id | Title | Depends on | Profile |
| --- | --- | --- | --- |
| WS2 | Std.Async carrier | — | Standard |
| WS3 | LeanIn carrier | — | Standard |
| WS4 | Gate and records | WS2, WS3 | Standard |

WS2 and WS3 own disjoint packages and run in the same wave. WS4 pins the dependency in the flake
for the sandbox build, drops the `leanws` input once nothing requires it, updates the repository
records, and runs the full gate.

### WS2 — Std.Async carrier

`packages/transport-ws` stops requiring `leanws`. `Nats.Transport.WS.Channel` holds a
`WebSocketStd.Client`, connects with `WebSocketStd.connect config url`, sends each NATS buffer as
one binary message with `sendBinary`, receives with `receive?` (one whole message, `none` on a
clean end, a close observation surfaced), and closes with `close` under `closeTimeout`.

- `ConnectFailure` keeps its split: `WebSocketStd.Error.transport` with a
  `TransportStd.Error.tls` cause is `.tls`; the other transport causes and `Error.protocol` are
  `.upgrade`.
- `ChannelFailure.tls` is a TLS carrier failure; `ChannelFailure.transport` is everything else,
  including a text message from the peer, which this binary channel still refuses.
- A refused TCP connection is no longer distinguished from a refused upgrade by the channel's
  type; the client reports both under `.upgrade`, matching the current contract.
- The read loop's stop path fires the client's carrier `cancel` handle.
- `readSize` maps to `Config.transport.recvChunkSize`; a WebSocket read still returns one whole
  message.

Evidence: the 19 transport-ws checks, the WSS1–WSS4 contract executables, and the typed TLS
error contract, all against a real broker or the contract peers.

### WS3 — LeanIn carrier

`packages/transport-leanin` stops importing `LeanIn.Net.WebSocket`.

- `Endpoint.ws` and `Endpoint.wss` keep their shapes. The upgrade writes
  `Http.WebSocket.Handshake.renderRequest` output over the connected LeanIn `Tcp.Client` or
  verified `Tls.Stream`, reads the response head within a bound, parses it with
  `Http.Wire.parseResponseHead`, and requires `Http.WebSocket.Handshake.validateResponse` to pass.
- After the handshake, the carrier is a masked-frame session over `Http.WebSocket.Frame`:
  `Frame.decode` for server frames, `Frame.encode` with a fresh 4-byte mask key for client frames,
  and `Http.WebSocket.Message.{step,advance}` for data reassembly and bounds.
- Ping is answered with a pong; pong is consumed; a close frame is parsed with `Frame.closeInfo`,
  echoed once, and reported as the end of the stream. A text message stays a protocol refusal.
- The existing read admission, stop token, relative deadline, `readSize` suffix buffering and
  WebSocket error category are preserved. `OperationError.websocket` carries the new adapter's
  typed error instead of `LeanIn.Net.WebSocket.Error`; `.transport` still carries the LeanIn
  carrier's own cause where one exists.
- The upgrade's failure category becomes the adapter's `.protocol`; a refused TCP connection
  stays `Error.connect`, and a TLS refusal stays `Error.tls`.

Evidence: the `ws1`, `ws2` and `wss1`–`wss3` channel selectors; the LBC1c/LBC1d, LBC2c/LBC2d
and LBC4a/LBC4b stop and deadline selectors; the TransportLeanIn TLS contracts; and the package
build and checks.

### WS4 — Gate and records

`flake.nix` gains the `sc-http-lean` input at `v0.4.0` and seeds the fetched packages' `.lake`
directories for the sandbox build (`http` for both carriers, `transport-std` and `sc-tls-lean` for
`websocket-std`), and drops the `leanws` input and its seed once `transport-ws` no longer requires
it. `AGENTS.md` and `packages/README.md` describe the carriers and the new dependency; the package
READMEs were updated by their own items.

Evidence: `scripts/check.sh` green, the transport-ws slow contracts where the environment allows,
and `nix flake check` green.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "the LeanIn transport design note still describes LeanIn.Net.WebSocket; the records item must correct it",
      "changes": [
        {
          "item": "WS4",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md"
          ],
          "to": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md",
            "docs/leanin-transport-roadmap.md"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "the code map and architecture pages still describe the leanws and LeanIn.WebSocket carriers; the records item must correct them",
      "changes": [
        {
          "item": "WS4",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md",
            "docs/leanin-transport-roadmap.md"
          ],
          "to": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md",
            "docs/leanin-transport-roadmap.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "code_map/overview.md"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "the root README still describes transport-leanin as using LeanIn's WebSocket client; the records item must correct it",
      "changes": [
        {
          "item": "WS4",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md",
            "docs/leanin-transport-roadmap.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "code_map/overview.md"
          ],
          "to": [
            "flake.nix",
            "AGENTS.md",
            "packages/README.md",
            "docs/leanin-transport-roadmap.md",
            "docs/architecture.md",
            "code_map/boundaries.md",
            "code_map/modules.md",
            "code_map/overview.md",
            "README.md"
          ]
        }
      ]
    }
  ],
  "collector": "leanin-transports",
  "base": "37dc3ca98711b373e4426c213c7ab27619f95ec9",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "items": [
    {
      "id": "WS2",
      "title": "Std.Async carrier",
      "outcome": "transport-ws carries ws:// and wss:// over WebSocketStd from sc-http-lean v0.4.0 with leanws removed, keeping the Channel and Client API and the TLS error taxonomy.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-ws/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the 19 transport-ws checks",
        "the WSS1-WSS4 contract executables",
        "the typed TLS error contract"
      ],
      "commit": "transport-ws: replace leanws with the sc-http WebSocket client"
    },
    {
      "id": "WS3",
      "title": "LeanIn carrier",
      "outcome": "transport-leanin's ws and wss routes run over Http.WebSocket.Message from sc-http-lean v0.4.0, keeping the Endpoint and Channel API, the read cancellation and deadline contracts, and the LeanIn TLS layer.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the ws1, ws2 and wss1-wss3 channel selectors",
        "the LBC1c, LBC1d, LBC2c, LBC2d, LBC4a and LBC4b stop and deadline selectors",
        "the TransportLeanIn TLS contracts",
        "the transport-leanin package build and checks"
      ],
      "commit": "transport-leanin: run ws and wss over the shared WebSocket message layer"
    },
    {
      "id": "WS4",
      "title": "Gate and records",
      "outcome": "The flake pins sc-http-lean v0.4.0 for both carriers, seeds the sandbox lake directories, drops the leanws input, and the repository records and full gate describe the new carriers.",
      "dependsOn": [
        "WS2",
        "WS3"
      ],
      "ownedPaths": [
        "flake.nix",
        "AGENTS.md",
        "packages/README.md",
        "docs/leanin-transport-roadmap.md",
        "docs/architecture.md",
        "code_map/boundaries.md",
        "code_map/modules.md",
        "code_map/overview.md",
        "README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "scripts/check.sh green",
        "nix flake check green"
      ],
      "commit": "flake: pin sc-http-lean for the WebSocket carriers"
    }
  ]
}
```
