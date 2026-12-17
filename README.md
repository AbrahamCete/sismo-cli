# sismo-cli

Zero-dependency Go CLI and hardened read-only stdio MCP server for Spain's **IGN Sismología** (Instituto Geográfico Nacional — Red Sísmica Nacional, `www.ign.es`).

Queries recent earthquakes in Spain (~30 days), Canary Islands seismic surveillance (~90 days, including seismic waveform links), Antarctica (~1 year), worldwide highlights, and IGN's official 10-day GeoRSS XML feed — with JSON-first output, terminal-safe `--human` formatting, Haversine radius search, NFC/NFD accent-insensitive search, and stable exit codes.

## Features

- **Zero external Go dependencies** (Go standard library only, `CGO_ENABLED=0`, embedded `time/tzdata`).
- **Keyless & strictly read-only**: HTTP `GET` requests only against public `https://www.ign.es` endpoints. No accounts, cookies, browser automation, or background services.
- **Official IGN data sources**:
  - Official 10-day GeoRSS XML feed (`/ign/RssTools/sismologia.xml`).
  - Official IGN viewer bundle (`/web/resources/sismologia/tproximos/todos_visualizadores.js`) exposing `spain` (`tproximos`, ~30d), `canarias` (`tproximos_canarias`, ~90d), `antarctica` (`tproximos_antartida`, ~1y), and `world` (`tmundiales`).
- **Honest normalization**:
  - Brace/string/comment-aware JS variable extractor (no fragile single-line regex splitting).
  - Handles heterogeneous upstream types (`depth` as string, number, or `null`; `fecha` with `-` or `/`; single-digit hours in XML).
  - Exact RFC 3339 UTC (`time_utc`) and IANA local timestamps (`Europe/Madrid` / `Atlantic/Canary`), replacing sentinel local-time placeholders (`1999-01-01 00:00:00`) cleanly and flagging them in `quality_notes`.
  - Trims whitespace-padded `intensidad` and `tipoint` fields (omitting blank values).
  - Validates `onda` seismic waveform URLs (`http`/`https` only).
  - **Honest volcanic scope**: `canarias` reports IGN seismic surveillance events and waveform links; these endpoints do **not** publish an official volcanic alert level (*semáforo volcánico*).
- **Hardened HTTP & MCP transport**:
  - Strict loopback-only `SISMO_BASE_URL` override for local testing.
  - Strict 3-tuple same-origin redirect guard (blocks cross-scheme/host/port redirects without leaking redirect URLs).
  - Bounded 16 MiB decompressed body cap, strict UTF-8 validation, header-level `403`/`429` fail-fast, bounded `Retry-After` on `503`.
  - Hardened read-only JSON-RPC 2.0 MCP server (`sismo mcp`) with 5 read-only tools, single bounded stdout writer goroutine (SIGTERM-safe on stalled stdout), recursive duplicate-key rejection, active in-flight ID collision rejection, and pre-I/O argument validation.

## Installation

### Build from source (Go 1.24+)

```bash
go install github.com/AbrahamCete/sismo-cli/cmd/sismo@latest
```

Or build locally:

```bash
CGO_ENABLED=0 go build -o sismo ./cmd/sismo
```

Prebuilt static binaries for Linux, macOS, and Windows (`amd64` / `arm64`) are published via GoReleaser on tagged releases.

## CLI Usage

JSON is the default output format; pass `--human` for terminal-safe table/detail output (ANSI/C1/BiDi/control characters stripped).

```bash
# Recent earthquakes in Spain & surroundings (~30 days, default limit 30)
sismo recent --limit 10
sismo recent --days 7 --min-mag 2.5 --human
sismo recent --search "Cádiz" --limit 10
sismo recent --dataset antarctica --limit 5
sismo recent --dataset world --limit 5

# Radius search around WGS84 coordinates (Haversine great-circle distance, closest first)
sismo near --lat 37.1773 --lon -3.5986 --radius-km 100 --limit 10
sismo near --lat 28.2916 --lon -16.6291 --radius-km 150 --dataset canarias --human

# Canary Islands seismic surveillance (~90 days, includes waveform links)
sismo canarias --limit 10
sismo canarias --days 30 --min-mag 2.0 --human

# Official 10-day GeoRSS XML feed
sismo feed --limit 10
sismo feed --min-mag 3.0 --human

# Look up one earthquake by IGN event ID (evid) across all datasets + 10d feed
sismo event es2026yqvbf
sismo event es2026yqvbf --human

# Version and help
sismo version
sismo help near
```

## MCP Server Usage (`sismo mcp`)

Start the strictly read-only stdio MCP server with `sismo mcp`. Configure it in any MCP-compatible client:

```json
{
  "mcpServers": {
    "sismo": {
      "command": "sismo",
      "args": ["mcp"]
    }
  }
}
```

### Exposed Read-Only Tools

All tools declare `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`:

| Tool | Description | Key arguments |
|---|---|---|
| `sismo_recent` | Recent earthquakes from IGN viewer datasets (`spain`, `canarias`, `antarctica`, `world`) | `dataset`, `days`, `min_mag`, `search`, `limit` |
| `sismo_near` | Haversine radius search around WGS84 coordinates, sorted closest first | `lat` (required), `lon` (required), `radius_km`, `dataset`, `days`, `min_mag`, `limit` |
| `sismo_canarias` | Canary Islands ~90d seismic surveillance (explicitly not a volcanic alert level) | `days`, `min_mag`, `search`, `limit` |
| `sismo_feed` | Official 10-day IGN GeoRSS XML earthquake feed | `min_mag`, `search`, `limit` |
| `sismo_event` | Look up one event by IGN `evid` across all viewer datasets + 10d feed | `evid` (required) |

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Upstream HTTP/network error, `403`/`429` rate limit, malformed payload, timeout, or stdout write error |
| `2` | Invalid arguments, flags, coordinates, dataset name, or invalid `SISMO_BASE_URL` |
| `3` | Requested event ID (`evid`) not found |

## Environment Variables

- `SISMO_BASE_URL`: Optional upstream origin override **strictly restricted to loopback hosts** (`localhost`, `127.0.0.1`, `[::1]`) without credentials, query parameters, fragments, or empty ports. Intended solely for local mock testing.
- `SISMO_LIVE=1`: Enables opt-in live integration tests (`SISMO_LIVE=1 go test -race -v -count=1 ./internal/sismo`). Skipped by default so `go test ./...` runs 100% offline.

## Data Sources & Caveats

- Data is provided by Spain's **Instituto Geográfico Nacional (IGN)** (`https://www.ign.es`).
- Seismic locations, magnitudes, and depths are subject to continuous revision by the Red Sísmica Nacional.
- `todos_visualizadores.js` is IGN's public web viewer bundle (cached up to ~2 minutes on IGN's CDN), not a formal versioned REST API; `sismo feed` queries IGN's documented 10-day GeoRSS XML contract.
- Canary Islands surveillance data contains seismic events and links to seismic waveforms (`onda`), not official volcanic alert levels.

## License

MIT — see [LICENSE](LICENSE).
