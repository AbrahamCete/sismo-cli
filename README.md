# sismo-cli

Zero-dependency Go CLI and hardened read-only stdio MCP server for Spain's **IGN Sismología** (Instituto Geográfico Nacional — Red Sísmica Nacional, `www.ign.es`).

Queries recent earthquakes in Spain (~30 days), Canary Islands seismic surveillance (~90 days, including seismic waveform links), Antarctica (~1 year, UTC-only), worldwide highlights (UTC-only), and IGN's official 10-day GeoRSS XML feed — with JSON-first output, terminal-safe `--human` formatting, full-precision Haversine radius search, Latin-1 and Latin Extended-A accent-insensitive search (NFC/NFD), and stable exit codes.

## Features

- **Zero external Go dependencies** (Go standard library only, `CGO_ENABLED=0`, embedded `time/tzdata`).
- **Keyless & strictly read-only**: HTTP `GET` requests only against public `https://www.ign.es` endpoints. No accounts, cookies, browser automation, or background services.
- **Official IGN data sources**:
  - Official 10-day GeoRSS XML feed (`/ign/RssTools/sismologia.xml`) — notable/above-threshold earthquakes only (use `recent` for complete microseismicity).
  - Official IGN viewer bundle (`/web/resources/sismologia/tproximos/todos_visualizadores.js`) exposing `spain` (`tproximos`, ~30d), `canarias` (`tproximos_canarias`, ~90d), `antarctica` (`tproximos_antartida`, ~1y), and `world` (`tmundiales`).
- **Honest normalization**:
  - Lexical-context-aware top-level JS declaration extractor (handles comments, strings, nested template literals, regex literals, ECMAScript line terminators, and verifies clean statement termination).
  - Strict streaming GeoJSON and GeoRSS XML decoders with bounded record caps, non-null numeric coordinate validation, within-source event deduplication, atomic cross-dataset metadata merging with explicit discrepancy notes/warnings when datasets disagree, and fail-loud handling if `--min-mag` encounters missing/unparseable magnitudes or if the RSS `<description>` format changes.
  - Warns explicitly in `warnings` when `--days` exceeds a dataset's upstream rolling window (`spain` ~30d, `canarias` ~90d, `antarctica` ~365d, `feed` ~10d).
  - Handles heterogeneous upstream types (`depth` as string, number, or `null`; `fecha` with `-` or `/`; single-digit hours in XML) while rejecting non-decimal notation or underflow.
  - Exact RFC 3339 UTC (`time_utc`, 4-digit year bounded, fractional precision preserved) and geographically consistent IANA local timestamps (`Europe/Madrid` / `Atlantic/Canary`) for Spain/Canarias; Antarctica and worldwide rows remain UTC-only (`timezone: "UTC"`, `time_local` omitted). Known upstream sentinel local times (`1999-01-01 00:00:00`) are replaced cleanly and distinguished from invalid/conflicting wall times in `quality_notes`.
  - Trims whitespace-padded `intensidad` and `tipoint` fields (omitting blank values).
  - Strictly validates `onda` seismic waveform and `detail_url` links (`http`/`https`, nonempty hostname, valid port, no userinfo/whitespace/control characters).
  - **Honest volcanic & coverage scope**: `canarias` preserves IGN's upstream `tproximos_canarias` viewer dataset (which also includes some offshore/mainland-adjacent events beyond the Canary archipelago) and reports seismic surveillance events and waveform links; these endpoints do **not** publish an official volcanic alert level (*semáforo volcánico*).
- **Hardened HTTP, CLI & MCP transport**:
  - Strict loopback-only `SISMO_BASE_URL` override (canonicalized host, dedicated no-proxy loopback-only transport, fail-closed on blank env var).
  - Strict 3-tuple same-origin redirect guard (blocks cross-scheme/host/port redirects without leaking redirect URLs).
  - Bounded 16 MiB decompressed body cap, strict UTF-8 validation, header-level `403`/`429` fail-fast, bounded/normalized `Retry-After` on `403`/`429`/`503`.
  - Terminal-safe JSON display-control escaping on both stdout and stderr, SIGPIPE handling (`exit 1` on broken stdout pipe), and signal-interruptible stdout writes.
  - Hardened read-only JSON-RPC 2.0 MCP server (`sismo mcp`) with 5 read-only tools, single bounded stdout writer goroutine, bounded EOF drain, exact-integral request ID / progress token canonicalization, unpaired UTF-16 surrogate rejection, recursive duplicate-key rejection, active in-flight ID collision rejection, and pre-I/O exact-decimal validation.

## Installation

### Build from source (Go 1.24+)

```bash
go install github.com/AbrahamCete/sismo-cli/cmd/sismo@latest
```

Or build locally:

```bash
CGO_ENABLED=0 go build -o sismo ./cmd/sismo
```

Prebuilt standalone Go binaries with no external Go dependencies (`CGO_ENABLED=0`; statically linked on Linux, using standard OS libraries on macOS and Windows) for `amd64` and `arm64` are published via GoReleaser on tagged releases.

## CLI Usage

JSON is the default output format (with terminal display controls safely escaped); pass `--human` for terminal-safe table/detail output (ANSI/C1/BiDi/control characters stripped).

```bash
# Recent earthquakes in Spain & surroundings (~30 days, default limit 30)
sismo recent --limit 10
sismo recent --days 7 --min-mag 2.5 --human
sismo recent --search "Cádiz" --limit 10
sismo recent --dataset antarctica --limit 5
sismo recent --dataset world --limit 5

# Radius search around WGS84 coordinates (full-precision Haversine distance, closest first)
sismo near --lat 37.1773 --lon -3.5986 --radius-km 100 --limit 10
sismo near --lat 28.2916 --lon -16.6291 --radius-km 150 --dataset canarias --human

# Canary Islands seismic surveillance (~90 days, includes waveform links)
sismo canarias --limit 10
sismo canarias --days 30 --min-mag 2.0 --human

# Official 10-day GeoRSS XML feed (notable/above-threshold earthquakes only; use `recent` for complete microseismicity)
sismo feed --limit 10
sismo feed --min-mag 3.0 --human

# Look up one earthquake by IGN event ID (evid) across viewer datasets (+ 10d feed fallback)
sismo event es2026yqvbf
sismo event es2026yqvbf --human

# Version and help
sismo version
sismo help near
sismo help help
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
| `sismo_recent` | Recent earthquakes from IGN viewer datasets (`spain`, `canarias`, `antarctica` UTC-only, `world` UTC-only) | `dataset`, `days`, `min_mag`, `search`, `limit` |
| `sismo_near` | Full-precision Haversine radius search around WGS84 coordinates, sorted closest first | `lat` (required), `lon` (required), `radius_km`, `dataset`, `days`, `min_mag`, `limit` |
| `sismo_canarias` | IGN Canary Islands ~90d seismic surveillance viewer dataset (includes offshore/mainland-adjacent events; not a volcanic alert level) | `days`, `min_mag`, `search`, `limit` |
| `sismo_feed` | Official 10-day IGN GeoRSS XML earthquake feed (notable/above-threshold earthquakes only; use `sismo_recent` for complete microseismicity) | `min_mag`, `search`, `limit` |
| `sismo_event` | Look up one event by IGN `evid` across viewer datasets, falling back to 10d XML feed only when absent from viewer datasets | `evid` (required) |

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Upstream HTTP/network error, `403`/`429` rate limit, malformed payload, incomplete source lookup, timeout, or stdout write error (including broken pipe) |
| `2` | Invalid arguments, flags, coordinates, dataset name, or invalid/empty `SISMO_BASE_URL` |
| `3` | Requested event ID (`evid`) conclusively absent across all IGN sources |

## Environment Variables

- `SISMO_BASE_URL`: Optional upstream origin override **strictly restricted to loopback hosts** (`localhost`, `127.0.0.1`, `[::1]`) without credentials, query parameters, fragments, or empty ports. Setting it to an empty/whitespace value fails closed with exit `2`. Loopback overrides use a dedicated no-proxy, loopback-only transport. Intended solely for local mock testing.
- `SISMO_LIVE=1`: Enables opt-in live integration tests (`SISMO_LIVE=1 go test -race -v -count=1 ./internal/sismo`). Skipped by default so `go test ./...` runs 100% offline.

## Data Sources & Caveats

- Data is provided by Spain's **Instituto Geográfico Nacional (IGN)** (`https://www.ign.es`).
- Seismic locations, magnitudes, and depths are subject to continuous revision by the Red Sísmica Nacional.
- `todos_visualizadores.js` is IGN's public web viewer bundle (subject to IGN CDN caching), not a formal versioned REST API; `sismo feed` queries IGN's documented 10-day GeoRSS XML contract.
- **IGN GeoRSS feed magnitude threshold**: IGN's 10-day GeoRSS XML feed (`sismo feed` / `sismo_feed`) only publishes notable/above-threshold earthquakes (for example, ~16 events around M 2.6–3.6 over 10 days vs. hundreds of smaller events in the viewer catalog). Use `sismo recent` / `sismo_recent` (or `sismo canarias` / `sismo_canarias`) whenever you need complete microseismicity.
- **Rolling coverage & missing-magnitude safeguards**: Passing `--days` beyond a dataset's upstream rolling window (`spain` ~30d, `canarias` ~90d, `antarctica` ~365d, `feed` ~10d) emits an explicit warning in `warnings`. Applying `--min-mag` emits a warning if any in-window events have missing/unparseable magnitudes and returns an upstream error (exit `1`) instead of a misleading `count: 0` if no in-window events have readable magnitudes or if a non-empty RSS feed fails `<description>` parsing across all items.
- **In-process snapshot cache**: Within a running process (such as `sismo mcp`), validated viewer snapshots are cached in memory for up to **60 seconds** (separate from IGN's CDN cache). Failed/malformed responses are never cached, and `retrieved_at` always reports the actual HTTP fetch timestamp of the cached snapshot while rolling `--days` filters evaluate against the current query clock (`[now - N*24h, now]`).
- **Canarias viewer membership**: `tproximos_canarias` is preserved as published by IGN and includes some offshore/mainland-adjacent Atlantic events in addition to events inside the Canary Islands archipelago; it does **not** publish official volcanic alert levels.
- **Timezone coverage**: Events in Spain and the Canary Islands emit RFC 3339 UTC and IANA local time (`Europe/Madrid` / `Atlantic/Canary`) using one consistent geographic policy across sources; `antarctica` and `world` rows are UTC-only (`timezone: "UTC"`, `time_local` omitted).
- **Event lookup provenance**: `sismo event` / `sismo_event` searches all four viewer datasets first and queries the 10-day GeoRSS XML feed only as a fallback when absent from viewer datasets; `datasets` reflects the viewer datasets that matched (or `["feed"]` when found via fallback). Incomplete lookups where any source fails never masquerade as `not_found` (exit `3`).

## License

MIT — see [LICENSE](LICENSE).
