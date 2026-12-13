# india-electoral-mcp

> **Independent Civic Open-Source Project (Non-Government):** This project is **not** affiliated with, endorsed by, or connected to the Election Commission of India (ECI) or any government agency. For authoritative individual voter verification, always use official ECI portals (`https://electoralsearch.eci.gov.in/`, `https://voters.eci.gov.in/`, ECINET app, or SMS `ECI <EPIC>` to `1950`).

Zero-PII Indian electoral roll lakehouse, `<150 MB` Booth/AC/State Parquet Cubes, and read-only MCP server (`india-electoral-mcp`) built on [S1d Labs' The ECI Project](https://labs.s1d.me/the-eci-project) deterministically hashed public Parquet releases.

## Non-Negotiable Architecture Guardrails

1. **Zero Centralized Voter PII (Fail-Closed):** Never ingests or stores unredacted names, relative names, house numbers, full EPIC numbers, or phone numbers. Every input Parquet file passes `india_electoral_mcp.pii_guard.inspect_input_parquet_for_pii` (fail-closed) before any DuckDB query runs, and no individual tokens (`name_token`, `house_token`, `serial_no`) are ever emitted in output cubes.
2. **Zero CAPTCHA Bypass:** Never automates or scrapes CAPTCHA-gated ECI search portals. Individual voter-check workflows route citizens strictly to official ECI portals or SMS `1950`.
3. **First-Class Provenance on Every Row:** Every cube row and MCP tool response carries `data_quality_tier` (`verified` | `note` | `preliminary`), `missing_parts_count`, and a canonical `eci_pdf_ref` expandable via `state_roll_manifest.parquet`.
4. **`<150 MB` Pan-India Storage Budget:** Compact integer/float32/dictionary-encoded ZSTD-9 Parquet cubes designed for sub-300ms DuckDB & DuckDB-WASM queries at `$0–$5/mo` hosting cost.

## Phase 0 Quickstart (DuckDB Schema & Cube Spike)

```bash
uv venv .venv
uv pip install --python .venv/bin/python -e ".[dev]"

# 1. Profile downloaded S1d Labs public Parquet file(s)
.venv/bin/iemcp-profile data/raw/<state_roll>.parquet --md-out data/work/profile.md

# 2. Build verified zero-PII Booth/AC/State Cubes + <150 MB Pan-India projection
.venv/bin/iemcp-build-cubes \
  --input data/raw/<state_roll>.parquet \
  --out-dir data/cubes/<state>_<roll> \
  --state UP \
  --state-name "Uttar Pradesh" \
  --roll rev_2025_final \
  --quality-tier note \
  --missing-parts 42

# 3. Run unit & negative-fixture PII guardrail tests
.venv/bin/pytest -q
```

## Roadmap
- **Phase 0 (Current):** Lock `<150 MB` Booth/AC/State Parquet Cube schema & fail-closed PII guardrails on real S1d Labs state Parquet files (see [`docs/phase0-cube-schema-spec.md`](docs/phase0-cube-schema-spec.md)).
- **Phase 1:** Automated DuckDB ETL + open R2/HuggingFace Parquet Cubes + 6-tool read-only `india-electoral-mcp` server (`stdio` + Streamable HTTP) + Antigravity/Jetski civic research plugin.
- **Phase 2–3:** Web Micro-Demographic & SIR Diff Atlas (Next.js + DuckDB-WASM), Zero-PII Booth Risk Radar, and Client-Side Chrome Extension Family Roll Watchdog.
