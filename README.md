# india-electoral-mcp

> **Independent Civic Open-Source Project (Non-Government):** This project is **not** affiliated with, endorsed by, or connected to the Election Commission of India (ECI) or any government agency. For authoritative individual voter verification, always use official ECI portals (`https://electoralsearch.eci.gov.in/`, `https://voters.eci.gov.in/`, ECINET app, or SMS `ECI <EPIC>` to `1950`).

Zero-PII Indian electoral roll lakehouse, `<150 MB` Booth/AC/State Parquet Cubes (`~95.8 MB` projected pan-India), read-only 6-tool MCP server (`india-electoral-mcp`), and Antigravity/Jetski civic research plugin built on [S1d Labs' The ECI Project](https://labs.s1d.me/the-eci-project) deterministically hashed public Parquet releases.

## Non-Negotiable Architecture Guardrails

1. **Zero Centralized Voter PII (Fail-Closed):** Never ingests, logs, echoes, or stores unredacted names, relative names, house numbers, full EPIC numbers, Aadhaar numbers, or mobile numbers. All input Parquet files pass `india_electoral_mcp.pii_guard.inspect_input_parquet_for_pii` before aggregation, and all MCP tools enforce `ZERO_PII_POLICY` refusal semantics.
2. **Zero CAPTCHA Bypass:** Never automates or scrapes CAPTCHA-gated ECI search portals. Individual voter-check guidance routes citizens strictly to official ECI portals or SMS `1950`.
3. **First-Class Provenance & OCR Noise Hygiene:** Every cube row and MCP tool response carries `data_quality_tier` (`verified` | `note` | `preliminary`), `missing_parts_count`, exact expanded `source_pdf_filename` / `eci_pdf_ref`, and OCR-clean `crowded_house_40plus_unflagged_count` (eliminating ~71% of raw OCR false-positive booths).
4. **Zero Database Server (`$0/mo`):** DuckDB queries compact ZSTD-9 state-partitioned Parquet Cubes directly from local disk or zero-egress object storage (GitHub Releases / HuggingFace Datasets / Cloudflare R2).

## Quickstart

```bash
uv venv .venv
uv pip install --python .venv/bin/python -e ".[dev]"

# 1. Profile a downloaded S1d Labs public Parquet file (fail-closed zero-PII check)
.venv/bin/iemcp-profile data/raw/<state_roll>.parquet --md-out data/work/profile.md

# 2. Build verified zero-PII state-partitioned Booth/AC/State Parquet Cubes
.venv/bin/iemcp-build-cubes \
  --input data/raw/<state_roll>.parquet \
  --out-dir data/cubes/runs/s24_2024 \
  --state-name "Uttar Pradesh" \
  --quality-tier note \
  --missing-parts 0 \
  --partition-by-state

# 3. Merge multi-state/multi-roll runs into a verified <150 MiB mirror bundle (+ SHA256SUMS.txt)
.venv/bin/iemcp-merge-cubes \
  --runs-dir data/cubes/runs \
  --out-dir dist/pan_india_cubes \
  --flat-release-dir dist/gh_release_assets \
  --overwrite

# 4. Run the 6-tool read-only MCP Server (local cubes OR lazy HTTPS remote mirror cache)
.venv/bin/india-electoral-mcp --cube-dir dist/pan_india_cubes --transport stdio
.venv/bin/india-electoral-mcp --cube-base-url https://<your-r2-or-hf-mirror> --transport stdio
.venv/bin/india-electoral-mcp --cube-dir dist/pan_india_cubes --transport streamable-http --port 8765

# 5. Run full test suite (PII guard + Phase 0 cubes + merger + 6-tool MCP + 4,120-AC + remote cache)
.venv/bin/pytest -v
```

## Documentation & MCP Surface
- **MCP Server Spec:** [`docs/mcp-server-spec.md`](docs/mcp-server-spec.md)
- **Phase 0 Cube Schema Spec (`v1.0.0-rc1`):** [`docs/phase0-cube-schema-spec.md`](docs/phase0-cube-schema-spec.md)
- **Pan-India `$0/mo` Mirroring Playbook (HuggingFace / Cloudflare R2 / GitHub Releases):** [`docs/pan-india-cube-mirroring.md`](docs/pan-india-cube-mirroring.md)
- **6 Read-Only Tools:** `get_revision_calendar`, `get_constituency_summary`, `get_booth_demographics`, `find_roll_anomalies`, `compare_demographics`, `get_citizen_action_guide`
- **Nationwide AC Name Resolution:** Bundles `4,120` MIT-licensed ECI Assembly Constituencies (`src/india_electoral_mcp/data/ac_directory.json`) across all 31 States & UTs with Legislative Assemblies (extensible via `INDIA_ELECTORAL_AC_CATALOG`).
- **Lazy HTTPS Auto-Cache:** Setting `INDIA_ELECTORAL_CUBE_BASE_URL` (or `--cube-base-url`) fetches `<3.5 MB` core cubes on demand and lazy-caches per-state booth partitions into `~/.cache/india-electoral-mcp/` with strict SSRF, schema, and zero-PII verification before promotion.
- **3 MCP Resources:** `electoral://catalog/states`, `electoral://schema/v1`, `electoral://calendar/india`
- **2 MCP Prompts:** `audit_constituency`, `booth_demographic_brief`
- **Antigravity / Jetski Plugin:** [`plugin/india-electoral-analyst/`](plugin/india-electoral-analyst/) (`.mcp.json`, `SKILL.md` with mandatory ECI PDF verification gate, and reusable civic audit workflows)
