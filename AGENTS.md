# india-electoral-mcp — Repository Rules

## Non-Negotiable Architecture & Compliance Invariants
1. **Zero Centralized Voter PII (One-Way Door):** Never ingest, store, commit, log, or emit unredacted voter names, relative names, house numbers, full EPIC numbers, addresses, or phone numbers. All inputs must pass `india_electoral_mcp.pii_guard.inspect_input_parquet_for_pii` (fail-closed) before aggregation, and all output cubes must pass `verify_output_cube_zero_pii`.
2. **Never Bypass ECI CAPTCHAs:** Never add scraping/bot/CAPTCHA-bypass logic targeting `electoralsearch.eci.gov.in`, `voters.eci.gov.in`, or any CEO/DEO portal. Individual voter checks must route citizens to official ECI portals, ECINET, or SMS `ECI <EPIC>` to `1950`.
3. **First-Class Provenance on Every Row & Tool Output:** Every cube row (`state_cube`, `ac_cube`, `booth_cube`) and every MCP response must carry `data_quality_tier` (`verified` | `note` | `preliminary`), `missing_parts_count`, and an official ECI PDF reference (`eci_pdf_ref` + `eci_pdf_url_template` in `state_roll_manifest`). Never default unverified inputs to `verified`.
4. **Strict `<150 MB` Pan-India Cube Budget:** Keep `booth_cube.parquet` compact (compact integer/float types, dictionary-encoded enums, ZSTD compression, no repeated long URLs per row) so full pan-India coverage across all 5 revision cycles stays comfortably under `150 MB`.
5. **Non-Government Civic Disclaimer:** Clearly state in documentation and tool outputs that this is an independent open-source civic data project, not affiliated with the Election Commission of India (ECI).

## Local Commands
- Profile raw S1d Labs Parquet files (Phase 0):
  `.venv/bin/python -m india_electoral_mcp.profiler <path_or_glob>`
- Build zero-PII Booth/AC/State Parquet Cubes:
  `.venv/bin/python -m india_electoral_mcp.cube_builder --input <parquet> --out-dir <dir> --state <CODE> --roll <ROLL_ID> --quality-tier <verified|note|preliminary> --missing-parts <N>`
- Run test suite:
  `.venv/bin/pytest -q`
