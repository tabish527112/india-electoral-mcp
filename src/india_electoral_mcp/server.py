"""india-electoral-mcp — Read-only Zero-PII Indian Electoral & Demographic MCP Server.

Exposes:
- 6 strictly read-only MCP tools (`readOnlyHint=True`, `destructiveHint=False`,
  `idempotentHint=True`, `openWorldHint=False`):
  1. `get_revision_calendar`
  2. `get_constituency_summary`
  3. `get_booth_demographics`
  4. `find_roll_anomalies`
  5. `compare_demographics`
  6. `get_citizen_action_guide`
- 3 read-only MCP resources:
  1. `electoral://catalog/states`
  2. `electoral://schema/v1`
  3. `electoral://calendar/india`
- 2 reusable MCP workflow prompts:
  1. `audit_constituency`
  2. `booth_demographic_brief`

Supports both `stdio` (default, local uvx/Desktop/Antigravity) and `streamable-http`
(stateless remote hosting over zero-egress Parquet cubes).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import mcp.types as types
from mcp.server.mcpserver import MCPServer

from india_electoral_mcp import __version__
from india_electoral_mcp.cube_store import CubeStore, check_query_for_pii
from india_electoral_mcp.reference_data import (
    NON_GOVT_DISCLAIMER,
    get_citizen_action_guide_payload,
    get_revision_calendar_payload,
    resolve_state,
)
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    SCHEMA_VERSION,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
)

READ_ONLY_ANNOTATIONS = types.ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)

SERVER_INSTRUCTIONS = (
    "india-electoral-mcp is an independent, read-only, ZERO-PII civic intelligence MCP server "
    "built on pre-aggregated Booth/AC/State Parquet Cubes (<150 MB) from S1d Labs' ECI Project. "
    "RULES: (1) Never attempt individual voter lookup by name, EPIC, house number, or mobile — "
    "route citizens to official electoralsearch.eci.gov.in, ECINET, or SMS 'ECI <EPIC>' to 1950 "
    "via get_citizen_action_guide. (2) Always cite data_quality_tier, missing_parts_count, and "
    "exact ECI PDF filename (source_pdf_filename / eci_pdf_ref) in every analytical claim. "
    "(3) Use crowded_house_40plus_unflagged (not raw house hashes) to avoid OCR false positives."
)


def create_server(
    cube_dir: str | Path | None = None,
    *,
    cube_base_url: str | None = None,
    cache_dir: str | Path | None = None,
    remote_cache: Any | None = None,
) -> MCPServer:
    """Construct and wire the 6-tool read-only `india-electoral-mcp` MCPServer instance."""
    store = CubeStore(
        cube_dir=cube_dir,
        cube_base_url=cube_base_url,
        cache_dir=cache_dir,
        remote_cache=remote_cache,
    )
    mcp = MCPServer(
        name="india-electoral-mcp",
        title="India Electoral Roll & Micro-Demographic MCP",
        description=(
            "Zero-PII read-only Indian electoral roll analytics, SIR/SSR anomaly screening, "
            "inter-censal booth demographics, and official ECI citizen guides."
        ),
        instructions=SERVER_INSTRUCTIONS,
        version=__version__,
    )

    @mcp.tool(
        name="get_revision_calendar",
        title="Get ECI Revision Calendar & CEO Portals",
        description=(
            "Return live SIR 2026 / SSR 2027 revision schedules, Claims & Objections deadlines, "
            "searchable-PDF directive status, official State CEO portal URLs, and loaded cube rolls."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def get_revision_calendar(
        state: str | None = None,
        cycle: str = "all",
    ) -> dict[str, Any]:
        pii_refusal = check_query_for_pii(state, cycle)
        if pii_refusal:
            return pii_refusal
        avail_rolls: list[str] | None = None
        if state:
            st_info = resolve_state(state)
            avail_rolls = store.available_rolls_for_state(st_info.eci_code)
        return get_revision_calendar_payload(
            state=state,
            cycle=cycle,
            available_rolls=avail_rolls,
        )

    @mcp.tool(
        name="get_constituency_summary",
        title="Get Assembly Constituency Summary",
        description=(
            "Return Assembly Constituency (AC) elector totals, active vs supplement-modified (#/#2) "
            "vs confirmed deletions (E/S/R/M/Q), adult age pyramid, sex ratio, OCR flag rates, "
            "longitudinal roll deltas, and mandatory ECI PDF provenance. Accepts integer `ac_no` "
            "or natural-language `ac_query` (e.g. 'Behat')."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def get_constituency_summary(
        state: str,
        ac_no: int | None = None,
        ac_query: str | None = None,
        rolls: list[str] | None = None,
    ) -> dict[str, Any]:
        return store.get_constituency_summary(
            state=state,
            ac_no=ac_no,
            ac_query=ac_query,
            rolls=rolls,
        )

    @mcp.tool(
        name="get_booth_demographics",
        title="Get Polling Booth Demographics & OCR Provenance",
        description=(
            "Return zero-PII polling-booth demographics: adult age bands, female-per-1000-male "
            "ratio, household-size distribution, OCR-clean vs raw crowded houses, EPIC-series "
            "diversity, E/S/R/M/Q deletions, and the exact official ECI PDF filename."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def get_booth_demographics(
        state: str,
        part_no: int,
        ac_no: int | None = None,
        ac_query: str | None = None,
        roll_id: str | None = None,
    ) -> dict[str, Any]:
        return store.get_booth_demographics(
            state=state,
            ac_no=ac_no,
            ac_query=ac_query,
            part_no=part_no,
            roll_id=roll_id,
        )

    @mcp.tool(
        name="find_roll_anomalies",
        title="Find Roll & Demographic Outlier Booths",
        description=(
            "Rank outlier booths within a state or AC by vetted metrics: `deletion_rate_pct`, "
            "`crowded_house_unflagged`, `dup_epic_tokens`, `female_ratio_low`, `youth_share_low`, "
            "or `age_heaping_high`. Always returns data_quality_tier, missing_parts_count, and "
            "exact official ECI PDF filename for manual verification."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def find_roll_anomalies(
        state: str,
        metric: str = "deletion_rate_pct",
        ac_no: int | None = None,
        ac_query: str | None = None,
        roll_id: str | None = None,
        threshold: float | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        return store.find_roll_anomalies(
            state=state,
            metric=metric,
            ac_no=ac_no,
            ac_query=ac_query,
            roll_id=roll_id,
            threshold=threshold,
            limit=limit,
        )

    @mcp.tool(
        name="compare_demographics",
        title="Compare Constituencies or Booths Side-by-Side",
        description=(
            "Compare 2 to 10 Assembly Constituencies or polling booths side-by-side on zero-PII "
            "adult demographics, deletion rates, household structure, and OCR quality. Each target "
            "object requires `state` and (`ac_no` or `ac_query`), plus optional `part_no`."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def compare_demographics(
        targets: list[dict[str, Any]],
        roll_id: str | None = None,
        metrics: list[str] | None = None,
    ) -> dict[str, Any]:
        return store.compare_demographics(
            targets=targets,
            roll_id=roll_id,
            metrics=metrics,
        )

    @mcp.tool(
        name="get_citizen_action_guide",
        title="Get Official Zero-PII Citizen Action Guide",
        description=(
            "Return official CAPTCHA-compliant self-check links (electoralsearch.eci.gov.in, "
            "voters.eci.gov.in, ECINET), SMS 'ECI <EPIC>' to 1950 syntax, Form 6/7/8 checklists, "
            "and hearing steps for scenarios: `verify_name`, `dropped_from_draft_asdd`, "
            "`no_mapping_or_discrepancy_notice`, `form7_objection_against_me`, "
            "`residence_shift_or_correction`, `first_time_voter_18`."
        ),
        annotations=READ_ONLY_ANNOTATIONS,
        structured_output=True,
    )
    def get_citizen_action_guide(
        state: str,
        scenario: str = "verify_name",
        language: str = "en",
    ) -> dict[str, Any]:
        pii_refusal = check_query_for_pii(state, scenario, language)
        if pii_refusal:
            return pii_refusal
        return get_citizen_action_guide_payload(
            state=state,
            scenario=scenario,
            language=language,
        )

    # --- 3 Read-Only MCP Resources ---

    @mcp.resource(
        "electoral://catalog/states",
        name="Loaded Electoral Cube Catalog",
        description="Manifest of all loaded States/UTs, revision rolls, quality tiers, and SHA-256 hashes.",
        mime_type="application/json",
    )
    def resource_catalog_states() -> str:
        return json.dumps(store.list_catalog(), indent=2)

    @mcp.resource(
        "electoral://schema/v1",
        name="Parquet Cube Schema Contract v1",
        description="Canonical Arrow column definitions and ECI status_code legend for Booth/AC/State Cubes.",
        mime_type="application/json",
    )
    def resource_schema_v1() -> str:
        def _fields(schema: Any) -> list[dict[str, Any]]:
            return [
                {"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in schema
            ]

        payload = {
            "schema_version": SCHEMA_VERSION,
            "status_code_legend": {
                "null_or_dash": "Active unmodified elector",
                "#_or_#2": "Active elector modified in ECI supplement (NOT deleted)",
                "E_E2": "Confirmed deletion — Dead / Expired",
                "S_S2_SS": "Confirmed deletion — Shifted",
                "R_R2": "Confirmed deletion — Repeated / Duplicate",
                "M_M2": "Confirmed deletion — Missing / Absent",
                "Q_Q2": "Confirmed deletion — Not Eligible / Disqualified",
            },
            "schemas": {
                "booth_cube": _fields(BOOTH_CUBE_SCHEMA),
                "ac_cube": _fields(AC_CUBE_SCHEMA),
                "state_cube": _fields(STATE_CUBE_SCHEMA),
                "state_roll_manifest": _fields(STATE_ROLL_MANIFEST_SCHEMA),
            },
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
            },
        }
        return json.dumps(payload, indent=2)

    @mcp.resource(
        "electoral://calendar/india",
        name="All-India ECI Revision Calendar & CEO Directory",
        description="SIR 2026 / SSR 2027 deadlines and official CEO portal URLs across all 36 States & UTs.",
        mime_type="application/json",
    )
    def resource_calendar_india() -> str:
        return json.dumps(get_revision_calendar_payload(state=None, cycle="all"), indent=2)

    # --- 2 Reusable Civic Research MCP Prompts ---

    @mcp.prompt(
        name="audit_constituency",
        title="Audit Constituency Roll Integrity",
        description="Run a grounded, OCR-aware electoral roll audit for an Assembly Constituency with mandatory ECI PDF citations.",
    )
    def prompt_audit_constituency(state: str, ac_query_or_no: str) -> str:
        if check_query_for_pii(state, ac_query_or_no):
            return (
                "ZERO_PII_POLICY: Do not process individual voter identifiers. Call "
                "`get_citizen_action_guide` and direct the user to https://electoralsearch.eci.gov.in/ "
                "or SMS 'ECI <EPIC>' to 1950."
            )
        return (
            f"Conduct a strictly zero-PII electoral roll integrity audit for {state}, AC '{ac_query_or_no}':\n"
            "1. Call `get_constituency_summary` to inspect total electors, active vs `#/#2` modified vs "
            "confirmed `E/S/R/M/Q` deletions, `missing_parts_count`, and `data_quality_tier`.\n"
            "2. Call `find_roll_anomalies` for BOTH `deletion_rate_pct` and `crowded_house_unflagged` "
            "(never treat raw OCR-flagged house hashes as proof of irregularity).\n"
            "3. Call `get_booth_demographics` on the top 2 outlier booths.\n"
            "4. Present a concise evidence table citing exact `source_pdf_filename`, `eci_pdf_ref`, "
            "`data_quality_tier`, and `missing_parts_count` for every booth so a journalist or citizen "
            "can verify directly on the official ECI PDF."
        )

    @mcp.prompt(
        name="booth_demographic_brief",
        title="Inter-Censal Micro-Demographic Brief",
        description="Generate a zero-PII inter-censal demographic brief for an AC or booth pair, ready to compose with MoSPI esankhyiki-mcp.",
    )
    def prompt_booth_demographic_brief(state: str, ac_query_or_no: str) -> str:
        if check_query_for_pii(state, ac_query_or_no):
            return (
                "ZERO_PII_POLICY: Do not process individual voter identifiers. Call "
                "`get_citizen_action_guide` and direct the user to https://electoralsearch.eci.gov.in/ "
                "or SMS 'ECI <EPIC>' to 1950."
            )
        return (
            f"Build an inter-censal micro-demographic brief for {state}, AC '{ac_query_or_no}':\n"
            "1. Call `get_constituency_summary` for adult age bands (18–25, 26–35, 36–45, 46–59, 60+) "
            "and female-per-1000-male sex ratio.\n"
            "2. Call `find_roll_anomalies` with `female_ratio_low` and `youth_share_low` (limit=5) to "
            "surface SVEEP inclusion targets.\n"
            "3. Call `compare_demographics` on contrasting booths (youngest/oldest or highest/lowest sex ratio).\n"
            "4. If MoSPI `esankhyiki-mcp` is connected, pair these sub-ward adult indicators with district "
            "macro statistics while citing exact ECI cube provenance (`data_quality_tier`, `eci_pdf_ref`)."
        )

    return mcp


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run india-electoral-mcp (zero-PII read-only Indian electoral MCP server)."
    )
    parser.add_argument(
        "--cube-dir",
        type=Path,
        default=None,
        help="Directory containing booth/ac/state Parquet cubes (or set INDIA_ELECTORAL_CUBE_DIR).",
    )
    parser.add_argument(
        "--cube-base-url",
        default=None,
        help="HTTPS base URL for lazy remote Parquet cube caching (or set INDIA_ELECTORAL_CUBE_BASE_URL).",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=None,
        help="Local cache directory for remote cubes (default: ~/.cache/india-electoral-mcp).",
    )
    parser.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        default="stdio",
        help="MCP transport mode (default: stdio).",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Host bind for streamable-http.")
    parser.add_argument("--port", type=int, default=8765, help="Port bind for streamable-http.")
    args = parser.parse_args(argv)

    server = create_server(
        cube_dir=args.cube_dir,
        cube_base_url=args.cube_base_url,
        cache_dir=args.cache_dir,
    )
    if args.transport == "streamable-http":
        server.run(
            transport="streamable-http",
            host=args.host,
            port=args.port,
            stateless_http=True,
        )
    else:
        server.run(transport="stdio")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
