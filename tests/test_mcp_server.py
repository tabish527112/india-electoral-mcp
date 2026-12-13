"""Protocol-level & live integration tests for the 6-tool india-electoral-mcp server."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from india_electoral_mcp.cube_builder import RollMetadata, build_state_roll_cubes
from india_electoral_mcp.server import create_server
from tests.test_phase0_spike import _generate_realistic_s1d_parquet


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


def _extract_tool_json(result: Any) -> dict[str, Any]:
    """Unpack structured_output or JSON text content returned by MCPServer.call_tool()."""
    if isinstance(result, tuple) and len(result) == 2:
        # MCPServer v2 structured_output returns (content_blocks, structured_dict)
        if isinstance(result[1], dict):
            return result[1]
        blocks = result[0]
    elif hasattr(result, "structuredContent") and result.structuredContent:
        return dict(result.structuredContent)
    elif hasattr(result, "content"):
        blocks = result.content
    else:
        blocks = result
    if isinstance(blocks, list) and blocks:
        text = getattr(blocks[0], "text", None) or str(blocks[0])
        return json.loads(text)
    raise AssertionError(f"Unexpected MCP call_tool result shape: {result!r}")


@pytest.fixture()
def partitioned_multi_roll_cube_dir(tmp_path: Path) -> Path:
    """Build a realistic state-partitioned 2-roll fixture (2024-ge-final + sir-2026-draft)."""
    raw1 = _generate_realistic_s1d_parquet(
        tmp_path / "s24_2024.parquet", num_acs=2, booths_per_ac=4, electors_per_booth=100
    )
    raw2 = _generate_realistic_s1d_parquet(
        tmp_path / "s24_sir2026.parquet", num_acs=2, booths_per_ac=4, electors_per_booth=85
    )

    cube_root = tmp_path / "cubes"
    build_state_roll_cubes(
        raw1,
        cube_root / "s24_2024",
        RollMetadata(
            state_code="S24",
            state_name="Uttar Pradesh",
            roll_id="2024-ge-final",
            data_quality_tier="verified",
            quality_note="Synthetic 2024 baseline",
            missing_parts_count=0,
        ),
        partition_by_state=True,
    )
    build_state_roll_cubes(
        raw2,
        cube_root / "s24_sir2026",
        RollMetadata(
            state_code="S24",
            state_name="Uttar Pradesh",
            roll_id="sir-2026-draft",
            data_quality_tier="note",
            quality_note="Synthetic SIR 2026 draft with 15% drop",
            missing_parts_count=4,
        ),
        partition_by_state=True,
    )
    return cube_root


def test_mcp_server_registers_6_read_only_tools_3_resources_and_2_prompts(
    partitioned_multi_roll_cube_dir: Path,
) -> None:
    srv = create_server(cube_dir=partitioned_multi_roll_cube_dir)

    tools = _run(srv.list_tools())
    tool_names = {t.name for t in tools}
    assert tool_names == {
        "get_revision_calendar",
        "get_constituency_summary",
        "get_booth_demographics",
        "find_roll_anomalies",
        "compare_demographics",
        "get_citizen_action_guide",
    }
    for t in tools:
        assert t.annotations is not None
        assert t.annotations.read_only_hint is True
        assert t.annotations.destructive_hint is False
        assert t.annotations.idempotent_hint is True
        assert t.annotations.open_world_hint is False
        wire = t.annotations.model_dump(by_alias=True)
        assert wire["readOnlyHint"] is True
        assert wire["destructiveHint"] is False

    resources = _run(srv.list_resources())
    uris = {str(r.uri) for r in resources}
    assert uris == {
        "electoral://catalog/states",
        "electoral://schema/v1",
        "electoral://calendar/india",
    }

    prompts = _run(srv.list_prompts())
    assert {p.name for p in prompts} == {"audit_constituency", "booth_demographic_brief"}

    # Streamable HTTP ASGI app mounts cleanly
    app = srv.streamable_http_app()
    assert app is not None


def test_mcp_all_6_tools_and_3_resources_end_to_end(
    partitioned_multi_roll_cube_dir: Path,
) -> None:
    srv = create_server(cube_dir=partitioned_multi_roll_cube_dir)

    # 1. Resource: electoral://catalog/states
    cat_res = _run(srv.read_resource("electoral://catalog/states"))
    cat_text = cat_res[0].content if isinstance(cat_res, list) else str(cat_res)
    cat_json = json.loads(cat_text)
    assert cat_json["loaded_state_rolls_count"] == 2
    assert cat_json["guardrails"]["zero_pii_guarantee"] is True

    # 2. Resource: electoral://schema/v1 & electoral://calendar/india
    schema_res = _run(srv.read_resource("electoral://schema/v1"))
    schema_json = json.loads(schema_res[0].content)
    assert "booth_cube" in schema_json["schemas"]
    cal_res = _run(srv.read_resource("electoral://calendar/india"))
    cal_json = json.loads(cal_res[0].content)
    assert cal_json["states_and_uts_count"] == 36

    # 3. Tool 1: get_revision_calendar
    cal = _extract_tool_json(
        _run(srv.call_tool("get_revision_calendar", {"state": "UP", "cycle": "ssr_2027"}))
    )
    assert cal["state_code"] == "S24"
    assert cal["available_cube_rolls"] == ["2024-ge-final", "sir-2026-draft"]
    assert cal["official_portals"]["helpline"] == "1950"

    # 4. Tool 2: get_constituency_summary (with natural-language ac_query='Behat' + longitudinal delta!)
    ac_sum = _extract_tool_json(
        _run(srv.call_tool("get_constituency_summary", {"state": "Uttar Pradesh", "ac_query": "Behat"}))
    )
    assert ac_sum["state_code"] == "S24"
    assert ac_sum["ac_no"] == 1
    assert ac_sum["ac_name"] == "Behat"
    assert len(ac_sum["rolls"]) == 2
    assert len(ac_sum["longitudinal_deltas"]) == 1
    delta = ac_sum["longitudinal_deltas"][0]
    assert delta["from_roll"] == "2024-ge-final"
    assert delta["to_roll"] == "sir-2026-draft"
    assert delta["electors_net_change"] == -60  # 400 -> 340
    assert delta["electors_pct_change"] == -15.0

    # 5. Tool 3: get_booth_demographics (checks OCR interpretation warning + PDF expansion)
    booth = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_booth_demographics",
                {"state": "S24", "ac_query": "Behat", "part_no": 1, "roll_id": "2024-ge-final"},
            )
        )
    )
    assert booth["electors"]["total"] == 100
    assert booth["electors"]["deleted_confirmed"] == 26
    assert booth["electors"]["modified_supplement"] == 4
    assert booth["households_and_tokens"]["crowded_house_40plus_raw"] == 2
    assert booth["households_and_tokens"]["crowded_house_40plus_unflagged"] == 1
    assert "OCR-flagged" in booth["ocr_quality"]["interpretation_warning"]
    assert (
        booth["provenance"]["source_pdf_filename"]
        == "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-1-WI.pdf"
    )

    # 6. Tool 4: find_roll_anomalies across all 6 supported metrics
    for metric in (
        "deletion_rate_pct",
        "crowded_house_unflagged",
        "dup_epic_tokens",
        "female_ratio_low",
        "youth_share_low",
        "age_heaping_high",
    ):
        anom = _extract_tool_json(
            _run(
                srv.call_tool(
                    "find_roll_anomalies",
                    {
                        "state": "S24",
                        "ac_no": 1,
                        "roll_id": "2024-ge-final",
                        "metric": metric,
                        "limit": 3,
                    },
                )
            )
        )
        assert anom["results_count"] >= 1
        assert anom["results"][0]["eci_pdf_ref"].startswith("S24/2024-ge-final/AC001/P")
        assert anom["results"][0]["source_pdf_filename"].endswith(".pdf")

    # 7. Tool 5: compare_demographics (both booth-level and AC-level)
    cmp_booths = _extract_tool_json(
        _run(
            srv.call_tool(
                "compare_demographics",
                {
                    "targets": [
                        {"state": "S24", "ac_no": 1, "part_no": 1},
                        {"state": "S24", "ac_no": 1, "part_no": 2},
                    ],
                    "roll_id": "2024-ge-final",
                },
            )
        )
    )
    assert len(cmp_booths["comparison"]) == 2
    assert cmp_booths["comparison"][0]["target"] == "S24/AC001/P0001"

    cmp_acs = _extract_tool_json(
        _run(
            srv.call_tool(
                "compare_demographics",
                {
                    "targets": [
                        {"state": "UP", "ac_query": "Behat"},
                        {"state": "UP", "ac_no": 2},
                    ],
                    "roll_id": "2024-ge-final",
                },
            )
        )
    )
    assert len(cmp_acs["comparison"]) == 2
    assert cmp_acs["comparison"][0]["ac_name"] == "Behat"

    # 8. Tool 6: get_citizen_action_guide
    guide = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_citizen_action_guide",
                {"state": "UP", "scenario": "dropped_from_draft_asdd"},
            )
        )
    )
    assert guide["state_code"] == "S24"
    assert "Form 6" in guide["recommended_forms"]
    assert "1950" in guide["official_portals"]["sms_verification"]


@pytest.mark.parametrize(
    "pii_payload",
    [
        "TQO1234567",
        "UP/01/001/123456",
        "9876543210",
        "2345 6789 0123",
    ],
)
def test_zero_pii_refusal_never_echoes_sensitive_input(
    partitioned_multi_roll_cube_dir: Path, pii_payload: str
) -> None:
    srv = create_server(cube_dir=partitioned_multi_roll_cube_dir)
    res = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_constituency_summary",
                {"state": "UP", "ac_query": f"Find voter {pii_payload}"},
            )
        )
    )
    assert res["error_code"] == "ZERO_PII_POLICY"
    assert res["suggested_tool"] == "get_citizen_action_guide"
    assert "1950" in res["official_self_check"]["sms"]
    # Critical: sensitive caller input must NEVER be echoed back in output
    assert pii_payload not in json.dumps(res)


def test_live_real_s24_ac1_cubes_if_present() -> None:
    """Verify exact live numbers against real S24 UP AC-1 cubes built from uploaded data.parquet."""
    real_cube_dir = Path("data/cubes/s24_ac1_2024_ge_final")
    if not (real_cube_dir / "booth_cube.parquet").is_file():
        pytest.skip("Real local S24 AC-1 cube not present in CI workspace")

    srv = create_server(cube_dir=real_cube_dir)
    ac = _extract_tool_json(
        _run(srv.call_tool("get_constituency_summary", {"state": "UP", "ac_query": "Behat"}))
    )
    assert ac["rolls"][0]["electors"]["total"] == 382355
    assert ac["rolls"][0]["electors"]["deleted_confirmed"] == 6999
    assert ac["rolls"][0]["electors"]["modified_supplement"] == 3973
    assert ac["rolls"][0]["integrity_signals"]["crowded_house_40plus_booths_raw"] == 70
    assert ac["rolls"][0]["integrity_signals"]["crowded_house_40plus_booths_unflagged"] == 20

    top_del = _extract_tool_json(
        _run(
            srv.call_tool(
                "find_roll_anomalies",
                {"state": "S24", "ac_no": 1, "metric": "deletion_rate_pct", "limit": 1},
            )
        )
    )
    assert top_del["results"][0]["part_no"] == 119
    assert top_del["results"][0]["metric_value"] == 7.83
    assert (
        top_del["results"][0]["source_pdf_filename"]
        == "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-119-WI.pdf"
    )


def test_critic_p0_p1_p2_adversarial_regressions(
    tmp_path: Path, partitioned_multi_roll_cube_dir: Path
) -> None:
    """Verify every Rule 14 Critic P0/P1/P2 finding is permanently closed."""
    from datetime import date

    from india_electoral_mcp.cube_store import CubeStore
    from india_electoral_mcp.reference_data import get_revision_calendar_payload, resolve_state

    srv = create_server(cube_dir=partitioned_multi_roll_cube_dir)

    # P0-1a: compare_demographics roll_id & metrics must reject PII with ZERO echo and NO KeyError
    for kwargs in (
        {
            "targets": [{"state": "S24", "ac_no": 1}, {"state": "S24", "ac_no": 2}],
            "roll_id": "TQO1234567",
        },
        {
            "targets": [
                {"state": "S24", "ac_no": 1, "part_no": 1},
                {"state": "S24", "ac_no": 1, "part_no": 2},
            ],
            "roll_id": "TQO1234567",
        },
        {
            "targets": [{"state": "S24", "ac_no": 1}, {"state": "S24", "ac_no": 2}],
            "metrics": ["TQO1234567"],
        },
        {
            "targets": [{"state": "S24", "ac_no": 1}, {"state": "S24", "ac_no": 2}],
            "roll_id": "98765-43210",
        },
    ):
        res = _extract_tool_json(_run(srv.call_tool("compare_demographics", kwargs)))
        assert res["error_code"] == "ZERO_PII_POLICY"
        dumped = json.dumps(res)
        assert "TQO1234567" not in dumped
        assert "98765-43210" not in dumped

    # P0-1b: get_constituency_summary rolls & integer mobile-like ac_no must refuse without echo
    res_int = _extract_tool_json(
        _run(srv.call_tool("get_constituency_summary", {"state": "S24", "ac_no": 9876543210}))
    )
    assert res_int["error_code"] == "ZERO_PII_POLICY"
    assert "9876543210" not in json.dumps(res_int)

    res_rolls = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_constituency_summary", {"state": "S24", "ac_no": 1, "rolls": ["TQO1234567"]}
            )
        )
    )
    assert res_rolls["error_code"] == "ZERO_PII_POLICY"
    assert "TQO1234567" not in json.dumps(res_rolls)

    # P0-1c: ValueErrors must NEVER echo raw caller strings
    secret_name = "Ramesh Kumar S/O Suresh"
    with pytest.raises(ValueError) as exc_info:
        resolve_state(secret_name)
    assert secret_name not in str(exc_info.value)

    # P1-2: resolve_state must reject empty, single-char, and ambiguous substrings ('pradesh')
    for bad_state in ("", "   ", "a", "pradesh"):
        with pytest.raises(ValueError):
            resolve_state(bad_state)

    # P1-1: Mixed layout + multi-state partition pruning (must include all S24 rolls & exclude S10!)
    mixed_root = tmp_path / "mixed_cubes"
    raw_up1 = _generate_realistic_s1d_parquet(
        tmp_path / "up1.parquet", num_acs=1, booths_per_ac=2, electors_per_booth=50
    )
    raw_up2 = _generate_realistic_s1d_parquet(
        tmp_path / "up2.parquet", num_acs=1, booths_per_ac=2, electors_per_booth=45
    )
    build_state_roll_cubes(
        raw_up1,
        mixed_root,
        RollMetadata(state_code="S24", roll_id="2024-ge-final", data_quality_tier="verified"),
        partition_by_state=True,
    )
    build_state_roll_cubes(
        raw_up2,
        mixed_root / "nested_run",
        RollMetadata(state_code="S24", roll_id="sir-2026-draft", data_quality_tier="note"),
        partition_by_state=True,
    )
    build_state_roll_cubes(
        raw_up1,
        mixed_root / "ka_run",
        RollMetadata(state_code="S10", roll_id="2024-ge-final", data_quality_tier="verified"),
        partition_by_state=True,
    )
    store = CubeStore(cube_dir=mixed_root)
    s24_files = store._discover_booth_files("S24")
    assert len(s24_files) == 2
    assert all("state_code=S10" not in f for f in s24_files)

    # P1-4: Path traversal state_code rejected cleanly
    with pytest.raises(ValueError):
        build_state_roll_cubes(
            raw_up1,
            tmp_path / "bad_out",
            RollMetadata(state_code="../../etc", roll_id="2024-ge-final"),
            partition_by_state=True,
        )

    # P1-5: Provenance completeness & clean not-found labels in compare_demographics + AC summary
    cmp_res = _extract_tool_json(
        _run(
            srv.call_tool(
                "compare_demographics",
                {
                    "targets": [
                        {"state": "S24", "ac_query": "Behat", "part_no": 1},
                        {"state": "S24", "ac_query": "Behat", "part_no": 999},
                    ],
                    "roll_id": "2024-ge-final",
                },
            )
        )
    )
    assert cmp_res["comparison"][0]["source_pdf_filename"].endswith(".pdf")
    assert cmp_res["comparison"][1]["target"] == "S24/AC001/P0999"
    assert "None" not in cmp_res["comparison"][1]["target"]

    cmp_ac = _extract_tool_json(
        _run(
            srv.call_tool(
                "compare_demographics",
                {
                    "targets": [
                        {"state": "UP", "ac_query": "Behat"},
                        {"state": "UP", "ac_no": 2},
                    ],
                    "roll_id": "2024-ge-final",
                },
            )
        )
    )
    assert "observed_part_gap_count" in cmp_ac["comparison"][0]

    ac_sum = _extract_tool_json(
        _run(srv.call_tool("get_constituency_summary", {"state": "UP", "ac_query": "Behat"}))
    )
    prov = ac_sum["rolls"][0]["provenance"]
    assert "{ac}" not in prov["source_pdf_template"]
    assert "voters.eci.gov.in" in prov["eci_download_url"]

    # P2-3: Prompt zero-PII refusal
    prompt_res = _run(
        srv.get_prompt("audit_constituency", {"state": "UP", "ac_query_or_no": "TQO1234567"})
    )
    prompt_text = str(prompt_res)
    assert "ZERO_PII_POLICY" in prompt_text
    assert "TQO1234567" not in prompt_text

    # P2-4: Pre-claims date stage
    pre_cal = get_revision_calendar_payload(state="S24", cycle="ssr_2027", today=date(2026, 11, 20))
    assert pre_cal["active_windows"][0]["stage"] == "draft_published_pre_claims"

