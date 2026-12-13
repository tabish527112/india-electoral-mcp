"""End-to-end Phase 0 DuckDB profiler & <150 MB Parquet Cube spike tests."""

from __future__ import annotations

import hashlib
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from india_electoral_mcp.cube_builder import RollMetadata, build_state_roll_cubes
from india_electoral_mcp.profiler import format_markdown_report, profile_parquet_file
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    validate_parquet_schema,
)


def _hash_tok(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]


def _generate_synthetic_s1d_parquet(
    path: Path,
    *,
    num_acs: int = 3,
    booths_per_ac: int = 4,
    electors_per_booth: int = 80,
) -> Path:
    """Create a realistic synthetic S1d Labs hashed Parquet fixture."""
    rng = random.Random(20261213)
    ac_nos: list[int] = []
    part_nos: list[int] = []
    serial_nos: list[int] = []
    sections: list[str] = []
    name_tokens: list[str] = []
    relation_types: list[str] = []
    relation_name_tokens: list[str] = []
    house_tokens: list[str] = []
    ages: list[int | None] = []
    genders: list[str] = []
    epic_series: list[str] = []
    status_codes: list[str | None] = []

    for ac in range(1, num_acs + 1):
        # Deliberately skip part_no == 3 in AC 1 to exercise observed_part_gap_count
        part_list = [p for p in range(1, booths_per_ac + 2) if not (ac == 1 and p == 3)][:booths_per_ac]
        for part in part_list:
            # Make booth (ac=1, part=1) have 1 crowded house of 45 voters + high deletions
            for s in range(1, electors_per_booth + 1):
                ac_nos.append(ac)
                part_nos.append(part)
                serial_nos.append(s)
                sections.append(f"Ward {(s % 4) + 1}")

                if ac == 1 and part == 1 and s <= 45:
                    h_id = "crowded_house_1"
                else:
                    h_id = f"h_{ac}_{part}_{s // 4}"
                h_tok = _hash_tok(h_id)
                n_tok = _hash_tok(f"n_{ac}_{part}_{s}")
                # Link odd serials' relation_name_token to previous member in same household
                if s > 1 and s % 2 == 0:
                    rel_tok = _hash_tok(f"n_{ac}_{part}_{s - 1}")
                else:
                    rel_tok = _hash_tok(f"parent_{ac}_{part}_{s}")

                house_tokens.append(h_tok)
                name_tokens.append(n_tok)
                relation_name_tokens.append(rel_tok)
                relation_types.append("पिता" if s % 2 else "पति")

                age_val = None if s == electors_per_booth else rng.randint(18, 82)
                ages.append(age_val)
                genders.append("पुरुष" if s % 2 else "महिला")
                epic_series.append("UPX" if s % 5 else "KKA")

                if ac == 1 and part == 1 and s <= 24:
                    status_codes.append("S" if s <= 15 else "E")
                elif s % 25 == 0:
                    status_codes.append("R")
                elif s % 37 == 0:
                    status_codes.append("M")
                else:
                    status_codes.append("–")

    table = pa.table(
        {
            "ac_no": pa.array(ac_nos, type=pa.int32()),
            "part_no": pa.array(part_nos, type=pa.int32()),
            "serial_no": pa.array(serial_nos, type=pa.int32()),
            "section": pa.array(sections, type=pa.string()),
            "name_token": pa.array(name_tokens, type=pa.string()),
            "relation_type": pa.array(relation_types, type=pa.string()),
            "relation_name_token": pa.array(relation_name_tokens, type=pa.string()),
            "house_token": pa.array(house_tokens, type=pa.string()),
            "age": pa.array(ages, type=pa.int32()),
            "gender": pa.array(genders, type=pa.string()),
            "epic_series": pa.array(epic_series, type=pa.string()),
            "status_code": pa.array(status_codes, type=pa.string()),
        }
    )
    pq.write_table(table, path, compression="zstd")
    return path


def test_phase0_profiler_and_cube_builder_end_to_end(tmp_path: Path) -> None:
    raw_path = _generate_synthetic_s1d_parquet(tmp_path / "up_sir_draft.parquet")

    # 1. Profile raw Parquet
    profile = profile_parquet_file(raw_path)
    assert profile["pii_guard_passed"] is True
    assert profile["row_count"] == 3 * 4 * 80
    assert profile["structural_stats"]["acs_count"] == 3
    assert profile["structural_stats"]["booths_count"] == 12
    assert profile["structural_stats"]["observed_part_gap_count"] == 1
    assert profile["token_stats"]["kinship_within_house_match_pct"] > 20.0

    md = format_markdown_report(profile)
    assert "Phase 0 Parquet Profile" in md
    assert "PASS" in md

    # 2. Build zero-PII Cubes
    out_dir = tmp_path / "cubes"
    meta = RollMetadata(
        state_code="UP",
        state_name="Uttar Pradesh",
        roll_id="sir_2026_draft",
        data_quality_tier="note",
        quality_note="Synthetic Phase 0 spike fixture",
        missing_parts_count=17,
    )
    res = build_state_roll_cubes(raw_path, out_dir, meta)

    assert res.booth_rows == 12
    assert res.ac_rows == 3
    assert res.state_rows == 1

    # Validate exact Arrow schemas on all 4 emitted Parquet files
    validate_parquet_schema(res.booth_cube_path, BOOTH_CUBE_SCHEMA)
    validate_parquet_schema(res.ac_cube_path, AC_CUBE_SCHEMA)
    validate_parquet_schema(res.state_cube_path, STATE_CUBE_SCHEMA)
    validate_parquet_schema(res.manifest_path, STATE_ROLL_MANIFEST_SCHEMA)

    # Verify first-class provenance & anomaly metrics in booth_cube
    booth_tbl = pq.read_table(res.booth_cube_path)
    rows = booth_tbl.to_pylist()
    first = rows[0]
    assert first["state_code"] == "UP"
    assert first["roll_id"] == "sir_2026_draft"
    assert first["ac_no"] == 1
    assert first["part_no"] == 1
    assert first["data_quality_tier"] == "note"
    assert first["missing_parts_count"] == 17
    assert first["eci_pdf_ref"] == "UP/sir_2026_draft/AC001/P0001"
    assert first["electors_total"] == 80
    assert first["crowded_house_40plus_count"] == 1
    assert first["max_household_size"] == 45
    assert first["deleted_shifted_s"] == 15
    assert first["deleted_dead_e"] == 9
    assert first["top_epic_series"] == "UPX"

    # Verify AC cube rollups & high-deletion/crowded flags
    ac_rows = pq.read_table(res.ac_cube_path).to_pylist()
    ac1 = ac_rows[0]
    assert ac1["observed_part_gap_count"] == 1
    assert ac1["crowded_house_40plus_booths"] == 1
    assert ac1["high_deletion_25pct_booths"] == 1

    # Verify State cube rollups
    st_row = pq.read_table(res.state_cube_path).to_pylist()[0]
    assert st_row["acs_count"] == 3
    assert st_row["booths_count"] == 12
    assert st_row["electors_total"] == 960
    assert st_row["missing_parts_count"] == 17
    assert st_row["data_quality_tier"] == "note"


def test_booth_cube_scales_under_150mb_budget_at_pan_india_scale(tmp_path: Path) -> None:
    """Benchmark ZSTD-9 compression on 10,000 realistic booth rows and project to 4M booth-rolls."""
    rng = random.Random(42)
    n = 10_000
    ac_nos = [(i // 250) + 1 for i in range(n)]
    part_nos = [(i % 250) + 1 for i in range(n)]
    totals = [rng.randint(400, 1400) for _ in range(n)]
    dels = [rng.randint(10, 180) for _ in range(n)]
    actives = [t - d for t, d in zip(totals, dels)]
    males = [int(t * rng.uniform(0.49, 0.55)) for t in totals]
    females = [t - m for t, m in zip(totals, males)]

    table = pa.table(
        {
            "state_code": ["UP"] * n,
            "roll_id": ["sir_2026_draft"] * n,
            "ac_no": pa.array(ac_nos, type=pa.uint16()),
            "part_no": pa.array(part_nos, type=pa.uint16()),
            "data_quality_tier": ["verified"] * n,
            "missing_parts_count": pa.array([0] * n, type=pa.uint32()),
            "eci_pdf_ref": [
                f"UP/sir_2026_draft/AC{a:03d}/P{p:04d}" for a, p in zip(ac_nos, part_nos)
            ],
            "electors_total": pa.array(totals, type=pa.uint32()),
            "electors_active": pa.array(actives, type=pa.uint32()),
            "electors_deleted_total": pa.array(dels, type=pa.uint32()),
            "deleted_dead_e": pa.array([d // 3 for d in dels], type=pa.uint32()),
            "deleted_shifted_s": pa.array([d // 3 for d in dels], type=pa.uint32()),
            "deleted_repeated_r": pa.array([d // 6 for d in dels], type=pa.uint32()),
            "deleted_missing_m": pa.array([d // 10 for d in dels], type=pa.uint32()),
            "deleted_not_eligible_q": pa.array([0] * n, type=pa.uint32()),
            "deleted_other": pa.array([0] * n, type=pa.uint32()),
            "gender_male": pa.array(males, type=pa.uint32()),
            "gender_female": pa.array(females, type=pa.uint32()),
            "gender_other": pa.array([0] * n, type=pa.uint32()),
            "gender_unknown": pa.array([0] * n, type=pa.uint32()),
            "age_18_25": pa.array([t // 6 for t in totals], type=pa.uint32()),
            "age_26_35": pa.array([t // 4 for t in totals], type=pa.uint32()),
            "age_36_45": pa.array([t // 5 for t in totals], type=pa.uint32()),
            "age_46_59": pa.array([t // 5 for t in totals], type=pa.uint32()),
            "age_60_plus": pa.array([t // 6 for t in totals], type=pa.uint32()),
            "age_invalid_or_null": pa.array([rng.randint(0, 3) for _ in range(n)], type=pa.uint32()),
            "mean_age": pa.array([round(rng.uniform(35.0, 44.0), 2) for _ in range(n)], type=pa.float32()),
            "median_age": pa.array([float(rng.randint(34, 43)) for _ in range(n)], type=pa.float32()),
            "age_heaping_pct": pa.array([round(rng.uniform(19.0, 32.0), 2) for _ in range(n)], type=pa.float32()),
            "distinct_houses": pa.array([t // 4 for t in totals], type=pa.uint32()),
            "mean_household_size": pa.array([round(rng.uniform(3.2, 5.1), 2) for _ in range(n)], type=pa.float32()),
            "max_household_size": pa.array([rng.randint(8, 35) for _ in range(n)], type=pa.uint32()),
            "crowded_house_40plus_count": pa.array([0] * n, type=pa.uint16()),
            "crowded_house_100plus_count": pa.array([0] * n, type=pa.uint16()),
            "single_voter_house_count": pa.array([t // 15 for t in totals], type=pa.uint32()),
            "distinct_name_tokens": pa.array([int(t * 0.96) for t in totals], type=pa.uint32()),
            "within_booth_dup_name_tokens": pa.array([int(t * 0.04) for t in totals], type=pa.uint32()),
            "distinct_epic_series": pa.array([rng.randint(2, 12) for _ in range(n)], type=pa.uint16()),
            "top_epic_series": pa.array(["UPX"] * n, type=pa.string()),
            "top_epic_series_share_pct": pa.array([round(rng.uniform(55.0, 92.0), 2) for _ in range(n)], type=pa.float32()),
        },
        schema=BOOTH_CUBE_SCHEMA,
    )
    out_path = tmp_path / "bench_booth_cube.parquet"
    pq.write_table(
        table,
        out_path,
        compression="zstd",
        compression_level=9,
        use_dictionary=True,
        write_statistics=True,
        data_page_version="2.0",
    )
    from india_electoral_mcp.schema_contract import project_pan_india_size

    proj = project_pan_india_size(n, out_path.stat().st_size, target_booth_rows=4_000_000)
    # Must stay well below 150 MB ceiling even at 4.0M booth-roll rows
    assert proj.within_150mb_budget is True, f"Projected {proj.projected_total_mb} MB exceeds 150 MB!"
