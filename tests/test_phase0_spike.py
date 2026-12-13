"""End-to-end Phase 0 DuckDB profiler & <150 MB Parquet Cube spike tests (v1.0.0-rc1)."""

from __future__ import annotations

import hashlib
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from india_electoral_mcp.cube_builder import RollMetadata, build_state_roll_cubes
from india_electoral_mcp.profiler import format_markdown_report, profile_parquet_file
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    project_pan_india_size,
    validate_parquet_schema,
)


def _hash_int64(seed: str) -> int:
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _generate_realistic_s1d_parquet(
    path: Path,
    *,
    num_acs: int = 3,
    booths_per_ac: int = 4,
    electors_per_booth: int = 100,
) -> Path:
    """Create a realistic synthetic S1d Labs 26-column-style hashed Parquet fixture."""
    rng = random.Random(20261213)
    rolls: list[str] = []
    acs: list[int] = []
    parts: list[int] = []
    serial_nos: list[int] = []
    sources: list[str] = []
    epic_tokens: list[int] = []
    epic_formats: list[str] = []
    epic_series: list[str | None] = []
    name_tokens: list[int] = []
    relation_types: list[str] = []
    relation_name_tokens: list[int] = []
    house_tokens: list[int] = []
    ages: list[int | None] = []
    genders: list[str] = []
    status_codes: list[str | None] = []
    flagged_fields: list[list[str]] = []
    deleted_in_final: list[bool] = []

    for ac in range(1, num_acs + 1):
        # Deliberately skip part 3 in AC 1 to test observed_part_gap_count
        part_list = [p for p in range(1, booths_per_ac + 2) if not (ac == 1 and p == 3)][:booths_per_ac]
        for part in part_list:
            pdf_name = f"2024-FC-EROLLGEN-S24-{ac}-FinalRoll-Revision2-HIN-{part}-WI.pdf"
            for s in range(1, electors_per_booth + 1):
                rolls.append("2024-ge-final")
                acs.append(ac)
                parts.append(part)
                serial_nos.append(s)
                sources.append(pdf_name)

                # In AC 1, Part 1:
                # - s=1..45: unflagged crowded house (size 45)
                # - s=46..85: OCR-flagged crowded house (size 40, house_no in flagged_fields)
                if ac == 1 and part == 1 and s <= 45:
                    h_id = "unflagged_crowded_house"
                    flags: list[str] = []
                elif ac == 1 and part == 1 and 46 <= s <= 85:
                    h_id = "ocr_flagged_house"
                    flags = ["house_no"]
                else:
                    h_id = f"h_{ac}_{part}_{s // 4}"
                    flags = ["age"] if s % 20 == 0 else []

                # Duplicate epic_token once in AC 1 Part 1 (s=2 shares s=1's epic_token)
                e_seed = f"e_{ac}_{part}_{1 if (ac == 1 and part == 1 and s == 2) else s}"
                epic_tokens.append(_hash_int64(e_seed))
                if s % 5 == 0:
                    epic_formats.append("old")
                    epic_series.append("UP/01/001")
                elif s % 41 == 0:
                    epic_formats.append("other")
                    epic_series.append(None)
                else:
                    epic_formats.append("modern")
                    epic_series.append("TQO" if s % 3 else "DXD")

                house_tokens.append(_hash_int64(h_id))
                name_tokens.append(_hash_int64(f"n_{ac}_{part}_{s}"))
                if s > 1 and s % 2 == 0:
                    relation_name_tokens.append(_hash_int64(f"n_{ac}_{part}_{s - 1}"))
                else:
                    relation_name_tokens.append(_hash_int64(f"parent_{ac}_{part}_{s}"))
                relation_types.append("पिता" if s % 2 else "पति")

                ages.append(None if s == electors_per_booth else rng.randint(18, 82))
                genders.append("M" if s % 2 else "F")
                flagged_fields.append(flags)
                deleted_in_final.append(False)

                # Exercise real S1d status codes in AC 1 Part 1:
                # 15 S/S2/SS, 11 E/E2 -> 26% confirmed deletion rate (>= 25% threshold)
                # 4 # / #2 -> modified active (NOT deleted!)
                # 2 numeric '7' -> status_other_code (NOT deleted!)
                if ac == 1 and part == 1:
                    if s <= 10:
                        status_codes.append("S")
                    elif s <= 13:
                        status_codes.append("S2")
                    elif s <= 15:
                        status_codes.append("SS")
                    elif s <= 22:
                        status_codes.append("E")
                    elif s <= 26:
                        status_codes.append("E2")
                    elif s <= 28:
                        status_codes.append("#")
                    elif s <= 30:
                        status_codes.append("#2")
                    elif s <= 32:
                        status_codes.append("7")
                    else:
                        status_codes.append(None)
                elif s % 25 == 0:
                    status_codes.append("R2")
                elif s % 37 == 0:
                    status_codes.append("Q2")
                else:
                    status_codes.append(None)

    table = pa.table(
        {
            "roll": pa.array(rolls, type=pa.string()),
            "ac": pa.array(acs, type=pa.int16()),
            "part": pa.array(parts, type=pa.int16()),
            "serial_no": pa.array(serial_nos, type=pa.int32()),
            "source": pa.array(sources, type=pa.string()),
            "epic_token": pa.array(epic_tokens, type=pa.int64()),
            "epic_format": pa.array(epic_formats, type=pa.string()),
            "epic_series": pa.array(epic_series, type=pa.string()),
            "name_token": pa.array(name_tokens, type=pa.int64()),
            "relation_type": pa.array(relation_types, type=pa.string()),
            "relation_name_token": pa.array(relation_name_tokens, type=pa.int64()),
            "house_token": pa.array(house_tokens, type=pa.int64()),
            "age": pa.array(ages, type=pa.int16()),
            "gender": pa.array(genders, type=pa.string()),
            "status_code": pa.array(status_codes, type=pa.string()),
            "flagged_fields": pa.array(flagged_fields, type=pa.list_(pa.string())),
            "deleted_in_final": pa.array(deleted_in_final, type=pa.bool_()),
        }
    )
    pq.write_table(table, path, compression="zstd")
    return path


def test_phase0_profiler_and_cube_builder_end_to_end(tmp_path: Path) -> None:
    raw_path = _generate_realistic_s1d_parquet(tmp_path / "s24_sample.parquet")

    # 1. Profile raw Parquet
    profile = profile_parquet_file(raw_path)
    assert profile["pii_guard_passed"] is True
    assert profile["row_count"] == 3 * 4 * 100
    assert profile["structural_stats"]["acs_count"] == 3
    assert profile["structural_stats"]["booths_count"] == 12
    assert profile["structural_stats"]["observed_part_gap_count"] == 1
    assert profile["structural_stats"]["inferred_eci_state_code"] == "S24"
    assert (
        profile["structural_stats"]["inferred_source_pdf_template"]
        == "2024-FC-EROLLGEN-S24-{ac}-FinalRoll-Revision2-HIN-{part}-WI.pdf"
    )
    assert profile["token_stats"]["kinship_within_house_match_pct"] > 20.0

    md = format_markdown_report(profile)
    assert "Phase 0 Parquet Profile" in md
    assert "S24" in md

    # 2. Build zero-PII Cubes (with auto-inferred state_code=S24 & roll_id=2024-ge-final)
    out_dir = tmp_path / "cubes"
    meta = RollMetadata(
        state_name="Uttar Pradesh",
        data_quality_tier="note",
        quality_note="Synthetic real-schema fixture",
        missing_parts_count=17,
    )
    res = build_state_roll_cubes(raw_path, out_dir, meta)

    assert res.state_code == "S24"
    assert res.roll_id == "2024-ge-final"
    assert res.source_pdf_template == "2024-FC-EROLLGEN-S24-{ac}-FinalRoll-Revision2-HIN-{part}-WI.pdf"
    assert res.booth_rows == 12
    assert res.ac_rows == 3
    assert res.state_rows == 1

    validate_parquet_schema(res.booth_cube_path, BOOTH_CUBE_SCHEMA)
    validate_parquet_schema(res.ac_cube_path, AC_CUBE_SCHEMA)
    validate_parquet_schema(res.state_cube_path, STATE_CUBE_SCHEMA)
    validate_parquet_schema(res.manifest_path, STATE_ROLL_MANIFEST_SCHEMA)

    # Verify AC 1 Part 1 exact status-code & OCR-flag separation
    first = pq.read_table(res.booth_cube_path).to_pylist()[0]
    assert first["state_code"] == "S24"
    assert first["roll_id"] == "2024-ge-final"
    assert first["data_quality_tier"] == "note"
    assert first["missing_parts_count"] == 17
    assert first["eci_pdf_ref"] == "S24/2024-ge-final/AC001/P0001"
    assert first["electors_total"] == 100
    assert first["electors_deleted_total"] == 26  # 15 S* + 11 E* (NOT #/#2 or '7'!)
    assert first["electors_modified"] == 4        # 2 '#' + 2 '#2'
    assert first["status_other_code"] == 2        # 2 '7'
    assert first["electors_active"] == 74         # 100 - 26 confirmed deletions
    assert first["deleted_shifted_s"] == 15       # S + S2 + SS
    assert first["deleted_dead_e"] == 11          # E + E2
    assert first["crowded_house_40plus_count"] == 2
    assert first["crowded_house_40plus_unflagged_count"] == 1  # OCR-flagged house separated!
    assert first["flagged_house_rows_count"] == 40
    assert first["within_booth_dup_epic_tokens"] == 1
    assert first["legacy_epic_share_pct"] == 20.0

    # Verify AC cube rollups
    ac1 = pq.read_table(res.ac_cube_path).to_pylist()[0]
    assert ac1["observed_part_gap_count"] == 1
    assert ac1["crowded_house_40plus_booths"] == 1
    assert ac1["crowded_house_40plus_unflagged_booths"] == 1
    assert ac1["high_deletion_25pct_booths"] == 1


def test_booth_cube_scales_under_150mb_budget_at_pan_india_scale(tmp_path: Path) -> None:
    """Benchmark ZSTD-9 compression on 10,000 realistic booth rows and project to 4M booth-rolls."""
    rng = random.Random(42)
    n = 10_000
    ac_nos = [(i // 250) + 1 for i in range(n)]
    part_nos = [(i % 250) + 1 for i in range(n)]
    totals = [rng.randint(400, 1400) for _ in range(n)]
    dels = [rng.randint(10, 180) for _ in range(n)]
    mods = [rng.randint(0, 30) for _ in range(n)]
    actives = [t - d for t, d in zip(totals, dels)]
    males = [int(t * rng.uniform(0.49, 0.55)) for t in totals]
    females = [t - m for t, m in zip(totals, males)]

    table = pa.table(
        {
            "state_code": ["S24"] * n,
            "roll_id": ["2024-ge-final"] * n,
            "ac_no": pa.array(ac_nos, type=pa.uint16()),
            "part_no": pa.array(part_nos, type=pa.uint16()),
            "data_quality_tier": ["verified"] * n,
            "missing_parts_count": pa.array([0] * n, type=pa.uint32()),
            "eci_pdf_ref": [
                f"S24/2024-ge-final/AC{a:03d}/P{p:04d}" for a, p in zip(ac_nos, part_nos)
            ],
            "electors_total": pa.array(totals, type=pa.uint32()),
            "electors_active": pa.array(actives, type=pa.uint32()),
            "electors_modified": pa.array(mods, type=pa.uint32()),
            "electors_deleted_total": pa.array(dels, type=pa.uint32()),
            "deleted_dead_e": pa.array([d // 3 for d in dels], type=pa.uint32()),
            "deleted_shifted_s": pa.array([d // 3 for d in dels], type=pa.uint32()),
            "deleted_repeated_r": pa.array([d // 6 for d in dels], type=pa.uint32()),
            "deleted_missing_m": pa.array([d // 10 for d in dels], type=pa.uint32()),
            "deleted_not_eligible_q": pa.array([0] * n, type=pa.uint32()),
            "deleted_other": pa.array([0] * n, type=pa.uint32()),
            "status_other_code": pa.array([rng.randint(0, 5) for _ in range(n)], type=pa.uint32()),
            "gender_male": pa.array(males, type=pa.uint32()),
            "gender_female": pa.array(females, type=pa.uint32()),
            "gender_other": pa.array([0] * n, type=pa.uint32()),
            "gender_unknown": pa.array([rng.randint(0, 3) for _ in range(n)], type=pa.uint32()),
            "age_18_25": pa.array([t // 6 for t in totals], type=pa.uint32()),
            "age_26_35": pa.array([t // 4 for t in totals], type=pa.uint32()),
            "age_36_45": pa.array([t // 5 for t in totals], type=pa.uint32()),
            "age_46_59": pa.array([t // 5 for t in totals], type=pa.uint32()),
            "age_60_plus": pa.array([t // 6 for t in totals], type=pa.uint32()),
            "age_invalid_or_null": pa.array([rng.randint(0, 3) for _ in range(n)], type=pa.uint32()),
            "mean_age": pa.array([round(rng.uniform(35.0, 44.0), 2) for _ in range(n)], type=pa.float32()),
            "median_age": pa.array([float(rng.randint(34, 43)) for _ in range(n)], type=pa.float32()),
            "age_heaping_pct": pa.array([round(rng.uniform(15.0, 26.0), 2) for _ in range(n)], type=pa.float32()),
            "distinct_houses": pa.array([t // 5 for t in totals], type=pa.uint32()),
            "mean_household_size": pa.array([round(rng.uniform(4.0, 6.8), 2) for _ in range(n)], type=pa.float32()),
            "max_household_size": pa.array([rng.randint(12, 60) for _ in range(n)], type=pa.uint32()),
            "crowded_house_40plus_count": pa.array([rng.randint(0, 2) for _ in range(n)], type=pa.uint16()),
            "crowded_house_40plus_unflagged_count": pa.array([0] * n, type=pa.uint16()),
            "crowded_house_100plus_count": pa.array([0] * n, type=pa.uint16()),
            "single_voter_house_count": pa.array([t // 15 for t in totals], type=pa.uint32()),
            "flagged_rows_count": pa.array([int(t * 0.15) for t in totals], type=pa.uint32()),
            "flagged_house_rows_count": pa.array([int(t * 0.08) for t in totals], type=pa.uint32()),
            "distinct_epic_tokens": pa.array([max(0, t - rng.randint(0, 3)) for t in totals], type=pa.uint32()),
            "within_booth_dup_epic_tokens": pa.array([rng.randint(0, 3) for _ in range(n)], type=pa.uint32()),
            "distinct_epic_series": pa.array([rng.randint(4, 15) for _ in range(n)], type=pa.uint16()),
            "top_epic_series": pa.array(["TQO"] * n, type=pa.string()),
            "top_epic_series_share_pct": pa.array([round(rng.uniform(45.0, 75.0), 2) for _ in range(n)], type=pa.float32()),
            "legacy_epic_share_pct": pa.array([round(rng.uniform(8.0, 28.0), 2) for _ in range(n)], type=pa.float32()),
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
    proj = project_pan_india_size(n, out_path.stat().st_size, target_booth_rows=4_000_000)
    assert proj.within_150mb_budget is True, f"Projected {proj.projected_total_mb} MB exceeds 150 MB!"
