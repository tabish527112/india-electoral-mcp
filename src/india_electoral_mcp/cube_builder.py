"""Zero-PII DuckDB -> <150 MB ZSTD Parquet Cube aggregator (v1.0.0-rc1).

Transforms S1d Labs' deterministically hashed public Parquet files into four
strictly validated, zero-PII Parquet artifacts:
1. `booth_cube.parquet`          — Booth x Roll demographic, OCR-quality & anomaly aggregates
2. `ac_cube.parquet`             — Assembly Constituency x Roll rollups
3. `state_cube.parquet`          — State x Roll scorecard rollups
4. `state_roll_manifest.parquet` — File SHA-256, data_quality_tier, ECI PDF template

Every cube row carries first-class `data_quality_tier`, `missing_parts_count`,
and canonical `eci_pdf_ref`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from india_electoral_mcp.pii_guard import (
    _quote_ident,
    inspect_input_parquet_for_pii,
    verify_output_cube_zero_pii,
)
from india_electoral_mcp.profiler import detect_column_mapping, infer_source_pdf_template
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    OFFICIAL_ECI_VOTERS_PORTAL_URL,
    SCHEMA_VERSION,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    SizeBudgetProjection,
    format_eci_pdf_ref,
    project_pan_india_size,
    validate_parquet_schema,
    validate_quality_tier,
)


@dataclass(frozen=True)
class RollMetadata:
    """Explicit provenance metadata attached to a state-roll ingestion run."""

    state_code: str = ""
    state_name: str = ""
    roll_id: str = ""
    data_quality_tier: str = "preliminary"
    quality_note: str = ""
    missing_parts_count: int = 0
    s1d_release_version: str = "s1d-eci-2026-12"
    eci_pdf_url_template: str = (
        "https://voters.eci.gov.in/download-eroll?stateCode={state_code}&acNo={ac_no}&partNo={part_no}"
    )
    eci_portal_url: str = OFFICIAL_ECI_VOTERS_PORTAL_URL


@dataclass(frozen=True)
class BuildResult:
    booth_cube_path: str
    ac_cube_path: str
    state_cube_path: str
    manifest_path: str
    state_code: str
    roll_id: str
    source_pdf_template: str
    booth_rows: int
    ac_rows: int
    state_rows: int
    booth_bytes: int
    ac_bytes: int
    state_bytes: int
    manifest_bytes: int
    pan_india_projection: SizeBudgetProjection


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _write_strict_zstd_parquet(table: pa.Table, schema: pa.Schema, out_path: Path) -> int:
    """Cast table to exact Arrow schema, write ZSTD-9 dictionary-encoded Parquet, and verify."""
    casted = table.select(schema.names).cast(schema, safe=True)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        casted,
        out_path,
        compression="zstd",
        compression_level=9,
        use_dictionary=True,
        write_statistics=True,
        data_page_version="2.0",
    )
    verify_output_cube_zero_pii(out_path, schema.names)
    validate_parquet_schema(out_path, schema)
    return out_path.stat().st_size


def _col_or_null(col_map: dict[str, str | None], key: str, cast_type: str = "VARCHAR") -> str:
    actual = col_map.get(key)
    if actual:
        return f"CAST({_quote_ident(actual)} AS {cast_type})"
    return f"CAST(NULL AS {cast_type})"


def build_state_roll_cubes(
    input_parquet: str | Path,
    out_dir: str | Path,
    metadata: RollMetadata,
    *,
    column_overrides: dict[str, str] | None = None,
    ac_missing_parts_map: dict[int, int] | None = None,
    partition_by_state: bool = False,
) -> BuildResult:
    """Aggregate one S1d Labs hashed Parquet file into zero-PII Booth/AC/State Cubes."""
    in_path = Path(input_parquet)
    out_root = Path(out_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    quality_tier = validate_quality_tier(metadata.data_quality_tier)
    if metadata.missing_parts_count < 0:
        raise ValueError("missing_parts_count must be >= 0")

    con = duckdb.connect(":memory:")
    try:
        # 1. Fail-closed zero-PII gate BEFORE any aggregation SQL runs
        inspect_input_parquet_for_pii(in_path, con=con)

        pf = pq.ParquetFile(in_path)
        source_row_count = int(pf.metadata.num_rows)
        col_map = detect_column_mapping(pf.schema_arrow.names, overrides=column_overrides)

        if not col_map.get("ac_no") or not col_map.get("part_no"):
            raise ValueError(
                f"Input Parquet {in_path} must contain AC and Part/Booth columns "
                f"(detected mapping: {col_map}). Supply --ac-col / --part-col overrides if needed."
            )

        # Auto-infer official ECI state code (e.g. S24), PDF template, and roll_id when present
        inferred_state, inferred_pdf_tmpl = infer_source_pdf_template(
            con, in_path, col_map.get("source")
        )
        inferred_roll = None
        if col_map.get("roll"):
            qroll = _quote_ident(col_map["roll"])
            r = con.execute(
                f"SELECT CAST({qroll} AS VARCHAR) FROM read_parquet(?) WHERE {qroll} IS NOT NULL LIMIT 1",
                [str(in_path)],
            ).fetchone()
            if r and r[0]:
                inferred_roll = str(r[0]).strip().lower()

        raw_state = (metadata.state_code or inferred_state or "").strip()
        roll_id = (metadata.roll_id or inferred_roll or "").strip().lower()
        if not raw_state:
            raise ValueError("state_code could not be inferred; pass --state explicitly.")
        if not roll_id:
            raise ValueError("roll_id could not be inferred; pass --roll explicitly.")

        import re as _re
        from india_electoral_mcp.reference_data import resolve_state as _resolve_state

        if _re.fullmatch(r"[SU][0-9]{2}", raw_state.upper()):
            state_code = raw_state.upper()
        else:
            state_code = _resolve_state(raw_state).eci_code
        if not _re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", roll_id):
            raise ValueError(
                "Invalid roll_id format; must match ^[a-z0-9][a-z0-9._-]{0,63}$."
            )
        state_name = metadata.state_name or state_code
        source_pdf_template = inferred_pdf_tmpl or ""

        ac_expr = f"TRY_CAST({_quote_ident(col_map['ac_no'])} AS INTEGER)"
        part_expr = f"TRY_CAST({_quote_ident(col_map['part_no'])} AS INTEGER)"
        age_expr = (
            f"TRY_CAST({_quote_ident(col_map['age'])} AS INTEGER)"
            if col_map.get("age")
            else "CAST(NULL AS INTEGER)"
        )
        gender_expr = f"UPPER(TRIM(COALESCE({_col_or_null(col_map, 'gender')}, '')))"
        status_expr = f"UPPER(TRIM(COALESCE({_col_or_null(col_map, 'status_code')}, '')))"
        house_expr = f"NULLIF(TRIM(COALESCE({_col_or_null(col_map, 'house_token')}, '')), '')"
        # Never substitute name_token for missing epic_token (Critic P1-3)
        epic_tok_col = col_map.get("epic_token")
        epic_tok_expr = (
            f"NULLIF(TRIM(COALESCE(CAST({_quote_ident(epic_tok_col)} AS VARCHAR), '')), '')"
            if epic_tok_col
            else "CAST(NULL AS VARCHAR)"
        )
        epic_series_expr = f"NULLIF(UPPER(TRIM(COALESCE({_col_or_null(col_map, 'epic_series')}, ''))), '')"
        epic_format_expr = f"LOWER(TRIM(COALESCE({_col_or_null(col_map, 'epic_format')}, '')))"

        if col_map.get("flagged_fields"):
            qff = _quote_ident(col_map["flagged_fields"])
            is_flagged_expr = f"(COALESCE(len({qff}), 0) > 0)"
            is_house_flagged_expr = f"COALESCE(list_contains({qff}, 'house_no'), FALSE)"
        else:
            is_flagged_expr = "FALSE"
            is_house_flagged_expr = "FALSE"

        if col_map.get("deleted_in_final"):
            qdf = _quote_ident(col_map["deleted_in_final"])
            del_final_expr = f"COALESCE(CAST({qdf} AS BOOLEAN), FALSE)"
        else:
            del_final_expr = "FALSE"

        # Register optional per-AC missing parts map
        con.execute("CREATE TEMP TABLE ac_missing (ac_no INTEGER, ac_missing_parts UINTEGER)")
        if ac_missing_parts_map:
            con.executemany(
                "INSERT INTO ac_missing VALUES (?, ?)",
                [(int(k), int(v)) for k, v in ac_missing_parts_map.items()],
            )

        booth_sql = f"""
        WITH raw_rows AS (
            SELECT
                {ac_expr} AS ac_no,
                {part_expr} AS part_no,
                {age_expr} AS age,
                {gender_expr} AS gender_norm,
                {status_expr} AS status_norm,
                {house_expr} AS house_token,
                {epic_tok_expr} AS epic_token,
                {epic_series_expr} AS epic_series,
                {epic_format_expr} AS epic_format,
                {is_flagged_expr} AS is_flagged,
                {is_house_flagged_expr} AS is_house_flagged,
                {del_final_expr} AS deleted_in_final
            FROM read_parquet(?)
            WHERE {ac_expr} BETWEEN 1 AND 65535
              AND {part_expr} BETWEEN 1 AND 65535
        ),
        classified AS (
            SELECT
                ac_no,
                part_no,
                age,
                CASE
                    WHEN gender_norm IN ('M', 'MALE', 'MAN', 'पुरुष', 'पु', 'பு', 'పు') THEN 'M'
                    WHEN gender_norm IN ('F', 'FEMALE', 'WOMAN', 'महिला', 'म', 'स्त्री', 'பெ', 'మ') THEN 'F'
                    WHEN gender_norm IN ('O', 'T', 'OTHER', 'THIRD GENDER', 'TRANSGENDER', 'TG', 'अन्य') THEN 'O'
                    ELSE 'U'
                END AS gender_cat,
                CASE
                    WHEN REGEXP_MATCHES(status_norm, '^E[0-9]*$') OR status_norm IN ('EXPIRED', 'DEAD') THEN 'E'
                    WHEN REGEXP_MATCHES(status_norm, '^S[0-9S]*$') OR status_norm = 'SHIFTED' THEN 'S'
                    WHEN REGEXP_MATCHES(status_norm, '^R[0-9]*$') OR status_norm IN ('REPEATED', 'DUPLICATE') THEN 'R'
                    WHEN REGEXP_MATCHES(status_norm, '^M[0-9]*$') OR status_norm IN ('MISSING', 'ABSENT') THEN 'M'
                    WHEN REGEXP_MATCHES(status_norm, '^Q[0-9]*$') OR status_norm IN ('NOT_ELIGIBLE', 'DISQUALIFIED') THEN 'Q'
                    WHEN deleted_in_final THEN 'OTHER_DEL'
                    WHEN REGEXP_MATCHES(status_norm, '^#[0-9]*$') THEN 'MODIFIED'
                    WHEN status_norm IN ('', '-', '–', '—', 'A', 'ACTIVE', 'NONE') THEN 'ACTIVE'
                    ELSE 'OTHER_CODE'
                END AS status_cat,
                house_token,
                epic_token,
                CASE
                    WHEN epic_series IS NOT NULL
                     AND REGEXP_MATCHES(epic_series, '^(?:[A-Z0-9]{{2,5}}|[A-Z]{{2}}/[0-9]{{2}}/[0-9]{{2,3}})$')
                    THEN epic_series
                    ELSE NULL
                END AS epic_series_safe,
                CASE
                    WHEN epic_format = 'old' OR (epic_series IS NOT NULL AND CONTAINS(epic_series, '/')) THEN TRUE
                    ELSE FALSE
                END AS is_legacy_epic,
                is_flagged,
                is_house_flagged
            FROM raw_rows
        ),
        house_sizes AS (
            SELECT
                ac_no,
                part_no,
                house_token,
                COUNT(*) AS h_size,
                COUNT(*) FILTER (WHERE is_house_flagged) AS h_flagged_cnt
            FROM classified
            WHERE house_token IS NOT NULL
            GROUP BY ac_no, part_no, house_token
        ),
        house_agg AS (
            SELECT
                ac_no,
                part_no,
                COUNT(*) AS distinct_houses,
                AVG(h_size) AS mean_household_size,
                MAX(h_size) AS max_household_size,
                COUNT(*) FILTER (WHERE h_size >= 40) AS crowded_house_40plus_count,
                COUNT(*) FILTER (WHERE h_size >= 40 AND h_flagged_cnt = 0) AS crowded_house_40plus_unflagged_count,
                COUNT(*) FILTER (WHERE h_size >= 100) AS crowded_house_100plus_count,
                COUNT(*) FILTER (WHERE h_size = 1) AS single_voter_house_count
            FROM house_sizes
            GROUP BY ac_no, part_no
        ),
        epic_counts AS (
            SELECT
                ac_no,
                part_no,
                epic_series_safe,
                COUNT(*) AS e_cnt
            FROM classified
            WHERE epic_series_safe IS NOT NULL
            GROUP BY ac_no, part_no, epic_series_safe
        ),
        epic_ranked AS (
            SELECT
                ac_no,
                part_no,
                epic_series_safe,
                e_cnt,
                ROW_NUMBER() OVER (
                    PARTITION BY ac_no, part_no ORDER BY e_cnt DESC, epic_series_safe ASC
                ) AS rn
            FROM epic_counts
        ),
        epic_agg AS (
            SELECT
                ec.ac_no,
                ec.part_no,
                COUNT(*) AS distinct_epic_series,
                MAX(CASE WHEN er.rn = 1 THEN er.epic_series_safe END) AS top_epic_series,
                SUM(ec.e_cnt) AS epic_nonnull_total,
                MAX(CASE WHEN er.rn = 1 THEN er.e_cnt END) AS top_epic_cnt
            FROM epic_counts ec
            LEFT JOIN epic_ranked er
              ON ec.ac_no = er.ac_no
             AND ec.part_no = er.part_no
             AND ec.epic_series_safe = er.epic_series_safe
            GROUP BY ec.ac_no, ec.part_no
        ),
        core AS (
            SELECT
                ac_no,
                part_no,
                COUNT(*) AS electors_total,
                COUNT(*) FILTER (WHERE status_cat IN ('ACTIVE', 'MODIFIED', 'OTHER_CODE')) AS electors_active,
                COUNT(*) FILTER (WHERE status_cat = 'MODIFIED') AS electors_modified,
                COUNT(*) FILTER (WHERE status_cat IN ('E', 'S', 'R', 'M', 'Q', 'OTHER_DEL')) AS electors_deleted_total,
                COUNT(*) FILTER (WHERE status_cat = 'E') AS deleted_dead_e,
                COUNT(*) FILTER (WHERE status_cat = 'S') AS deleted_shifted_s,
                COUNT(*) FILTER (WHERE status_cat = 'R') AS deleted_repeated_r,
                COUNT(*) FILTER (WHERE status_cat = 'M') AS deleted_missing_m,
                COUNT(*) FILTER (WHERE status_cat = 'Q') AS deleted_not_eligible_q,
                COUNT(*) FILTER (WHERE status_cat = 'OTHER_DEL') AS deleted_other,
                COUNT(*) FILTER (WHERE status_cat = 'OTHER_CODE') AS status_other_code,
                COUNT(*) FILTER (WHERE gender_cat = 'M') AS gender_male,
                COUNT(*) FILTER (WHERE gender_cat = 'F') AS gender_female,
                COUNT(*) FILTER (WHERE gender_cat = 'O') AS gender_other,
                COUNT(*) FILTER (WHERE gender_cat = 'U') AS gender_unknown,
                COUNT(*) FILTER (WHERE age BETWEEN 18 AND 25) AS age_18_25,
                COUNT(*) FILTER (WHERE age BETWEEN 26 AND 35) AS age_26_35,
                COUNT(*) FILTER (WHERE age BETWEEN 36 AND 45) AS age_36_45,
                COUNT(*) FILTER (WHERE age BETWEEN 46 AND 59) AS age_46_59,
                COUNT(*) FILTER (WHERE age BETWEEN 60 AND 110) AS age_60_plus,
                COUNT(*) FILTER (WHERE age IS NULL OR age < 18 OR age > 110) AS age_invalid_or_null,
                AVG(age) FILTER (WHERE age BETWEEN 18 AND 110) AS mean_age,
                MEDIAN(age) FILTER (WHERE age BETWEEN 18 AND 110) AS median_age,
                100.0 * COUNT(*) FILTER (WHERE age BETWEEN 18 AND 110 AND age % 5 = 0)
                    / NULLIF(COUNT(*) FILTER (WHERE age BETWEEN 18 AND 110), 0) AS age_heaping_pct,
                COUNT(*) FILTER (WHERE is_flagged) AS flagged_rows_count,
                COUNT(*) FILTER (WHERE is_house_flagged) AS flagged_house_rows_count,
                COUNT(DISTINCT epic_token) AS distinct_epic_tokens,
                GREATEST(COUNT(epic_token) - COUNT(DISTINCT epic_token), 0) AS within_booth_dup_epic_tokens,
                100.0 * COUNT(*) FILTER (WHERE is_legacy_epic) / NULLIF(COUNT(*), 0) AS legacy_epic_share_pct
            FROM classified
            GROUP BY ac_no, part_no
        )
        SELECT
            ? AS state_code,
            ? AS roll_id,
            CAST(c.ac_no AS USMALLINT) AS ac_no,
            CAST(c.part_no AS USMALLINT) AS part_no,
            ? AS data_quality_tier,
            CAST(COALESCE(am.ac_missing_parts, ?) AS UINTEGER) AS missing_parts_count,
            ? || '/' || ? || '/AC' || LPAD(CAST(c.ac_no AS VARCHAR), 3, '0')
                || '/P' || LPAD(CAST(c.part_no AS VARCHAR), 4, '0') AS eci_pdf_ref,
            CAST(c.electors_total AS UINTEGER) AS electors_total,
            CAST(c.electors_active AS UINTEGER) AS electors_active,
            CAST(c.electors_modified AS UINTEGER) AS electors_modified,
            CAST(c.electors_deleted_total AS UINTEGER) AS electors_deleted_total,
            CAST(c.deleted_dead_e AS UINTEGER) AS deleted_dead_e,
            CAST(c.deleted_shifted_s AS UINTEGER) AS deleted_shifted_s,
            CAST(c.deleted_repeated_r AS UINTEGER) AS deleted_repeated_r,
            CAST(c.deleted_missing_m AS UINTEGER) AS deleted_missing_m,
            CAST(c.deleted_not_eligible_q AS UINTEGER) AS deleted_not_eligible_q,
            CAST(c.deleted_other AS UINTEGER) AS deleted_other,
            CAST(c.status_other_code AS UINTEGER) AS status_other_code,
            CAST(c.gender_male AS UINTEGER) AS gender_male,
            CAST(c.gender_female AS UINTEGER) AS gender_female,
            CAST(c.gender_other AS UINTEGER) AS gender_other,
            CAST(c.gender_unknown AS UINTEGER) AS gender_unknown,
            CAST(c.age_18_25 AS UINTEGER) AS age_18_25,
            CAST(c.age_26_35 AS UINTEGER) AS age_26_35,
            CAST(c.age_36_45 AS UINTEGER) AS age_36_45,
            CAST(c.age_46_59 AS UINTEGER) AS age_46_59,
            CAST(c.age_60_plus AS UINTEGER) AS age_60_plus,
            CAST(c.age_invalid_or_null AS UINTEGER) AS age_invalid_or_null,
            CAST(ROUND(c.mean_age, 2) AS FLOAT) AS mean_age,
            CAST(ROUND(c.median_age, 2) AS FLOAT) AS median_age,
            CAST(ROUND(c.age_heaping_pct, 2) AS FLOAT) AS age_heaping_pct,
            CAST(COALESCE(h.distinct_houses, 0) AS UINTEGER) AS distinct_houses,
            CAST(ROUND(h.mean_household_size, 2) AS FLOAT) AS mean_household_size,
            CAST(COALESCE(h.max_household_size, 0) AS UINTEGER) AS max_household_size,
            CAST(LEAST(COALESCE(h.crowded_house_40plus_count, 0), 65535) AS USMALLINT) AS crowded_house_40plus_count,
            CAST(LEAST(COALESCE(h.crowded_house_40plus_unflagged_count, 0), 65535) AS USMALLINT) AS crowded_house_40plus_unflagged_count,
            CAST(LEAST(COALESCE(h.crowded_house_100plus_count, 0), 65535) AS USMALLINT) AS crowded_house_100plus_count,
            CAST(COALESCE(h.single_voter_house_count, 0) AS UINTEGER) AS single_voter_house_count,
            CAST(c.flagged_rows_count AS UINTEGER) AS flagged_rows_count,
            CAST(c.flagged_house_rows_count AS UINTEGER) AS flagged_house_rows_count,
            CAST(c.distinct_epic_tokens AS UINTEGER) AS distinct_epic_tokens,
            CAST(c.within_booth_dup_epic_tokens AS UINTEGER) AS within_booth_dup_epic_tokens,
            CAST(LEAST(COALESCE(e.distinct_epic_series, 0), 65535) AS USMALLINT) AS distinct_epic_series,
            e.top_epic_series AS top_epic_series,
            CAST(
                ROUND(100.0 * e.top_epic_cnt / NULLIF(e.epic_nonnull_total, 0), 2) AS FLOAT
            ) AS top_epic_series_share_pct,
            CAST(ROUND(c.legacy_epic_share_pct, 2) AS FLOAT) AS legacy_epic_share_pct
        FROM core c
        LEFT JOIN house_agg h ON c.ac_no = h.ac_no AND c.part_no = h.part_no
        LEFT JOIN epic_agg e ON c.ac_no = e.ac_no AND c.part_no = e.part_no
        LEFT JOIN ac_missing am ON c.ac_no = am.ac_no
        ORDER BY c.ac_no ASC, c.part_no ASC
        """

        booth_table = con.sql(
            booth_sql,
            params=[
                str(in_path),
                state_code,
                roll_id,
                quality_tier,
                int(metadata.missing_parts_count),
                state_code,
                roll_id,
            ],
        ).to_arrow_table()

        booth_path = (
            out_root / "booth_cube" / f"state_code={state_code}" / f"{roll_id}.parquet"
            if partition_by_state
            else out_root / "booth_cube.parquet"
        )
        booth_bytes = _write_strict_zstd_parquet(booth_table, BOOTH_CUBE_SCHEMA, booth_path)

        # Roll up AC Cube directly from verified Booth Cube
        ac_sql = """
        SELECT
            state_code,
            roll_id,
            ac_no,
            MIN(data_quality_tier) AS data_quality_tier,
            MAX(missing_parts_count) AS missing_parts_count,
            CAST(GREATEST(MAX(part_no) - COUNT(*), 0) AS UINTEGER) AS observed_part_gap_count,
            state_code || '/' || roll_id || '/AC' || LPAD(CAST(ac_no AS VARCHAR), 3, '0') AS eci_pdf_ref,
            CAST(COUNT(*) AS UINTEGER) AS booths_count,
            CAST(SUM(electors_total) AS UINTEGER) AS electors_total,
            CAST(SUM(electors_active) AS UINTEGER) AS electors_active,
            CAST(SUM(electors_modified) AS UINTEGER) AS electors_modified,
            CAST(SUM(electors_deleted_total) AS UINTEGER) AS electors_deleted_total,
            CAST(
                ROUND(
                    COALESCE(100.0 * SUM(electors_deleted_total) / NULLIF(SUM(electors_total), 0), 0.0),
                    2
                ) AS FLOAT
            ) AS deletion_rate_pct,
            CAST(SUM(deleted_dead_e) AS UINTEGER) AS deleted_dead_e,
            CAST(SUM(deleted_shifted_s) AS UINTEGER) AS deleted_shifted_s,
            CAST(SUM(deleted_repeated_r) AS UINTEGER) AS deleted_repeated_r,
            CAST(SUM(deleted_missing_m) AS UINTEGER) AS deleted_missing_m,
            CAST(SUM(deleted_not_eligible_q) AS UINTEGER) AS deleted_not_eligible_q,
            CAST(SUM(deleted_other) AS UINTEGER) AS deleted_other,
            CAST(SUM(status_other_code) AS UINTEGER) AS status_other_code,
            CAST(SUM(gender_male) AS UINTEGER) AS gender_male,
            CAST(SUM(gender_female) AS UINTEGER) AS gender_female,
            CAST(SUM(gender_other) AS UINTEGER) AS gender_other,
            CAST(SUM(gender_unknown) AS UINTEGER) AS gender_unknown,
            CAST(
                ROUND(1000.0 * SUM(gender_female) / NULLIF(SUM(gender_male), 0), 2) AS FLOAT
            ) AS female_per_1000_male,
            CAST(SUM(age_18_25) AS UINTEGER) AS age_18_25,
            CAST(SUM(age_26_35) AS UINTEGER) AS age_26_35,
            CAST(SUM(age_36_45) AS UINTEGER) AS age_36_45,
            CAST(SUM(age_46_59) AS UINTEGER) AS age_46_59,
            CAST(SUM(age_60_plus) AS UINTEGER) AS age_60_plus,
            CAST(SUM(age_invalid_or_null) AS UINTEGER) AS age_invalid_or_null,
            CAST(SUM(distinct_houses) AS UINTEGER) AS distinct_houses_sum,
            CAST(SUM(flagged_rows_count) AS UINTEGER) AS flagged_rows_count,
            CAST(COUNT(*) FILTER (WHERE crowded_house_40plus_count > 0) AS UINTEGER) AS crowded_house_40plus_booths,
            CAST(COUNT(*) FILTER (WHERE crowded_house_40plus_unflagged_count > 0) AS UINTEGER) AS crowded_house_40plus_unflagged_booths,
            CAST(
                COUNT(*) FILTER (
                    WHERE electors_total > 0
                      AND (100.0 * electors_deleted_total / electors_total) >= 25.0
                ) AS UINTEGER
            ) AS high_deletion_25pct_booths
        FROM read_parquet(?)
        GROUP BY state_code, roll_id, ac_no
        ORDER BY ac_no ASC
        """
        ac_table = con.sql(ac_sql, params=[str(booth_path)]).to_arrow_table()
        ac_path = out_root / "ac_cube.parquet"
        ac_bytes = _write_strict_zstd_parquet(ac_table, AC_CUBE_SCHEMA, ac_path)

        # Roll up State Cube from verified AC Cube
        state_sql = """
        SELECT
            state_code,
            roll_id,
            ? AS data_quality_tier,
            CAST(? AS UINTEGER) AS missing_parts_count,
            CAST(SUM(observed_part_gap_count) AS UINTEGER) AS observed_part_gap_count,
            ? AS eci_pdf_ref,
            CAST(COUNT(*) AS UINTEGER) AS acs_count,
            CAST(SUM(booths_count) AS UINTEGER) AS booths_count,
            CAST(SUM(electors_total) AS UBIGINT) AS electors_total,
            CAST(SUM(electors_active) AS UBIGINT) AS electors_active,
            CAST(SUM(electors_modified) AS UBIGINT) AS electors_modified,
            CAST(SUM(electors_deleted_total) AS UBIGINT) AS electors_deleted_total,
            CAST(
                ROUND(
                    COALESCE(100.0 * SUM(electors_deleted_total) / NULLIF(SUM(electors_total), 0), 0.0),
                    2
                ) AS FLOAT
            ) AS deletion_rate_pct,
            CAST(SUM(deleted_dead_e) AS UBIGINT) AS deleted_dead_e,
            CAST(SUM(deleted_shifted_s) AS UBIGINT) AS deleted_shifted_s,
            CAST(SUM(deleted_repeated_r) AS UBIGINT) AS deleted_repeated_r,
            CAST(SUM(deleted_missing_m) AS UBIGINT) AS deleted_missing_m,
            CAST(SUM(deleted_not_eligible_q) AS UBIGINT) AS deleted_not_eligible_q,
            CAST(SUM(deleted_other) AS UBIGINT) AS deleted_other,
            CAST(SUM(status_other_code) AS UBIGINT) AS status_other_code,
            CAST(SUM(gender_male) AS UBIGINT) AS gender_male,
            CAST(SUM(gender_female) AS UBIGINT) AS gender_female,
            CAST(SUM(gender_other) AS UBIGINT) AS gender_other,
            CAST(SUM(gender_unknown) AS UBIGINT) AS gender_unknown,
            CAST(
                ROUND(1000.0 * SUM(gender_female) / NULLIF(SUM(gender_male), 0), 2) AS FLOAT
            ) AS female_per_1000_male,
            CAST(SUM(age_18_25) AS UBIGINT) AS age_18_25,
            CAST(SUM(age_26_35) AS UBIGINT) AS age_26_35,
            CAST(SUM(age_36_45) AS UBIGINT) AS age_36_45,
            CAST(SUM(age_46_59) AS UBIGINT) AS age_46_59,
            CAST(SUM(age_60_plus) AS UBIGINT) AS age_60_plus,
            CAST(SUM(age_invalid_or_null) AS UBIGINT) AS age_invalid_or_null,
            CAST(SUM(flagged_rows_count) AS UBIGINT) AS flagged_rows_count,
            CAST(SUM(crowded_house_40plus_booths) AS UINTEGER) AS crowded_house_40plus_booths,
            CAST(SUM(crowded_house_40plus_unflagged_booths) AS UINTEGER) AS crowded_house_40plus_unflagged_booths,
            CAST(SUM(high_deletion_25pct_booths) AS UINTEGER) AS high_deletion_25pct_booths
        FROM read_parquet(?)
        GROUP BY state_code, roll_id
        """
        state_ref = format_eci_pdf_ref(state_code, roll_id)
        state_table = con.sql(
            state_sql,
            params=[quality_tier, int(metadata.missing_parts_count), state_ref, str(ac_path)],
        ).to_arrow_table()
        state_path = out_root / "state_cube.parquet"
        state_bytes = _write_strict_zstd_parquet(state_table, STATE_CUBE_SCHEMA, state_path)

        observed_gaps = (
            int(state_table.column("observed_part_gap_count")[0].as_py())
            if state_table.num_rows > 0
            else 0
        )

        manifest_table = pa.table(
            {
                "schema_version": [SCHEMA_VERSION],
                "state_code": [state_code],
                "state_name": [state_name],
                "roll_id": [roll_id],
                "data_quality_tier": [quality_tier],
                "quality_note": [metadata.quality_note],
                "missing_parts_count": pa.array([int(metadata.missing_parts_count)], type=pa.uint32()),
                "observed_part_gap_count": pa.array([observed_gaps], type=pa.uint32()),
                "source_file_name": [in_path.name],
                "source_file_sha256": [_sha256_file(in_path)],
                "source_row_count": pa.array([source_row_count], type=pa.uint64()),
                "source_pdf_template": [source_pdf_template],
                "s1d_release_version": [metadata.s1d_release_version],
                "eci_pdf_url_template": [metadata.eci_pdf_url_template],
                "eci_portal_url": [metadata.eci_portal_url],
                "built_at_utc": [datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")],
            },
            schema=STATE_ROLL_MANIFEST_SCHEMA,
        )
        manifest_path = out_root / "state_roll_manifest.parquet"
        manifest_bytes = _write_strict_zstd_parquet(
            manifest_table, STATE_ROLL_MANIFEST_SCHEMA, manifest_path
        )

        projection = project_pan_india_size(
            sample_booth_rows=max(booth_table.num_rows, 1),
            sample_booth_bytes=booth_bytes,
        )

        return BuildResult(
            booth_cube_path=str(booth_path),
            ac_cube_path=str(ac_path),
            state_cube_path=str(state_path),
            manifest_path=str(manifest_path),
            state_code=state_code,
            roll_id=roll_id,
            source_pdf_template=source_pdf_template,
            booth_rows=booth_table.num_rows,
            ac_rows=ac_table.num_rows,
            state_rows=state_table.num_rows,
            booth_bytes=booth_bytes,
            ac_bytes=ac_bytes,
            state_bytes=state_bytes,
            manifest_bytes=manifest_bytes,
            pan_india_projection=projection,
        )
    finally:
        con.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build zero-PII <150 MB Booth/AC/State Parquet Cubes from an S1d Labs Parquet file."
    )
    parser.add_argument("--input", required=True, type=Path, help="Input S1d Labs hashed Parquet file")
    parser.add_argument("--out-dir", required=True, type=Path, help="Output directory for Parquet cubes")
    parser.add_argument("--state", default="", help="State code (auto-inferred from `source` e.g. S24 if omitted)")
    parser.add_argument("--state-name", default="", help="Human-readable state name")
    parser.add_argument("--roll", default="", help="Roll cycle ID (auto-inferred from `roll` column if omitted)")
    parser.add_argument(
        "--quality-tier",
        default="preliminary",
        choices=["verified", "note", "preliminary"],
        help="S1d Labs data quality tier (default: preliminary)",
    )
    parser.add_argument("--quality-note", default="", help="Upstream quality caveat text")
    parser.add_argument("--missing-parts", type=int, default=0, help="Declared missing ECI PDF parts count")
    parser.add_argument("--ac-col", default=None, help="Optional override for AC column name")
    parser.add_argument("--part-col", default=None, help="Optional override for Part/Booth column name")
    parser.add_argument(
        "--partition-by-state",
        action="store_true",
        help="Write booth_cube under booth_cube/state_code=<CODE>/booth_cube.parquet",
    )
    args = parser.parse_args(argv)

    overrides: dict[str, str] = {}
    if args.ac_col:
        overrides["ac_no"] = args.ac_col
    if args.part_col:
        overrides["part_no"] = args.part_col

    meta = RollMetadata(
        state_code=args.state,
        state_name=args.state_name,
        roll_id=args.roll,
        data_quality_tier=args.quality_tier,
        quality_note=args.quality_note,
        missing_parts_count=args.missing_parts,
    )
    res = build_state_roll_cubes(
        args.input,
        args.out_dir,
        meta,
        column_overrides=overrides or None,
        partition_by_state=args.partition_by_state,
    )
    print(json.dumps(asdict(res), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
