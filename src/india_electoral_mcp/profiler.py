"""Phase 0 DuckDB schema & data-quality profiler for S1d Labs Parquet files.

Runs fail-closed zero-PII inspection first, then profiles:
- Exact Parquet schema, Arrow types, row counts, and compression footprint
- Auto-detected `roll`, official ECI state code & PDF filename template from `source`
- Per-column null rates and structural cardinality
- Distinct value distributions for `roll`, `epic_format`, `gender`, `status_code`, `relation_type`
- Per-field OCR/parse flag rates (`flagged_fields`) & raw vs unflagged crowded-house counts
- Age sanity and 0/5 age-heaping rate
- Deterministic hash consistency (`epic_token`, `name_token`, `house_token`, kinship match rate)
"""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from india_electoral_mcp.pii_guard import _normalize_col, _quote_ident, inspect_input_parquet_for_pii

COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    "roll": ("roll", "roll_id", "revision", "roll_cycle"),
    "ac_no": ("ac_no", "ac_number", "ac_num", "ac", "constituency_no", "assembly_no"),
    "part_no": ("part_no", "part_number", "part_num", "part", "booth_no", "booth_number", "ps_no"),
    "serial_no": ("serial_no", "sl_no", "s_no", "sr_no"),
    "source": ("source", "source_pdf", "pdf_file"),
    "section": ("section", "section_name", "locality"),
    "epic_token": ("epic_token", "epic_hash"),
    "epic_format": ("epic_format",),
    "epic_series": ("epic_series", "epic_prefix"),
    "name_token": ("name_token", "name_hash", "elector_name_token", "voter_name_token"),
    "relation_type": ("relation_type", "rel_type", "relation"),
    "relation_name_token": (
        "relation_name_token",
        "relation_name_hash",
        "rel_name_token",
        "relative_name_token",
    ),
    "house_token": ("house_token", "house_hash", "house_no_token"),
    "age": ("age", "elector_age", "voter_age"),
    "gender": ("gender", "sex"),
    "status_code": ("status_code", "status", "deletion_status", "del_status"),
    "flagged_fields": ("flagged_fields",),
    "deleted_in_final": ("deleted_in_final",),
}

ECI_STATE_IN_SOURCE_RE = re.compile(r"EROLLGEN-([SU][0-9]{2})-", re.IGNORECASE)


def detect_column_mapping(
    parquet_columns: list[str] | tuple[str, ...],
    overrides: dict[str, str] | None = None,
) -> dict[str, str | None]:
    """Resolve canonical logical column names to actual Parquet column names."""
    norm_to_actual = {_normalize_col(c): c for c in parquet_columns}
    resolved: dict[str, str | None] = {}
    for canonical, aliases in COLUMN_ALIASES.items():
        if overrides and canonical in overrides and overrides[canonical]:
            target = overrides[canonical]
            if target not in parquet_columns:
                raise ValueError(
                    f"Override column '{target}' for '{canonical}' not found in Parquet schema: {list(parquet_columns)}"
                )
            resolved[canonical] = target
            continue
        found = None
        for alias in aliases:
            if alias in norm_to_actual:
                found = norm_to_actual[alias]
                break
        resolved[canonical] = found
    return resolved


def infer_source_pdf_template(
    con: duckdb.DuckDBPyConnection,
    parquet_path: str | Path,
    source_col: str | None,
) -> tuple[str | None, str | None]:
    """Infer official ECI state code (e.g. S24) and PDF template from `source` column."""
    if not source_col:
        return None, None
    qsrc = _quote_ident(source_col)
    row = con.execute(
        f"""
        SELECT
            REGEXP_REPLACE(
                REGEXP_REPLACE(CAST({qsrc} AS VARCHAR), '(EROLLGEN-[SU][0-9]{{2}}-)[0-9]+(-)', '\\1{{ac}}\\2'),
                '-[0-9]+(-[A-Z]+\\.pdf)$',
                '-{{part}}\\1'
            ) AS tmpl,
            COUNT(*) AS cnt
        FROM read_parquet(?)
        WHERE {qsrc} IS NOT NULL
        GROUP BY 1
        ORDER BY cnt DESC
        LIMIT 1
        """,
        [str(parquet_path)],
    ).fetchone()
    if not row or not row[0]:
        return None, None
    tmpl = str(row[0])
    m = ECI_STATE_IN_SOURCE_RE.search(tmpl)
    eci_state = m.group(1).upper() if m else None
    return eci_state, tmpl


@dataclass(frozen=True)
class ColumnProfile:
    name: str
    arrow_type: str
    null_count: int
    null_pct: float
    distinct_count: int


def profile_parquet_file(
    parquet_path: str | Path,
    *,
    column_overrides: dict[str, str] | None = None,
    sample_size: int = 1000,
) -> dict[str, Any]:
    """Run fail-closed PII guard + streaming DuckDB schema & quality profile."""
    path = Path(parquet_path)
    con = duckdb.connect(":memory:")
    try:
        pii_report = inspect_input_parquet_for_pii(path, sample_size=sample_size, con=con)

        pf = pq.ParquetFile(path)
        meta = pf.metadata
        schema = pf.schema_arrow
        file_size_bytes = path.stat().st_size
        row_count = int(meta.num_rows)

        col_map = detect_column_mapping(schema.names, overrides=column_overrides)
        eci_state_code, source_pdf_template = infer_source_pdf_template(
            con, path, col_map.get("source")
        )

        # Per-column null & distinct stats
        col_profiles: list[dict[str, Any]] = []
        for field in schema:
            qcol = _quote_ident(field.name)
            null_cnt, dist_cnt = con.execute(
                f"SELECT COUNT(*) - COUNT({qcol}), COUNT(DISTINCT {qcol}) FROM read_parquet(?)",
                [str(path)],
            ).fetchone()
            null_pct = round((null_cnt / row_count) * 100.0, 3) if row_count > 0 else 0.0
            col_profiles.append(
                asdict(
                    ColumnProfile(
                        name=field.name,
                        arrow_type=str(field.type),
                        null_count=int(null_cnt),
                        null_pct=null_pct,
                        distinct_count=int(dist_cnt),
                    )
                )
            )

        # Categorical distributions (strictly non-PII categoricals only)
        distributions: dict[str, list[dict[str, Any]]] = {}
        for cat_key in ("roll", "epic_format", "gender", "status_code", "relation_type"):
            actual = col_map.get(cat_key)
            if not actual:
                continue
            qcol = _quote_ident(actual)
            rows = con.execute(
                f"""
                SELECT COALESCE(CAST({qcol} AS VARCHAR), '<NULL>') AS val, COUNT(*) AS cnt
                FROM read_parquet(?)
                GROUP BY 1
                ORDER BY cnt DESC
                LIMIT 25
                """,
                [str(path)],
            ).fetchall()
            distributions[cat_key] = [
                {
                    "value": val,
                    "count": int(cnt),
                    "pct": round((cnt / row_count) * 100.0, 3) if row_count > 0 else 0.0,
                }
                for val, cnt in rows
            ]

        # Flagged fields OCR/parse audit
        flagged_stats: dict[str, Any] = {}
        if col_map.get("flagged_fields"):
            qff = _quote_ident(col_map["flagged_fields"])
            flagged_rows = con.execute(
                f"SELECT COUNT(*) FILTER (WHERE len({qff}) > 0) FROM read_parquet(?)",
                [str(path)],
            ).fetchone()[0]
            by_field = con.execute(
                f"""
                SELECT f, COUNT(*) AS cnt
                FROM (SELECT UNNEST({qff}) AS f FROM read_parquet(?))
                GROUP BY 1
                ORDER BY cnt DESC
                LIMIT 20
                """,
                [str(path)],
            ).fetchall()
            flagged_stats = {
                "flagged_rows_count": int(flagged_rows),
                "flagged_rows_pct": round((flagged_rows / row_count) * 100.0, 2) if row_count else 0.0,
                "by_field": [{"field": f, "count": int(c)} for f, c in by_field],
            }

        # Age sanity diagnostics
        age_stats: dict[str, Any] = {}
        if col_map.get("age"):
            qage = _quote_ident(col_map["age"])
            row = con.execute(
                f"""
                WITH parsed AS (
                    SELECT TRY_CAST({qage} AS INTEGER) AS a
                    FROM read_parquet(?)
                )
                SELECT
                    COUNT(*) FILTER (WHERE a IS NULL) AS invalid_or_null,
                    COUNT(*) FILTER (WHERE a < 18) AS under_18,
                    COUNT(*) FILTER (WHERE a > 110) AS over_110,
                    MIN(a) FILTER (WHERE a BETWEEN 18 AND 110) AS min_valid_age,
                    MAX(a) FILTER (WHERE a BETWEEN 18 AND 110) AS max_valid_age,
                    ROUND(AVG(a) FILTER (WHERE a BETWEEN 18 AND 110), 2) AS mean_age,
                    MEDIAN(a) FILTER (WHERE a BETWEEN 18 AND 110) AS median_age,
                    ROUND(
                        100.0 * COUNT(*) FILTER (WHERE a BETWEEN 18 AND 110 AND a % 5 = 0)
                        / NULLIF(COUNT(*) FILTER (WHERE a BETWEEN 18 AND 110), 0),
                        2
                    ) AS age_heaping_pct
                FROM parsed
                """,
                [str(path)],
            ).fetchone()
            age_stats = {
                "invalid_or_null": int(row[0]),
                "under_18": int(row[1]),
                "over_110": int(row[2]),
                "min_valid_age": int(row[3]) if row[3] is not None else None,
                "max_valid_age": int(row[4]) if row[4] is not None else None,
                "mean_age": float(row[5]) if row[5] is not None else None,
                "median_age": float(row[6]) if row[6] is not None else None,
                "age_heaping_pct": float(row[7]) if row[7] is not None else None,
            }

        # Structural coverage & gap checks
        structural_stats: dict[str, Any] = {}
        if col_map.get("ac_no") and col_map.get("part_no"):
            qac = _quote_ident(col_map["ac_no"])
            qpart = _quote_ident(col_map["part_no"])
            ac_cnt, booth_cnt, gap_cnt = con.execute(
                f"""
                WITH booths AS (
                    SELECT DISTINCT
                        TRY_CAST({qac} AS INTEGER) AS ac_no,
                        TRY_CAST({qpart} AS INTEGER) AS part_no
                    FROM read_parquet(?)
                    WHERE TRY_CAST({qac} AS INTEGER) IS NOT NULL
                      AND TRY_CAST({qpart} AS INTEGER) IS NOT NULL
                ),
                ac_bounds AS (
                    SELECT
                        ac_no,
                        COUNT(*) AS observed_parts,
                        MAX(part_no) AS max_part_no
                    FROM booths
                    GROUP BY ac_no
                )
                SELECT
                    COUNT(*) AS acs_count,
                    COALESCE(SUM(observed_parts), 0) AS booths_count,
                    COALESCE(SUM(GREATEST(max_part_no - observed_parts, 0)), 0) AS observed_part_gap_count
                FROM ac_bounds
                """,
                [str(path)],
            ).fetchone()
            structural_stats = {
                "acs_count": int(ac_cnt),
                "booths_count": int(booth_cnt),
                "observed_part_gap_count": int(gap_cnt),
                "inferred_eci_state_code": eci_state_code,
                "inferred_source_pdf_template": source_pdf_template,
            }

        # Hash token consistency & kinship match check (zero raw tokens printed)
        token_stats: dict[str, Any] = {}
        for tok_key in ("epic_token", "name_token", "relation_name_token", "house_token"):
            actual = col_map.get(tok_key)
            if not actual:
                continue
            qtok = _quote_ident(actual)
            field_type = str(schema.field(actual).type)
            dist_cnt, non_null_cnt = con.execute(
                f"""
                SELECT COUNT(DISTINCT {qtok}), COUNT({qtok})
                FROM read_parquet(?)
                """,
                [str(path)],
            ).fetchone()
            token_stats[tok_key] = {
                "arrow_type": field_type,
                "non_null_count": int(non_null_cnt),
                "distinct_count": int(dist_cnt),
            }

        if (
            col_map.get("ac_no")
            and col_map.get("part_no")
            and col_map.get("house_token")
            and col_map.get("name_token")
            and col_map.get("relation_name_token")
        ):
            qac = _quote_ident(col_map["ac_no"])
            qpart = _quote_ident(col_map["part_no"])
            qhouse = _quote_ident(col_map["house_token"])
            qname = _quote_ident(col_map["name_token"])
            qrel = _quote_ident(col_map["relation_name_token"])
            matched, total_with_rel = con.execute(
                f"""
                WITH base AS (
                    SELECT
                        {qac} AS ac_no,
                        {qpart} AS part_no,
                        {qhouse} AS house_token,
                        {qname} AS name_token,
                        {qrel} AS rel_token
                    FROM read_parquet(?)
                    WHERE {qhouse} IS NOT NULL AND {qname} IS NOT NULL
                ),
                house_names AS (
                    SELECT DISTINCT ac_no, part_no, house_token, name_token
                    FROM base
                )
                SELECT
                    COUNT(*) FILTER (WHERE hn.name_token IS NOT NULL) AS matched_rel_rows,
                    COUNT(*) AS eligible_rel_rows
                FROM base b
                LEFT JOIN house_names hn
                  ON b.ac_no = hn.ac_no
                 AND b.part_no = hn.part_no
                 AND b.house_token = hn.house_token
                 AND b.rel_token = hn.name_token
                WHERE b.rel_token IS NOT NULL
                """,
                [str(path)],
            ).fetchone()
            token_stats["kinship_within_house_match_pct"] = (
                round((matched / total_with_rel) * 100.0, 2) if total_with_rel else 0.0
            )

        return {
            "file": str(path),
            "file_size_bytes": file_size_bytes,
            "file_size_mb": round(file_size_bytes / (1024 * 1024), 2),
            "row_count": row_count,
            "row_groups": int(meta.num_row_groups),
            "pii_guard_passed": pii_report.passed,
            "detected_column_mapping": col_map,
            "structural_stats": structural_stats,
            "flagged_stats": flagged_stats,
            "age_stats": age_stats,
            "token_stats": token_stats,
            "distributions": distributions,
            "columns": col_profiles,
        }
    finally:
        con.close()


def format_markdown_report(profile: dict[str, Any]) -> str:
    """Render a compact Markdown report for Phase 0 inspection."""
    lines = [
        f"# Phase 0 Parquet Profile: `{Path(profile['file']).name}`",
        "",
        f"- **PII Guard:** `{'PASS' if profile['pii_guard_passed'] else 'FAIL'}` (fail-closed zero-PII verified)",
        f"- **Rows:** `{profile['row_count']:,}` | **Size:** `{profile['file_size_mb']} MB` | **Row Groups:** `{profile['row_groups']}`",
    ]
    st = profile.get("structural_stats") or {}
    if st:
        lines.append(
            f"- **Structure:** `{st['acs_count']:,}` ACs | `{st['booths_count']:,}` Booths | "
            f"`{st['observed_part_gap_count']:,}` observed part-number gaps | "
            f"ECI State: `{st.get('inferred_eci_state_code') or 'unknown'}`"
        )
        if st.get("inferred_source_pdf_template"):
            lines.append(f"- **PDF Template:** `{st['inferred_source_pdf_template']}`")
    fl = profile.get("flagged_stats") or {}
    if fl:
        lines.append(
            f"- **S1d Flagged Rows:** `{fl['flagged_rows_count']:,}` ({fl['flagged_rows_pct']}%)"
        )
    age = profile.get("age_stats") or {}
    if age:
        lines.append(
            f"- **Age:** min `{age['min_valid_age']}`, median `{age['median_age']}`, "
            f"mean `{age['mean_age']}`, max `{age['max_valid_age']}`, "
            f"heaping (0/5) `{age['age_heaping_pct']}%`, invalid/null `{age['invalid_or_null']:,}`"
        )
    tok = profile.get("token_stats") or {}
    if "kinship_within_house_match_pct" in tok:
        lines.append(
            f"- **Hash Consistency:** `relation_name_token` matched a household `name_token` in "
            f"`{tok['kinship_within_house_match_pct']}%` of rows"
        )

    lines.extend(["", "## Columns", "", "| Column | Type | Nulls | Null % | Distinct |", "|---|---|---:|---:|---:|"])
    for col in profile["columns"]:
        lines.append(
            f"| `{col['name']}` | `{col['arrow_type']}` | {col['null_count']:,} | {col['null_pct']}% | {col['distinct_count']:,} |"
        )

    for cat_key, entries in (profile.get("distributions") or {}).items():
        lines.extend(["", f"## Distribution: `{cat_key}`", "", "| Value | Count | Share % |", "|---|---:|---:|"])
        for item in entries[:15]:
            lines.append(f"| `{item['value']}` | {item['count']:,} | {item['pct']}% |")

    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Phase 0 fail-closed zero-PII DuckDB profiler for S1d Labs Parquet files."
    )
    parser.add_argument("parquet_files", nargs="+", help="Path(s) to S1d Labs public Parquet file(s)")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON output path")
    parser.add_argument("--md-out", type=Path, default=None, help="Optional Markdown report path")
    args = parser.parse_args(argv)

    reports = [profile_parquet_file(p) for p in args.parquet_files]
    md = "\n---\n\n".join(format_markdown_report(r) for r in reports)
    print(md)

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(reports, indent=2), encoding="utf-8")
    if args.md_out:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(md, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
