"""Canonical <150 MB Parquet Cube schema contracts and provenance invariants.

Every emitted cube (`state_cube`, `ac_cube`, `booth_cube`) enforces:
- Zero individual voter PII or hashed tokens.
- First-class provenance on every row:
  * `data_quality_tier`: 'verified' | 'note' | 'preliminary'
  * `missing_parts_count`: non-negative integer count of missing ECI parts in scope
  * `eci_pdf_ref`: compact canonical reference expanded via `state_roll_manifest.eci_pdf_url_template`
- Compact integer/float32/dictionary-encoded types to keep pan-India ZSTD cubes <150 MB.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA_VERSION = "0.1.0"

DATA_QUALITY_TIERS: tuple[str, ...] = ("verified", "note", "preliminary")

CANONICAL_ROLL_CYCLES: tuple[str, ...] = (
    "ls_2024",
    "rev_2025_draft",
    "rev_2025_final",
    "sir_2026_draft",
    "sir_2026_final",
    "draft_2027",
)

# Pan-India storage budget ceiling (150 MiB across all cubes combined).
PAN_INDIA_BUDGET_BYTES = 150 * 1024 * 1024
# Conservative full-India estimate: ~10.5L booths x ~3.8 average released snapshots = 4.0M booth-roll rows.
DEFAULT_PAN_INDIA_BOOTH_ROLL_TARGET = 4_000_000

OFFICIAL_ECI_SEARCH_URL = "https://electoralsearch.eci.gov.in/"
OFFICIAL_ECI_VOTERS_PORTAL_URL = "https://voters.eci.gov.in/"

STATE_ROLL_MANIFEST_SCHEMA = pa.schema(
    [
        pa.field("schema_version", pa.string(), nullable=False),
        pa.field("state_code", pa.string(), nullable=False),
        pa.field("state_name", pa.string(), nullable=False),
        pa.field("roll_id", pa.string(), nullable=False),
        pa.field("data_quality_tier", pa.string(), nullable=False),
        pa.field("quality_note", pa.string(), nullable=False),
        pa.field("missing_parts_count", pa.uint32(), nullable=False),
        pa.field("observed_part_gap_count", pa.uint32(), nullable=False),
        pa.field("source_file_name", pa.string(), nullable=False),
        pa.field("source_file_sha256", pa.string(), nullable=False),
        pa.field("source_row_count", pa.uint64(), nullable=False),
        pa.field("s1d_release_version", pa.string(), nullable=False),
        pa.field("eci_pdf_url_template", pa.string(), nullable=False),
        pa.field("eci_portal_url", pa.string(), nullable=False),
        pa.field("built_at_utc", pa.string(), nullable=False),
    ]
)

BOOTH_CUBE_SCHEMA = pa.schema(
    [
        # Keys & first-class provenance
        pa.field("state_code", pa.string(), nullable=False),
        pa.field("roll_id", pa.string(), nullable=False),
        pa.field("ac_no", pa.uint16(), nullable=False),
        pa.field("part_no", pa.uint16(), nullable=False),
        pa.field("data_quality_tier", pa.string(), nullable=False),
        pa.field("missing_parts_count", pa.uint32(), nullable=False),
        pa.field("eci_pdf_ref", pa.string(), nullable=False),
        # Elector volume & deletion status codes (E/S/R/M/Q)
        pa.field("electors_total", pa.uint32(), nullable=False),
        pa.field("electors_active", pa.uint32(), nullable=False),
        pa.field("electors_deleted_total", pa.uint32(), nullable=False),
        pa.field("deleted_dead_e", pa.uint32(), nullable=False),
        pa.field("deleted_shifted_s", pa.uint32(), nullable=False),
        pa.field("deleted_repeated_r", pa.uint32(), nullable=False),
        pa.field("deleted_missing_m", pa.uint32(), nullable=False),
        pa.field("deleted_not_eligible_q", pa.uint32(), nullable=False),
        pa.field("deleted_other", pa.uint32(), nullable=False),
        # Gender demographics
        pa.field("gender_male", pa.uint32(), nullable=False),
        pa.field("gender_female", pa.uint32(), nullable=False),
        pa.field("gender_other", pa.uint32(), nullable=False),
        pa.field("gender_unknown", pa.uint32(), nullable=False),
        # Adult age pyramid & OCR/heaping diagnostics
        pa.field("age_18_25", pa.uint32(), nullable=False),
        pa.field("age_26_35", pa.uint32(), nullable=False),
        pa.field("age_36_45", pa.uint32(), nullable=False),
        pa.field("age_46_59", pa.uint32(), nullable=False),
        pa.field("age_60_plus", pa.uint32(), nullable=False),
        pa.field("age_invalid_or_null", pa.uint32(), nullable=False),
        pa.field("mean_age", pa.float32(), nullable=True),
        pa.field("median_age", pa.float32(), nullable=True),
        pa.field("age_heaping_pct", pa.float32(), nullable=True),
        # Household & token aggregates (zero raw tokens emitted)
        pa.field("distinct_houses", pa.uint32(), nullable=False),
        pa.field("mean_household_size", pa.float32(), nullable=True),
        pa.field("max_household_size", pa.uint32(), nullable=False),
        pa.field("crowded_house_40plus_count", pa.uint16(), nullable=False),
        pa.field("crowded_house_100plus_count", pa.uint16(), nullable=False),
        pa.field("single_voter_house_count", pa.uint32(), nullable=False),
        pa.field("distinct_name_tokens", pa.uint32(), nullable=False),
        pa.field("within_booth_dup_name_tokens", pa.uint32(), nullable=False),
        # EPIC series prefix diversity (3-char prefix only)
        pa.field("distinct_epic_series", pa.uint16(), nullable=False),
        pa.field("top_epic_series", pa.string(), nullable=True),
        pa.field("top_epic_series_share_pct", pa.float32(), nullable=True),
    ]
)

AC_CUBE_SCHEMA = pa.schema(
    [
        pa.field("state_code", pa.string(), nullable=False),
        pa.field("roll_id", pa.string(), nullable=False),
        pa.field("ac_no", pa.uint16(), nullable=False),
        pa.field("data_quality_tier", pa.string(), nullable=False),
        pa.field("missing_parts_count", pa.uint32(), nullable=False),
        pa.field("observed_part_gap_count", pa.uint32(), nullable=False),
        pa.field("eci_pdf_ref", pa.string(), nullable=False),
        pa.field("booths_count", pa.uint32(), nullable=False),
        pa.field("electors_total", pa.uint32(), nullable=False),
        pa.field("electors_active", pa.uint32(), nullable=False),
        pa.field("electors_deleted_total", pa.uint32(), nullable=False),
        pa.field("deletion_rate_pct", pa.float32(), nullable=False),
        pa.field("deleted_dead_e", pa.uint32(), nullable=False),
        pa.field("deleted_shifted_s", pa.uint32(), nullable=False),
        pa.field("deleted_repeated_r", pa.uint32(), nullable=False),
        pa.field("deleted_missing_m", pa.uint32(), nullable=False),
        pa.field("deleted_not_eligible_q", pa.uint32(), nullable=False),
        pa.field("deleted_other", pa.uint32(), nullable=False),
        pa.field("gender_male", pa.uint32(), nullable=False),
        pa.field("gender_female", pa.uint32(), nullable=False),
        pa.field("gender_other", pa.uint32(), nullable=False),
        pa.field("gender_unknown", pa.uint32(), nullable=False),
        pa.field("female_per_1000_male", pa.float32(), nullable=True),
        pa.field("age_18_25", pa.uint32(), nullable=False),
        pa.field("age_26_35", pa.uint32(), nullable=False),
        pa.field("age_36_45", pa.uint32(), nullable=False),
        pa.field("age_46_59", pa.uint32(), nullable=False),
        pa.field("age_60_plus", pa.uint32(), nullable=False),
        pa.field("age_invalid_or_null", pa.uint32(), nullable=False),
        pa.field("distinct_houses_sum", pa.uint32(), nullable=False),
        pa.field("crowded_house_40plus_booths", pa.uint32(), nullable=False),
        pa.field("high_deletion_25pct_booths", pa.uint32(), nullable=False),
    ]
)

STATE_CUBE_SCHEMA = pa.schema(
    [
        pa.field("state_code", pa.string(), nullable=False),
        pa.field("roll_id", pa.string(), nullable=False),
        pa.field("data_quality_tier", pa.string(), nullable=False),
        pa.field("missing_parts_count", pa.uint32(), nullable=False),
        pa.field("observed_part_gap_count", pa.uint32(), nullable=False),
        pa.field("eci_pdf_ref", pa.string(), nullable=False),
        pa.field("acs_count", pa.uint32(), nullable=False),
        pa.field("booths_count", pa.uint32(), nullable=False),
        pa.field("electors_total", pa.uint64(), nullable=False),
        pa.field("electors_active", pa.uint64(), nullable=False),
        pa.field("electors_deleted_total", pa.uint64(), nullable=False),
        pa.field("deletion_rate_pct", pa.float32(), nullable=False),
        pa.field("deleted_dead_e", pa.uint64(), nullable=False),
        pa.field("deleted_shifted_s", pa.uint64(), nullable=False),
        pa.field("deleted_repeated_r", pa.uint64(), nullable=False),
        pa.field("deleted_missing_m", pa.uint64(), nullable=False),
        pa.field("deleted_not_eligible_q", pa.uint64(), nullable=False),
        pa.field("deleted_other", pa.uint64(), nullable=False),
        pa.field("gender_male", pa.uint64(), nullable=False),
        pa.field("gender_female", pa.uint64(), nullable=False),
        pa.field("gender_other", pa.uint64(), nullable=False),
        pa.field("gender_unknown", pa.uint64(), nullable=False),
        pa.field("female_per_1000_male", pa.float32(), nullable=True),
        pa.field("age_18_25", pa.uint64(), nullable=False),
        pa.field("age_26_35", pa.uint64(), nullable=False),
        pa.field("age_36_45", pa.uint64(), nullable=False),
        pa.field("age_46_59", pa.uint64(), nullable=False),
        pa.field("age_60_plus", pa.uint64(), nullable=False),
        pa.field("age_invalid_or_null", pa.uint64(), nullable=False),
        pa.field("crowded_house_40plus_booths", pa.uint32(), nullable=False),
        pa.field("high_deletion_25pct_booths", pa.uint32(), nullable=False),
    ]
)


def validate_quality_tier(tier: str) -> str:
    """Validate and normalize `data_quality_tier`."""
    normalized = tier.strip().lower()
    if normalized not in DATA_QUALITY_TIERS:
        raise ValueError(
            f"Invalid data_quality_tier '{tier}'. Must be one of {DATA_QUALITY_TIERS}."
        )
    return normalized


def format_eci_pdf_ref(
    state_code: str,
    roll_id: str,
    ac_no: int | None = None,
    part_no: int | None = None,
) -> str:
    """Build a compact canonical ECI PDF reference code.

    Expanded at query time via `state_roll_manifest.eci_pdf_url_template`, avoiding
    5M repeated full URLs inside `booth_cube.parquet`.
    """
    st = state_code.strip().upper()
    rl = roll_id.strip().lower()
    if ac_no is None:
        return f"{st}/{rl}"
    if part_no is None:
        return f"{st}/{rl}/AC{int(ac_no):03d}"
    return f"{st}/{rl}/AC{int(ac_no):03d}/P{int(part_no):04d}"


def validate_parquet_schema(parquet_path: str | Path, expected_schema: pa.Schema) -> None:
    """Validate that a written Parquet file exactly matches the expected Arrow schema."""
    pf = pq.ParquetFile(parquet_path)
    actual = pf.schema_arrow
    if len(actual) != len(expected_schema):
        raise ValueError(
            f"Schema length mismatch in {parquet_path}: "
            f"actual={len(actual)} expected={len(expected_schema)}"
        )
    for exp_field in expected_schema:
        act_field = actual.field(exp_field.name)
        if act_field.type != exp_field.type:
            raise ValueError(
                f"Type mismatch for '{exp_field.name}' in {parquet_path}: "
                f"actual={act_field.type} expected={exp_field.type}"
            )
        if not exp_field.nullable:
            # Verify runtime non-null invariant via Arrow column null counts
            col = pf.read(columns=[exp_field.name]).column(0)
            if col.null_count > 0:
                raise ValueError(
                    f"Non-nullable column '{exp_field.name}' in {parquet_path} "
                    f"has {col.null_count} null values"
                )


@dataclass(frozen=True)
class SizeBudgetProjection:
    """Projected pan-India byte budget extrapolated from Phase 0 sample cubes."""

    sample_booth_rows: int
    sample_booth_bytes: int
    bytes_per_booth_row: float
    target_booth_rows: int
    projected_booth_bytes: int
    projected_total_mb: float
    within_150mb_budget: bool


def project_pan_india_size(
    sample_booth_rows: int,
    sample_booth_bytes: int,
    *,
    target_booth_rows: int = DEFAULT_PAN_INDIA_BOOTH_ROLL_TARGET,
    ac_and_state_overhead_bytes: int = 6 * 1024 * 1024,
) -> SizeBudgetProjection:
    """Extrapolate full pan-India cube size from a Phase 0 state sample."""
    if sample_booth_rows <= 0:
        raise ValueError("sample_booth_rows must be > 0")
    bpr = sample_booth_bytes / sample_booth_rows
    projected_booth = int(round(bpr * target_booth_rows))
    total_bytes = projected_booth + ac_and_state_overhead_bytes
    return SizeBudgetProjection(
        sample_booth_rows=sample_booth_rows,
        sample_booth_bytes=sample_booth_bytes,
        bytes_per_booth_row=round(bpr, 2),
        target_booth_rows=target_booth_rows,
        projected_booth_bytes=projected_booth,
        projected_total_mb=round(total_bytes / (1024 * 1024), 2),
        within_150mb_budget=total_bytes <= PAN_INDIA_BUDGET_BYTES,
    )
