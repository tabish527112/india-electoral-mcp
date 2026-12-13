"""Fail-closed zero-PII guardrails for electoral roll inputs and output cubes.

Design invariant (One-Way Door):
- Never ingest unredacted voter names, relative names, house numbers, full EPICs,
  addresses, phone numbers, emails, or Aadhaar IDs.
- Only accept deterministically hashed public Parquet files (S1d Labs public
  release with `epic_token`, `name_token`, `relation_name_token`, `house_token`,
  and prefix-only `epic_series`: modern 3-letter `TQO` or legacy 9-char `UP/01/001`).
- Never emit even hashed individual tokens, row serials, or PDF page/box locators
  into output cubes.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

import duckdb
import pyarrow.parquet as pq

# Exact normalized column names that indicate unredacted personal identifiers.
FORBIDDEN_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "name",
        "voter_name",
        "elector_name",
        "full_name",
        "first_name",
        "last_name",
        "middle_name",
        "relative_name",
        "relation_name",
        "father_name",
        "husband_name",
        "mother_name",
        "guardian_name",
        "epic",
        "epic_no",
        "epic_number",
        "voter_id",
        "idcard_no",
        "id_card_no",
        "house_no",
        "house_number",
        "house_addr",
        "address",
        "street",
        "mobile",
        "mobile_no",
        "phone",
        "phone_no",
        "email",
        "aadhaar",
        "aadhar",
        "uid",
    }
)

# Output cubes must NEVER contain even hashed individual-level tokens or row locators.
FORBIDDEN_OUTPUT_CUBE_COLUMNS: frozenset[str] = FORBIDDEN_PII_COLUMNS | frozenset(
    {
        "epic_token",
        "epic_hash",
        "status_epic_token",
        "name_token",
        "name_hash",
        "relation_name_token",
        "relation_name_hash",
        "house_token",
        "house_hash",
        "serial_no",
        "sl_no",
        "page",
        "box",
        "section",
        "section_name",
    }
)

# Token columns expected to contain opaque deterministic hashes (int64 or ASCII hash string).
HASH_TOKEN_COLUMN_HINTS: frozenset[str] = frozenset(
    {
        "epic_token",
        "epic_hash",
        "status_epic_token",
        "name_token",
        "name_hash",
        "relation_name_token",
        "relation_name_hash",
        "house_token",
        "house_hash",
    }
)

# Full Indian EPIC formats (MUST NEVER appear in public inputs):
# - Modern: 3 letters + 7 digits (e.g. ABC1234567)
# - Legacy: State(2)/Dist(2)/AC(3)/Serial(6) (e.g. UP/01/001/123456)
FULL_EPIC_RE = re.compile(
    r"^(?:[A-Z]{3}[0-9]{7}|[A-Z]{2}/[0-9]{2}/[0-9]{3}/[0-9]{5,7})$"
)
# Safe EPIC series prefixes (zero individual voter serial digits):
# - Modern: 2–5 alphanumeric prefix (typically 3 uppercase letters, e.g. TQO, DXD)
# - Legacy: State(2)/Dist(2)/AC(3) prefix (e.g. UP/01/001)
SAFE_EPIC_SERIES_RE = re.compile(
    r"^(?:[A-Z0-9]{2,5}|[A-Z]{2}/[0-9]{2}/[0-9]{2,3})$"
)
# Indian 10-digit mobile number pattern.
INDIAN_MOBILE_RE = re.compile(r"^(?:\+91|91)?[6-9][0-9]{9}$")
# Plaintext multi-word personal name or address indicators inside supposed string hash tokens.
WHITESPACE_RE = re.compile(r"\s")
NON_ASCII_RE = re.compile(r"[^\x20-\x7E]")
PLAINTEXT_ADDR_RE = re.compile(
    r"(?:flat|house|h\.no|d\.no|ward|street|lane|road|s/o|w/o|d/o|c/o)", re.IGNORECASE
)


class PIIGuardViolation(RuntimeError):
    """Raised when an input Parquet file or output cube fails zero-PII guardrails."""


@dataclass(frozen=True)
class PIIGuardReport:
    """Audit result returned when a file passes zero-PII verification."""

    path: str
    passed: bool
    checked_columns: tuple[str, ...]
    sampled_rows: int
    warnings: tuple[str, ...] = field(default_factory=tuple)
    violations: tuple[str, ...] = field(default_factory=tuple)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _normalize_col(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


def inspect_input_parquet_for_pii(
    parquet_path: str | Path,
    *,
    sample_size: int = 1000,
    con: duckdb.DuckDBPyConnection | None = None,
) -> PIIGuardReport:
    """Fail-closed inspection of an input Parquet file before profiling or aggregation.

    Checks:
    1. Rejects any column whose normalized name matches `FORBIDDEN_PII_COLUMNS`.
    2. Rejects `epic_series` columns containing full modern/legacy EPIC numbers
       or values failing `SAFE_EPIC_SERIES_RE` (>5% rate).
    3. Rejects string-typed `*_token` / `*_hash` columns containing whitespace,
       non-ASCII scripts, plaintext address markers, or full EPICs.
       (64-bit integer tokens like S1d Labs' `int64` `name_token`/`epic_token` pass cleanly.)
    4. Scans sampled values of all other string columns for full EPICs or Indian
       10-digit mobile numbers (>1% hit rate) to catch renamed PII columns.
    """
    path = Path(parquet_path)
    if not path.is_file():
        raise FileNotFoundError(f"Input Parquet file not found: {path}")

    pf = pq.ParquetFile(path)
    schema = pf.schema_arrow
    col_names = tuple(schema.names)
    violations: list[str] = []
    warnings: list[str] = []

    # 1. Column-name check
    for raw_col in col_names:
        norm = _normalize_col(raw_col)
        if norm in FORBIDDEN_PII_COLUMNS:
            violations.append(
                f"Forbidden unredacted PII column name detected: '{raw_col}' (normalized: '{norm}')"
            )

    if violations:
        raise PIIGuardViolation(
            f"FAIL-CLOSED PII GUARD rejected {path}: " + "; ".join(violations)
        )

    # 2. Value-level sampling check via DuckDB
    owned_con = con is None
    conn = duckdb.connect(":memory:") if owned_con else con
    try:
        string_cols = [
            f.name
            for f in schema
            if str(f.type) in ("string", "large_string", "utf8", "large_utf8")
            or str(f.type).startswith("dictionary<values=string")
        ]
        sampled_rows = 0
        if string_cols:
            select_expr = ", ".join(_quote_ident(c) for c in string_cols)
            rows = conn.execute(
                f"SELECT {select_expr} FROM read_parquet(?) LIMIT ?",
                [str(path), int(sample_size)],
            ).fetchall()
            sampled_rows = len(rows)

            for idx, col in enumerate(string_cols):
                norm = _normalize_col(col)
                values = [
                    str(r[idx]).strip()
                    for r in rows
                    if r[idx] is not None and str(r[idx]).strip() != ""
                ]
                if not values:
                    continue

                n = len(values)

                # Check epic_series specifically (allows modern 3-char & legacy ST/DD/AAA prefixes)
                if norm in ("epic_series", "epic_prefix"):
                    full_epic_hits = sum(1 for v in values if FULL_EPIC_RE.match(v.upper()))
                    unsafe_hits = sum(1 for v in values if not SAFE_EPIC_SERIES_RE.match(v.upper()))
                    if full_epic_hits > 0:
                        violations.append(
                            f"Column '{col}' contains {full_epic_hits}/{n} full EPIC numbers "
                            f"(expected prefix-only epic_series)"
                        )
                    elif unsafe_hits / n > 0.05:
                        violations.append(
                            f"Column '{col}' has {unsafe_hits}/{n} values failing safe prefix format "
                            f"(expected modern 3-letter or legacy ST/DD/AAA prefix)"
                        )
                    continue

                # Check string-typed hash/token columns
                if norm in HASH_TOKEN_COLUMN_HINTS or norm.endswith(("_token", "_hash")):
                    ws_hits = sum(1 for v in values if WHITESPACE_RE.search(v))
                    non_ascii_hits = sum(1 for v in values if NON_ASCII_RE.search(v))
                    addr_hits = sum(1 for v in values if PLAINTEXT_ADDR_RE.search(v))
                    epic_hits = sum(1 for v in values if FULL_EPIC_RE.match(v.upper()))
                    if ws_hits / n > 0.02:
                        violations.append(
                            f"Hash column '{col}' contains whitespace in {ws_hits}/{n} sampled rows "
                            f"(looks like plaintext names/addresses, not opaque hashes)"
                        )
                    if non_ascii_hits / n > 0.02:
                        violations.append(
                            f"Hash column '{col}' contains non-ASCII text in {non_ascii_hits}/{n} sampled rows "
                            f"(looks like unredacted regional-script PII)"
                        )
                    if addr_hits / n > 0.05:
                        violations.append(
                            f"Hash column '{col}' matches plaintext address markers in {addr_hits}/{n} rows"
                        )
                    if epic_hits > 0:
                        violations.append(
                            f"Hash column '{col}' contains {epic_hits}/{n} full EPIC numbers"
                        )
                    continue

                # Generic scan across all other string columns for renamed EPIC/mobile columns
                full_epic_hits = sum(1 for v in values if FULL_EPIC_RE.match(v.upper()))
                mobile_hits = sum(1 for v in values if INDIAN_MOBILE_RE.match(v))
                if full_epic_hits / n > 0.01:
                    violations.append(
                        f"Column '{col}' contains full EPIC patterns in {full_epic_hits}/{n} sampled rows"
                    )
                if mobile_hits / n > 0.01:
                    violations.append(
                        f"Column '{col}' contains 10-digit Indian mobile numbers in {mobile_hits}/{n} sampled rows"
                    )
    finally:
        if owned_con:
            conn.close()

    if violations:
        raise PIIGuardViolation(
            f"FAIL-CLOSED PII GUARD rejected {path}: " + "; ".join(violations)
        )

    return PIIGuardReport(
        path=str(path),
        passed=True,
        checked_columns=col_names,
        sampled_rows=sampled_rows,
        warnings=tuple(warnings),
        violations=(),
    )


def verify_output_cube_zero_pii(
    parquet_path: str | Path,
    allowed_columns: Iterable[str],
) -> PIIGuardReport:
    """Verify an emitted Parquet cube contains ONLY whitelisted aggregate columns."""
    path = Path(parquet_path)
    if not path.is_file():
        raise FileNotFoundError(f"Output cube Parquet file not found: {path}")

    pf = pq.ParquetFile(path)
    actual_cols = tuple(pf.schema_arrow.names)
    allowed_set = set(allowed_columns)
    violations: list[str] = []

    for col in actual_cols:
        norm = _normalize_col(col)
        if norm in FORBIDDEN_OUTPUT_CUBE_COLUMNS:
            violations.append(f"Forbidden individual/PII/token column in output cube: '{col}'")
        if col not in allowed_set:
            violations.append(f"Unexpected non-whitelisted column in output cube: '{col}'")

    if violations:
        raise PIIGuardViolation(
            f"FAIL-CLOSED OUTPUT CUBE GUARD rejected {path}: " + "; ".join(violations)
        )

    return PIIGuardReport(
        path=str(path),
        passed=True,
        checked_columns=actual_cols,
        sampled_rows=pf.metadata.num_rows,
    )
