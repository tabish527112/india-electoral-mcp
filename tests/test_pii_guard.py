"""Negative-fixture and positive tests for fail-closed zero-PII guardrails."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from india_electoral_mcp.pii_guard import (
    PIIGuardViolation,
    inspect_input_parquet_for_pii,
    verify_output_cube_zero_pii,
)


def _write_parquet(path: Path, data: dict[str, list]) -> Path:
    table = pa.table(data)
    pq.write_table(table, path)
    return path


def test_accepts_clean_s1d_real_schema_with_int64_tokens_and_legacy_epic_series(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "clean_s1d_real.parquet",
        {
            "roll": ["2024-ge-final", "2024-ge-final"],
            "ac": [1, 1],
            "part": [1, 1],
            "serial_no": [1, 2],
            "source": [
                "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-1-WI.pdf",
                "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-1-WI.pdf",
            ],
            "epic_token": [1111111111111111, 2222222222222222],
            "epic_format": ["modern", "old"],
            "epic_series": ["TQO", "UP/01/001"],
            "name_token": [3333333333333333, 4444444444444444],
            "relation_type": ["पिता", "पति"],
            "relation_name_token": [5555555555555555, 3333333333333333],
            "house_token": [9999999999999999, 9999999999999999],
            "age": [42, 38],
            "gender": ["M", "F"],
            "status_code": [None, "S2"],
        },
    )
    report = inspect_input_parquet_for_pii(p)
    assert report.passed is True
    assert report.sampled_rows == 2


@pytest.mark.parametrize("bad_col", ["voter_name", "epic_no", "house_number", "mobile", "aadhaar"])
def test_rejects_forbidden_pii_column_names(tmp_path: Path, bad_col: str) -> None:
    p = _write_parquet(
        tmp_path / f"bad_{bad_col}.parquet",
        {
            "ac": [1],
            "part": [1],
            bad_col: ["dummy"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="Forbidden unredacted PII column"):
        inspect_input_parquet_for_pii(p)


@pytest.mark.parametrize("full_epic", ["UPX1234567", "UP/01/001/123456"])
def test_rejects_full_modern_or_legacy_epic_inside_epic_series(tmp_path: Path, full_epic: str) -> None:
    p = _write_parquet(
        tmp_path / "full_epic.parquet",
        {
            "ac": [1, 1],
            "part": [1, 1],
            "epic_series": [full_epic, full_epic],
        },
    )
    with pytest.raises(PIIGuardViolation, match="full EPIC"):
        inspect_input_parquet_for_pii(p)


def test_rejects_plaintext_names_inside_name_token(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "plaintext_token.parquet",
        {
            "ac": [1, 1, 1],
            "part": [1, 1, 1],
            "name_token": ["Ramesh Kumar", "Sunita Devi", "Mohd Imran"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="whitespace"):
        inspect_input_parquet_for_pii(p)


def test_rejects_devanagari_plaintext_inside_relation_token(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "devanagari_token.parquet",
        {
            "ac": [1, 1],
            "part": [1, 1],
            "relation_name_token": ["रामेश्वर", "सुनीता"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="non-ASCII"):
        inspect_input_parquet_for_pii(p)


def test_rejects_renamed_column_containing_indian_mobile_numbers(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "sneaky_mobile.parquet",
        {
            "ac": [1, 1],
            "part": [1, 1],
            "misc_notes": ["9876543210", "9123456789"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="mobile numbers"):
        inspect_input_parquet_for_pii(p)


@pytest.mark.parametrize("leaked_col", ["epic_token", "name_token", "house_token", "serial_no", "page", "box"])
def test_output_cube_guard_blocks_hashed_tokens_and_row_locators(tmp_path: Path, leaked_col: str) -> None:
    p = _write_parquet(
        tmp_path / f"leaked_{leaked_col}.parquet",
        {
            "state_code": ["S24"],
            leaked_col: [12345],
        },
    )
    with pytest.raises(PIIGuardViolation, match="Forbidden individual/PII/token column"):
        verify_output_cube_zero_pii(p, allowed_columns=["state_code", leaked_col])
