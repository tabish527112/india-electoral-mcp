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


def test_accepts_clean_s1d_hashed_parquet(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "clean_s1d.parquet",
        {
            "ac_no": [173, 173],
            "part_no": [1, 1],
            "serial_no": [1, 2],
            "section": ["Sector 4", "Sector 4"],
            "name_token": ["a1b2c3d4e5f60718", "f6e5d4c3b2a19087"],
            "relation_type": ["पिता", "पति"],
            "relation_name_token": ["1122334455667788", "a1b2c3d4e5f60718"],
            "house_token": ["h9988776655443322", "h9988776655443322"],
            "age": [42, 38],
            "gender": ["M", "F"],
            "epic_series": ["UPX", "UPX"],
            "status_code": ["–", "S"],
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
            "ac_no": [1],
            "part_no": [1],
            bad_col: ["dummy"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="Forbidden unredacted PII column"):
        inspect_input_parquet_for_pii(p)


def test_rejects_full_epic_inside_epic_series(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "full_epic.parquet",
        {
            "ac_no": [1, 1],
            "part_no": [1, 1],
            "epic_series": ["UPX1234567", "UPX7654321"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="full EPIC"):
        inspect_input_parquet_for_pii(p)


def test_rejects_plaintext_names_inside_name_token(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "plaintext_token.parquet",
        {
            "ac_no": [1, 1, 1],
            "part_no": [1, 1, 1],
            "name_token": ["Ramesh Kumar", "Sunita Devi", "Mohd Imran"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="whitespace"):
        inspect_input_parquet_for_pii(p)


def test_rejects_devanagari_plaintext_inside_relation_token(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "devanagari_token.parquet",
        {
            "ac_no": [1, 1],
            "part_no": [1, 1],
            "relation_name_token": ["रामेश्वर", "सुनीता"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="non-ASCII"):
        inspect_input_parquet_for_pii(p)


def test_rejects_renamed_column_containing_indian_mobile_numbers(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "sneaky_mobile.parquet",
        {
            "ac_no": [1, 1],
            "part_no": [1, 1],
            "misc_notes": ["9876543210", "9123456789"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="mobile numbers"):
        inspect_input_parquet_for_pii(p)


def test_output_cube_guard_blocks_hashed_tokens_and_serial_no(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "leaked_cube.parquet",
        {
            "state_code": ["UP"],
            "name_token": ["a1b2c3d4e5f60718"],
        },
    )
    with pytest.raises(PIIGuardViolation, match="Forbidden individual/PII/token column"):
        verify_output_cube_zero_pii(p, allowed_columns=["state_code", "name_token"])
