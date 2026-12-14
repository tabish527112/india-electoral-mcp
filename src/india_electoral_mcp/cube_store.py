"""Read-only DuckDB query engine over zero-PII <150 MB Booth/AC/State Parquet Cubes.

Supports:
- Flat per-run cubes (`<dir>/booth_cube.parquet`), Hive/state-partitioned layouts
  (`**/booth_cube/state_code=S24/<roll_id>.parquet`), and mixed multi-roll directories
  with strict state partition pruning.
- Fail-closed recursive zero-PII input inspection across ALL tool arguments (never
  echoing sensitive caller inputs in responses or error messages).
- First-class provenance (`data_quality_tier`, `missing_parts_count`,
  `observed_part_gap_count`, `eci_pdf_ref`, `source_pdf_filename`, `eci_download_url`).
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import duckdb

from india_electoral_mcp.pii_guard import FULL_EPIC_RE, INDIAN_MOBILE_RE
from india_electoral_mcp.reference_data import (
    NON_GOVT_DISCLAIMER,
    resolve_ac_number,
    resolve_state,
)
from india_electoral_mcp.schema_contract import (
    OFFICIAL_ECI_SEARCH_URL,
    OFFICIAL_ECI_VOTERS_PORTAL_URL,
    SCHEMA_VERSION,
)

AADHAAR_12_DIGIT_RE = re.compile(r"\b[2-9][0-9]{3}[\s-]?[0-9]{4}[\s-]?[0-9]{4}\b")
INLINE_FULL_EPIC_RE = re.compile(
    r"\b(?:[A-Z]{3}[0-9]{7}|[A-Z]{2}/[0-9]{2}/[0-9]{2,3}/[0-9]{5,7})\b"
)
INLINE_MOBILE_RE = re.compile(
    r"(?<!\d)(?:\+91[\s-]?|91[\s-]?)?[6-9][0-9]{4}[\s-]?[0-9]{5}(?!\d)"
)
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
PERSONAL_ADDRESS_HINT_RE = re.compile(
    r"(?:\b(?:s/o|w/o|d/o|c/o|h\.?\s*no\.?|house\s+no\.?)\b)", re.IGNORECASE
)
STATE_PARTITION_DIR_RE = re.compile(r"^state_code=([SU][0-9]{2})$", re.IGNORECASE)

ANOMALY_METRICS: frozenset[str] = frozenset(
    {
        "deletion_rate_pct",
        "crowded_house_unflagged",
        "dup_epic_tokens",
        "female_ratio_low",
        "youth_share_low",
        "age_heaping_high",
    }
)

COMPARE_ALLOWED_METRICS: frozenset[str] = frozenset(
    {
        "electors_total",
        "electors_active",
        "electors_deleted_total",
        "deletion_rate_pct",
        "female_per_1000_male",
        "median_age",
        "mean_age",
        "youth_18_25_pct",
        "senior_60_plus_pct",
        "mean_household_size",
        "crowded_house_40plus_unflagged_count",
        "flagged_rows_pct",
        "legacy_epic_share_pct",
    }
)


def _iter_leaf_values(value: Any):
    """Yield every scalar leaf from nested lists, tuples, sets, or dicts."""
    if value is None:
        return
    if isinstance(value, dict):
        for k, v in value.items():
            yield from _iter_leaf_values(k)
            yield from _iter_leaf_values(v)
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_leaf_values(item)
    else:
        yield value


def _zero_pii_refusal_payload() -> dict[str, Any]:
    return {
        "error_code": "ZERO_PII_POLICY",
        "message": (
            "india-electoral-mcp operates strictly on zero-PII booth/AC/state aggregates "
            "and cannot search individuals by name, house number, EPIC, mobile, email, or Aadhaar."
        ),
        "official_self_check": {
            "web": OFFICIAL_ECI_SEARCH_URL,
            "sms": "ECI <YOUR_EPIC_NO> to 1950",
            "helpline": "1950",
        },
        "suggested_tool": "get_citizen_action_guide",
        "guardrails": {
            "non_government_disclaimer": NON_GOVT_DISCLAIMER,
            "zero_pii_guarantee": True,
        },
    }


def check_query_for_pii(*values: Any) -> dict[str, Any] | None:
    """Fail-closed recursive check rejecting EPIC, mobile, Aadhaar, email, or personal address strings.

    Never echoes the caller's sensitive input back in the response.
    """
    for val in _iter_leaf_values(values):
        text = str(val).strip()
        if not text:
            continue
        upper = text.upper()
        if (
            FULL_EPIC_RE.match(upper)
            or INLINE_FULL_EPIC_RE.search(upper)
            or INDIAN_MOBILE_RE.match(text)
            or INLINE_MOBILE_RE.search(text)
            or AADHAAR_12_DIGIT_RE.search(text)
            or EMAIL_RE.search(text)
            or PERSONAL_ADDRESS_HINT_RE.search(text)
        ):
            return _zero_pii_refusal_payload()
    return None


def _expand_source_pdf(template: str | None, ac_no: int, part_no: int | None = None) -> str | None:
    if not template:
        return None
    out = template.replace("{ac}", str(int(ac_no)))
    if part_no is not None:
        out = out.replace("{part}", str(int(part_no)))
    return out


def _expand_eci_download_url(
    template: str | None, state_code: str, ac_no: int, part_no: int | None = None
) -> str:
    if not template:
        return OFFICIAL_ECI_VOTERS_PORTAL_URL
    out = template.replace("{state_code}", state_code).replace("{ac_no}", str(int(ac_no)))
    if part_no is not None:
        out = out.replace("{part_no}", str(int(part_no)))
    else:
        out = out.replace("&partNo={part_no}", "").replace("{part_no}", "")
    return out


class CubeStore:
    """Read-only DuckDB query engine over zero-PII Booth/AC/State Parquet Cubes."""

    def __init__(
        self,
        cube_dir: str | Path | None = None,
        *,
        cube_base_url: str | None = None,
        cache_dir: str | Path | None = None,
        remote_cache: Any | None = None,
    ) -> None:
        from india_electoral_mcp.cube_cache import RemoteCubeCache

        env_dir = os.environ.get("INDIA_ELECTORAL_CUBE_DIR")
        env_url = os.environ.get("INDIA_ELECTORAL_CUBE_BASE_URL")

        if remote_cache is not None:
            self.remote_cache: RemoteCubeCache | None = remote_cache
            self.cube_dir = Path(cube_dir) if cube_dir is not None else self.remote_cache.local_dir
        elif cube_dir is not None:
            self.remote_cache = None
            self.cube_dir = Path(cube_dir)
        elif cube_base_url:
            self.remote_cache = RemoteCubeCache(cube_base_url, cache_dir=cache_dir)
            self.cube_dir = self.remote_cache.local_dir
        elif env_dir:
            self.remote_cache = None
            self.cube_dir = Path(env_dir)
        elif env_url:
            self.remote_cache = RemoteCubeCache(env_url, cache_dir=cache_dir)
            self.cube_dir = self.remote_cache.local_dir
        else:
            self.remote_cache = None
            self.cube_dir = Path.cwd() / "data" / "cubes"

    def _discover_files(self, filename: str) -> list[str]:
        """Find all matching Parquet files (flat, nested, or lazy-fetched remote core cubes)."""
        if self.remote_cache is not None:
            from india_electoral_mcp.cube_cache import CORE_CUBE_SCHEMAS

            if filename in CORE_CUBE_SCHEMAS:
                self.remote_cache.ensure_core_cubes()
        if not self.cube_dir.exists():
            return []
        return sorted(
            str(p)
            for p in self.cube_dir.rglob(filename)
            if p.is_file() and not p.name.startswith(".")
        )

    def _discover_booth_files(self, state_code: str | None = None) -> list[str]:
        """Discover booth_cube Parquet files across flat, nested, state-partitioned, and remote cache layouts.

        Correctly handles mixed layouts, skips hidden temp dotfiles, and prunes other-state
        `state_code=<OTHER>` partitions without silently dropping nested roll partitions.
        """
        if self.remote_cache is not None and state_code:
            self.remote_cache.ensure_state_booth_cubes(state_code)
        if not self.cube_dir.exists():
            return []
        target_state = state_code.strip().upper() if state_code else None
        matched: set[str] = set()

        for p in self.cube_dir.rglob("*.parquet"):
            if not p.is_file() or p.name.startswith("."):
                continue
            rel_parts = p.relative_to(self.cube_dir).parts
            # Check if file resides inside a `booth_cube/state_code=<CODE>/` partition anywhere in tree
            part_state: str | None = None
            for idx, part_name in enumerate(rel_parts[:-1]):
                m = STATE_PARTITION_DIR_RE.match(part_name)
                if m and idx > 0 and rel_parts[idx - 1] == "booth_cube":
                    part_state = m.group(1).upper()
                    break

            if part_state is not None:
                if target_state is None or part_state == target_state:
                    matched.add(str(p))
            elif p.name == "booth_cube.parquet":
                # Flat unpartitioned booth_cube.parquet (not inside any other state_code= dir)
                if not any(STATE_PARTITION_DIR_RE.match(seg) for seg in rel_parts[:-1]):
                    matched.add(str(p))

        return sorted(matched)

    def _query_parquet(self, files: list[str], sql: str, params: list[Any]) -> list[dict[str, Any]]:
        if not files:
            return []
        con = duckdb.connect(":memory:")
        try:
            rel = con.execute(sql, [files, *params])
            cols = [d[0] for d in rel.description]
            return [dict(zip(cols, row)) for row in rel.fetchall()]
        finally:
            con.close()

    def _manifest_index(self) -> dict[tuple[str, str], dict[str, Any]]:
        files = self._discover_files("state_roll_manifest.parquet")
        rows = self._query_parquet(
            files,
            "SELECT * FROM read_parquet(?, union_by_name=true)",
            [],
        )
        return {(str(r["state_code"]).upper(), str(r["roll_id"]).lower()): r for r in rows}

    def list_catalog(self) -> dict[str, Any]:
        """Return manifest catalog of all loaded States/UTs & rolls (`electoral://catalog/states`)."""
        files = self._discover_files("state_roll_manifest.parquet")
        manifests = self._query_parquet(
            files,
            """
            SELECT
                state_code, state_name, roll_id, data_quality_tier, quality_note,
                missing_parts_count, observed_part_gap_count, source_row_count,
                source_pdf_template, source_file_sha256, schema_version, built_at_utc
            FROM read_parquet(?, union_by_name=true)
            ORDER BY state_code ASC, roll_id ASC
            """,
            [],
        )
        return {
            "schema_version": SCHEMA_VERSION,
            "cube_dir": str(self.cube_dir),
            "loaded_state_rolls_count": len(manifests),
            "state_rolls": manifests,
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
            },
        }

    def available_rolls_for_state(self, state_code: str) -> list[str]:
        manifests = self._manifest_index()
        st = state_code.strip().upper()
        return sorted({roll for (s, roll) in manifests if s == st})

    def get_constituency_summary(
        self,
        *,
        state: str,
        ac_no: int | None = None,
        ac_query: str | None = None,
        rolls: list[str] | None = None,
    ) -> dict[str, Any]:
        """Query AC-level demographics, deletions, OCR flags, and longitudinal deltas."""
        pii_refusal = check_query_for_pii(state, ac_no, ac_query, rolls)
        if pii_refusal:
            return pii_refusal

        st_info = resolve_state(state)
        resolved_ac, ac_name = resolve_ac_number(st_info.eci_code, ac_no=ac_no, ac_query=ac_query)

        ac_files = self._discover_files("ac_cube.parquet")
        if not ac_files:
            raise FileNotFoundError(
                f"No ac_cube.parquet files found under {self.cube_dir}. "
                f"Run iemcp-build-cubes or set INDIA_ELECTORAL_CUBE_DIR."
            )

        sql = """
        SELECT *
        FROM read_parquet(?, union_by_name=true)
        WHERE UPPER(state_code) = ? AND ac_no = ?
        ORDER BY roll_id ASC
        """
        rows = self._query_parquet(ac_files, sql, [st_info.eci_code, resolved_ac])
        if rolls:
            wanted = {r.strip().lower() for r in rolls}
            rows = [r for r in rows if str(r["roll_id"]).lower() in wanted]

        if not rows:
            return {
                "state_code": st_info.eci_code,
                "state_name": st_info.name,
                "ac_no": resolved_ac,
                "ac_name": ac_name,
                "rolls": [],
                "message": f"No AC cube rows loaded for {st_info.eci_code} AC {resolved_ac}.",
                "available_state_rolls": self.available_rolls_for_state(st_info.eci_code),
                "guardrails": {
                    "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                    "zero_pii_guarantee": True,
                },
            }

        manifests = self._manifest_index()
        formatted_rolls: list[dict[str, Any]] = []
        for r in rows:
            roll_id = str(r["roll_id"]).lower()
            m = manifests.get((st_info.eci_code, roll_id), {})
            total = int(r["electors_total"])
            flagged = int(r["flagged_rows_count"])
            formatted_rolls.append(
                {
                    "roll_id": roll_id,
                    "booths_count": int(r["booths_count"]),
                    "electors": {
                        "total": total,
                        "active": int(r["electors_active"]),
                        "modified_supplement": int(r["electors_modified"]),
                        "deleted_confirmed": int(r["electors_deleted_total"]),
                        "deletion_rate_pct": round(float(r["deletion_rate_pct"]), 2),
                        "status_other_code": int(r["status_other_code"]),
                        "deletion_breakdown": {
                            "dead_E": int(r["deleted_dead_e"]),
                            "shifted_S": int(r["deleted_shifted_s"]),
                            "repeated_R": int(r["deleted_repeated_r"]),
                            "missing_M": int(r["deleted_missing_m"]),
                            "not_eligible_Q": int(r["deleted_not_eligible_q"]),
                            "other": int(r["deleted_other"]),
                        },
                    },
                    "demographics": {
                        "gender_male": int(r["gender_male"]),
                        "gender_female": int(r["gender_female"]),
                        "gender_other": int(r["gender_other"]),
                        "gender_unknown": int(r["gender_unknown"]),
                        "female_per_1000_male": (
                            round(float(r["female_per_1000_male"]), 2)
                            if r["female_per_1000_male"] is not None
                            else None
                        ),
                        "age_bands": {
                            "18_25": int(r["age_18_25"]),
                            "26_35": int(r["age_26_35"]),
                            "36_45": int(r["age_36_45"]),
                            "46_59": int(r["age_46_59"]),
                            "60_plus": int(r["age_60_plus"]),
                            "invalid_or_null": int(r["age_invalid_or_null"]),
                        },
                    },
                    "integrity_signals": {
                        "distinct_houses_sum": int(r["distinct_houses_sum"]),
                        "flagged_rows_count": flagged,
                        "flagged_rows_pct": round((100.0 * flagged / total), 2) if total else 0.0,
                        "crowded_house_40plus_booths_raw": int(r["crowded_house_40plus_booths"]),
                        "crowded_house_40plus_booths_unflagged": int(
                            r["crowded_house_40plus_unflagged_booths"]
                        ),
                        "high_deletion_25pct_booths": int(r["high_deletion_25pct_booths"]),
                    },
                    "provenance": {
                        "data_quality_tier": str(r["data_quality_tier"]),
                        "quality_note": str(m.get("quality_note", "")),
                        "missing_parts_count": int(r["missing_parts_count"]),
                        "observed_part_gap_count": int(r["observed_part_gap_count"]),
                        "eci_pdf_ref": str(r["eci_pdf_ref"]),
                        "source_pdf_template": _expand_source_pdf(
                            m.get("source_pdf_template"), resolved_ac
                        )
                        or "",
                        "eci_download_url": _expand_eci_download_url(
                            m.get("eci_pdf_url_template"), st_info.eci_code, resolved_ac
                        ),
                        "eci_portal_url": str(m.get("eci_portal_url", OFFICIAL_ECI_VOTERS_PORTAL_URL)),
                        "schema_version": str(m.get("schema_version", SCHEMA_VERSION)),
                    },
                }
            )

        longitudinal_deltas: list[dict[str, Any]] = []
        for prev, curr in zip(formatted_rolls, formatted_rolls[1:]):
            p_tot = prev["electors"]["total"]
            c_tot = curr["electors"]["total"]
            net = c_tot - p_tot
            longitudinal_deltas.append(
                {
                    "from_roll": prev["roll_id"],
                    "to_roll": curr["roll_id"],
                    "electors_net_change": net,
                    "electors_pct_change": round((100.0 * net / p_tot), 2) if p_tot else None,
                    "booths_delta": curr["booths_count"] - prev["booths_count"],
                }
            )

        return {
            "state_code": st_info.eci_code,
            "state_name": st_info.name,
            "ac_no": resolved_ac,
            "ac_name": ac_name,
            "rolls": formatted_rolls,
            "longitudinal_deltas": longitudinal_deltas,
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
                "verification_note": "Cross-check any anomaly directly on the official ECI PDF before publication.",
            },
        }

    def get_booth_demographics(
        self,
        *,
        state: str,
        ac_no: int | None = None,
        ac_query: str | None = None,
        part_no: int,
        roll_id: str | None = None,
    ) -> dict[str, Any]:
        """Query granular booth-level demographics, household metrics, OCR flags & ECI PDF ref."""
        pii_refusal = check_query_for_pii(state, ac_no, ac_query, part_no, roll_id)
        if pii_refusal:
            return pii_refusal

        if not (1 <= int(part_no) <= 65535):
            raise ValueError("part_no must be an integer between 1 and 65535.")

        st_info = resolve_state(state)
        resolved_ac, ac_name = resolve_ac_number(st_info.eci_code, ac_no=ac_no, ac_query=ac_query)
        booth_files = self._discover_booth_files(st_info.eci_code)
        if not booth_files:
            raise FileNotFoundError(f"No booth_cube.parquet files found under {self.cube_dir}.")

        if roll_id:
            sql = """
            SELECT * FROM read_parquet(?, union_by_name=true)
            WHERE UPPER(state_code) = ? AND ac_no = ? AND part_no = ? AND LOWER(roll_id) = ?
            LIMIT 1
            """
            rows = self._query_parquet(
                booth_files, sql, [st_info.eci_code, resolved_ac, int(part_no), roll_id.strip().lower()]
            )
        else:
            sql = """
            SELECT * FROM read_parquet(?, union_by_name=true)
            WHERE UPPER(state_code) = ? AND ac_no = ? AND part_no = ?
            ORDER BY roll_id DESC
            LIMIT 1
            """
            rows = self._query_parquet(booth_files, sql, [st_info.eci_code, resolved_ac, int(part_no)])

        if not rows:
            return {
                "state_code": st_info.eci_code,
                "ac_no": resolved_ac,
                "ac_name": ac_name,
                "part_no": int(part_no),
                "found": False,
                "message": f"No booth row found for {st_info.eci_code} AC {resolved_ac} Part {int(part_no)}.",
                "guardrails": {
                    "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                    "zero_pii_guarantee": True,
                },
            }

        r = rows[0]
        actual_roll = str(r["roll_id"]).lower()
        m = self._manifest_index().get((st_info.eci_code, actual_roll), {})
        total = int(r["electors_total"])
        deleted = int(r["electors_deleted_total"])
        male = int(r["gender_male"])
        female = int(r["gender_female"])
        flagged = int(r["flagged_rows_count"])
        raw_crowd = int(r["crowded_house_40plus_count"])
        unflagged_crowd = int(r["crowded_house_40plus_unflagged_count"])
        ocr_only_crowd = max(raw_crowd - unflagged_crowd, 0)

        interp_warn = None
        if ocr_only_crowd > 0:
            interp_warn = (
                f"{ocr_only_crowd} of {raw_crowd} raw crowded houses (40+) involve OCR-flagged "
                f"house_no entries; {unflagged_crowd} crowded house(s) are unflagged and warrant "
                f"manual ECI PDF review."
            )

        return {
            "state_code": st_info.eci_code,
            "state_name": st_info.name,
            "ac_no": resolved_ac,
            "ac_name": ac_name,
            "part_no": int(r["part_no"]),
            "roll_id": actual_roll,
            "electors": {
                "total": total,
                "active": int(r["electors_active"]),
                "modified_supplement": int(r["electors_modified"]),
                "deleted_confirmed": deleted,
                "deletion_rate_pct": round((100.0 * deleted / total), 2) if total else 0.0,
                "status_other_code": int(r["status_other_code"]),
                "deletion_breakdown": {
                    "dead_E": int(r["deleted_dead_e"]),
                    "shifted_S": int(r["deleted_shifted_s"]),
                    "repeated_R": int(r["deleted_repeated_r"]),
                    "missing_M": int(r["deleted_missing_m"]),
                    "not_eligible_Q": int(r["deleted_not_eligible_q"]),
                    "other": int(r["deleted_other"]),
                },
            },
            "demographics": {
                "gender_male": male,
                "gender_female": female,
                "gender_other": int(r["gender_other"]),
                "gender_unknown": int(r["gender_unknown"]),
                "female_per_1000_male": round((1000.0 * female / male), 2) if male else None,
                "mean_age": round(float(r["mean_age"]), 2) if r["mean_age"] is not None else None,
                "median_age": round(float(r["median_age"]), 2) if r["median_age"] is not None else None,
                "age_heaping_pct": (
                    round(float(r["age_heaping_pct"]), 2) if r["age_heaping_pct"] is not None else None
                ),
                "age_bands": {
                    "18_25": int(r["age_18_25"]),
                    "26_35": int(r["age_26_35"]),
                    "36_45": int(r["age_36_45"]),
                    "46_59": int(r["age_46_59"]),
                    "60_plus": int(r["age_60_plus"]),
                    "invalid_or_null": int(r["age_invalid_or_null"]),
                },
            },
            "households_and_tokens": {
                "distinct_houses": int(r["distinct_houses"]),
                "mean_household_size": (
                    round(float(r["mean_household_size"]), 2)
                    if r["mean_household_size"] is not None
                    else None
                ),
                "max_household_size": int(r["max_household_size"]),
                "crowded_house_40plus_raw": raw_crowd,
                "crowded_house_40plus_unflagged": unflagged_crowd,
                "crowded_house_100plus_raw": int(r["crowded_house_100plus_count"]),
                "single_voter_house_count": int(r["single_voter_house_count"]),
                "distinct_epic_tokens": int(r["distinct_epic_tokens"]),
                "within_booth_dup_epic_tokens": int(r["within_booth_dup_epic_tokens"]),
                "distinct_epic_series": int(r["distinct_epic_series"]),
                "top_epic_series": r["top_epic_series"],
                "top_epic_series_share_pct": (
                    round(float(r["top_epic_series_share_pct"]), 2)
                    if r["top_epic_series_share_pct"] is not None
                    else None
                ),
                "legacy_epic_share_pct": (
                    round(float(r["legacy_epic_share_pct"]), 2)
                    if r["legacy_epic_share_pct"] is not None
                    else None
                ),
            },
            "ocr_quality": {
                "flagged_rows_count": flagged,
                "flagged_rows_pct": round((100.0 * flagged / total), 2) if total else 0.0,
                "flagged_house_rows_count": int(r["flagged_house_rows_count"]),
                "interpretation_warning": interp_warn,
            },
            "provenance": {
                "data_quality_tier": str(r["data_quality_tier"]),
                "quality_note": str(m.get("quality_note", "")),
                "missing_parts_count": int(r["missing_parts_count"]),
                "eci_pdf_ref": str(r["eci_pdf_ref"]),
                "source_pdf_filename": _expand_source_pdf(
                    m.get("source_pdf_template"), resolved_ac, int(r["part_no"])
                ),
                "eci_download_url": _expand_eci_download_url(
                    m.get("eci_pdf_url_template"), st_info.eci_code, resolved_ac, int(r["part_no"])
                ),
                "schema_version": str(m.get("schema_version", SCHEMA_VERSION)),
            },
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
            },
        }

    def find_roll_anomalies(
        self,
        *,
        state: str,
        metric: str,
        ac_no: int | None = None,
        ac_query: str | None = None,
        roll_id: str | None = None,
        threshold: float | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Rank outlier booths by vetted anomaly metrics with mandatory ECI PDF citations."""
        pii_refusal = check_query_for_pii(state, ac_no, ac_query, roll_id, metric)
        if pii_refusal:
            return pii_refusal

        metric_norm = metric.strip().lower()
        if metric_norm not in ANOMALY_METRICS:
            raise ValueError(f"Unsupported metric parameter. Choose from {sorted(ANOMALY_METRICS)}.")

        clamped_limit = max(1, min(int(limit), 50))
        st_info = resolve_state(state)
        resolved_ac: int | None = None
        if ac_no is not None or ac_query:
            resolved_ac, _ = resolve_ac_number(st_info.eci_code, ac_no=ac_no, ac_query=ac_query)

        booth_files = self._discover_booth_files(st_info.eci_code)
        if not booth_files:
            raise FileNotFoundError(f"No booth_cube.parquet files found under {self.cube_dir}.")

        metric_exprs: dict[str, tuple[str, str, str]] = {
            "deletion_rate_pct": (
                "ROUND(100.0 * electors_deleted_total / NULLIF(electors_total, 0), 2)",
                "DESC",
                ">=",
            ),
            "crowded_house_unflagged": (
                "CAST(crowded_house_40plus_unflagged_count AS DOUBLE)",
                "DESC",
                ">=",
            ),
            "dup_epic_tokens": (
                "CAST(within_booth_dup_epic_tokens AS DOUBLE)",
                "DESC",
                ">=",
            ),
            "female_ratio_low": (
                "ROUND(1000.0 * gender_female / NULLIF(gender_male, 0), 2)",
                "ASC",
                "<=",
            ),
            "youth_share_low": (
                "ROUND(100.0 * age_18_25 / NULLIF(electors_total, 0), 2)",
                "ASC",
                "<=",
            ),
            "age_heaping_high": (
                "CAST(age_heaping_pct AS DOUBLE)",
                "DESC",
                ">=",
            ),
        }
        expr, order_dir, cmp_op = metric_exprs[metric_norm]

        where_clauses = ["UPPER(state_code) = ?", "electors_total > 0"]
        params: list[Any] = [st_info.eci_code]
        if resolved_ac is not None:
            where_clauses.append("ac_no = ?")
            params.append(resolved_ac)
        if roll_id:
            where_clauses.append("LOWER(roll_id) = ?")
            params.append(roll_id.strip().lower())

        if threshold is not None:
            threshold_clause = f"WHERE metric_value IS NOT NULL AND metric_value {cmp_op} ?"
            params.append(float(threshold))
        else:
            threshold_clause = "WHERE metric_value IS NOT NULL"

        params.append(clamped_limit)

        sql = f"""
        WITH scored AS (
            SELECT
                state_code, roll_id, ac_no, part_no,
                {expr} AS metric_value,
                electors_total, electors_deleted_total, electors_modified,
                deleted_dead_e, deleted_shifted_s, deleted_repeated_r,
                crowded_house_40plus_count, crowded_house_40plus_unflagged_count,
                max_household_size, flagged_rows_count,
                data_quality_tier, missing_parts_count, eci_pdf_ref
            FROM read_parquet(?, union_by_name=true)
            WHERE {' AND '.join(where_clauses)}
        )
        SELECT * FROM scored
        {threshold_clause}
        ORDER BY metric_value {order_dir}, ac_no ASC, part_no ASC
        LIMIT ?
        """
        rows = self._query_parquet(booth_files, sql, params)
        manifests = self._manifest_index()

        results: list[dict[str, Any]] = []
        for idx, r in enumerate(rows, start=1):
            roll_val = str(r["roll_id"]).lower()
            m = manifests.get((st_info.eci_code, roll_val), {})
            results.append(
                {
                    "rank": idx,
                    "ac_no": int(r["ac_no"]),
                    "part_no": int(r["part_no"]),
                    "roll_id": roll_val,
                    "metric_value": round(float(r["metric_value"]), 2),
                    "electors_total": int(r["electors_total"]),
                    "electors_deleted_total": int(r["electors_deleted_total"]),
                    "deletion_breakdown": {
                        "dead_E": int(r["deleted_dead_e"]),
                        "shifted_S": int(r["deleted_shifted_s"]),
                        "repeated_R": int(r["deleted_repeated_r"]),
                    },
                    "electors_modified": int(r["electors_modified"]),
                    "crowded_house_40plus_raw": int(r["crowded_house_40plus_count"]),
                    "crowded_house_40plus_unflagged": int(r["crowded_house_40plus_unflagged_count"]),
                    "max_household_size": int(r["max_household_size"]),
                    "flagged_rows_count": int(r["flagged_rows_count"]),
                    "data_quality_tier": str(r["data_quality_tier"]),
                    "missing_parts_count": int(r["missing_parts_count"]),
                    "eci_pdf_ref": str(r["eci_pdf_ref"]),
                    "source_pdf_filename": _expand_source_pdf(
                        m.get("source_pdf_template"), int(r["ac_no"]), int(r["part_no"])
                    ),
                }
            )

        return {
            "query": {
                "state_code": st_info.eci_code,
                "ac_no": resolved_ac,
                "roll_id": roll_id.strip().lower() if roll_id else None,
                "metric": metric_norm,
                "threshold": threshold,
                "limit": clamped_limit,
            },
            "results_count": len(results),
            "results": results,
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
                "audit_caveat": (
                    "Statistical outliers are screening leads, not proof of irregularity. "
                    "Always inspect the cited official ECI PDF before publishing claims."
                ),
            },
        }

    def compare_demographics(
        self,
        *,
        targets: list[dict[str, Any]],
        roll_id: str | None = None,
        metrics: list[str] | None = None,
    ) -> dict[str, Any]:
        """Compare 2–10 ACs or polling booths side-by-side on zero-PII demographic metrics."""
        # Check ALL inputs upfront before any validation or error path (Critic P0-1)
        pii_refusal = check_query_for_pii(targets, roll_id, metrics)
        if pii_refusal:
            return pii_refusal

        if not targets or len(targets) < 2 or len(targets) > 10:
            raise ValueError("targets must contain between 2 and 10 target objects.")

        requested_metrics = (
            [m.strip().lower() for m in metrics]
            if metrics
            else [
                "electors_total",
                "deletion_rate_pct",
                "female_per_1000_male",
                "youth_18_25_pct",
                "senior_60_plus_pct",
                "flagged_rows_pct",
            ]
        )
        if any(m not in COMPARE_ALLOWED_METRICS for m in requested_metrics):
            raise ValueError(
                f"Unsupported metric(s) requested. Allowed: {sorted(COMPARE_ALLOWED_METRICS)}."
            )

        comparison: list[dict[str, Any]] = []
        for t in targets:
            st = str(t.get("state", ""))
            ac_no = t.get("ac_no")
            ac_query = t.get("ac_query")
            part_no = t.get("part_no")

            if part_no is not None:
                b = self.get_booth_demographics(
                    state=st,
                    ac_no=int(ac_no) if ac_no is not None else None,
                    ac_query=ac_query,
                    part_no=int(part_no),
                    roll_id=roll_id,
                )
                if b.get("error_code") == "ZERO_PII_POLICY":
                    return b
                if b.get("found") is False:
                    comparison.append(
                        {
                            "target": f"{b['state_code']}/AC{int(b['ac_no']):03d}/P{int(b['part_no']):04d}",
                            "found": False,
                        }
                    )
                    continue
                tot = b["electors"]["total"]
                age = b["demographics"]["age_bands"]
                pool: dict[str, Any] = {
                    "electors_total": tot,
                    "electors_active": b["electors"]["active"],
                    "electors_deleted_total": b["electors"]["deleted_confirmed"],
                    "deletion_rate_pct": b["electors"]["deletion_rate_pct"],
                    "female_per_1000_male": b["demographics"]["female_per_1000_male"],
                    "median_age": b["demographics"]["median_age"],
                    "mean_age": b["demographics"]["mean_age"],
                    "youth_18_25_pct": round(100.0 * age["18_25"] / tot, 2) if tot else None,
                    "senior_60_plus_pct": round(100.0 * age["60_plus"] / tot, 2) if tot else None,
                    "mean_household_size": b["households_and_tokens"]["mean_household_size"],
                    "crowded_house_40plus_unflagged_count": b["households_and_tokens"][
                        "crowded_house_40plus_unflagged"
                    ],
                    "flagged_rows_pct": b["ocr_quality"]["flagged_rows_pct"],
                    "legacy_epic_share_pct": b["households_and_tokens"]["legacy_epic_share_pct"],
                }
                entry: dict[str, Any] = {
                    "target": f"{b['state_code']}/AC{b['ac_no']:03d}/P{b['part_no']:04d}",
                    "roll_id": b["roll_id"],
                }
                for m_name in requested_metrics:
                    entry[m_name] = pool.get(m_name)
                entry["data_quality_tier"] = b["provenance"]["data_quality_tier"]
                entry["missing_parts_count"] = b["provenance"]["missing_parts_count"]
                entry["eci_pdf_ref"] = b["provenance"]["eci_pdf_ref"]
                entry["source_pdf_filename"] = b["provenance"]["source_pdf_filename"]
                comparison.append(entry)
            else:
                ac_res = self.get_constituency_summary(
                    state=st,
                    ac_no=int(ac_no) if ac_no is not None else None,
                    ac_query=ac_query,
                    rolls=[roll_id] if roll_id else None,
                )
                if ac_res.get("error_code") == "ZERO_PII_POLICY":
                    return ac_res
                if not ac_res.get("rolls"):
                    comparison.append(
                        {
                            "target": f"{ac_res['state_code']}/AC{int(ac_res['ac_no']):03d}",
                            "ac_name": ac_res.get("ac_name"),
                            "found": False,
                        }
                    )
                    continue
                r0 = ac_res["rolls"][-1]
                tot = r0["electors"]["total"]
                age = r0["demographics"]["age_bands"]
                pool = {
                    "electors_total": tot,
                    "electors_active": r0["electors"]["active"],
                    "electors_deleted_total": r0["electors"]["deleted_confirmed"],
                    "deletion_rate_pct": r0["electors"]["deletion_rate_pct"],
                    "female_per_1000_male": r0["demographics"]["female_per_1000_male"],
                    "median_age": None,
                    "mean_age": None,
                    "youth_18_25_pct": round(100.0 * age["18_25"] / tot, 2) if tot else None,
                    "senior_60_plus_pct": round(100.0 * age["60_plus"] / tot, 2) if tot else None,
                    "mean_household_size": (
                        round(tot / r0["integrity_signals"]["distinct_houses_sum"], 2)
                        if r0["integrity_signals"]["distinct_houses_sum"]
                        else None
                    ),
                    "crowded_house_40plus_unflagged_count": r0["integrity_signals"][
                        "crowded_house_40plus_booths_unflagged"
                    ],
                    "flagged_rows_pct": r0["integrity_signals"]["flagged_rows_pct"],
                    "legacy_epic_share_pct": None,
                }
                entry = {
                    "target": f"{ac_res['state_code']}/AC{ac_res['ac_no']:03d}",
                    "ac_name": ac_res.get("ac_name"),
                    "roll_id": r0["roll_id"],
                }
                for m_name in requested_metrics:
                    entry[m_name] = pool.get(m_name)
                entry["data_quality_tier"] = r0["provenance"]["data_quality_tier"]
                entry["missing_parts_count"] = r0["provenance"]["missing_parts_count"]
                entry["observed_part_gap_count"] = r0["provenance"]["observed_part_gap_count"]
                entry["eci_pdf_ref"] = r0["provenance"]["eci_pdf_ref"]
                comparison.append(entry)

        return {
            "roll_id_filter": roll_id.strip().lower() if roll_id else None,
            "metrics": requested_metrics,
            "comparison": comparison,
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
            },
        }
