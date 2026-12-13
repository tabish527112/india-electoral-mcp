# Phase 0 Specification: `<150 MB` Zero-PII Booth/AC/State Parquet Cube Schema (`v1.0.0-rc1`)

> **Status:** Empirically calibrated on real S1d Labs Parquet (`S24` Uttar Pradesh AC-1 Behat, `2024-ge-final`, `382,355` rows, `397` booths, `7.64 MB`, SHA-256 `73bd2fe7...ad0d3be`) | **Backlog:** `AI-013` (Option A)

## 1. Empirical Ground-Truth Findings from Real S1d Labs Parquet (`2026-12-13`)

Inspecting real S1d Labs output (`data.parquet`, 26 columns, `parquet-cpp-arrow 22.0.0`) uncovered seven concrete findings that shaped schema `v1.0.0-rc1`:

1. **All Hashed Tokens Are `int64` + `epic_token` Exists:** `epic_token`, `name_token`, `relation_name_token`, `house_token`, and `status_epic_token` are 64-bit signed integers. `epic_token` is `99.87%` unique (`381,869 / 382,355`) vs `name_token` (`58,017` distinct due to common Indian names) — making `epic_token` far superior for duplicate detection and cross-roll tracking. Kinship hash consistency was confirmed live (`32.74%` of rows matched a household `name_token` via `relation_name_token`).
2. **Exact ECI PDF Provenance Lives Inside `source`:** All `397 / 397` booths matched a single exact template (`2024-FC-EROLLGEN-S24-{ac}-FinalRoll-Revision2-HIN-{part}-WI.pdf`), enabling automatic extraction of official ECI state code (`S24`), `roll_id` (`2024-ge-final`), and `source_pdf_template` into `state_roll_manifest.parquet`.
3. **`epic_series` Has Two Zero-PII Formats:** `modern` 3-letter series (`TQO`, `DXD`, `80.9%`) and `old` 9-char State/District/AC prefixes (`UP/##/###`, `18.2%`, **0** full EPICs across `378,827` non-null rows). `pii_guard.py` permits both prefixes while continuing to hard-reject any full modern (`^[A-Z]{3}[0-9]{7}$`) or full legacy (`^[A-Z]{2}/[0-9]{2}/[0-9]{3}/[0-9]{5,7}$`) EPIC.
4. **Real ECI `status_code` Values Distinguish Supplement Modifications (`#`, `#2`) from Deletions:** Confirmed deletions use supplement-suffixed codes (`E`/`E2`, `S`/`S2`/`SS`, `R`/`R2`, `M`/`M*`, `Q`/`Q2` — `6,999` rows = `1.83%`), while `#`/`#2` (`3,973` rows) are **modified active** entries and numeric codes (`7`/`5`/`2`/`1`, `320` rows) are tracked separately in `status_other_code`.
5. **Per-Row `flagged_fields: list<string>` Eliminates ~71–80% of Crowded-House False Positives:** `59,243` rows (`15.49%`) carry parser/OCR flags (`house_no`: `34,601`, `name`: `22,636`, `age`: `13,279`). Out of `107` crowded `house_token`s (`>=40` voters across `70` booths), **only `21` houses across `20` booths** had zero `house_no` OCR flags. Materializing `crowded_house_40plus_unflagged_count` prevents false civic accusations caused by unparsed house numbers collapsing to a single hash.
6. **`section` / `section_no` Are >99% Null in UP 2024:** Confirming our decision to exclude raw `section` text from output cubes.
7. **Proven `<150 MB` Pan-India Size Budget:**
   - Raw `7.64 MB` (`382,355` rows) compressed **203x** into a `37.6 KB` `booth_cube.parquet` (`397` booths) + `9.9 KB` `ac_cube.parquet`.
   - On `10,000` independent real-distribution booths (zero verbatim block copies), ZSTD-9 `v1.0.0-rc1` (`46` columns, human-readable `uint32`/`float32`, materialized `eci_pdf_ref`) measures **`23.55 B/row` → `95.82 MB` projected for 4.0M pan-India booth-rolls** (including `6 MB` AC/State/Manifest overhead — **`54.18 MB` under the `<150 MB` ceiling**).

## 2. Cube Artifacts & Verified Byte Budget

| Artifact | Granularity | Est. Full-India Rows | Projected ZSTD-9 Size | Primary Consumers |
|---|---|---:|---:|---|
| `state_roll_manifest.parquet` | State × Roll | ~157 | `< 200 KB` | Provenance, SHA-256 audit, `source_pdf_template`, ECI PDF URL expansion |
| `state_cube.parquet` | State × Roll | ~180 | `< 200 KB` | National scorecard, missing-parts transparency |
| `ac_cube.parquet` | AC × Roll | ~20,000 | `< 3 MB` | `get_constituency_summary`, `compare_demographics` |
| `booth_cube.parquet` | Booth × Roll | ~3.5M–4.0M | **`~90 MB`** (`23.55 B/row`) | `get_booth_demographics`, `find_roll_anomalies`, Web Atlas |
| **Combined Total** | **All 4 Cubes** | **~4.02M** | **`~96 MB` (`< 150 MB`)** | Cloudflare R2 / HuggingFace zero-egress CDN |

## 3. Canonical Schemas (`v1.0.0-rc1`)

### 3.1 `booth_cube.parquet` (46 columns)
- **Keys & First-Class Provenance (7):** `state_code`, `roll_id`, `ac_no` (`uint16`), `part_no` (`uint16`), `data_quality_tier` (`verified|note|preliminary`), `missing_parts_count` (`uint32`), `eci_pdf_ref`
- **Volume, Modifications & Confirmed Deletions (11):** `electors_total`, `electors_active`, `electors_modified` (`#`/`#2`), `electors_deleted_total`, `deleted_dead_e` (`E*`), `deleted_shifted_s` (`S*`/`SS`), `deleted_repeated_r` (`R*`), `deleted_missing_m` (`M*`), `deleted_not_eligible_q` (`Q*`), `deleted_other`, `status_other_code` (all `uint32`)
- **Gender (4):** `gender_male`, `gender_female`, `gender_other`, `gender_unknown` (`uint32`)
- **Age Pyramid & OCR Diagnostics (9):** `age_18_25`, `age_26_35`, `age_36_45`, `age_46_59`, `age_60_plus`, `age_invalid_or_null` (`uint32`), `mean_age`, `median_age`, `age_heaping_pct` (`float32`, nullable)
- **Household, OCR-Flag Separation & EPIC Dedup (11):** `distinct_houses`, `mean_household_size`, `max_household_size`, `crowded_house_40plus_count`, `crowded_house_40plus_unflagged_count`, `crowded_house_100plus_count`, `single_voter_house_count`, `flagged_rows_count`, `flagged_house_rows_count`, `distinct_epic_tokens`, `within_booth_dup_epic_tokens`
- **EPIC Prefix Diversity (4):** `distinct_epic_series`, `top_epic_series`, `top_epic_series_share_pct`, `legacy_epic_share_pct`

### 3.2 `ac_cube.parquet` (36 columns), `state_cube.parquet` (35 columns) & `state_roll_manifest.parquet` (16 columns)
- Rollups preserving every provenance column (`data_quality_tier`, `missing_parts_count`, `observed_part_gap_count`, `eci_pdf_ref`) plus `flagged_rows_count`, `crowded_house_40plus_booths`, `crowded_house_40plus_unflagged_booths`, `high_deletion_25pct_booths`, and `source_pdf_template`.

## 4. Remaining Lock Step Before `v1.0.0` Final
- [x] Validate schema, `epic_series` formats, `status_code`, `flagged_fields`, `source` PDF template, and `<150 MB` ZSTD-9 compression on real UP `2024-ge-final` data (`S24` AC-1).
- [ ] Spot-check **1 non-Hindi / SIR 2026 Draft or Final state file** (e.g., Delhi, Karnataka, or Bihar SIR 2026) directly from `labs.s1d.me` to confirm `deleted_in_final`, `from_draft`, `status_epic_token`, and SIR-specific `status_code` values before tagging `v1.0.0`.
