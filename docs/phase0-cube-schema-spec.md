# Phase 0 Specification: `<150 MB` Zero-PII Booth/AC/State Parquet Cube Schema (`v0.1.0`)

> **Status:** Draft v0.1 ready for empirical lock against real S1d Labs state Parquet files | **Backlog:** `AI-013` (Option A)

## 1. Design Goals & Non-Negotiable Invariants

1. **Zero Centralized Voter PII (One-Way Door):**
   - Inputs must be S1d Labs' deterministically hashed public Parquet files (`name_token`, `relation_name_token`, `house_token`, 3-letter `epic_series`).
   - Fail-closed gate (`src/india_electoral_mcp/pii_guard.py`) hard-rejects any input containing forbidden PII columns (`name`, `epic_no`, `house_no`, `mobile`, etc.), full EPIC values (`^[A-Z]{3}[0-9]{7}$`), Indian mobile numbers, or plaintext multi-word/non-ASCII strings inside `*_token` columns.
   - Output cubes **never** contain individual rows, `serial_no`, `section` free text, or even hashed `name_token`/`house_token` values.
2. **First-Class Data-Quality & ECI PDF Provenance:**
   - S1d Labs discloses ~18% of rows sit in lists with caveats (`72` ready / `61` note / `24` to be improved) and `5,219+` missing ECI PDFs.
   - Every row in `booth_cube`, `ac_cube`, and `state_cube` carries non-null:
     - `data_quality_tier`: `'verified' | 'note' | 'preliminary'` (defaults to `'preliminary'` unless explicitly catalog-verified)
     - `missing_parts_count`: `uint32` count of declared missing ECI parts in scope
     - `eci_pdf_ref`: compact canonical ID (`<STATE>/<ROLL>/AC<NNN>/P<NNNN>`) resolved at query time through `state_roll_manifest.eci_pdf_url_template`
3. **`<150 MB` Pan-India Storage Ceiling:**
   - Avoids repeating 140-byte URLs across ~4M booth-roll rows (saving `~560 MB` raw before compression).
   - Uses bounded unsigned integers (`uint16`, `uint32`), `float32`, dictionary-encoded strings, sorted `(ac_no, part_no)` row order, and ZSTD level 9 (`data_page_version="2.0"`).

## 2. Cube Artifacts & Byte Budget

| Artifact | Granularity | Est. Full-India Rows | Target ZSTD-9 Size | Primary Consumers |
|---|---|---:|---:|---|
| `state_roll_manifest.parquet` | State × Roll | ~157 | `< 200 KB` | Provenance, SHA-256 audit, ECI PDF URL expansion |
| `state_cube.parquet` | State × Roll | ~180 | `< 200 KB` | National scorecard, missing-parts dashboard |
| `ac_cube.parquet` | AC × Roll | ~20,000 | `< 3 MB` | `get_constituency_summary`, `compare_demographics` |
| `booth_cube.parquet` | Booth × Roll | ~3.5M–4.0M | `~75–125 MB` | `get_booth_demographics`, `find_roll_anomalies`, Web Atlas |
| **Combined Total** | **All 4 Cubes** | **~4.02M** | **`< 150 MB`** | Cloudflare R2 / HuggingFace zero-egress CDN |

## 3. Canonical Schemas (`v0.1.0`)

### 3.1 `booth_cube.parquet` (40 columns)
- **Keys & Provenance (7):** `state_code` (`string`), `roll_id` (`string`), `ac_no` (`uint16`), `part_no` (`uint16`), `data_quality_tier` (`string`), `missing_parts_count` (`uint32`), `eci_pdf_ref` (`string`)
- **Volume & Deletion Status (9):** `electors_total`, `electors_active`, `electors_deleted_total`, `deleted_dead_e`, `deleted_shifted_s`, `deleted_repeated_r`, `deleted_missing_m`, `deleted_not_eligible_q`, `deleted_other` (all `uint32`)
- **Gender (4):** `gender_male`, `gender_female`, `gender_other`, `gender_unknown` (all `uint32`)
- **Age Pyramid & OCR Diagnostics (9):** `age_18_25`, `age_26_35`, `age_36_45`, `age_46_59`, `age_60_plus`, `age_invalid_or_null` (`uint32`), `mean_age`, `median_age`, `age_heaping_pct` (`float32`, nullable)
- **Household & Token Aggregates (8):** `distinct_houses` (`uint32`), `mean_household_size` (`float32`, nullable), `max_household_size` (`uint32`), `crowded_house_40plus_count` (`uint16`), `crowded_house_100plus_count` (`uint16`), `single_voter_house_count` (`uint32`), `distinct_name_tokens` (`uint32`), `within_booth_dup_name_tokens` (`uint32`)
- **EPIC Prefix Diversity (3):** `distinct_epic_series` (`uint16`), `top_epic_series` (`string`, nullable, max 5 chars), `top_epic_series_share_pct` (`float32`, nullable)

### 3.2 `ac_cube.parquet` (32 columns) & `state_cube.parquet` (31 columns)
- Pre-aggregated rollups from `booth_cube.parquet` adding `booths_count`, `observed_part_gap_count` (diagnostic `MAX(part_no) - COUNT(*)` per AC), `deletion_rate_pct`, `female_per_1000_male`, `crowded_house_40plus_booths`, and `high_deletion_25pct_booths`.

### 3.3 `state_roll_manifest.parquet` (15 columns)
- Stores `schema_version`, `state_code`, `state_name`, `roll_id`, `data_quality_tier`, `quality_note`, `missing_parts_count`, `observed_part_gap_count`, `source_file_name`, `source_file_sha256`, `source_row_count`, `s1d_release_version`, `eci_pdf_url_template`, `eci_portal_url`, `built_at_utc`.

## 4. Phase 0 Empirical Lock Checklist (Run on Real S1d Labs Parquet Files)

Before locking schema `v1.0.0`, run `iemcp-profile` + `iemcp-build-cubes` on 2–3 real state Parquet files (e.g. UP, Karnataka, Delhi) and verify:
- [ ] Exact column names, types, and whether `ac_no`/`part_no` live in columns or file paths
- [ ] All observed regional-script `gender` values mapped into `M`/`F`/`O`/`U` (`gender_unknown < 1%`)
- [ ] All observed `status_code` values mapped cleanly (`deleted_other < 0.5%` unless documented)
- [ ] `name_token` / `relation_name_token` / `house_token` hash format & within-house kinship match rate confirmed
- [ ] Exact `bytes_per_booth_row` on real state cubes confirms `projected_total_mb < 150.0`
- [ ] Decide whether `booth_diff_cube.parquet` (longitudinal cross-roll `retained_name_tokens` / `dropped_name_tokens` / `added_name_tokens`) fits inside the remaining `<150 MB` headroom
