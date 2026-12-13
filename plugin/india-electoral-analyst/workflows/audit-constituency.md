# Workflow: `/audit-constituency`

Run a grounded, zero-PII SIR/SSR roll-integrity screening brief for any Indian Assembly Constituency.

## Steps
1. Read resource `electoral://catalog/states` to verify which rolls are loaded for the target state.
2. Call `get_constituency_summary(state=..., ac_no=... | ac_query=...)`.
3. Call `find_roll_anomalies` twice:
   - `metric="deletion_rate_pct"` (`limit=5`)
   - `metric="crowded_house_unflagged"` (`limit=5`)
4. For the top 2 outlier booths, call `get_booth_demographics` to pull `ocr_quality` warnings and exact `source_pdf_filename`.
5. Emit a Markdown verification table listing: `Part #`, `Electors`, `Confirmed Deletions (E/S/R/M/Q)`, `Unflagged Crowded 40+`, `Flagged Rows %`, `data_quality_tier`, `missing_parts_count`, and exact `source_pdf_filename` / `eci_pdf_ref`.
