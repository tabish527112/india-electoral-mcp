# Workflow: `/booth-demographic-brief`

Generate a zero-PII inter-censal adult demographic brief at Assembly Constituency and polling-booth resolution.

## Steps
1. Call `get_constituency_summary(state=..., ac_no=... | ac_query=...)` for adult age bands (`18–25`, `26–35`, `36–45`, `46–59`, `60+`) and `female_per_1000_male`.
2. Call `find_roll_anomalies` with `metric="female_ratio_low"` and `metric="youth_share_low"` (`limit=5`) to identify SVEEP outreach priorities.
3. Call `compare_demographics` across contrasting booths or neighboring ACs.
4. If MoSPI `esankhyiki-mcp` is available, juxtapose district macro indicators with these sub-ward electoral demographics, preserving full ECI provenance (`data_quality_tier`, `missing_parts_count`, `eci_pdf_ref`).
