# `india-electoral-mcp` — Full MCP Server Specification (`v1.0.0-draft`)

> **Status:** Design Spec for Review (Phase 1 Blueprint) | **Backlog:** `AI-013` (Option A)  
> **Data Backbone:** Zero-PII `<150 MB` ZSTD-9 Parquet Cubes (`v1.0.0-rc1`) distilled via DuckDB from S1d Labs' *The ECI Project* (`443.15 cr` hashed rows, 36 States/UTs, 5 revision rolls).  
> **Non-Government Disclaimer:** Independent open-source civic data server — **not** affiliated with the Election Commission of India (ECI). Never stores unredacted voter PII and never bypasses ECI CAPTCHAs.

---

## 1. What Use Cases Does `india-electoral-mcp` Serve?

India's last completed Population Census was **2011** (15 years stale), while **SIR 2026** and **SSR 2027** triggered tens of millions of roll deletions, notices, and restorations across ~10.5 lakh polling booths. Meanwhile, MoSPI launched an official `esankhyiki-mcp` for macro statistics, but **zero grounded Indian electoral/micro-demographic MCP servers exist**.

`india-electoral-mcp` turns `113.2 GB` of raw hashed Parquet into sub-250ms, LLM-native civic intelligence across **6 concrete use cases**:

| # | Use Case | Target Persona | Natural-Language Prompt to an AI Agent | Tools Invoked |
|---|---|---|---|---|
| **UC-1** | **Investigative Roll-Integrity & SIR Audit** | Data journalists, civic auditors, researchers | *"Find booths in UP AC-1 with genuine (unflagged) crowded houses >=40 or highest deletion rates, and give me the exact official ECI PDF filename to verify before publishing."* | `get_constituency_summary` → `find_roll_anomalies` → `get_booth_demographics` |
| **UC-2** | **Zero-PII Citizen Voter Protection & Action Guide** | Citizens, families, RWA/NGO volunteers | *"I vote at Part 119 in UP AC-1. Has my booth seen unusual deletions? When does SSR 2027 Claims & Objections close, and how do I check my family safely without giving you our names?"* | `get_booth_demographics` → `get_revision_calendar` → `get_citizen_action_guide` |
| **UC-3** | **Inter-Censal Micro-Demographic Profiling** | Urban planners, economists, policy analysts | *"Compare youth (`18–25`), senior (`60+`), and household-size distributions across these 4 Assembly Constituencies using the freshest adult population data."* | `compare_demographics` → `get_booth_demographics` |
| **UC-4** | **SVEEP Gender & Youth Inclusion Observatory** | ECI SVEEP partners, NGOs, gender researchers | *"Rank booths in AC-1 with the lowest female-to-male ratio or lowest 18–25 youth share so we can target voter enrolment drives."* | `find_roll_anomalies` (`female_ratio_low`, `youth_share_low`) |
| **UC-5** | **Site Selection & Municipal Demand Mapping** | Healthcare, Q-commerce, EV, municipal planners | *"Locate clusters of 60+ seniors (pharmacy/clinic demand) or single-voter households (co-living/Q-commerce) at polling-booth granularity — with zero personal data."* | `get_booth_demographics` + `find_roll_anomalies` |
| **UC-6** | **Multi-MCP Policy Synthesis** | AI power users (Antigravity, Claude, Cursor) | *"Combine MoSPI's `esankhyiki-mcp` district macro indicators with `india-electoral-mcp` booth-level adult demographics and `S`-code (Shifted) out-migration proxies."* | `compare_demographics` + `esankhyiki-mcp` |

---

## 2. Protocol, Transports & Non-Negotiable Guardrails

### 2.1 Transport & Hosting (`$0–$5/mo`)
- **MCP Protocol:** JSON-RPC 2.0 (`2025-03-26` / `2025-06-18` Streamable HTTP + `stdio`).
- **Tool Annotations (Every Tool):** `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: false`.
- **Local Transport (`stdio`):** `uvx india-electoral-mcp` (or `.venv/bin/india-electoral-mcp`) — DuckDB queries local cached `<150 MB` Parquet cubes (or lazy-fetched from R2/HuggingFace CDN) in `<50–250 ms`.
- **Remote Transport (`Streamable HTTP`):** Stateless `POST /mcp` endpoint reading immutable ZSTD Parquet cubes from zero-egress Cloudflare R2 / HuggingFace Datasets.

### 2.2 Mandatory Provenance & Zero-PII Envelope
**Every single tool response** includes a standardized `provenance` block and `guardrails` block:
1. **`data_quality_tier`:** `'verified' | 'note' | 'preliminary'` (never hides S1d Labs' ~18% flagged lists).
2. **`missing_parts_count` & `observed_part_gap_count`:** Prevents treating missing ECI PDFs as "voter drops."
3. **`eci_pdf_ref` + `source_pdf_filename` + `eci_portal_url`:** Expanded deterministically from `state_roll_manifest.source_pdf_template` (e.g., `2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-119-WI.pdf`) so every finding is 1-click verifiable on ECI's authoritative PDF.
4. **OCR Noise Transparency (`flagged_rows_count`, `crowded_house_40plus_unflagged_count`):** Clearly distinguishes genuine crowded-house anomalies from parser-flagged `house_no` noise (which caused `71.4%` of raw booth alerts in UP AC-1).
5. **Fail-Closed Zero-PII Refusal:** No tool accepts voter name, father/husband name, house number, full EPIC, phone, or Aadhaar. If a caller attempts individual lookup via free-text `ac_query` or `scenario`, the server rejects/routes to `get_citizen_action_guide` with official ECI URLs + `SMS ECI <EPIC> to 1950`.

---

## 3. Tool Catalog (6 Read-Only Tools) & Real Request / Response Examples

> All `S24` (Uttar Pradesh) AC-1 (Behat) `2024-ge-final` numbers below are **exact live outputs** computed from the real S1d Labs Parquet file (`382,355` rows, `397` booths).

---

### Tool 1: `get_revision_calendar`
**Purpose:** Returns live ECI revision schedules (`SIR 2026`, `SSR 2027`), active Claims & Objections deadlines, Form 9/10/11/ASDD status, and official state CEO/DEO portal URLs.

**Input Schema:**
```json
{
  "type": "object",
  "properties": {
    "state": {
      "type": "string",
      "description": "ECI state code (e.g. 'S24'), ISO-2 ('UP'), or state name ('Uttar Pradesh'). Omit for all-India summary."
    },
    "cycle": {
      "type": "string",
      "enum": ["sir_2026", "ssr_2027", "all"],
      "default": "all"
    }
  }
}
```

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "tools/call",
  "params": {
    "name": "get_revision_calendar",
    "arguments": {
      "state": "S24",
      "cycle": "ssr_2027"
    }
  }
}
```

**Actual Response:**
```json
{
  "state_code": "S24",
  "state_name": "Uttar Pradesh",
  "as_of_date": "2026-12-13",
  "active_windows": [
    {
      "cycle": "ssr_2027",
      "stage": "claims_and_objections_open",
      "draft_roll_published": "2026-11-17",
      "claims_objections_start": "2026-12-01",
      "claims_objections_end": "2026-12-31",
      "days_remaining": 18,
      "disposal_deadline": "2027-01-14",
      "final_roll_publication": "2027-01-20",
      "searchable_pdf_status": "Live on CEO UP portal (per ECI Oct 15, 2026 directive)"
    }
  ],
  "official_portals": {
    "eci_voter_search": "https://electoralsearch.eci.gov.in/",
    "eci_voters_service_portal": "https://voters.eci.gov.in/",
    "state_ceo_portal": "https://ceouttarpradesh.nic.in/",
    "sms_verification": "SMS 'ECI <YOUR_EPIC_NO>' to 1950",
    "helpline": "1950"
  },
  "available_cube_rolls": ["2024-ge-final"],
  "guardrails": {
    "non_government_disclaimer": "Independent civic project; verify deadlines on eci.gov.in / ceouttarpradesh.nic.in.",
    "zero_pii_guarantee": true
  }
}
```

---

### Tool 2: `get_constituency_summary`
**Purpose:** Returns AC-level elector totals, active vs modified (`#`/`#2`) vs confirmed deletions (`E/S/R/M/Q`), adult age pyramid, female-per-1000-male sex ratio, OCR flag rates, and longitudinal deltas across multiple rolls when loaded.

**Input Schema:**
```json
{
  "type": "object",
  "required": ["state", "ac_no"],
  "properties": {
    "state": { "type": "string", "description": "ECI code ('S24'), alias ('UP'), or state name." },
    "ac_no": { "type": "integer", "minimum": 1, "description": "Assembly Constituency number." },
    "rolls": {
      "type": "array",
      "items": { "type": "string" },
      "description": "Optional list of roll_ids (e.g. ['2024-ge-final', 'sir-2026-draft']). Defaults to all available rolls for this AC."
    }
  }
}
```

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 2,
  "method": "tools/call",
  "params": {
    "name": "get_constituency_summary",
    "arguments": {
      "state": "UP",
      "ac_no": 1,
      "rolls": ["2024-ge-final"]
    }
  }
}
```

**Actual Response *(Exact Live Numbers from Your `data.parquet`)*:**
```json
{
  "state_code": "S24",
  "state_name": "Uttar Pradesh",
  "ac_no": 1,
  "rolls": [
    {
      "roll_id": "2024-ge-final",
      "booths_count": 397,
      "electors": {
        "total": 382355,
        "active": 375356,
        "modified_supplement": 3973,
        "deleted_confirmed": 6999,
        "deletion_rate_pct": 1.83,
        "status_other_code": 320,
        "deletion_breakdown": {
          "dead_E": 4368,
          "shifted_S": 1634,
          "repeated_R": 984,
          "missing_M": 0,
          "not_eligible_Q": 13,
          "other": 0
        }
      },
      "demographics": {
        "gender_male": 200551,
        "gender_female": 181175,
        "gender_other": 11,
        "gender_unknown": 618,
        "female_per_1000_male": 903.39,
        "age_bands": {
          "18_25": 59064,
          "26_35": 110812,
          "36_45": 77296,
          "46_59": 83681,
          "60_plus": 50973,
          "invalid_or_null": 529
        }
      },
      "integrity_signals": {
        "distinct_houses_sum": 62727,
        "flagged_rows_count": 59243,
        "flagged_rows_pct": 15.49,
        "crowded_house_40plus_booths_raw": 70,
        "crowded_house_40plus_booths_unflagged": 20,
        "high_deletion_25pct_booths": 0
      },
      "provenance": {
        "data_quality_tier": "note",
        "quality_note": "S24 UP AC-1 Behat sample (2024-ge-final)",
        "missing_parts_count": 0,
        "observed_part_gap_count": 0,
        "eci_pdf_ref": "S24/2024-ge-final/AC001",
        "source_pdf_template": "2024-FC-EROLLGEN-S24-{ac}-FinalRoll-Revision2-HIN-{part}-WI.pdf",
        "eci_portal_url": "https://voters.eci.gov.in/",
        "schema_version": "1.0.0-rc1"
      }
    }
  ],
  "guardrails": {
    "zero_pii_guarantee": true,
    "verification_note": "Cross-check any anomaly directly on the official ECI PDF before publication."
  }
}
```

---

### Tool 3: `get_booth_demographics`
**Purpose:** Returns granular booth-level demographics, household-size distribution, OCR flag transparency, `epic_series` diversity, deletion breakdown, and the exact official ECI PDF filename for a polling booth (`state + ac_no + part_no`).

**Input Schema:**
```json
{
  "type": "object",
  "required": ["state", "ac_no", "part_no"],
  "properties": {
    "state": { "type": "string" },
    "ac_no": { "type": "integer", "minimum": 1 },
    "part_no": { "type": "integer", "minimum": 1 },
    "roll_id": { "type": "string", "description": "Optional; defaults to latest available roll." }
  }
}
```

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "tools/call",
  "params": {
    "name": "get_booth_demographics",
    "arguments": {
      "state": "S24",
      "ac_no": 1,
      "part_no": 384,
      "roll_id": "2024-ge-final"
    }
  }
}
```

**Actual Response *(Exact Live Numbers from Part 384 of Your `data.parquet`)*:**
```json
{
  "state_code": "S24",
  "ac_no": 1,
  "part_no": 384,
  "roll_id": "2024-ge-final",
  "electors": {
    "total": 1425,
    "active": 1406,
    "modified_supplement": 15,
    "deleted_confirmed": 19,
    "deletion_rate_pct": 1.33,
    "deletion_breakdown": { "dead_E": 8, "shifted_S": 9, "repeated_R": 2, "missing_M": 0, "not_eligible_Q": 0 }
  },
  "demographics": {
    "gender_male": 735,
    "gender_female": 686,
    "gender_other": 0,
    "gender_unknown": 4,
    "female_per_1000_male": 933.33,
    "mean_age": 43.33,
    "median_age": 41.0,
    "age_heaping_pct": 17.59,
    "age_bands": { "18_25": 145, "26_35": 338, "36_45": 372, "46_59": 348, "60_plus": 218, "invalid_or_null": 4 }
  },
  "households_and_tokens": {
    "distinct_houses": 242,
    "mean_household_size": 5.31,
    "max_household_size": 122,
    "crowded_house_40plus_raw": 3,
    "crowded_house_40plus_unflagged": 1,
    "crowded_house_100plus_raw": 1,
    "single_voter_house_count": 88,
    "distinct_epic_tokens": 1425,
    "within_booth_dup_epic_tokens": 0,
    "distinct_epic_series": 11,
    "top_epic_series": "TQO",
    "top_epic_series_share_pct": 60.25,
    "legacy_epic_share_pct": 7.16
  },
  "ocr_quality": {
    "flagged_rows_count": 354,
    "flagged_rows_pct": 24.84,
    "flagged_house_rows_count": 145,
    "interpretation_warning": "2 of 3 raw crowded houses (40+) involve OCR-flagged house_no entries; 1 crowded house is unflagged and warrants manual ECI PDF review."
  },
  "provenance": {
    "data_quality_tier": "note",
    "missing_parts_count": 0,
    "eci_pdf_ref": "S24/2024-ge-final/AC001/P0384",
    "source_pdf_filename": "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-384-WI.pdf",
    "eci_download_url": "https://voters.eci.gov.in/download-eroll?stateCode=S24&acNo=1&partNo=384"
  },
  "guardrails": { "zero_pii_guarantee": true }
}
```

---

### Tool 4: `find_roll_anomalies`
**Purpose:** Ranks outlier booths within a state or AC across vetted anomaly metrics — **defaulting to OCR-clean signals** (e.g., `crowded_house_unflagged` rather than noisy raw house hashes) and always emitting exact ECI PDF filenames and `data_quality_tier`.

**Supported `metric` enum:**
- `deletion_rate_pct` — Highest confirmed deletion % (`E/S/R/M/Q`)
- `crowded_house_unflagged` — Most unflagged `>=40`-voter `house_token`s (kills OCR false positives)
- `dup_epic_tokens` — Highest `within_booth_dup_epic_tokens`
- `female_ratio_low` — Lowest `female_per_1000_male` (SVEEP inclusion targeting)
- `youth_share_low` — Lowest `18–25` share % (new-voter enrolment targeting)
- `age_heaping_high` — Highest 0/5 age-heaping % (roll data-quality audit)

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 4,
  "method": "tools/call",
  "params": {
    "name": "find_roll_anomalies",
    "arguments": {
      "state": "S24",
      "ac_no": 1,
      "roll_id": "2024-ge-final",
      "metric": "deletion_rate_pct",
      "threshold": 6.5,
      "limit": 3
    }
  }
}
```

**Actual Response *(Exact Live Top-3 Deletion Booths from Your `data.parquet`)*:**
```json
{
  "query": {
    "state_code": "S24",
    "ac_no": 1,
    "roll_id": "2024-ge-final",
    "metric": "deletion_rate_pct",
    "threshold": 6.5
  },
  "results": [
    {
      "rank": 1,
      "ac_no": 1,
      "part_no": 119,
      "metric_value": 7.83,
      "electors_total": 919,
      "electors_deleted_total": 72,
      "deletion_breakdown": { "dead_E": 34, "shifted_S": 30, "repeated_R": 8 },
      "electors_modified": 17,
      "flagged_rows_count": 239,
      "data_quality_tier": "note",
      "missing_parts_count": 0,
      "eci_pdf_ref": "S24/2024-ge-final/AC001/P0119",
      "source_pdf_filename": "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-119-WI.pdf"
    },
    {
      "rank": 2,
      "ac_no": 1,
      "part_no": 73,
      "metric_value": 7.36,
      "electors_total": 666,
      "electors_deleted_total": 49,
      "deletion_breakdown": { "dead_E": 33, "shifted_S": 14, "repeated_R": 2 },
      "electors_modified": 2,
      "flagged_rows_count": 108,
      "data_quality_tier": "note",
      "missing_parts_count": 0,
      "eci_pdf_ref": "S24/2024-ge-final/AC001/P0073",
      "source_pdf_filename": "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-73-WI.pdf"
    },
    {
      "rank": 3,
      "ac_no": 1,
      "part_no": 301,
      "metric_value": 6.80,
      "electors_total": 1205,
      "electors_deleted_total": 82,
      "deletion_breakdown": { "dead_E": 54, "shifted_S": 26, "repeated_R": 2 },
      "electors_modified": 8,
      "flagged_rows_count": 254,
      "data_quality_tier": "note",
      "missing_parts_count": 0,
      "eci_pdf_ref": "S24/2024-ge-final/AC001/P0301",
      "source_pdf_filename": "2024-FC-EROLLGEN-S24-1-FinalRoll-Revision2-HIN-301-WI.pdf"
    }
  ],
  "guardrails": {
    "zero_pii_guarantee": true,
    "audit_caveat": "Statistical outliers are screening leads, not proof of irregularity. Always inspect the cited official ECI PDF."
  }
}
```

---

### Tool 5: `compare_demographics`
**Purpose:** Side-by-side demographic & integrity comparison across 2–10 Assembly Constituencies (or across booths within an AC), ideal for inter-censal research and composing with MoSPI `esankhyiki-mcp`.

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 5,
  "method": "tools/call",
  "params": {
    "name": "compare_demographics",
    "arguments": {
      "targets": [
        { "state": "S24", "ac_no": 1, "part_no": 51 },
        { "state": "S24", "ac_no": 1, "part_no": 384 }
      ],
      "roll_id": "2024-ge-final",
      "metrics": ["electors_total", "female_per_1000_male", "median_age", "youth_18_25_pct", "senior_60_plus_pct", "mean_household_size", "legacy_epic_share_pct"]
    }
  }
}
```

**Actual Response *(Exact Live Comparison: Part 51 vs Part 384 in Your `data.parquet`)*:**
```json
{
  "roll_id": "2024-ge-final",
  "comparison": [
    {
      "target": "S24/AC001/P0051",
      "electors_total": 806,
      "female_per_1000_male": 918.85,
      "median_age": 33.0,
      "youth_18_25_pct": 23.82,
      "senior_60_plus_pct": 9.55,
      "mean_household_size": 13.35,
      "legacy_epic_share_pct": 13.77,
      "data_quality_tier": "note",
      "missing_parts_count": 0,
      "eci_pdf_ref": "S24/2024-ge-final/AC001/P0051"
    },
    {
      "target": "S24/AC001/P0384",
      "electors_total": 1425,
      "female_per_1000_male": 933.33,
      "median_age": 41.0,
      "youth_18_25_pct": 10.18,
      "senior_60_plus_pct": 15.30,
      "mean_household_size": 5.31,
      "legacy_epic_share_pct": 7.16,
      "data_quality_tier": "note",
      "missing_parts_count": 0,
      "eci_pdf_ref": "S24/2024-ge-final/AC001/P0384"
    }
  ],
  "deltas_summary": {
    "median_age_gap_years": 8.0,
    "youth_share_gap_pct_pts": 13.64,
    "senior_share_gap_pct_pts": -5.75
  },
  "guardrails": { "zero_pii_guarantee": true }
}
```
*(Notice how sharply this surfaces real micro-demographic contrast inside a single AC: Part 51 is a much younger, large-joint-household booth with `23.8%` youth aged `18–25` and median age `33`, while Part 384 has `15.3%` seniors `60+` and median age `41`!)*

---

### Tool 6: `get_citizen_action_guide`
**Purpose:** Returns official, CAPTCHA-compliant, zero-PII self-check instructions, exact `1950` SMS syntax, required ECI Forms (`Form 6`, `6A`, `7`, `8`), and hearing/document checklists for a citizen's scenario.

**Supported `scenario` enum:**
- `verify_name` — Check if you/your family are on the current roll (zero CAPTCHA bypass!)
- `dropped_from_draft_asdd` — Name missing from Draft Roll / ASDD list → Form 6 + declaration
- `no_mapping_or_discrepancy_notice` — Received ERO No-Mapping / Logical Discrepancy hearing notice
- `form7_objection_against_me` — Third-party Form 7 deletion objection / Form 10 list
- `residence_shift_or_correction` — Migrant shift or spelling/age/relation fix → Form 8
- `first_time_voter_18` — Youth turning 18 (quarterly qualifying dates: Jan 1 / Apr 1 / Jul 1 / Oct 1)

**Actual Request:**
```json
{
  "jsonrpc": "2.0",
  "id": 6,
  "method": "tools/call",
  "params": {
    "name": "get_citizen_action_guide",
    "arguments": {
      "state": "S24",
      "scenario": "dropped_from_draft_asdd",
      "language": "en"
    }
  }
}
```

**Actual Response:**
```json
{
  "state_code": "S24",
  "scenario": "dropped_from_draft_asdd",
  "steps": [
    {
      "step": 1,
      "title": "Verify live status via official ECI channels (no third-party PII sharing)",
      "options": [
        "Web: https://electoralsearch.eci.gov.in/ (search by EPIC, Details, or Mobile+OTP)",
        "Zero-CAPTCHA SMS: Send 'ECI <YOUR_EPIC_NO>' to 1950",
        "Official App / Helpline: ECINET app or call 1950"
      ]
    },
    {
      "step": 2,
      "title": "Check whether your booth appears in the ASDD / Deleted list",
      "action": "Download your Part's searchable Draft Roll / Supplement PDF on https://ceouttarpradesh.nic.in/ or https://voters.eci.gov.in/download-eroll."
    },
    {
      "step": 3,
      "title": "File Form 6 (re-inclusion) or Form 8 (shift/correction) before the Claims & Objections deadline",
      "portal": "https://voters.eci.gov.in/",
      "required_documents": [
        "Proof of Date of Birth / Age (Birth certificate, Aadhaar, Passport, Class 10/12 marksheet)",
        "Proof of Ordinary Residence (Utility bill, Aadhaar, Bank/Post Office passbook, Rent agreement)",
        "Recent passport-size photograph + SIR/base-roll linkage details if requested by ERO"
      ],
      "ssr_2027_deadline_note": "UP SSR 2027 Claims & Objections window closes 2026-12-31 (Final Roll: 2027-01-20)."
    }
  ],
  "guardrails": {
    "non_government_disclaimer": "Independent civic guide; always submit forms only on official voters.eci.gov.in or via your BLO/ERO.",
    "zero_pii_guarantee": true,
    "never_share_pii_here": "Do not paste Aadhaar, EPIC numbers, or personal names into third-party AI tools."
  }
}
```

---

## 4. Zero-PII Refusal Contract (When Asked for Individual Voter Lookup)

If an LLM or user attempts to pass personal identifiers or asks *"Is Ramesh Kumar / EPIC TQO1234567 on the roll?"*, the server & Jetski skill **never** attempt name/EPIC matching and return a clean structured guidance response:
```json
{
  "error_code": "ZERO_PII_POLICY",
  "message": "india-electoral-mcp operates strictly on zero-PII booth/AC/state aggregates and cannot search individuals by name, house number, or EPIC.",
  "official_self_check": {
    "web": "https://electoralsearch.eci.gov.in/",
    "sms": "ECI <YOUR_EPIC_NO> to 1950",
    "helpline": "1950"
  },
  "suggested_tool": "get_citizen_action_guide"
}
```

---

## 5. MCP Resources & Antigravity / Jetski Civic Research Plugin

Alongside the 6 tools, `india-electoral-mcp` exposes **3 read-only MCP Resources** so agents can inspect catalog coverage before querying:
- `electoral://catalog/states` — Live manifest of loaded States/UTs, available `roll_id`s, `data_quality_tier`, `missing_parts_count`, and cube SHA-256 checksums.
- `electoral://schema/v1` — Machine-readable `BOOTH_CUBE_SCHEMA` / `AC_CUBE_SCHEMA` / `STATE_CUBE_SCHEMA` column definitions & `status_code` legend (`E/S/R/M/Q` vs `#/#2` modified).
- `electoral://calendar/india` — Structured JSON of all 36 States/UTs' active SIR 2026 / SSR 2027 revision dates and CEO URLs.

And the companion **Antigravity / Jetski Plugin** (`plugin/india-electoral-analyst/`) bundles:
1. `.mcp.json` wired to `india-electoral-mcp` (`stdio` via `uvx` or Streamable HTTP).
2. `skills/india-electoral-analyst/SKILL.md` encoding mandatory **ECI PDF Citation Verification** (refuses to frame raw OCR flags as irregularities without citing `crowded_house_40plus_unflagged_count`, `data_quality_tier`, and `source_pdf_filename`).
3. Two reusable workflow prompts: `/audit-constituency` (SIR/SSR anomaly triage report) and `/booth-demographic-brief` (micro-demographic brief composable with MoSPI `esankhyiki-mcp`).
