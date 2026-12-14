"""Authoritative ECI state directory, AC name resolver, revision calendars & citizen guides.

All URLs point strictly to official ECI / State CEO public civic portals.
Zero voter PII is stored, requested, or echoed in error messages anywhere in this module.
"""

from __future__ import annotations

import functools
import importlib.resources
import json
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from india_electoral_mcp.schema_contract import (
    OFFICIAL_ECI_SEARCH_URL,
    OFFICIAL_ECI_VOTERS_PORTAL_URL,
)

NON_GOVT_DISCLAIMER = (
    "Independent open-source civic project — NOT affiliated with the Election Commission "
    "of India (ECI). Always verify individual status on electoralsearch.eci.gov.in, "
    "voters.eci.gov.in, ECINET, or via SMS 'ECI <EPIC>' to 1950."
)


@dataclass(frozen=True)
class StateInfo:
    eci_code: str
    iso_code: str
    name: str
    ceo_portal_url: str
    aliases: tuple[str, ...] = ()


# Complete 36 States & Union Territories mapped to official ECI state codes (S01–S29, U01–U09).
INDIA_STATES: tuple[StateInfo, ...] = (
    StateInfo("S01", "AP", "Andhra Pradesh", "https://ceoandhra.nic.in/"),
    StateInfo("S02", "AR", "Arunachal Pradesh", "https://ceoarunachal.nic.in/"),
    StateInfo("S03", "AS", "Assam", "https://ceoassam.nic.in/"),
    StateInfo("S04", "BR", "Bihar", "https://ceobihar.nic.in/"),
    StateInfo("S05", "GA", "Goa", "https://ceogoa.nic.in/"),
    StateInfo("S06", "GJ", "Gujarat", "https://ceo.gujarat.gov.in/"),
    StateInfo("S07", "HR", "Haryana", "https://ceoharyana.gov.in/"),
    StateInfo("S08", "HP", "Himachal Pradesh", "https://ceohimachal.gov.in/"),
    StateInfo("S10", "KA", "Karnataka", "https://ceo.karnataka.gov.in/"),
    StateInfo("S11", "KL", "Kerala", "https://www.ceo.kerala.gov.in/"),
    StateInfo("S12", "MP", "Madhya Pradesh", "https://ceomadhyapradesh.nic.in/"),
    StateInfo("S13", "MH", "Maharashtra", "https://ceo.maharashtra.gov.in/"),
    StateInfo("S14", "MN", "Manipur", "https://ceomanipur.nic.in/"),
    StateInfo("S15", "ML", "Meghalaya", "https://ceomeghalaya.nic.in/"),
    StateInfo("S16", "MZ", "Mizoram", "https://ceo.mizoram.gov.in/"),
    StateInfo("S17", "NL", "Nagaland", "https://ceo.nagaland.gov.in/"),
    StateInfo("S18", "OD", "Odisha", "https://ceoodisha.nic.in/", ("OR", "ORISSA")),
    StateInfo("S19", "PB", "Punjab", "https://www.ceopunjab.gov.in/"),
    StateInfo("S20", "RJ", "Rajasthan", "https://ceorajasthan.nic.in/"),
    StateInfo("S21", "SK", "Sikkim", "https://ceosikkim.nic.in/"),
    StateInfo("S22", "TN", "Tamil Nadu", "https://www.elections.tn.gov.in/"),
    StateInfo("S23", "TR", "Tripura", "https://ceotripura.nic.in/"),
    StateInfo("S24", "UP", "Uttar Pradesh", "https://ceouttarpradesh.nic.in/"),
    StateInfo("S25", "WB", "West Bengal", "https://ceowestbengal.nic.in/"),
    StateInfo("S26", "CG", "Chhattisgarh", "https://ceochhattisgarh.nic.in/", ("CT",)),
    StateInfo("S27", "JH", "Jharkhand", "https://ceo.jharkhand.gov.in/"),
    StateInfo("S28", "UK", "Uttarakhand", "https://ceo.uk.gov.in/", ("UT", "UA")),
    StateInfo("S29", "TS", "Telangana", "https://ceotelangana.nic.in/", ("TG",)),
    StateInfo("U01", "AN", "Andaman and Nicobar Islands", "https://ceo.andaman.gov.in/"),
    StateInfo("U02", "CH", "Chandigarh", "https://ceochandigarh.gov.in/"),
    StateInfo(
        "U03",
        "DN",
        "Dadra and Nagar Haveli and Daman and Diu",
        "https://ceo.ddd.gov.in/",
        ("DD", "DNHDD"),
    ),
    StateInfo("U05", "DL", "NCT of Delhi", "https://ceodelhi.gov.in/", ("DELHI", "NEW DELHI")),
    StateInfo("U06", "LD", "Lakshadweep", "https://ceolakshadweep.gov.in/"),
    StateInfo("U07", "PY", "Puducherry", "https://ceopuducherry.py.gov.in/", ("PONDICHERRY",)),
    StateInfo("U08", "JK", "Jammu and Kashmir", "https://ceojk.nic.in/", ("J&K", "S09")),
    StateInfo("U09", "LA", "Ladakh", "https://ceoladakh.nic.in/"),
)

_STATE_LOOKUP: dict[str, StateInfo] = {}
for _st in INDIA_STATES:
    for _key in (_st.eci_code, _st.iso_code, _st.name, *_st.aliases):
        _STATE_LOOKUP[_key.strip().lower()] = _st

def resolve_state(query: str) -> StateInfo:
    """Resolve an ECI code ('S24'), ISO-2 ('UP'), or unambiguous state name.

    Rejects empty, single-character, or ambiguous substrings without echoing raw caller input.
    """
    cleaned = query.strip().lower() if isinstance(query, str) else ""
    if len(cleaned) < 2:
        raise ValueError(
            "Invalid or empty Indian State/UT identifier. Use an ECI code (e.g. 'S24', 'S10', 'U05'), "
            "ISO-2 ('UP', 'KA', 'DL'), or full state name."
        )
    if cleaned in _STATE_LOOKUP:
        return _STATE_LOOKUP[cleaned]

    matches = [st for st in INDIA_STATES if cleaned in st.name.lower()]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        candidates = ", ".join(f"{m.eci_code}:{m.name}" for m in matches[:6])
        raise ValueError(
            f"Ambiguous state identifier matching multiple States/UTs ({candidates}). "
            f"Specify an exact ECI code (e.g. 'S24') or full state name."
        )
    raise ValueError(
        "Unknown Indian State/UT identifier. Use an ECI code (e.g. 'S24', 'S10', 'U05'), "
        "ISO-2 ('UP', 'KA', 'DL'), or full state name."
    )


@functools.lru_cache(maxsize=1)
def _load_bundled_ac_directory() -> tuple[dict[str, Any], ...]:
    """Load the bundled 4,120-AC MIT-licensed ECI constituency directory."""
    data_file = importlib.resources.files("india_electoral_mcp").joinpath("data/ac_directory.json")
    raw = json.loads(data_file.read_text(encoding="utf-8"))
    entries = raw.get("entries", [])
    return tuple(
        {
            "state_code": str(e["s"]).upper(),
            "ac_no": int(e["n"]),
            "ac_name": str(e["a"]).strip(),
            "category": str(e.get("c", "GEN")).upper(),
            "pc_name": str(e.get("p", "")).strip(),
        }
        for e in entries
    )


def _load_ac_directory() -> list[dict[str, Any]]:
    by_key: dict[tuple[str, int], dict[str, Any]] = {
        (r["state_code"], int(r["ac_no"])): r for r in _load_bundled_ac_directory()
    }
    custom_path = os.environ.get("INDIA_ELECTORAL_AC_CATALOG")
    if custom_path and Path(custom_path).is_file():
        loaded = json.loads(Path(custom_path).read_text(encoding="utf-8"))
        items = loaded.get("entries", []) if isinstance(loaded, dict) else loaded
        if isinstance(items, list):
            for rec in items:
                if not isinstance(rec, dict):
                    continue
                st = str(rec.get("state_code", rec.get("s", ""))).strip().upper()
                ac = rec.get("ac_no", rec.get("n"))
                name = str(rec.get("ac_name", rec.get("a", ""))).strip()
                if st and ac is not None and name:
                    by_key[(st, int(ac))] = {
                        "state_code": st,
                        "ac_no": int(ac),
                        "ac_name": name,
                        "category": str(rec.get("category", rec.get("c", "GEN"))).upper(),
                        "pc_name": str(rec.get("pc_name", rec.get("p", ""))).strip(),
                    }
    return list(by_key.values())


def _normalize_ac_label(name: str) -> str:
    return " ".join(
        ch for ch in "".join(c if c.isalnum() else " " for c in name.lower()).split()
    )


def resolve_ac_number(
    state_code: str,
    *,
    ac_no: int | None = None,
    ac_query: str | None = None,
) -> tuple[int, str | None]:
    """Resolve either a bounded integer `ac_no` (1..65535) or natural-language `ac_query`.

    Never echoes raw caller strings in ValueError messages.
    """
    st = state_code.strip().upper()
    directory = [r for r in _load_ac_directory() if r["state_code"] == st]

    if ac_no is not None:
        if not (1 <= int(ac_no) <= 65535):
            raise ValueError("ac_no must be an integer between 1 and 65535.")
        matched_name = next(
            (str(r["ac_name"]) for r in directory if int(r["ac_no"]) == int(ac_no)),
            None,
        )
        return int(ac_no), matched_name

    if not ac_query or not ac_query.strip():
        raise ValueError("Provide either `ac_no` (integer 1..65535) or `ac_query` (constituency name).")

    q = ac_query.strip().lower()
    if q.isascii() and q.isdigit():
        return resolve_ac_number(st, ac_no=int(q))

    q_norm = _normalize_ac_label(q)
    if not q_norm:
        raise ValueError("Provide a valid constituency name or integer `ac_no` (1..65535).")

    # 1. Exact case-insensitive / normalized match (disambiguate duplicate same-state names!)
    exact = [rec for rec in directory if _normalize_ac_label(rec["ac_name"]) == q_norm]
    if len(exact) == 1:
        return int(exact[0]["ac_no"]), str(exact[0]["ac_name"])
    if len(exact) > 1:
        names = ", ".join(
            f"{m['ac_no']}:{m['ac_name']}" + (f" ({m['pc_name']})" if m.get("pc_name") else "")
            for m in exact[:6]
        )
        raise ValueError(
            f"Ambiguous ac_query in {st}; multiple constituencies share this name: {names}. Specify ac_no."
        )

    # 2. Substring match
    matches = [rec for rec in directory if q_norm and q_norm in _normalize_ac_label(rec["ac_name"])]
    if len(matches) == 1:
        return int(matches[0]["ac_no"]), str(matches[0]["ac_name"])
    if len(matches) > 1:
        names = ", ".join(
            f"{m['ac_no']}:{m['ac_name']}" + (f" ({m['pc_name']})" if m.get("pc_name") else "")
            for m in matches[:6]
        )
        raise ValueError(f"Ambiguous ac_query in {st}; matching constituencies: {names}. Specify ac_no.")

    raise ValueError(
        f"Could not resolve constituency name in {st} from bundled 4,120-AC directory. "
        f"Pass integer `ac_no` directly or configure INDIA_ELECTORAL_AC_CATALOG."
    )


def get_revision_calendar_payload(
    state: str | None = None,
    cycle: str = "all",
    *,
    available_rolls: list[str] | None = None,
    today: date | None = None,
) -> dict[str, Any]:
    """Return structured SIR 2026 / SSR 2027 revision calendar & official CEO/ECI URLs."""
    ref_date = today or date.today()
    cycle_norm = cycle.strip().lower()
    if cycle_norm not in ("all", "sir_2026", "ssr_2027"):
        raise ValueError("Invalid cycle parameter. Must be one of 'all', 'sir_2026', or 'ssr_2027'.")

    ssr_start = date(2026, 12, 1)
    ssr_end = date(2026, 12, 31)
    disposal_end = date(2027, 1, 14)
    days_remaining = (ssr_end - ref_date).days

    if ref_date < ssr_start:
        stage = "draft_published_pre_claims"
    elif ref_date <= ssr_end:
        stage = "claims_and_objections_open"
    elif ref_date <= disposal_end:
        stage = "disposal_in_progress"
    else:
        stage = "final_roll_phase"

    ssr_2027_entry = {
        "cycle": "ssr_2027",
        "stage": stage,
        "draft_roll_published": "2026-11-17",
        "claims_objections_start": "2026-12-01",
        "claims_objections_end": "2026-12-31",
        "days_remaining": max(days_remaining, 0),
        "disposal_deadline": "2027-01-14",
        "final_roll_publication": "2027-01-20",
        "searchable_pdf_directive": (
            "ECI Oct 15, 2026 directive mandates searchable Draft/Final rolls + "
            "weekly Form 9/10/11 claims & objections lists on State CEO portals."
        ),
    }

    sir_2026_entry = {
        "cycle": "sir_2026",
        "stage": "completed_or_state_phased",
        "notes": (
            "Special Intensive Revision (SIR 2026) Draft & Final snapshots covered across "
            "30 (draft) / 21 (final) States & UTs in S1d Labs public cubes; check State CEO "
            "portal for any pending No-Mapping / Logical Discrepancy hearing notices."
        ),
    }

    windows: list[dict[str, Any]] = []
    if cycle_norm in ("all", "ssr_2027"):
        windows.append(ssr_2027_entry)
    if cycle_norm in ("all", "sir_2026"):
        windows.append(sir_2026_entry)

    if state:
        st = resolve_state(state)
        return {
            "state_code": st.eci_code,
            "iso_code": st.iso_code,
            "state_name": st.name,
            "as_of_date": ref_date.isoformat(),
            "active_windows": windows,
            "official_portals": {
                "eci_voter_search": OFFICIAL_ECI_SEARCH_URL,
                "eci_voters_service_portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
                "state_ceo_portal": st.ceo_portal_url,
                "sms_verification": "SMS 'ECI <YOUR_EPIC_NO>' to 1950",
                "helpline": "1950",
            },
            "available_cube_rolls": available_rolls or [],
            "guardrails": {
                "non_government_disclaimer": NON_GOVT_DISCLAIMER,
                "zero_pii_guarantee": True,
            },
        }

    return {
        "scope": "all_india",
        "states_and_uts_count": len(INDIA_STATES),
        "as_of_date": ref_date.isoformat(),
        "active_windows": windows,
        "official_portals": {
            "eci_voter_search": OFFICIAL_ECI_SEARCH_URL,
            "eci_voters_service_portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
            "sms_verification": "SMS 'ECI <YOUR_EPIC_NO>' to 1950",
            "helpline": "1950",
        },
        "states_directory": [
            {
                "state_code": s.eci_code,
                "iso_code": s.iso_code,
                "state_name": s.name,
                "ceo_portal_url": s.ceo_portal_url,
            }
            for s in INDIA_STATES
        ],
        "guardrails": {
            "non_government_disclaimer": NON_GOVT_DISCLAIMER,
            "zero_pii_guarantee": True,
        },
    }


CITIZEN_SCENARIOS: dict[str, dict[str, Any]] = {
    "verify_name": {
        "title": "Verify Your Name on the Authoritative ECI Electoral Roll (Zero-PII)",
        "forms": [],
        "steps": [
            {
                "step": 1,
                "title": "Use official ECI single-voter search (human CAPTCHA — never third-party bots)",
                "options": [
                    f"Web: {OFFICIAL_ECI_SEARCH_URL} (Search by EPIC, Search by Details, or Mobile + OTP)",
                    "Zero-CAPTCHA SMS: Send 'ECI <YOUR_EPIC_NO>' to 1950",
                    "Official App / Helpline: ECINET mobile app or dial 1950",
                ],
            },
            {
                "step": 2,
                "title": "Confirm your AC number, Part/Booth number, and Polling Station",
                "action": "Save a local screenshot or note your Part #; polling stations >1,200 electors are periodically rationalized/renumbered.",
            },
        ],
    },
    "dropped_from_draft_asdd": {
        "title": "Name Missing from Draft Roll or Listed in ASDD (Absent/Shifted/Dead/Duplicate)",
        "forms": ["Form 6", "Form 8"],
        "steps": [
            {
                "step": 1,
                "title": "Confirm live status via official ECI channels",
                "options": [
                    f"Web: {OFFICIAL_ECI_SEARCH_URL}",
                    "Zero-CAPTCHA SMS: Send 'ECI <YOUR_EPIC_NO>' to 1950",
                    "Helpline / App: ECINET app or call 1950",
                ],
            },
            {
                "step": 2,
                "title": "Verify your polling booth's Draft Roll / ASDD PDF on your State CEO portal",
                "action": "Check whether your entry was marked E (Dead), S (Shifted), R (Repeated), M (Missing), or omitted from the Draft Roll.",
            },
            {
                "step": 3,
                "title": "File Form 6 (re-inclusion with declaration) or Form 8 (shift/correction) before the Claims & Objections cutoff",
                "portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
                "required_documents": [
                    "Proof of Date of Birth / Age (Birth certificate, Aadhaar, Passport, Class 10/12 marksheet)",
                    "Proof of Ordinary Residence (Utility bill, Aadhaar, Bank/Post Office passbook, Rent agreement)",
                    "Recent passport photograph + prior roll / base SIR linkage details if requested by ERO",
                ],
            },
        ],
    },
    "no_mapping_or_discrepancy_notice": {
        "title": "Received ERO 'No Mapping' or 'Logical Discrepancy' Hearing Notice",
        "forms": ["ERO Hearing Response", "Form 8"],
        "steps": [
            {
                "step": 1,
                "title": "Locate your official DEO/CEO notice list & hearing date",
                "action": "Verify the notice on your State CEO / District Election Officer (DEO) portal or with your Booth Level Officer (BLO).",
            },
            {
                "step": 2,
                "title": "Prepare lineage / base-roll (2002–2005 SIR) or spelling-consistency documents",
                "required_documents": [
                    "EPIC card + official identity/DOB document showing consistent spelling & age",
                    "Copy of own or parent's/grandparent's 2002/2003/2005 base SIR roll entry (if No-Mapping notice)",
                    "Current ordinary residence proof matching polling station jurisdiction",
                ],
            },
            {
                "step": 3,
                "title": "Attend ERO/AERO hearing or upload response before the statutory disposal deadline",
                "portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
            },
        ],
    },
    "form7_objection_against_me": {
        "title": "Third-Party Form 7 Deletion Objection Filed Against Your Name",
        "forms": ["Form 10 (Public List)", "Form 12 (Hearing Notice)"],
        "steps": [
            {
                "step": 1,
                "title": "Check weekly Form 10 objection list published by your ERO / State CEO",
                "action": "Under ECI rules, Form 7 objections are publicly listed on Form 10 and require a Form 12 hearing notice before deletion.",
            },
            {
                "step": 2,
                "title": "Appear before ERO/AERO or submit residence proof before disposal",
                "required_documents": [
                    "Existing EPIC + current ordinary residence proof (utility bill, lease, Aadhaar, passport)",
                    "Written rebuttal confirming continuous ordinary residence in the polling part",
                ],
            },
        ],
    },
    "residence_shift_or_correction": {
        "title": "Urban Migrant Residence Shift or Name/Age/Relation Correction",
        "forms": ["Form 8"],
        "steps": [
            {
                "step": 1,
                "title": "Submit Form 8 online to transfer constituency/booth before election notification",
                "portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
                "action": "Proactive Form 8 transfer avoids silent hometown 'S' (Shifted) deletion or ERO-Net duplicate purging.",
            },
            {
                "step": 2,
                "title": "Attach new residence proof or correction document & track Reference ID on ECINET",
                "required_documents": [
                    "New address proof (rent agreement, utility bill, bank passbook, Aadhaar)",
                    "Existing EPIC number (do NOT file a duplicate Form 6 if you already hold an EPIC)",
                ],
            },
        ],
    },
    "first_time_voter_18": {
        "title": "First-Time Voter Enrolment (Turning 18 — Quarterly Qualifying Dates)",
        "forms": ["Form 6"],
        "steps": [
            {
                "step": 1,
                "title": "Apply in advance against the next quarterly qualifying date (Jan 1 / Apr 1 / Jul 1 / Oct 1)",
                "portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
                "action": "Youth aged 17+ can pre-submit Form 6 via voters.eci.gov.in or ECINET; enrolment activates on the qualifying date after turning 18.",
            },
            {
                "step": 2,
                "title": "Keep digital scans ready for BLO doorstep verification",
                "required_documents": [
                    "Age proof (Birth certificate, Class 10/12 marksheet, Passport, Aadhaar)",
                    "Ordinary residence proof (parent's utility bill / residence document if living with family)",
                    "Passport photograph + family member's EPIC (optional, speeds up polling-part mapping)",
                ],
            },
        ],
    },
}


def get_citizen_action_guide_payload(
    state: str,
    scenario: str,
    language: str = "en",
) -> dict[str, Any]:
    """Build zero-PII official ECI action checklist for a citizen scenario."""
    st = resolve_state(state)
    sc_key = scenario.strip().lower()
    if sc_key not in CITIZEN_SCENARIOS:
        raise ValueError(
            f"Unknown scenario parameter. Must be one of {sorted(CITIZEN_SCENARIOS)}."
        )
    template = CITIZEN_SCENARIOS[sc_key]
    return {
        "state_code": st.eci_code,
        "state_name": st.name,
        "scenario": sc_key,
        "language": language,
        "title": template["title"],
        "recommended_forms": template["forms"],
        "steps": template["steps"],
        "official_portals": {
            "eci_voter_search": OFFICIAL_ECI_SEARCH_URL,
            "eci_voters_service_portal": OFFICIAL_ECI_VOTERS_PORTAL_URL,
            "state_ceo_portal": st.ceo_portal_url,
            "sms_verification": "SMS 'ECI <YOUR_EPIC_NO>' to 1950",
            "helpline": "1950",
        },
        "ssr_2027_deadline_note": (
            "SSR 2027 Claims & Objections window: Dec 1–31, 2026 "
            "(Disposal by Jan 14, 2027; Final Roll Jan 20, 2027). Confirm exact state dates on CEO portal."
        ),
        "guardrails": {
            "non_government_disclaimer": NON_GOVT_DISCLAIMER,
            "zero_pii_guarantee": True,
            "never_share_pii_here": (
                "Do not paste Aadhaar, full EPIC numbers, personal names, or phone numbers "
                "into third-party AI tools."
            ),
        },
    }
