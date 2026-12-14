"""Tests for bundled 4,120-AC ECI directory and fail-closed HTTPS lazy remote cube cache."""

from __future__ import annotations

import asyncio
import json
import urllib.error
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from india_electoral_mcp.cube_builder import RollMetadata, build_state_roll_cubes
from india_electoral_mcp.cube_cache import RemoteCubeCache, validate_remote_base_url
from india_electoral_mcp.pii_guard import PIIGuardViolation
from india_electoral_mcp.reference_data import _load_bundled_ac_directory, resolve_ac_number
from india_electoral_mcp.server import create_server
from tests.test_mcp_server import _extract_tool_json
from tests.test_phase0_spike import _generate_realistic_s1d_parquet


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_bundled_4120_ac_directory_nationwide_coverage() -> None:
    entries = _load_bundled_ac_directory()
    assert len(entries) >= 4100

    # Verify pan-India spot checks across major states + post-2014 AP/TS split + Gujarat AC 160
    assert resolve_ac_number("S24", ac_query="Behat") == (1, "Behat")
    assert resolve_ac_number("S24", ac_query="Lucknow East") == (173, "Lucknow East")
    assert resolve_ac_number("S24", ac_query="Varanasi North") == (388, "Varanasi North")
    assert resolve_ac_number("S24", ac_query="Amethi") == (186, "Amethi")
    assert resolve_ac_number("S10", ac_query="Jayanagar") == (173, "Jayanagar")
    assert resolve_ac_number("U05", ac_query="New Delhi") == (40, "New Delhi")
    assert resolve_ac_number("S06", ac_query="Surat North") == (160, "Surat North")
    assert resolve_ac_number("S01", ac_query="Ichchapuram") == (1, "Ichchapuram")
    assert resolve_ac_number("S01", ac_query="Kuppam") == (175, "Kuppam")
    assert resolve_ac_number("S29", ac_query="Sirpur") == (1, "Sirpur")
    assert resolve_ac_number("S29", ac_query="Bhadrachalam") == (119, "Bhadrachalam")
    assert resolve_ac_number("S13", ac_query="Worli") == (182, "Worli")
    assert resolve_ac_number("S22", ac_query="Kolathur") == (13, "Kolathur")


def test_custom_ac_catalog_env_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    custom = tmp_path / "custom_ac.json"
    custom.write_text(
        json.dumps([{"state_code": "U08", "ac_no": 90, "ac_name": "Custom Delimited Seat"}]),
        encoding="utf-8",
    )
    monkeypatch.setenv("INDIA_ELECTORAL_AC_CATALOG", str(custom))
    assert resolve_ac_number("U08", ac_query="Custom Delimited Seat") == (90, "Custom Delimited Seat")


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://cubes.example.com/v1",
        "file:///etc/passwd",
        "https://localhost/cubes",
        "https://127.0.0.1/cubes",
        f"https://169.254.{169}.254/latest/meta-data",
        "https://10.0.0.5/cubes",
        "https://100.64.0.1/cubes",
        "https://192.168.1.10/cubes",
        "https://[::1]/cubes",
        "https://[::ffff:127.0.0.1]/cubes",
        "https://user:pass@cubes.example.com/v1",
        "https://cubes.example.com/v1?token=abc",
        f"https://service.cloud.{'internal'}/v1",
    ],
)
def test_remote_base_url_ssrf_and_scheme_guard(bad_url: str) -> None:
    with pytest.raises(ValueError):
        validate_remote_base_url(bad_url, resolve_dns=False)


def test_punctuation_only_ac_query_rejected_without_echo() -> None:
    with pytest.raises(ValueError):
        resolve_ac_number("S24", ac_query="---")


def test_remote_cube_cache_lazy_tiered_fetching_and_offline_hit(tmp_path: Path) -> None:
    """Verify core cubes (<3.5 MB) fetch first, booth cubes lazy-fetch per state, and repeat calls hit cache."""
    # Build real valid partitioned cubes in a simulated remote origin directory
    origin = tmp_path / "remote_origin"
    raw = _generate_realistic_s1d_parquet(
        tmp_path / "s24_raw.parquet", num_acs=2, booths_per_ac=3, electors_per_booth=60
    )
    build_state_roll_cubes(
        raw,
        origin,
        RollMetadata(
            state_code="S24",
            state_name="Uttar Pradesh",
            roll_id="2024-ge-final",
            data_quality_tier="verified",
        ),
        partition_by_state=True,
    )

    base_url = "https://cubes.india-electoral.example/v1"
    fetched_urls: list[str] = []

    def mock_fetcher(url: str, _timeout: int, _max_bytes: int) -> bytes:
        fetched_urls.append(url)
        rel = url.removeprefix(base_url + "/")
        p = origin / rel
        if not p.is_file():
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
        return p.read_bytes()

    cache = RemoteCubeCache(
        base_url,
        cache_dir=tmp_path / "local_cache",
        fetcher=mock_fetcher,
        validate_dns=False,
    )
    srv = create_server(remote_cache=cache)

    # 1. AC summary should fetch ONLY core cubes (manifest, state_cube, ac_cube) — ZERO booth cubes!
    ac = _extract_tool_json(
        _run(srv.call_tool("get_constituency_summary", {"state": "UP", "ac_query": "Behat"}))
    )
    assert ac["state_code"] == "S24"
    assert ac["ac_no"] == 1
    assert ac["rolls"][0]["electors"]["total"] == 180
    assert all("booth_cube" not in u for u in fetched_urls)
    assert len(fetched_urls) == 3

    # 2. Booth query triggers lazy fetch of ONLY S24's roll booth partition
    booth = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_booth_demographics",
                {"state": "UP", "ac_query": "Behat", "part_no": 1, "roll_id": "2024-ge-final"},
            )
        )
    )
    assert booth["electors"]["total"] == 60
    assert len(fetched_urls) == 4
    assert fetched_urls[-1].endswith("/booth_cube/state_code=S24/2024-ge-final.parquet")

    # 3. Repeat calls are 100% local cache hits (ZERO additional fetches!)
    _extract_tool_json(
        _run(
            srv.call_tool(
                "get_booth_demographics",
                {"state": "UP", "ac_query": "Behat", "part_no": 2, "roll_id": "2024-ge-final"},
            )
        )
    )
    assert len(fetched_urls) == 4


def test_remote_cube_cache_fail_closed_rejects_poisoned_pii_parquet(tmp_path: Path) -> None:
    """A remote mirror serving unredacted PII or invalid schema must be rejected and never cached."""
    bad_file = tmp_path / "poisoned.parquet"
    pq.write_table(pa.table({"state_code": ["S24"], "voter_name": ["Ramesh Kumar"]}), bad_file)
    bad_bytes = bad_file.read_bytes()

    cache = RemoteCubeCache(
        "https://cubes.india-electoral.example/v1",
        cache_dir=tmp_path / "cache",
        fetcher=lambda _u, _t, _m: bad_bytes,
        validate_dns=False,
    )
    with pytest.raises(PIIGuardViolation):
        cache.ensure_core_cubes()

    # Cache dir must contain ZERO promoted parquet files
    assert list(cache.local_dir.rglob("*.parquet")) == []


def test_phase15_critic_p1_regressions(tmp_path: Path) -> None:
    """Verify all 3 Phase 1.5 Critic P1 fixes (presigned redirects, dotfiles, duplicate ACs & Unicode digits)."""
    from india_electoral_mcp.cube_store import CubeStore

    # P1-1: Presigned HTTPS redirect URLs (GitHub Releases / HF) allowed with allow_query=True;
    # base_url (allow_query=False), fragments, HTTP, and private IPs still blocked.
    presigned = "https://objects.githubusercontent.example/asset.parquet?Expires=9999&Signature=abc"
    assert validate_remote_base_url(presigned, resolve_dns=False, allow_query=True) == presigned
    with pytest.raises(ValueError):
        validate_remote_base_url(presigned, resolve_dns=False, allow_query=False)
    with pytest.raises(ValueError):
        validate_remote_base_url(presigned + "#frag", resolve_dns=False, allow_query=True)
    with pytest.raises(ValueError):
        validate_remote_base_url("https://127.0.0.1/a.parquet?sig=1", resolve_dns=False, allow_query=True)

    # P1-2: Hidden dotfiles in booth_cube partition dir are never scanned by DuckDB
    part_dir = tmp_path / "booth_cube" / "state_code=S24"
    part_dir.mkdir(parents=True)
    (part_dir / ".tmp_unverified.parquet").write_bytes(b"corrupt")
    (part_dir / ".tmp_downloading.tmp").write_bytes(b"corrupt")
    (part_dir / "2024-ge-final.parquet").write_bytes(b"ok")
    store = CubeStore(cube_dir=tmp_path)
    discovered = store._discover_booth_files("S24")
    assert len(discovered) == 1
    assert discovered[0].endswith("2024-ge-final.parquet")

    # P1-3a: Same-state duplicate exact AC names (e.g. Gujarat 'Mandvi' 2 & 157) raise ambiguity error
    with pytest.raises(ValueError, match="Ambiguous ac_query") as dup_exc:
        resolve_ac_number("S06", ac_query="Mandvi")
    assert "2:Mandvi" in str(dup_exc.value)
    assert "157:Mandvi" in str(dup_exc.value)

    # P1-3b: Unicode superscript digit must NOT hit int() or echo raw caller input
    with pytest.raises(ValueError) as uni_exc:
        resolve_ac_number("S24", ac_query="²")
    assert "²" not in str(uni_exc.value)


def test_remote_cube_cache_supports_flat_github_release_assets(tmp_path: Path) -> None:
    """Verify GitHub Releases flat asset naming (`booth_cube__S24__2024-ge-final.parquet`) resolves cleanly."""
    origin = tmp_path / "flat_release"
    raw = _generate_realistic_s1d_parquet(
        tmp_path / "s24_flat.parquet", num_acs=1, booths_per_ac=2, electors_per_booth=50
    )
    res = build_state_roll_cubes(
        raw,
        origin,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final", data_quality_tier="note"),
        partition_by_state=False,
    )
    # Expose ONLY flat GitHub Release asset filenames (no subdirectories!)
    assets = {
        "state_roll_manifest.parquet": Path(res.manifest_path).read_bytes(),
        "state_cube.parquet": Path(res.state_cube_path).read_bytes(),
        "ac_cube.parquet": Path(res.ac_cube_path).read_bytes(),
        "booth_cube__S24__2024-ge-final.parquet": Path(res.booth_cube_path).read_bytes(),
    }
    base_url = "https://github.com/tabish527112/india-electoral-mcp/releases/download/v0.2.0-preview-cubes"

    def flat_fetcher(url: str, _timeout: int, _max_bytes: int) -> bytes:
        key = url.removeprefix(base_url + "/")
        if key not in assets:
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
        return assets[key]

    cache = RemoteCubeCache(
        base_url,
        cache_dir=tmp_path / "gh_cache",
        fetcher=flat_fetcher,
        validate_dns=False,
    )
    srv = create_server(remote_cache=cache)
    booth = _extract_tool_json(
        _run(
            srv.call_tool(
                "get_booth_demographics",
                {"state": "UP", "ac_query": "Behat", "part_no": 1, "roll_id": "2024-ge-final"},
            )
        )
    )
    assert booth["electors"]["total"] == 50
    assert (cache.local_dir / "booth_cube" / "state_code=S24" / "2024-ge-final.parquet").is_file()


