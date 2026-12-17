"""Tests for `iemcp-merge-cubes` deterministic zero-PII cube merger & release packager."""

from __future__ import annotations

import hashlib
import json
import urllib.error
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from india_electoral_mcp.cube_builder import RollMetadata, build_state_roll_cubes
from india_electoral_mcp.cube_cache import RemoteCubeCache
from india_electoral_mcp.cube_merger import main as merge_cli_main
from india_electoral_mcp.cube_merger import merge_cube_runs
from india_electoral_mcp.cube_store import CubeStore
from india_electoral_mcp.pii_guard import PIIGuardViolation
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    validate_parquet_schema,
)


def _hash_int64(seed: str) -> int:
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _make_raw_s1d_parquet(
    path: Path,
    *,
    state_code: str,
    roll_id: str,
    ac_nos: list[int],
    booths_per_ac: int = 2,
    electors_per_booth: int = 20,
) -> Path:
    rows_roll: list[str] = []
    rows_ac: list[int] = []
    rows_part: list[int] = []
    rows_serial: list[int] = []
    rows_source: list[str] = []
    rows_epic: list[int] = []
    rows_fmt: list[str] = []
    rows_series: list[str] = []
    rows_name: list[int] = []
    rows_house: list[int] = []
    rows_age: list[int] = []
    rows_gender: list[str] = []
    rows_status: list[str | None] = []
    rows_flags: list[list[str]] = []
    rows_deleted: list[bool] = []

    for ac in ac_nos:
        for part in range(1, booths_per_ac + 1):
            pdf = f"2024-FC-EROLLGEN-{state_code}-{ac}-FinalRoll-Revision2-ENG-{part}-WI.pdf"
            for s in range(1, electors_per_booth + 1):
                rows_roll.append(roll_id)
                rows_ac.append(ac)
                rows_part.append(part)
                rows_serial.append(s)
                rows_source.append(pdf)
                rows_epic.append(_hash_int64(f"{state_code}_{roll_id}_{ac}_{part}_{s}"))
                rows_fmt.append("modern")
                rows_series.append("TQO")
                rows_name.append(_hash_int64(f"n_{state_code}_{ac}_{part}_{s}"))
                rows_house.append(_hash_int64(f"h_{ac}_{part}_{s // 4}"))
                rows_age.append(18 + (s % 55))
                rows_gender.append("M" if s % 2 else "F")
                rows_status.append("E" if s == 1 else None)
                rows_flags.append([])
                rows_deleted.append(False)

    tbl = pa.table(
        {
            "roll": rows_roll,
            "ac_no": rows_ac,
            "part_no": rows_part,
            "serial_no": rows_serial,
            "source": rows_source,
            "epic_token": rows_epic,
            "epic_format": rows_fmt,
            "epic_series": rows_series,
            "name_token": rows_name,
            "house_token": rows_house,
            "age": rows_age,
            "gender": rows_gender,
            "status_code": rows_status,
            "flagged_fields": rows_flags,
            "deleted_in_final": rows_deleted,
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(tbl, path)
    return path


def _verify_sha256sums_file(root: Path, checksums_path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for line in checksums_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        digest, rel = line.split("  ", 1)
        target = root / rel
        assert target.is_file(), f"Missing checksum target: {rel}"
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        assert actual == digest, f"Checksum mismatch for {rel}"
        entries[rel] = digest
    return entries


def test_merge_multi_state_and_multi_roll_with_flat_release_and_cache(tmp_path: Path) -> None:
    runs = tmp_path / "runs"

    # Run 1: S24 2024-ge-final (partitioned)
    raw_up_24 = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24_2024.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1, 2],
    )
    build_state_roll_cubes(
        raw_up_24,
        runs / "S24_2024-ge-final",
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final", data_quality_tier="note"),
        partition_by_state=True,
    )

    # Run 2: S24 2026-sir-final (unpartitioned booth_cube.parquet — merger must normalize it!)
    raw_up_26 = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24_2026.parquet",
        state_code="S24",
        roll_id="2026-sir-final",
        ac_nos=[1],
    )
    build_state_roll_cubes(
        raw_up_26,
        runs / "S24_2026-sir-final",
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2026-sir-final", data_quality_tier="verified"),
        partition_by_state=False,
    )

    # Run 3: S13 Maharashtra 2024-ge-final (partitioned)
    raw_mh_24 = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s13_2024.parquet",
        state_code="S13",
        roll_id="2024-ge-final",
        ac_nos=[1, 2],
    )
    build_state_roll_cubes(
        raw_mh_24,
        runs / "S13_2024-ge-final",
        RollMetadata(state_code="S13", state_name="Maharashtra", roll_id="2024-ge-final", data_quality_tier="verified"),
        partition_by_state=True,
    )

    out_dir = tmp_path / "dist" / "pan_india"
    flat_dir = tmp_path / "dist" / "gh_release"

    res = merge_cube_runs(
        runs_dir=runs,
        out_dir=out_dir,
        flat_release_dir=flat_dir,
    )

    assert res.runs_discovered == 3
    assert res.runs_merged == 3
    assert res.state_rolls == ["S13/2024-ge-final", "S24/2024-ge-final", "S24/2026-sir-final"]
    assert res.within_budget is True
    assert set(res.booth_partitions.keys()) == {
        "booth_cube/state_code=S13/2024-ge-final.parquet",
        "booth_cube/state_code=S24/2024-ge-final.parquet",
        "booth_cube/state_code=S24/2026-sir-final.parquet",
    }

    # Validate exact Arrow schemas on all merged outputs
    validate_parquet_schema(out_dir / "state_roll_manifest.parquet", STATE_ROLL_MANIFEST_SCHEMA)
    validate_parquet_schema(out_dir / "state_cube.parquet", STATE_CUBE_SCHEMA)
    validate_parquet_schema(out_dir / "ac_cube.parquet", AC_CUBE_SCHEMA)
    for rel in res.booth_partitions:
        validate_parquet_schema(out_dir / rel, BOOTH_CUBE_SCHEMA)

    # Validate SHA256SUMS.txt on both nested and flat bundles
    nested_sums = _verify_sha256sums_file(out_dir, Path(res.checksums_path))
    assert len(nested_sums) == 6
    assert res.flat_checksums_path is not None
    flat_sums = _verify_sha256sums_file(flat_dir, Path(res.flat_checksums_path))
    assert set(flat_sums.keys()) == {
        "ac_cube.parquet",
        "booth_cube__S13__2024-ge-final.parquet",
        "booth_cube__S24__2024-ge-final.parquet",
        "booth_cube__S24__2026-sir-final.parquet",
        "state_cube.parquet",
        "state_roll_manifest.parquet",
    }

    # Verify CubeStore reads the merged bundle directly (longitudinal multi-roll + multi-state)
    store = CubeStore(out_dir)
    up_summary = store.get_constituency_summary(state="Uttar Pradesh", ac_no=1)
    assert [r["roll_id"] for r in up_summary["rolls"]] == ["2024-ge-final", "2026-sir-final"]
    mh_summary = store.get_constituency_summary(state="Maharashtra", ac_no=1)
    assert mh_summary["state_code"] == "S13"
    assert mh_summary["rolls"][0]["electors"]["total"] == 40

    # Verify RemoteCubeCache works seamlessly against the flat GitHub Releases bundle
    base_url = "https://github.com/example/india-electoral-mcp/releases/download/cubes-v0.2.0"

    def _flat_fetcher(url: str, _timeout: int, _max_bytes: int) -> bytes:
        rel = url.removeprefix(base_url + "/")
        candidate = flat_dir / rel
        if not candidate.is_file():
            raise urllib.error.HTTPError(url, 404, "Not Found", hdrs=None, fp=None)
        return candidate.read_bytes()

    cache = RemoteCubeCache(
        base_url,
        cache_dir=tmp_path / "remote_cache",
        fetcher=_flat_fetcher,
        validate_dns=False,
    )
    cached_up_booths = cache.ensure_state_booth_cubes("S24")
    assert len(cached_up_booths) == 2
    cached_store = CubeStore(cache.local_dir)
    anomalies = cached_store.find_roll_anomalies(state="Uttar Pradesh", ac_no=1, metric="deletion_rate_pct")
    assert anomalies["results_count"] >= 1


def test_duplicate_state_roll_policy_error_and_latest(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    raw_old = _make_raw_s1d_parquet(
        tmp_path / "raw" / "old.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
        electors_per_booth=10,
    )
    raw_new = _make_raw_s1d_parquet(
        tmp_path / "raw" / "new.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
        electors_per_booth=25,
    )
    build_state_roll_cubes(
        raw_old,
        runs / "run_a_old",
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )
    build_state_roll_cubes(
        raw_new,
        runs / "run_b_new",
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )

    # Pin deterministic built_at_utc timestamps so run_b_new is strictly newer
    for folder, ts in ((runs / "run_a_old", "2026-12-01T00:00:00Z"), (runs / "run_b_new", "2026-12-16T00:00:00Z")):
        mpath = folder / "state_roll_manifest.parquet"
        tbl = pq.read_table(mpath)
        idx = tbl.schema.get_field_index("built_at_utc")
        tbl = tbl.set_column(idx, "built_at_utc", pa.array([ts] * tbl.num_rows, type=pa.string()))
        pq.write_table(tbl.cast(STATE_ROLL_MANIFEST_SCHEMA), mpath)

    # Default policy fails closed on duplicate (state_code, roll_id)
    with pytest.raises(ValueError, match="Duplicate"):
        merge_cube_runs(runs_dir=runs, out_dir=tmp_path / "out_err")

    # --on-duplicate latest selects run_b_new (25 * 2 booths = 50 electors)
    out_latest = tmp_path / "out_latest"
    res = merge_cube_runs(runs_dir=runs, out_dir=out_latest, on_duplicate="latest")
    assert res.runs_discovered == 2
    assert res.runs_merged == 1
    store = CubeStore(out_latest)
    summary = store.get_constituency_summary(state="S24", ac_no=1)
    assert summary["rolls"][0]["electors"]["total"] == 50


def test_merge_fail_closed_guards_budget_overwrite_overlap_and_pii(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    raw = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
    )
    run_a = runs / "s24_2024"
    build_state_roll_cubes(
        raw,
        run_a,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )

    # 1. Budget ceiling gate (100 bytes < real bundle)
    with pytest.raises(ValueError, match="budget ceiling"):
        merge_cube_runs(runs_dir=runs, out_dir=tmp_path / "out_tiny", max_total_bytes=100)

    # 2. Overlap guard (--out-dir inside --runs-dir)
    with pytest.raises(ValueError, match="overlap"):
        merge_cube_runs(runs_dir=runs, out_dir=runs / "merged_inside")

    # 3. Non-empty output overwrite guard
    out_dir = tmp_path / "out_ok"
    merge_cube_runs(runs_dir=runs, out_dir=out_dir)
    with pytest.raises(FileExistsError, match="--overwrite"):
        merge_cube_runs(runs_dir=runs, out_dir=out_dir)
    # Overwrite succeeds when explicitly enabled
    res2 = merge_cube_runs(runs_dir=runs, out_dir=out_dir, overwrite=True)
    assert res2.within_budget is True

    # 4. Fail-closed PII guard rejects tainted input Parquet
    tainted_run = tmp_path / "tainted_run"
    for f in ("state_roll_manifest.parquet", "state_cube.parquet", "ac_cube.parquet"):
        tainted_run.mkdir(parents=True, exist_ok=True)
        (tainted_run / f).write_bytes((run_a / f).read_bytes())
    # Inject a forbidden voter_name column into ac_cube.parquet
    ac_tbl = pq.read_table(tainted_run / "ac_cube.parquet")
    ac_tbl = ac_tbl.append_column("voter_name", pa.array(["Ramesh Kumar"] * ac_tbl.num_rows))
    pq.write_table(ac_tbl, tainted_run / "ac_cube.parquet")
    with pytest.raises(PIIGuardViolation):
        merge_cube_runs(run_dirs=[tainted_run], out_dir=tmp_path / "out_tainted")


def test_merge_cli_entrypoint_json_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runs = tmp_path / "runs"
    raw = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
    )
    build_state_roll_cubes(
        raw,
        runs / "s24_2024",
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )

    out_dir = tmp_path / "cli_out"
    flat_dir = tmp_path / "cli_flat"
    rc = merge_cli_main(
        [
            "--runs-dir",
            str(runs),
            "--out-dir",
            str(out_dir),
            "--flat-release-dir",
            str(flat_dir),
            "--overwrite",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["state_rolls"] == ["S24/2024-ge-final"]
    assert payload["within_budget"] is True
    assert Path(payload["checksums_path"]).is_file()
    assert Path(payload["flat_checksums_path"]).is_file()


def _rewrite_manifest_timestamps(run_dir: Path, ts_by_roll: dict[str, str]) -> None:
    mpath = run_dir / "state_roll_manifest.parquet"
    tbl = pq.read_table(mpath)
    rolls = tbl.column("roll_id").to_pylist()
    old_ts = tbl.column("built_at_utc").to_pylist()
    new_ts = [ts_by_roll.get(r, prev) for r, prev in zip(rolls, old_ts)]
    idx = tbl.schema.get_field_index("built_at_utc")
    tbl = tbl.set_column(idx, "built_at_utc", pa.array(new_ts, type=pa.string()))
    pq.write_table(tbl.cast(STATE_ROLL_MANIFEST_SCHEMA), mpath)


def test_critic_p0_symlink_cwd_and_single_file_ceiling_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    raw = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
    )
    run_dir = runs / "s24_2024"
    build_state_roll_cubes(
        raw,
        run_dir,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )

    # 1. Symlinked output directory rejected (both live symlink and dangling symlink)
    real_target = tmp_path / "real_target"
    real_target.mkdir()
    live_link = tmp_path / "live_link"
    live_link.symlink_to(real_target)
    with pytest.raises(ValueError, match="symbolic link"):
        merge_cube_runs(runs_dir=runs, out_dir=live_link, overwrite=True)

    dangling_link = tmp_path / "dangling_link"
    dangling_link.symlink_to(tmp_path / "does_not_exist")
    with pytest.raises(ValueError, match="symbolic link"):
        merge_cube_runs(runs_dir=runs, out_dir=dangling_link, overwrite=True)

    # 2. Targeting '.' (CWD) or '..' rejected fail-closed
    work_cwd = tmp_path / "cwd_sandbox"
    work_cwd.mkdir()
    monkeypatch.chdir(work_cwd)
    with pytest.raises(ValueError, match="current working directory"):
        merge_cube_runs(runs_dir=runs, out_dir=Path("."), overwrite=True)
    with pytest.raises(ValueError, match="current working directory"):
        merge_cube_runs(runs_dir=runs, out_dir=Path(".."), overwrite=True)

    # 3. Symlinked --run-dir placed inside --out-dir triggers overlap guard
    out_with_link = tmp_path / "out_with_link"
    out_with_link.mkdir()
    linked_run = out_with_link / "linked_input"
    linked_run.symlink_to(run_dir)
    with pytest.raises(ValueError, match="overlap"):
        merge_cube_runs(run_dirs=[linked_run], out_dir=out_with_link, overwrite=True)

    # 4. Per-file max_single_file_bytes ceiling enforced
    with pytest.raises(ValueError, match="single-file ceiling"):
        merge_cube_runs(
            runs_dir=runs,
            out_dir=tmp_path / "out_small_file_cap",
            max_single_file_bytes=500,
        )


def test_critic_p1_utc_timestamp_parsing_and_multi_roll_partial_winner(tmp_path: Path) -> None:
    # Build a 2-roll combined run A (roll1 old, roll2 newer with fractional seconds)
    # and a 2-roll combined run B (roll1 newer in UTC despite +05:30 offset, roll2 older)
    runs = tmp_path / "seed_runs"
    for name, roll, electors in (
        ("a_r1", "2024-ge-final", 10),
        ("a_r2", "2026-sir-final", 30),
        ("b_r1", "2024-ge-final", 20),
        ("b_r2", "2026-sir-final", 15),
    ):
        raw = _make_raw_s1d_parquet(
            tmp_path / "raw" / f"{name}.parquet",
            state_code="S24",
            roll_id=roll,
            ac_nos=[1],
            electors_per_booth=electors,
        )
        build_state_roll_cubes(
            raw,
            runs / name,
            RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id=roll),
            partition_by_state=True,
        )

    run_a = tmp_path / "combined_a"
    run_b = tmp_path / "combined_b"
    merge_cube_runs(run_dirs=[runs / "a_r1", runs / "a_r2"], out_dir=run_a)
    merge_cube_runs(run_dirs=[runs / "b_r1", runs / "b_r2"], out_dir=run_b)

    # In run_a: 2024-ge-final is 2026-12-16T01:00:00+05:30 (= 2026-12-15T19:30:00Z, OLDER than run_b's 2026-12-16T00:00:00Z!)
    # In run_a: 2026-sir-final is 2026-12-16T00:00:00.500Z (NEWER than run_b's 2026-12-16T00:00:00Z!)
    _rewrite_manifest_timestamps(
        run_a,
        {
            "2024-ge-final": "2026-12-16T01:00:00+05:30",
            "2026-sir-final": "2026-12-16T00:00:00.500Z",
        },
    )
    _rewrite_manifest_timestamps(
        run_b,
        {
            "2024-ge-final": "2026-12-16T00:00:00Z",
            "2026-sir-final": "2026-12-16T00:00:00Z",
        },
    )

    out_merged = tmp_path / "merged_partial_winners"
    res = merge_cube_runs(run_dirs=[run_a, run_b], out_dir=out_merged, on_duplicate="latest")
    assert res.runs_merged == 2
    store = CubeStore(out_merged)
    summary = store.get_constituency_summary(state="S24", ac_no=1)
    electors_by_roll = {r["roll_id"]: r["electors"]["total"] for r in summary["rolls"]}
    # roll 2024-ge-final must come from run_b (20 * 2 = 40), NOT run_a (10 * 2 = 20)
    assert electors_by_roll["2024-ge-final"] == 40
    # roll 2026-sir-final must come from run_a (30 * 2 = 60), NOT run_b (15 * 2 = 30)
    assert electors_by_roll["2026-sir-final"] == 60

    # Malformed & naive timestamps must fail closed
    _rewrite_manifest_timestamps(run_a, {"2024-ge-final": "unknown-date"})
    with pytest.raises(ValueError, match="Malformed ISO-8601"):
        merge_cube_runs(run_dirs=[run_a], out_dir=tmp_path / "out_bad_ts")

    _rewrite_manifest_timestamps(run_a, {"2024-ge-final": "2026-12-16T00:00:00"})
    with pytest.raises(ValueError, match="Naive"):
        merge_cube_runs(run_dirs=[run_a], out_dir=tmp_path / "out_naive_ts")


def test_critic_p1_mixed_booth_files_canonical_keys_dotdot_and_cli_nan(tmp_path: Path) -> None:
    raw = _make_raw_s1d_parquet(
        tmp_path / "raw" / "s24.parquet",
        state_code="S24",
        roll_id="2024-ge-final",
        ac_nos=[1],
    )
    mixed_run = tmp_path / "mixed_run"
    build_state_roll_cubes(
        raw,
        mixed_run,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )
    # Hidden directory under booth_cube/ should be ignored cleanly
    hidden_dir = mixed_run / "booth_cube" / ".tmp_staging"
    hidden_dir.mkdir(parents=True)
    (hidden_dir / "ignored.parquet").write_bytes(b"not-a-parquet")
    res_ok = merge_cube_runs(run_dirs=[mixed_run], out_dir=tmp_path / "out_hidden_ignored")
    assert res_ok.within_budget is True

    # Adding a flat booth_cube.parquet alongside partitioned booth_cube/ must fail closed
    part_file = mixed_run / "booth_cube" / "state_code=S24" / "2024-ge-final.parquet"
    (mixed_run / "booth_cube.parquet").write_bytes(part_file.read_bytes())
    with pytest.raises(ValueError, match="Ambiguous run directory"):
        merge_cube_runs(run_dirs=[mixed_run], out_dir=tmp_path / "out_mixed")
    (mixed_run / "booth_cube.parquet").unlink()

    # Non-canonical lowercase state_code ('s24') in ac_cube.parquet must fail closed
    bad_case_run = tmp_path / "bad_case_run"
    build_state_roll_cubes(
        raw,
        bad_case_run,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )
    ac_path = bad_case_run / "ac_cube.parquet"
    ac_tbl = pq.read_table(ac_path)
    st_idx = ac_tbl.schema.get_field_index("state_code")
    ac_tbl = ac_tbl.set_column(st_idx, "state_code", pa.array(["s24"] * ac_tbl.num_rows, type=pa.string()))
    pq.write_table(ac_tbl.cast(AC_CUBE_SCHEMA), ac_path)
    with pytest.raises(ValueError, match="Non-canonical state_code"):
        merge_cube_runs(run_dirs=[bad_case_run], out_dir=tmp_path / "out_bad_case")

    # '..' inside roll_id must fail closed (prevents publishing cubes rejected by RemoteCubeCache)
    dotdot_run = tmp_path / "dotdot_run"
    build_state_roll_cubes(
        raw,
        dotdot_run,
        RollMetadata(state_code="S24", state_name="Uttar Pradesh", roll_id="2024-ge-final"),
        partition_by_state=True,
    )
    mpath = dotdot_run / "state_roll_manifest.parquet"
    mtbl = pq.read_table(mpath)
    r_idx = mtbl.schema.get_field_index("roll_id")
    mtbl = mtbl.set_column(r_idx, "roll_id", pa.array(["2024..final"] * mtbl.num_rows, type=pa.string()))
    pq.write_table(mtbl.cast(STATE_ROLL_MANIFEST_SCHEMA), mpath)
    with pytest.raises(ValueError, match="Invalid roll_id"):
        merge_cube_runs(run_dirs=[dotdot_run], out_dir=tmp_path / "out_dotdot")

    # Non-finite or tiny --max-total-mb CLI values must fail via argparse (SystemExit 2)
    for bad_mb in ("nan", "inf", "-5", "1e-9"):
        with pytest.raises(SystemExit) as exc:
            merge_cli_main(["--run-dir", str(mixed_run), "--out-dir", str(tmp_path / "cli_bad"), "--max-total-mb", bad_mb])
        assert exc.value.code == 2
