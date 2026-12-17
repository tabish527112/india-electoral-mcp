"""Deterministic zero-PII multi-state Parquet Cube merger & release packager.

Combines multiple per-(state, roll) `iemcp-build-cubes` output runs into a single
verified, `<150 MiB` release bundle ready for `$0/mo` HTTPS hosting on
HuggingFace Datasets, Cloudflare R2, or GitHub Releases:

1. Reads and fail-closed verifies every input run's core & booth Parquet files
   (`verify_output_cube_zero_pii()` + `validate_parquet_schema()`).
2. Enforces referential integrity across `state_roll_manifest.parquet`,
   `state_cube.parquet`, `ac_cube.parquet`, and per-state booth partitions,
   rejecting non-canonical keys, `".."` in `roll_id`, mixed partitioned+flat
   booth runs, and duplicate `(state_code, roll_id)` rows unless
   `--on-duplicate latest` is explicitly requested (compared by parsed UTC
   ISO-8601 `built_at_utc`).
3. Writes deterministically sorted ZSTD-9 Parquet outputs into staging dirs and
   promotes via atomic sibling-backup swap (with dual-output rollback on error):
   - `<out_dir>/state_roll_manifest.parquet`
   - `<out_dir>/state_cube.parquet`
   - `<out_dir>/ac_cube.parquet`
   - `<out_dir>/booth_cube/state_code=<CODE>/<roll_id>.parquet`
   - `<out_dir>/SHA256SUMS.txt`
4. Optionally exports a flat GitHub Releases asset bundle (`--flat-release-dir`)
   using `booth_cube__<STATE_CODE>__<ROLL_ID>.parquet` + flat `SHA256SUMS.txt`.
5. Enforces both per-file (`<= 50 MiB`, matching `cube_cache.py`) and total
   bundle (`<= 150 MiB` default) storage ceilings before promoting output.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from india_electoral_mcp.cube_builder import _write_strict_zstd_parquet
from india_electoral_mcp.cube_cache import MAX_SINGLE_CUBE_BYTES
from india_electoral_mcp.pii_guard import verify_output_cube_zero_pii
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    PAN_INDIA_BUDGET_BYTES,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    validate_parquet_schema,
)

STATE_CODE_RE = re.compile(r"^[SU][0-9]{2}$")
ROLL_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")

CORE_FILE_SCHEMAS: dict[str, pa.Schema] = {
    "state_roll_manifest.parquet": STATE_ROLL_MANIFEST_SCHEMA,
    "state_cube.parquet": STATE_CUBE_SCHEMA,
    "ac_cube.parquet": AC_CUBE_SCHEMA,
}


@dataclass(frozen=True)
class MergeResult:
    out_dir: str
    flat_release_dir: str | None
    runs_discovered: int
    runs_merged: int
    state_rolls: list[str]
    core_files: dict[str, int]
    booth_partitions: dict[str, int]
    total_parquet_bytes: int
    total_parquet_mb: float
    max_total_bytes: int
    within_budget: bool
    checksums_path: str
    flat_checksums_path: str | None


@dataclass(frozen=True)
class _LoadedRun:
    run_dir: Path
    manifest: pa.Table
    state_table: pa.Table
    ac_table: pa.Table
    booth_tables: dict[tuple[str, str], pa.Table]
    built_at_by_key: dict[tuple[str, str], datetime]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_utc_timestamp(raw: object, context: str) -> datetime:
    """Parse a timezone-aware ISO-8601 `built_at_utc` string into a UTC datetime."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"Missing or non-string built_at_utc in {context}.")
    text = raw.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"Malformed ISO-8601 built_at_utc '{raw}' in {context}.") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Naive (timezone-less) built_at_utc '{raw}' in {context}; UTC offset or 'Z' required.")
    return dt.astimezone(timezone.utc)


def _validate_state_roll_key(state_code: object, roll_id: object, context: str) -> tuple[str, str]:
    """Require canonical, normalized `state_code` and `roll_id` (no '..' or whitespace/case drift)."""
    if not isinstance(state_code, str) or state_code != state_code.strip().upper():
        raise ValueError(
            f"Non-canonical state_code '{state_code}' in {context}; must be stripped uppercase ^[SU][0-9]{{2}}$."
        )
    if not STATE_CODE_RE.fullmatch(state_code):
        raise ValueError(f"Invalid state_code '{state_code}' in {context}; must match ^[SU][0-9]{{2}}$.")

    if not isinstance(roll_id, str) or roll_id != roll_id.strip().lower():
        raise ValueError(
            f"Non-canonical roll_id '{roll_id}' in {context}; must be stripped lowercase ^[a-z0-9][a-z0-9._-]{{0,63}}$."
        )
    if ".." in roll_id or not ROLL_ID_RE.fullmatch(roll_id):
        raise ValueError(
            f"Invalid roll_id '{roll_id}' in {context}; must match ^[a-z0-9][a-z0-9._-]{{0,63}}$ without '..'."
        )
    return state_code, roll_id


def _assert_unique_keys(table: pa.Table, key_cols: list[str], label: str) -> None:
    cols = [table.column(c).to_pylist() for c in key_cols]
    seen: set[tuple[object, ...]] = set()
    for row_key in zip(*cols):
        if row_key in seen:
            raise ValueError(f"Duplicate primary key {row_key} detected in {label}.")
        seen.add(row_key)


def _path_pair_overlaps(a: Path, b: Path) -> bool:
    """Check parent/child/equal overlap across both lexical abspath and symlink-resolved paths."""
    a_forms = (Path(os.path.abspath(a)), a.resolve())
    b_forms = (Path(os.path.abspath(b)), b.resolve())
    for pa_form in a_forms:
        for pb_form in b_forms:
            if pa_form == pb_form or pa_form in pb_form.parents or pb_form in pa_form.parents:
                return True
    return False


def _validate_output_target(raw_path: Path, label: str, *, overwrite: bool) -> Path:
    """Validate and normalize an output directory path, blocking symlinks, root, and CWD."""
    if raw_path.is_symlink():
        raise ValueError(f"{label} '{raw_path}' cannot be a symbolic link.")
    abs_path = Path(os.path.abspath(raw_path))
    if abs_path.is_symlink():
        raise ValueError(f"{label} '{raw_path}' cannot be a symbolic link.")
    res_path = abs_path.resolve()
    if abs_path == abs_path.parent or res_path == res_path.parent:
        raise ValueError(f"{label} '{raw_path}' cannot be the filesystem root.")
    cwd_res = Path.cwd().resolve()
    if res_path == cwd_res or cwd_res in res_path.parents or res_path in cwd_res.parents:
        # Specifically reject targeting CWD or an ancestor of CWD (e.g. '.' or '..')
        if res_path == cwd_res or res_path in cwd_res.parents:
            raise ValueError(
                f"{label} '{raw_path}' cannot target the current working directory or an ancestor of it."
            )
    if abs_path.exists():
        if not abs_path.is_dir():
            raise ValueError(f"{label} '{raw_path}' exists and is not a directory.")
        if any(abs_path.iterdir()) and not overwrite:
            raise FileExistsError(
                f"{label} '{raw_path}' already exists and is non-empty; pass --overwrite to replace."
            )
    return abs_path


def _discover_run_dirs(
    runs_dir: Path | None,
    explicit_run_dirs: list[Path] | None,
) -> tuple[list[Path], list[Path]]:
    """Return (resolved_unique_run_dirs, raw_input_paths_for_overlap_checks)."""
    found: list[Path] = []
    seen: set[Path] = set()
    raw_inputs: list[Path] = []

    def _add(p: Path) -> None:
        raw_inputs.append(p)
        rp = p.resolve()
        if rp not in seen:
            seen.add(rp)
            found.append(rp)

    if explicit_run_dirs:
        for d in explicit_run_dirs:
            if not d.is_dir():
                raise FileNotFoundError(f"Run directory does not exist: {d}")
            _add(d)

    if runs_dir is not None:
        if not runs_dir.is_dir():
            raise FileNotFoundError(f"Runs directory does not exist: {runs_dir}")
        raw_inputs.append(runs_dir)
        for manifest in sorted(runs_dir.rglob("state_roll_manifest.parquet")):
            rel = manifest.relative_to(runs_dir)
            if any(part.startswith(".") for part in rel.parts):
                continue
            _add(manifest.parent)

    if not found:
        raise ValueError("No cube build runs found (expected state_roll_manifest.parquet).")
    return sorted(found), raw_inputs


def _load_and_verify_run(run_dir: Path) -> _LoadedRun:
    # 1. Verify and load required core files
    core_tables: dict[str, pa.Table] = {}
    for filename, schema in CORE_FILE_SCHEMAS.items():
        path = run_dir / filename
        if not path.is_file():
            raise FileNotFoundError(f"Missing required core cube '{filename}' in run directory {run_dir}.")
        verify_output_cube_zero_pii(path, schema.names)
        validate_parquet_schema(path, schema)
        core_tables[filename] = pq.read_table(path).select(schema.names).cast(schema, safe=True)

    manifest = core_tables["state_roll_manifest.parquet"]
    state_table = core_tables["state_cube.parquet"]
    ac_table = core_tables["ac_cube.parquet"]

    if manifest.num_rows == 0:
        raise ValueError(f"Empty state_roll_manifest.parquet in run directory {run_dir}.")

    manifest_keys: set[tuple[str, str]] = set()
    built_at_by_key: dict[tuple[str, str], datetime] = {}
    manifest_ctx = str(run_dir / "state_roll_manifest.parquet")
    for row in manifest.select(["state_code", "roll_id", "built_at_utc"]).to_pylist():
        key = _validate_state_roll_key(row["state_code"], row["roll_id"], manifest_ctx)
        if key in manifest_keys:
            raise ValueError(f"Duplicate (state_code, roll_id) {key} inside {manifest_ctx}.")
        manifest_keys.add(key)
        built_at_by_key[key] = _parse_utc_timestamp(row["built_at_utc"], manifest_ctx)

    state_keys: set[tuple[str, str]] = set()
    state_ctx = str(run_dir / "state_cube.parquet")
    for row in state_table.select(["state_code", "roll_id"]).to_pylist():
        key = _validate_state_roll_key(row["state_code"], row["roll_id"], state_ctx)
        if key in state_keys:
            raise ValueError(f"Duplicate (state_code, roll_id) {key} inside {state_ctx}.")
        state_keys.add(key)

    ac_keys: set[tuple[str, str]] = set()
    ac_ctx = str(run_dir / "ac_cube.parquet")
    for row in ac_table.select(["state_code", "roll_id"]).to_pylist():
        ac_keys.add(_validate_state_roll_key(row["state_code"], row["roll_id"], ac_ctx))
    _assert_unique_keys(ac_table, ["state_code", "roll_id", "ac_no"], ac_ctx)

    if state_keys != manifest_keys:
        raise ValueError(
            f"Referential mismatch in {run_dir}: manifest keys {sorted(manifest_keys)} != state_cube keys {sorted(state_keys)}."
        )
    if ac_keys != manifest_keys:
        raise ValueError(
            f"Referential mismatch in {run_dir}: manifest keys {sorted(manifest_keys)} != ac_cube keys {sorted(ac_keys)}."
        )

    # 2. Discover, verify, and split booth cubes by (state_code, roll_id)
    partitioned_files: list[Path] = []
    partition_root = run_dir / "booth_cube"
    if partition_root.is_dir():
        for p in sorted(partition_root.rglob("*.parquet")):
            rel = p.relative_to(partition_root)
            if any(part.startswith(".") for part in rel.parts):
                continue
            partitioned_files.append(p)
    flat_booth = run_dir / "booth_cube.parquet"
    has_flat = flat_booth.is_file()

    if partitioned_files and has_flat:
        raise ValueError(
            f"Ambiguous run directory {run_dir}: contains both partitioned booth_cube/ "
            "and flat booth_cube.parquet. Clean stale files before merging."
        )

    booth_files = partitioned_files if partitioned_files else ([flat_booth] if has_flat else [])
    if not booth_files:
        raise FileNotFoundError(
            f"No booth cube Parquet files found under {run_dir} "
            "(expected booth_cube/state_code=*/*.parquet or booth_cube.parquet)."
        )

    raw_booth_tables: list[pa.Table] = []
    for bf in booth_files:
        verify_output_cube_zero_pii(bf, BOOTH_CUBE_SCHEMA.names)
        validate_parquet_schema(bf, BOOTH_CUBE_SCHEMA)
        raw_booth_tables.append(pq.read_table(bf).select(BOOTH_CUBE_SCHEMA.names).cast(BOOTH_CUBE_SCHEMA, safe=True))

    combined_booth = pa.concat_tables(raw_booth_tables)
    booth_by_key: dict[tuple[str, str], list[int]] = {}
    st_col = combined_booth.column("state_code").to_pylist()
    rl_col = combined_booth.column("roll_id").to_pylist()
    booth_ctx = str(run_dir / "booth_cube")
    for idx, (st_raw, rl_raw) in enumerate(zip(st_col, rl_col)):
        key = _validate_state_roll_key(st_raw, rl_raw, booth_ctx)
        booth_by_key.setdefault(key, []).append(idx)

    if set(booth_by_key.keys()) != manifest_keys:
        raise ValueError(
            f"Referential mismatch in {run_dir}: manifest keys {sorted(manifest_keys)} != booth_cube keys {sorted(booth_by_key.keys())}."
        )

    booth_tables: dict[tuple[str, str], pa.Table] = {}
    for key, indices in booth_by_key.items():
        part_tbl = combined_booth.take(indices)
        _assert_unique_keys(part_tbl, ["ac_no", "part_no"], f"booth_cube {key} in {run_dir}")
        booth_tables[key] = part_tbl

    return _LoadedRun(
        run_dir=run_dir,
        manifest=manifest,
        state_table=state_table,
        ac_table=ac_table,
        booth_tables=booth_tables,
        built_at_by_key=built_at_by_key,
    )


def _filter_table_by_key(table: pa.Table, state_code: str, roll_id: str) -> pa.Table:
    st_col = table.column("state_code").to_pylist()
    rl_col = table.column("roll_id").to_pylist()
    keep = [
        idx
        for idx, (st, rl) in enumerate(zip(st_col, rl_col))
        if st == state_code and rl == roll_id
    ]
    return table.take(keep)


def _write_sha256sums(root_dir: Path) -> Path:
    parquet_files = sorted(
        (
            p
            for p in root_dir.rglob("*.parquet")
            if not any(part.startswith(".") for part in p.relative_to(root_dir).parts)
        ),
        key=lambda p: p.relative_to(root_dir).as_posix(),
    )
    lines = [
        f"{_sha256_file(p)}  {p.relative_to(root_dir).as_posix()}\n"
        for p in parquet_files
    ]
    checksums_path = root_dir / "SHA256SUMS.txt"
    checksums_path.write_text("".join(lines), encoding="utf-8")
    return checksums_path


def _promote_stage_dirs_atomically(
    pairs: list[tuple[Path, Path]],
    *,
    overwrite: bool,
) -> None:
    """Promote one or more (stage_dir, target_dir) pairs using sibling-backup swap with rollback."""
    swapped: list[tuple[Path, Path, Path | None]] = []  # (stage_dir, target_dir, backup_dir)
    try:
        for stage_dir, target_dir in pairs:
            if target_dir.is_symlink():
                raise ValueError(f"Output directory '{target_dir}' cannot be a symbolic link.")
            backup_dir: Path | None = None
            if target_dir.exists():
                if not target_dir.is_dir():
                    raise ValueError(f"Output path exists and is not a directory: {target_dir}")
                if any(target_dir.iterdir()) and not overwrite:
                    raise FileExistsError(
                        f"Output directory '{target_dir}' already exists and is non-empty; pass --overwrite to replace."
                    )
                backup_parent = target_dir.parent
                backup_dir = Path(tempfile.mkdtemp(prefix=".iemcp_merge_bak_", dir=str(backup_parent)))
                backup_dir.rmdir()
                os.replace(target_dir, backup_dir)
            target_dir.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.replace(stage_dir, target_dir)
            except BaseException:
                if backup_dir is not None and backup_dir.exists() and not target_dir.exists():
                    os.replace(backup_dir, target_dir)
                raise
            swapped.append((stage_dir, target_dir, backup_dir))
    except BaseException:
        # Roll back all previously swapped targets before re-raising
        for stage_dir, target_dir, backup_dir in reversed(swapped):
            try:
                if target_dir.exists() and not stage_dir.exists():
                    os.replace(target_dir, stage_dir)
                if backup_dir is not None and backup_dir.exists() and not target_dir.exists():
                    os.replace(backup_dir, target_dir)
            except OSError:
                pass
        raise

    # All swaps succeeded — safely remove sibling backups
    for _stage_dir, _target_dir, backup_dir in swapped:
        if backup_dir is not None and backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def merge_cube_runs(
    *,
    out_dir: str | Path,
    runs_dir: str | Path | None = None,
    run_dirs: list[str | Path] | None = None,
    flat_release_dir: str | Path | None = None,
    on_duplicate: str = "error",
    max_total_bytes: int = PAN_INDIA_BUDGET_BYTES,
    max_single_file_bytes: int = MAX_SINGLE_CUBE_BYTES,
    overwrite: bool = False,
) -> MergeResult:
    """Merge verified per-state/roll build runs into a deterministic zero-PII release bundle."""
    if on_duplicate not in ("error", "latest"):
        raise ValueError("on_duplicate must be 'error' or 'latest'.")
    if max_total_bytes <= 0 or max_single_file_bytes <= 0:
        raise ValueError("Byte budget ceilings must be > 0.")

    raw_out = Path(out_dir)
    raw_flat = Path(flat_release_dir) if flat_release_dir is not None else None
    runs_path = Path(runs_dir) if runs_dir is not None else None
    explicit_paths = [Path(p) for p in run_dirs] if run_dirs else None

    out_path = _validate_output_target(raw_out, "--out-dir", overwrite=overwrite)
    flat_path = (
        _validate_output_target(raw_flat, "--flat-release-dir", overwrite=overwrite)
        if raw_flat is not None
        else None
    )

    discovered, raw_inputs = _discover_run_dirs(runs_path, explicit_paths)

    # Guard against destructive path overlaps across both raw and resolved paths
    for inp in [*discovered, *raw_inputs]:
        if _path_pair_overlaps(out_path, inp):
            raise ValueError(f"--out-dir '{out_path}' cannot overlap input run path '{inp}'.")
        if flat_path is not None and _path_pair_overlaps(flat_path, inp):
            raise ValueError(f"--flat-release-dir '{flat_path}' cannot overlap input run path '{inp}'.")
    if flat_path is not None and _path_pair_overlaps(out_path, flat_path):
        raise ValueError(f"--out-dir '{out_path}' and --flat-release-dir '{flat_path}' cannot overlap.")

    loaded_runs = [_load_and_verify_run(d) for d in discovered]

    # Resolve (state_code, roll_id) -> winning run using parsed UTC datetimes
    winner_by_key: dict[tuple[str, str], tuple[datetime, Path, _LoadedRun]] = {}
    for run in loaded_runs:
        for key, built_at_dt in run.built_at_by_key.items():
            if key in winner_by_key:
                prev_dt, prev_dir, _ = winner_by_key[key]
                if on_duplicate == "error":
                    raise ValueError(
                        f"Duplicate (state_code, roll_id) {key} found in '{prev_dir}' and '{run.run_dir}'. "
                        "Pass --on-duplicate latest to keep the newest built_at_utc run."
                    )
                if (built_at_dt, str(run.run_dir)) > (prev_dt, str(prev_dir)):
                    winner_by_key[key] = (built_at_dt, run.run_dir, run)
            else:
                winner_by_key[key] = (built_at_dt, run.run_dir, run)

    sorted_keys = sorted(winner_by_key.keys())
    contributing_runs = {winner_by_key[k][1] for k in sorted_keys}

    manifest_parts = [
        _filter_table_by_key(winner_by_key[k][2].manifest, k[0], k[1]) for k in sorted_keys
    ]
    state_parts = [
        _filter_table_by_key(winner_by_key[k][2].state_table, k[0], k[1]) for k in sorted_keys
    ]
    ac_parts = [
        _filter_table_by_key(winner_by_key[k][2].ac_table, k[0], k[1]) for k in sorted_keys
    ]

    merged_manifest = pa.concat_tables(manifest_parts).sort_by(
        [("state_code", "ascending"), ("roll_id", "ascending")]
    )
    merged_state = pa.concat_tables(state_parts).sort_by(
        [("state_code", "ascending"), ("roll_id", "ascending")]
    )
    merged_ac = pa.concat_tables(ac_parts).sort_by(
        [("state_code", "ascending"), ("roll_id", "ascending"), ("ac_no", "ascending")]
    )

    _assert_unique_keys(merged_manifest, ["state_code", "roll_id"], "merged state_roll_manifest")
    _assert_unique_keys(merged_state, ["state_code", "roll_id"], "merged state_cube")
    _assert_unique_keys(merged_ac, ["state_code", "roll_id", "ac_no"], "merged ac_cube")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    stage_out = Path(tempfile.mkdtemp(prefix=".iemcp_merge_out_", dir=str(out_path.parent)))
    stage_flat: Path | None = None
    if flat_path is not None:
        flat_path.parent.mkdir(parents=True, exist_ok=True)
        stage_flat = Path(tempfile.mkdtemp(prefix=".iemcp_merge_flat_", dir=str(flat_path.parent)))

    try:
        core_sizes: dict[str, int] = {}
        for filename, table, schema in (
            ("state_roll_manifest.parquet", merged_manifest, STATE_ROLL_MANIFEST_SCHEMA),
            ("state_cube.parquet", merged_state, STATE_CUBE_SCHEMA),
            ("ac_cube.parquet", merged_ac, AC_CUBE_SCHEMA),
        ):
            target = stage_out / filename
            sz = _write_strict_zstd_parquet(table, schema, target)
            if sz > max_single_file_bytes:
                raise ValueError(
                    f"Merged core file '{filename}' ({sz:,} bytes) exceeded single-file ceiling ({max_single_file_bytes:,} bytes)."
                )
            core_sizes[filename] = sz
            if stage_flat is not None:
                shutil.copy2(target, stage_flat / filename)

        booth_sizes: dict[str, int] = {}
        for st, rl in sorted_keys:
            booth_tbl = winner_by_key[(st, rl)][2].booth_tables[(st, rl)].sort_by(
                [("ac_no", "ascending"), ("part_no", "ascending")]
            )
            rel_posix = f"booth_cube/state_code={st}/{rl}.parquet"
            target = stage_out / rel_posix
            sz = _write_strict_zstd_parquet(booth_tbl, BOOTH_CUBE_SCHEMA, target)
            if sz > max_single_file_bytes:
                raise ValueError(
                    f"Merged booth partition '{rel_posix}' ({sz:,} bytes) exceeded single-file ceiling ({max_single_file_bytes:,} bytes)."
                )
            booth_sizes[rel_posix] = sz
            if stage_flat is not None:
                flat_name = f"booth_cube__{st}__{rl}.parquet"
                shutil.copy2(target, stage_flat / flat_name)

        total_bytes = sum(core_sizes.values()) + sum(booth_sizes.values())
        total_mb = round(total_bytes / (1024 * 1024), 4)
        if total_bytes > max_total_bytes:
            raise ValueError(
                f"Merged Parquet bundle ({total_mb:.2f} MiB, {total_bytes:,} bytes) exceeded "
                f"budget ceiling ({max_total_bytes / (1024 * 1024):.2f} MiB)."
            )

        _write_sha256sums(stage_out)
        if stage_flat is not None:
            _write_sha256sums(stage_flat)

        promote_pairs: list[tuple[Path, Path]] = [(stage_out, out_path)]
        if stage_flat is not None and flat_path is not None:
            promote_pairs.append((stage_flat, flat_path))
        _promote_stage_dirs_atomically(promote_pairs, overwrite=overwrite)

        return MergeResult(
            out_dir=str(out_path),
            flat_release_dir=str(flat_path) if flat_path is not None else None,
            runs_discovered=len(discovered),
            runs_merged=len(contributing_runs),
            state_rolls=[f"{st}/{rl}" for st, rl in sorted_keys],
            core_files=core_sizes,
            booth_partitions=booth_sizes,
            total_parquet_bytes=total_bytes,
            total_parquet_mb=round(total_bytes / (1024 * 1024), 2),
            max_total_bytes=max_total_bytes,
            within_budget=total_bytes <= max_total_bytes,
            checksums_path=str(out_path / "SHA256SUMS.txt"),
            flat_checksums_path=str(flat_path / "SHA256SUMS.txt") if flat_path is not None else None,
        )
    except BaseException:
        shutil.rmtree(stage_out, ignore_errors=True)
        if stage_flat is not None:
            shutil.rmtree(stage_flat, ignore_errors=True)
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Merge multiple zero-PII iemcp-build-cubes runs into a single <150 MiB mirror bundle."
    )
    parser.add_argument(
        "--runs-dir",
        type=Path,
        default=None,
        help="Root directory containing per-(state, roll) build run subdirectories.",
    )
    parser.add_argument(
        "--run-dir",
        action="append",
        type=Path,
        default=None,
        help="Explicit build run directory (may be passed multiple times).",
    )
    parser.add_argument(
        "--out-dir",
        required=True,
        type=Path,
        help="Output directory for the merged nested mirror bundle (HuggingFace / R2 layout).",
    )
    parser.add_argument(
        "--flat-release-dir",
        type=Path,
        default=None,
        help="Optional directory to also export flat GitHub Releases assets (`booth_cube__<STATE>__<ROLL>.parquet`).",
    )
    parser.add_argument(
        "--on-duplicate",
        choices=["error", "latest"],
        default="error",
        help="Policy when two runs contain the same (state_code, roll_id): 'error' (default) or 'latest' (by built_at_utc).",
    )
    parser.add_argument(
        "--max-total-mb",
        type=float,
        default=PAN_INDIA_BUDGET_BYTES / (1024 * 1024),
        help="Maximum total Parquet bundle size in MiB (default: 150.0).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow replacing an existing non-empty --out-dir or --flat-release-dir.",
    )
    args = parser.parse_args(argv)

    if args.runs_dir is None and not args.run_dir:
        parser.error("Provide --runs-dir and/or at least one --run-dir.")
    if not math.isfinite(args.max_total_mb) or args.max_total_mb <= 0:
        parser.error("--max-total-mb must be a finite number > 0.")
    max_total_bytes = int(args.max_total_mb * 1024 * 1024)
    if max_total_bytes <= 0:
        parser.error("--max-total-mb is too small (truncates to 0 bytes).")

    res = merge_cube_runs(
        out_dir=args.out_dir,
        runs_dir=args.runs_dir,
        run_dirs=args.run_dir,
        flat_release_dir=args.flat_release_dir,
        on_duplicate=args.on_duplicate,
        max_total_bytes=max_total_bytes,
        overwrite=args.overwrite,
    )
    print(json.dumps(asdict(res), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
