"""Fail-closed HTTPS lazy remote Parquet Cube auto-cacher.

Enables zero-setup `uvx india-electoral-mcp` usage against open object storage
(GitHub Releases, HuggingFace Datasets, or Cloudflare R2):
- Fetches `<3.5 MB` core cubes (`state_roll_manifest.parquet`, `state_cube.parquet`,
  `ac_cube.parquet`) once into `~/.cache/india-electoral-mcp/<mirror-hash>/`.
- Lazy-fetches per-state booth cubes (`booth_cube/state_code=<CODE>/<roll_id>.parquet`)
  only when a tool queries that state.
- Security invariants:
  * HTTPS-only with SSRF guard rejecting private, loopback, link-local, and metadata hosts.
  * Strict relative-path & roll_id validation preventing path traversal.
  * Bounded download size cap (50 MB per Parquet file).
  * Atomic temp-file write + fail-closed `verify_output_cube_zero_pii()` and
    `validate_parquet_schema()` BEFORE promoting any remote file into the cache.
"""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import socket
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Callable

import pyarrow as pa
import pyarrow.parquet as pq

from india_electoral_mcp.pii_guard import verify_output_cube_zero_pii
from india_electoral_mcp.schema_contract import (
    AC_CUBE_SCHEMA,
    BOOTH_CUBE_SCHEMA,
    STATE_CUBE_SCHEMA,
    STATE_ROLL_MANIFEST_SCHEMA,
    validate_parquet_schema,
)

MAX_SINGLE_CUBE_BYTES = 50 * 1024 * 1024  # 50 MiB hard ceiling per downloaded Parquet file
DEFAULT_TIMEOUT_SECONDS = 30
STATE_CODE_RE = re.compile(r"^[SU][0-9]{2}$")
ROLL_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")

CORE_CUBE_SCHEMAS: dict[str, pa.Schema] = {
    "state_roll_manifest.parquet": STATE_ROLL_MANIFEST_SCHEMA,
    "state_cube.parquet": STATE_CUBE_SCHEMA,
    "ac_cube.parquet": AC_CUBE_SCHEMA,
}

FetcherFn = Callable[[str, int, int], bytes]


def _is_forbidden_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return _is_forbidden_ip(ip_obj.ipv4_mapped)
    return (
        not ip_obj.is_global
        or ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def validate_remote_base_url(
    base_url: str,
    *,
    resolve_dns: bool = True,
    allow_query: bool = False,
) -> str:
    """Validate an HTTPS URL and reject loopback, private, link-local, or internal hosts.

    Base URLs forbid query strings (`allow_query=False`); redirected presigned CDN URLs
    (GitHub Releases / HuggingFace) set `allow_query=True` while preserving strict HTTPS,
    credential, fragment, hostname, and global-IP checks.
    """
    cleaned = base_url.strip().rstrip("/")
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme.lower() != "https":
        raise ValueError("Remote cube URL must use https:// scheme.")
    if not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("Remote cube URL must have a clean hostname without embedded credentials.")
    if parsed.fragment or (parsed.query and not allow_query):
        raise ValueError("Remote cube URL must not contain disallowed query strings or fragments.")
    host = parsed.hostname.lower().rstrip(".")
    if host in ("localhost", "ip6-localhost") or host.endswith((".local", ".internal", ".localhost")):
        raise ValueError("Remote cube URL cannot target local or internal hostnames.")

    # Direct IP literal check (covers IPv4, IPv6, CGNAT, and IPv4-mapped IPv6)
    try:
        ip_lit = ipaddress.ip_address(host)
        if _is_forbidden_ip(ip_lit):
            raise ValueError("Remote cube URL cannot target non-global or private IPs.")
        return cleaned
    except ValueError as exc:
        if "cannot target" in str(exc):
            raise

    if resolve_dns:
        try:
            infos = socket.getaddrinfo(host, parsed.port or 443, proto=socket.IPPROTO_TCP)
        except socket.gaierror as exc:
            raise ValueError(f"Could not resolve remote cube host '{host}': {exc}") from exc
        for _fam, _type, _proto, _canon, sockaddr in infos:
            ip_val = ipaddress.ip_address(sockaddr[0])
            if _is_forbidden_ip(ip_val):
                raise ValueError(
                    "Remote cube host resolved to a forbidden non-global or private IP."
                )

    return cleaned


class _NoPrivateRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Re-validate every HTTP redirect target against HTTPS + SSRF rules (allowing presigned queries)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        validate_remote_base_url(newurl, resolve_dns=True, allow_query=True)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _default_https_fetch(url: str, timeout: int, max_bytes: int) -> bytes:
    """Stream-download up to `max_bytes` from a validated HTTPS URL."""
    validate_remote_base_url(url, resolve_dns=True, allow_query=True)
    opener = urllib.request.build_opener(_NoPrivateRedirectHandler)
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "india-electoral-mcp/0.2.0 (+https://github.com/tabish527112/india-electoral-mcp)"},
    )
    with opener.open(req, timeout=timeout) as resp:
        chunks: list[bytes] = []
        total = 0
        while True:
            buf = resp.read(256 * 1024)
            if not buf:
                break
            total += len(buf)
            if total > max_bytes:
                raise ValueError(f"Remote Parquet file exceeded {max_bytes} byte safety ceiling.")
            chunks.append(buf)
        return b"".join(chunks)


def default_cache_root() -> Path:
    env_cache = os.environ.get("INDIA_ELECTORAL_CACHE_DIR")
    if env_cache:
        return Path(env_cache).expanduser()
    xdg = os.environ.get("XDG_CACHE_HOME")
    if xdg:
        return Path(xdg).expanduser() / "india-electoral-mcp"
    return Path.home() / ".cache" / "india-electoral-mcp"


class RemoteCubeCache:
    """Lazy, fail-closed HTTPS mirror cache for <150 MB zero-PII Parquet Cubes."""

    def __init__(
        self,
        base_url: str,
        *,
        cache_dir: str | Path | None = None,
        timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
        fetcher: FetcherFn | None = None,
        validate_dns: bool = True,
    ) -> None:
        self.base_url = validate_remote_base_url(base_url, resolve_dns=validate_dns, allow_query=False)
        self.timeout_seconds = int(timeout_seconds)
        self._fetcher = fetcher or _default_https_fetch

        root = Path(cache_dir).expanduser() if cache_dir is not None else default_cache_root()
        mirror_id = hashlib.sha256(self.base_url.encode("utf-8")).hexdigest()[:12]
        self.local_dir = root / f"mirror_{mirror_id}"
        self.local_dir.mkdir(parents=True, exist_ok=True)

    def _safe_target_path(self, rel_path: str) -> Path:
        if not rel_path or rel_path.startswith("/") or ".." in rel_path or "\x00" in rel_path:
            raise ValueError("Unsafe relative cube path rejected.")
        if not rel_path.endswith(".parquet"):
            raise ValueError("Only .parquet cube artifacts may be cached.")
        target = (self.local_dir / rel_path).resolve()
        if not str(target).startswith(str(self.local_dir.resolve()) + os.sep):
            raise ValueError("Resolved cache path escapes cache directory.")
        return target

    def _download_and_verify(
        self,
        rel_path: str,
        expected_schema: pa.Schema,
        *,
        remote_rel_path: str | None = None,
    ) -> Path | None:
        """Atomically fetch, zero-PII verify, schema-validate, and promote a Parquet file."""
        target = self._safe_target_path(rel_path)
        if target.is_file():
            return target

        remote_key = (remote_rel_path or rel_path).lstrip("/")
        if ".." in remote_key or "\x00" in remote_key or not remote_key.endswith(".parquet"):
            raise ValueError("Unsafe remote relative cube path rejected.")
        url = f"{self.base_url}/{remote_key}"
        try:
            payload = self._fetcher(url, self.timeout_seconds, MAX_SINGLE_CUBE_BYTES)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise

        target.parent.mkdir(parents=True, exist_ok=True)
        # Non-.parquet temp suffix prevents concurrent readers from scanning unverified bytes (Critic P1-2)
        fd, tmp_name = tempfile.mkstemp(prefix=".tmp_", suffix=".tmp", dir=str(target.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(payload)
            # Fail-closed zero-PII & Arrow schema check BEFORE promoting into cache!
            verify_output_cube_zero_pii(tmp_path, expected_schema.names)
            validate_parquet_schema(tmp_path, expected_schema)
            os.replace(tmp_path, target)
            return target
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise

    def ensure_core_cubes(self) -> Path:
        """Fetch <3.5 MB core cubes (manifest, state_cube, ac_cube) if not yet cached."""
        for rel_name, schema in CORE_CUBE_SCHEMAS.items():
            self._download_and_verify(rel_name, schema)
        return self.local_dir

    def ensure_state_booth_cubes(self, state_code: str) -> list[Path]:
        """Lazy-fetch all booth cube roll partitions listed in manifest for `state_code`.

        Supports both nested R2/HuggingFace paths (`booth_cube/state_code=S24/<roll>.parquet`)
        and flat GitHub Releases asset names (`booth_cube__S24__<roll>.parquet`).
        """
        st = state_code.strip().upper()
        if not STATE_CODE_RE.match(st):
            raise ValueError("Invalid ECI state_code for remote booth cache fetch.")

        self.ensure_core_cubes()
        manifest_path = self.local_dir / "state_roll_manifest.parquet"
        if not manifest_path.is_file():
            return []

        tbl = pq.read_table(manifest_path, columns=["state_code", "roll_id"])
        rolls: list[str] = []
        for row in tbl.to_pylist():
            if str(row["state_code"]).strip().upper() == st:
                rid = str(row["roll_id"]).strip().lower()
                if ROLL_ID_RE.match(rid) and rid not in rolls:
                    rolls.append(rid)

        cached_files: list[Path] = []
        seen_paths: set[Path] = set()
        for rid in rolls:
            local_rel = f"booth_cube/state_code={st}/{rid}.parquet"
            # 1. Nested R2 / HuggingFace layout
            got = self._download_and_verify(local_rel, BOOTH_CUBE_SCHEMA)
            # 2. Flat GitHub Releases asset layout (`booth_cube__S24__2024-ge-final.parquet`)
            if got is None:
                got = self._download_and_verify(
                    local_rel,
                    BOOTH_CUBE_SCHEMA,
                    remote_rel_path=f"booth_cube__{st}__{rid}.parquet",
                )
            if got is not None:
                if got not in seen_paths:
                    seen_paths.add(got)
                    cached_files.append(got)
                continue
            # 3. Single-file per-state fallback
            rel_flat = f"booth_cube/state_code={st}/booth_cube.parquet"
            got_flat = self._download_and_verify(rel_flat, BOOTH_CUBE_SCHEMA)
            if got_flat is not None and got_flat not in seen_paths:
                seen_paths.add(got_flat)
                cached_files.append(got_flat)
        return cached_files
