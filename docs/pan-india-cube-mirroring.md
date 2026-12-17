# Pan-India Zero-PII Parquet Cube Mirroring Playbook (`$0/mo`)

> **Independent Civic Open-Source Project (Non-Government):** `india-electoral-mcp` is not affiliated with the Election Commission of India (ECI). Every cube built and published via this playbook is **strictly zero-PII** (pre-aggregated booth/AC/state counts only, verified fail-closed before upload). Never commit `.parquet` files to `main`.

This playbook documents the exact end-to-end steps to build state-partitioned `<150 MB` zero-PII Parquet Cubes from [S1d Labs' The ECI Project](https://labs.s1d.me/the-eci-project), merge multi-state/multi-roll outputs into a single release bundle, mirror them at **`$0/mo`** on **HuggingFace Datasets**, **Cloudflare R2**, or **GitHub Releases**, and verify live HTTPS lazy-caching with `india-electoral-mcp`.

---

## Required Mirror Layout

`india_electoral_mcp.cube_cache.RemoteCubeCache` supports two exact layouts over `https://`:

```text
<BASE_URL>/
├── state_roll_manifest.parquet                  # Core (<100 KB) — fetched once
├── state_cube.parquet                           # Core (<200 KB) — fetched once
├── ac_cube.parquet                              # Core (<3.0 MB) — fetched once
├── SHA256SUMS.txt                               # Checksums for auditability
└── booth_cube/                                  # Lazy-fetched per state on demand
    ├── state_code=S24/
    │   ├── 2024-ge-final.parquet
    │   └── 2026-sir-final.parquet
    └── state_code=S13/
        └── 2024-ge-final.parquet
```

*(Flat GitHub Releases fallback: if the mirror serves flat assets at the root, `cube_cache.py` automatically falls back to `booth_cube__<STATE_CODE>__<ROLL_ID>.parquet`, e.g. `booth_cube__S24__2024-ge-final.parquet`.)*

---

## Step 1 — Build & Merge State-Partitioned Cubes Locally (Zero PII)

### 1.1 Environment Setup

```bash
git clone https://github.com/tabish527112/india-electoral-mcp.git
cd india-electoral-mcp

uv venv .venv
uv pip install --python .venv/bin/python -e ".[dev]"
```

Download S1d Labs' deterministically hashed public Parquet files (`labs.s1d.me/the-eci-project`) into the gitignored `data/raw/` directory (for example `data/raw/S24_2024-ge-final.parquet`, `data/raw/S13_2024-ge-final.parquet`).

### 1.2 Build Per-State / Per-Roll Cubes

Run `iemcp-build-cubes --partition-by-state` for each state/roll input into its own staging folder under `data/cubes/runs/`. Every run executes `inspect_input_parquet_for_pii()` **before** aggregation and `verify_output_cube_zero_pii()` + `validate_parquet_schema()` **before** completing:

```bash
# Single state + roll example (Uttar Pradesh, 2024 General Election Final Roll)
.venv/bin/iemcp-build-cubes \
  --input data/raw/S24_2024-ge-final.parquet \
  --out-dir data/cubes/runs/S24_2024-ge-final \
  --state S24 \
  --state-name "Uttar Pradesh" \
  --roll 2024-ge-final \
  --quality-tier note \
  --quality-note "S1d Labs hashed public release" \
  --missing-parts 0 \
  --partition-by-state
```

> **Tip:** `--state` and `--roll` are auto-inferred from S1d Labs' `source` and `roll` columns when present, so you only need to pass them explicitly if an upstream file omits them. Pass `--quality-tier` (`verified` | `note` | `preliminary`) and `--missing-parts` matching S1d Labs' published coverage table for that state-roll.

For batch builds across multiple downloaded files, loop over a manifest CSV (`input_path,state_code,state_name,roll_id,quality_tier,missing_parts`):

```bash
while IFS=, read -r input_path state_code state_name roll_id quality_tier missing_parts; do
  [[ "$input_path" == "input_path" || -z "$input_path" ]] && continue
  .venv/bin/iemcp-build-cubes \
    --input "$input_path" \
    --out-dir "data/cubes/runs/${state_code}_${roll_id}" \
    --state "$state_code" \
    --state-name "$state_name" \
    --roll "$roll_id" \
    --quality-tier "$quality_tier" \
    --missing-parts "$missing_parts" \
    --partition-by-state
done < data/raw/build_manifest.csv
```

### 1.3 Merge Runs into a Single Mirror Bundle & Verify `<150 MiB` Budget

Each `iemcp-build-cubes` run outputs its own `ac_cube.parquet`, `state_cube.parquet`, `state_roll_manifest.parquet`, and booth cube (`booth_cube/state_code=<CODE>/<roll_id>.parquet` or `booth_cube.parquet`). Run **`iemcp-merge-cubes`** to deterministically combine all runs into `dist/pan_india_cubes/` with fail-closed zero-PII checks, Arrow schema validation, primary-key uniqueness checks, `<50 MiB` per-file & `<150 MiB` total budget enforcement, and reproducible `SHA256SUMS.txt`:

```bash
.venv/bin/iemcp-merge-cubes \
  --runs-dir data/cubes/runs \
  --out-dir dist/pan_india_cubes \
  --overwrite

# Verify generated checksums cleanly
(cd dist/pan_india_cubes && sha256sum -c SHA256SUMS.txt)
```

> **Duplicate `(state_code, roll_id)` safety:** By default (`--on-duplicate error`), `iemcp-merge-cubes` fails closed if two run directories contain the same `(state_code, roll_id)`. Pass `--on-duplicate latest` to deterministically keep the run with the newest `built_at_utc` timestamp. Pass `--flat-release-dir dist/gh_release_assets` in the same command if you also want flat GitHub Releases assets exported.

---

## Step 2 — Publish to `$0/mo` Open HTTPS Storage

Choose **Option A (HuggingFace Datasets)** for fastest zero-ops public civic hosting, **Option B (Cloudflare R2)** for custom-domain zero-egress CDN + future browser DuckDB-WASM CORS support, or **Option C (GitHub Releases / Orphan Data Branch)** for small previews.

### Option A — HuggingFace Datasets (`$0/mo`, Recommended)

1. Install the HuggingFace CLI and authenticate:

   ```bash
   uv pip install --python .venv/bin/python "huggingface_hub[cli]"
   .venv/bin/hf auth login
   ```

2. Create a public dataset repository (once):

   ```bash
   .venv/bin/hf repo create india-electoral-cubes --repo-type dataset
   ```

3. Add a dataset card (`dist/pan_india_cubes/README.md`) stating the non-government notice, zero-PII guarantee, schema version (`v1.0.0-rc1`), and upstream attribution to S1d Labs (`labs.s1d.me/the-eci-project`) and ECI public rolls.

4. Upload the verified bundle:

   ```bash
   .venv/bin/hf upload <HF_USERNAME>/india-electoral-cubes \
     dist/pan_india_cubes . \
     --repo-type dataset \
     --commit-message "Publish verified zero-PII Parquet cubes (v1.0.0-rc1)"
   ```

5. Your `india-electoral-mcp` base URL is:

   ```text
   https://huggingface.co/datasets/<HF_USERNAME>/india-electoral-cubes/resolve/main
   ```

   *(HuggingFace serves LFS files via HTTPS presigned CDN redirects; `RemoteCubeCache` validates every redirect target against strict HTTPS + non-private global IP rules while allowing presigned query strings.)*

### Option B — Cloudflare R2 (`$0/mo` up to 10 GB, `$0` Egress)

1. In Cloudflare Dashboard → **R2 Object Storage**, create a bucket named `india-electoral-cubes`.
2. Attach a public custom domain (e.g. `https://cubes.electoral.example.com`) or enable the public `r2.dev` subdomain under **Settings → Public Access**.
3. Configure **CORS Policy** on the bucket (required if you later query these cubes directly from a browser DuckDB-WASM app in Phase 2):

   ```json
   [
     {
       "AllowedOrigins": ["*"],
       "AllowedMethods": ["GET", "HEAD"],
       "AllowedHeaders": ["Range", "If-None-Match"],
       "ExposeHeaders": ["Content-Length", "Content-Range", "ETag"],
       "MaxAgeSeconds": 86400
     }
   ]
   ```

4. Sync `dist/pan_india_cubes/` to R2 using `rclone` (preserves exact nested paths `booth_cube/state_code=<CODE>/<roll_id>.parquet`):

   ```bash
   # One-time remote setup: rclone config (type=s3, provider=Cloudflare, endpoint=https://<ACCOUNT_ID>.r2.cloudflarestorage.com)
   rclone sync dist/pan_india_cubes/ r2:india-electoral-cubes/ \
     --checksum \
     --progress
   ```

   *(Alternatively, upload individual objects with `npx wrangler r2 object put india-electoral-cubes/<key> --file dist/pan_india_cubes/<key> --remote`.)*

5. Your `india-electoral-mcp` base URL is:

   ```text
   https://cubes.electoral.example.com
   ```

### Option C — GitHub Releases (Flat Assets) or Orphan Data Branch

- **GitHub Releases (recommended from laptop or GitHub Actions using native `GITHUB_TOKEN`):**
  Export both the nested bundle and flat GitHub Release assets (`booth_cube__<STATE_CODE>__<ROLL_ID>.parquet` + flat `SHA256SUMS.txt`) in one command via `--flat-release-dir`:

  ```bash
  .venv/bin/iemcp-merge-cubes \
    --runs-dir data/cubes/runs \
    --out-dir dist/pan_india_cubes \
    --flat-release-dir dist/gh_release_assets \
    --overwrite

  gh release create cubes-v0.2.0 dist/gh_release_assets/* \
    --repo tabish527112/india-electoral-mcp \
    --title "Zero-PII Parquet Cubes v0.2.0" \
    --notes "Verified zero-PII Booth/AC/State Parquet Cubes (v1.0.0-rc1)."
  ```

  Base URL: `https://github.com/tabish527112/india-electoral-mcp/releases/download/cubes-v0.2.0`

- **Orphan Data Branch (for small `<10 MB` preview bundles only — keeps `main` 100% `.parquet`-free):**
  Already live for `S24` UP AC-1 (`Behat`, `2024-ge-final`, `63.6 KB`) on `cubes/v0.2.0-preview`:
  `https://raw.githubusercontent.com/tabish527112/india-electoral-mcp/cubes/v0.2.0-preview`

> **Remote VM Note:** Antigravity Remote VM GitHub proxies authenticate `github.com` and `api.github.com` but not `uploads.github.com` (`401 Bad credentials`). Use HuggingFace Datasets, Cloudflare R2, a GitHub Actions workflow (`GITHUB_TOKEN`), or your local machine for GitHub Release binary uploads.

---

## Step 3 — Verify Live End-to-End Over HTTPS

Point `india-electoral-mcp` at your published `<BASE_URL>` using a fresh temporary cache directory so you test a genuine cold HTTPS lazy-fetch, zero-PII verification, and DuckDB query:

```bash
export CUBE_BASE_URL="https://huggingface.co/datasets/<HF_USERNAME>/india-electoral-cubes/resolve/main"

# 1. Confirm core manifest is publicly reachable (HTTP 200 or 302 -> 200)
curl -fsSIL "${CUBE_BASE_URL}/state_roll_manifest.parquet" | grep -iE '^(HTTP/|content-length:)'

# 2. Run live MCP tool smoke test against the remote HTTPS mirror
.venv/bin/python - <<'PY'
import asyncio, json, os, tempfile
from india_electoral_mcp.server import create_server

base_url = os.environ["CUBE_BASE_URL"]

def extract(res):
    if getattr(res, "structured_content", None) is not None:
        return res.structured_content
    return json.loads(res.content[0].text)

async def smoke() -> None:
    with tempfile.TemporaryDirectory() as cache_dir:
        srv = create_server(cube_base_url=base_url, cache_dir=cache_dir)
        # 1. Core cube query (<3.5 MB auto-fetched once into cache_dir)
        summary = extract(await srv.call_tool(
            "get_constituency_summary",
            {"state": "Uttar Pradesh", "ac_query": "Behat"},
        ))
        assert summary["guardrails"]["zero_pii_guarantee"] is True
        assert summary["rolls"], summary

        # 2. Booth-level query (triggers lazy per-state booth_cube/state_code=S24/<roll>.parquet fetch)
        anomalies = extract(await srv.call_tool(
            "find_roll_anomalies",
            {
                "state": "Uttar Pradesh",
                "ac_query": "Behat",
                "metric": "deletion_rate_pct",
                "limit": 1,
            },
        ))
        assert anomalies["results_count"] >= 1, anomalies
        top = anomalies["results"][0]
        print("LIVE_HTTPS_MCP_SMOKE_PASS:", json.dumps({
            "ac": f"{summary['state_code']} AC-{summary['ac_no']} {summary['ac_name']}",
            "electors_total": summary["rolls"][0]["electors"]["total"],
            "top_booth_part": top["part_no"],
            "top_booth_deletion_pct": top["metric_value"],
            "data_quality_tier": top["data_quality_tier"],
            "source_pdf_filename": top["source_pdf_filename"],
        }, indent=2))

asyncio.run(smoke())
PY
```

---

## Step 4 — Configure MCP Clients

### Option 1: Stdio (`Antigravity` / `Claude Desktop` / `Cursor`)

```json
{
  "mcpServers": {
    "india-electoral-mcp": {
      "command": "india-electoral-mcp",
      "args": ["--transport", "stdio"],
      "env": {
        "INDIA_ELECTORAL_CUBE_BASE_URL": "https://huggingface.co/datasets/<HF_USERNAME>/india-electoral-cubes/resolve/main"
      }
    }
  }
}
```

### Option 2: Stateless Streamable HTTP Server

```bash
.venv/bin/india-electoral-mcp \
  --cube-base-url "https://huggingface.co/datasets/<HF_USERNAME>/india-electoral-cubes/resolve/main" \
  --transport streamable-http \
  --host 127.0.0.1 \
  --port 8765
```

---

## Troubleshooting & Operational Notes

| Symptom | Cause | Fix |
|---|---|---|
| Updated mirror files not reflected locally | `RemoteCubeCache` caches verified files permanently per mirror hash under `~/.cache/india-electoral-mcp/mirror_<hash>/` | Delete `~/.cache/india-electoral-mcp/` (or point to a new versioned path / tag URL like `/v0.3.0`) |
| `ValueError: Remote Parquet file exceeded 52428800 byte safety ceiling` | Single downloaded `.parquet` exceeded `MAX_SINGLE_CUBE_BYTES` (`50 MiB`) | Ensure `--partition-by-state` was used so booth files are split per `(state_code, roll_id)` (`~1–6 MB` each) |
| `ValueError: Duplicate (state_code, roll_id)` during `iemcp-merge-cubes` | Two run directories under `--runs-dir` contain the same `(state_code, roll_id)` | Remove the stale run folder or pass `--on-duplicate latest` to select the newest `built_at_utc` |
| `ValueError: Remote cube URL cannot target...` | HTTP (non-HTTPS), localhost/private IP, or query string in `--cube-base-url` | Use a public `https://` URL without query strings or fragments |
| Empty `rolls: []` (or `FileNotFoundError` on booth tools) for a valid state | State not yet present in `state_roll_manifest.parquet` / booth partitions | Build that state via Step 1, re-run `iemcp-merge-cubes`, and re-upload core + state booth partition |
