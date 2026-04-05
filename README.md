# Claude Growth Scrapers

This repository is focused on scraper infrastructure only.

It contains two independent scrapers:

1. YouTube scraper
2. X/Twitter scraper

The analysis narrative, conclusions, and strategy write-up are maintained in a separate document.

## Scope and Source Choice

This implementation prioritizes platforms where public discussion about Claude is both high-volume and technically accessible from free tiers.

Web sources used by this repository:

1. X/Twitter public search results via `twitterapi.io` (primary provider in current runs).
2. X/Twitter public search results via Apify actor fallback for resilience testing.
3. YouTube public search results via Apify actor.
4. YouTube channel metadata and latest uploads via YouTube Data API (optional enrichment path).

Why these sources were prioritized:

1. High signal density for product discourse and comparisons.
2. Publicly reachable data paths without login-wall scraping.
3. Practical support for pagination, retries, and scheduled monitoring.
4. Good fit for a 24-hour build where reliability matters as much as volume.

## Folder Layout

```text
scrapers/
  youtube/
    pipeline.py
    queries_only.txt
    queries_smoke.txt
    queries.md
  twitter/
    x_pipeline.py
    README.md
    config/
    data/
```

## Scraper Summary

| Scraper | Entry point | Query/config source | Main outputs |
|---|---|---|---|
| YouTube | `scrapers/youtube/pipeline.py` | `scrapers/youtube/queries_only.txt` | `videos`, `video_query_map`, `creator_scores` |
| X/Twitter | `scrapers/twitter/x_pipeline.py` | `scrapers/twitter/config/queries.yaml`, `scrapers/twitter/config/thresholds.yaml` | `x_posts`, `x_claude_posts`, `x_post_query_map`, `x_wave_summary`, `x_watchlist`, `x_pipeline_status` |

## Query Design Logic

The query sets are structured to balance precision (high Claude relevance) and recall (broader discovery).

YouTube query logic:

1. Seed terms target direct Claude intent and competitor framing.
2. Queries are broad enough to catch creator-led narratives, not only official announcements.
3. Query-to-video mapping is preserved to audit which search intents generate useful rows.

X/Twitter query logic:

1. Bucketed query strategy in `scrapers/twitter/config/queries.yaml`:
  - direct Claude mentions
  - competitor comparisons
  - workflow/use-case intent
  - opinion/reaction patterns
  - release/benchmark/news patterns
2. Buckets allow selective runs (`X_ONLY_BUCKETS`) when debugging cost or quality.
3. Status tab output is used to measure query quality (`valid_items_count`, placeholder/no-results rate).

Reasoning behind this structure:

1. Direct queries improve precision for immediate signal.
2. Comparison and workflow queries discover transferable growth mechanics.
3. Bucket-level controls improve operational safety under time and quota constraints.

## Shared Setup

### 1) Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2) Configure environment

```bash
cp .env.example .env
```

Required baseline variables in `.env`:

- `APIFY_TOKEN`
- `GOOGLE_SERVICE_ACCOUNT_FILE`
- `GOOGLE_SHEETS_SPREADSHEET_ID`
- `X_GOOGLE_SHEETS_SPREADSHEET_ID`

Optional, depending on enabled features:

- `OPENAI_API_KEY` for LLM classification
- `YOUTUBE_API_KEY` for exact channel median enrichment
- `TWITTERAPI_IO_API_KEY` when `X_USE_TWITTERAPI_IO=true`

## Run

### Run YouTube scraper

```bash
source .venv/bin/activate
python scrapers/youtube/pipeline.py
```

### Run X/Twitter scraper

```bash
source .venv/bin/activate
python scrapers/twitter/x_pipeline.py
```

## Reliability and Cost Controls

Both scrapers support production-safe controls:

- Checkpoint resume after interruption
- Local cache reuse
- Per-run query limits
- Retry/backoff for transient API issues
- Google Sheets synchronization at end of run (or per query when enabled)

Primary control variables:

- YouTube: `PIPELINE_RESUME_ENABLED`, `PIPELINE_STATE_DIR`, `APIFY_USE_CACHE`, `APIFY_CACHE_DIR`
- X/Twitter: `X_PIPELINE_RESUME_ENABLED`, `X_PIPELINE_STATE_DIR`, `X_APIFY_USE_CACHE`, `X_APIFY_CACHE_DIR`, `X_MAX_QUERIES_PER_RUN`

## Practical Struggles Encountered

The following scraper issues were encountered during implementation and test runs:

1. Provider quota and credit limits (`402 credits not enough`) on some keys.
2. Free-tier request throttling (`429`) requiring slower page cadence.
3. Placeholder/no-result payloads that look structurally valid but contain no usable posts.
4. Interrupted runs before final sync, which can make sheets appear stale even when data was scraped.
5. Variable payload quality across query types (some broad queries return much lower valid-row rates).

Mitigations implemented in code and config:

1. Checkpoint state and resume-first execution to avoid data loss.
2. Cache layers for provider responses and labeling outputs.
3. Query-level status instrumentation in `x_pipeline_status`.
4. Guardrails for early stop on repeated failures or demo-only results.
5. Recovery sync path to write already-scraped checkpoint data to Sheets.

## Tradeoffs

Design tradeoffs made for this hackathon build:

1. `TwitterAPI.io` was used as primary source for practical data quality and pagination, trading off dependency on key credits and tier limits.
2. Optional LLM classification improves semantic labeling quality, but can increase runtime and token cost.
3. Strict validity filtering improves dataset cleanliness, but may drop ambiguous rows that could still hold weak signal.
4. Resume and checkpoint consistency were prioritized over maximum single-run speed.
5. Focus was kept on X/Twitter + YouTube first to ensure depth and operational quality before expanding to additional platforms.

## Data Locations

- YouTube checkpoints and cache are configured by `.env` paths.
- X/Twitter stage outputs are written under `scrapers/twitter/data`.
- X/Twitter checkpoint files are written under `scrapers/twitter/.state`.

## Troubleshooting

- Provider errors: verify token/key values, quota, and rate limits.
- Empty Sheets tabs: verify service account edit access to the target spreadsheet.
- Interrupted run: rerun the same command with resume enabled.
- Wrong file paths after refactor: verify `.env` uses `scrapers/...` paths.

## Detailed Scraper Notes

For X/Twitter-specific stage behavior and config details, see `scrapers/twitter/README.md`.
