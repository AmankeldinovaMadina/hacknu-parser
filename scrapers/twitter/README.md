# Claude Growth Intelligence - X/Twitter Pipeline

This folder contains a full stage-based X pipeline using Apify actor `apidojo/twitter-scraper-lite` and Google Sheets output.

Stages:

1. Retrieve
2. Normalize
3. Dedupe
4. Filter
5. Classify
6. Metrics
7. Wave analysis

All stage outputs are saved as separate JSON files under `scrapers/twitter/data`.

## Setup

From repository root:

```bash
source .venv/bin/activate
pip install -r requirements.txt
```

## Required env vars

These must exist in `.env` at repository root:

- `APIFY_TOKEN`
- `GOOGLE_SERVICE_ACCOUNT_FILE`
- `GOOGLE_SHEETS_SPREADSHEET_ID`

X specific:

- `X_APIFY_ACTOR_ID=apidojo/twitter-scraper-lite`
- `X_APIFY_ACTOR_INPUT_TEMPLATE={"searchTerms":["{{query}}"],"maxItems":{{max_results}}}`
- `X_QUERY_CONFIG=scrapers/twitter/config/queries.yaml`
- `X_THRESHOLDS_FILE=scrapers/twitter/config/thresholds.yaml`
- `X_APIFY_MAX_RESULTS_PER_QUERY=120`
- `X_APIFY_WAIT_SECONDS=300`
- `X_APIFY_USE_CACHE=true`
- `X_APIFY_CACHE_DIR=scrapers/twitter/.cache/apify`
- `X_APIFY_INPUT_FALLBACK_ENABLED=false`
- `X_MAX_QUERIES_PER_RUN=6`
- `X_STOP_AFTER_CONSECUTIVE_FAILURES=3`
- `X_STOP_AFTER_DEMO_ONLY_QUERIES=2`
- `X_OUTPUT_DIR=scrapers/twitter/data`
- `X_PIPELINE_RESUME_ENABLED=true`
- `X_PIPELINE_STATE_DIR=scrapers/twitter/.state`
- `X_SYNC_AFTER_EACH_QUERY=true`
- `X_LABEL_CACHE_FILE=scrapers/twitter/.cache/label_cache.json`
- `X_SKIP_DEMO_RESULTS=true`
- `X_ENABLE_LLM_CLASSIFICATION=true`

Optional:

- `X_ONLY_BUCKETS=A,E` to run only specific buckets.
- `X_SHEET_POSTS_TAB=x_posts`
- `X_SHEET_QUERY_MAP_TAB=x_post_query_map`
- `X_SHEET_WAVES_TAB=x_wave_summary`
- `X_SHEET_WATCHLIST_TAB=x_watchlist`
- `X_SHEET_STATUS_TAB=x_pipeline_status`

Reliability behavior:

- Apify query results are cached by bucket+query to avoid duplicate scraping cost.
- Checkpoint state is saved after each query so reruns continue from the last unfinished query.
- The pipeline syncs Google Sheets after each query by default (`X_SYNC_AFTER_EACH_QUERY=true`).
- LLM labels are cached in `X_LABEL_CACHE_FILE` to avoid re-spending tokens on already-labeled posts.
- Demo-only placeholder rows from actor responses are skipped when `X_SKIP_DEMO_RESULTS=true`.
- Queries that fail collection are not marked complete, so resume can retry them on next run.
- `x_pipeline_status` tab records query-level collection status, counts, warnings, and actor input used.
- If no valid tweet-level rows are available, the main tabs are backfilled from cache with `record_type=cache_fallback` rows.

Budget-safe defaults:

- Use `X_APIFY_MAX_RESULTS_PER_QUERY=20` while validating parser quality.
- Keep `X_APIFY_INPUT_FALLBACK_ENABLED=false` to avoid multiple paid actor runs per query.
- Use `X_MAX_QUERIES_PER_RUN=6` to cap run cost.
- Pipeline stops early after repeated failures/demo-only outputs to protect credits.

If LLM classification is enabled, `OPENAI_API_KEY` is required.

## Run

```bash
python scrapers/twitter/x_pipeline.py
```

## Outputs

- Raw per query: `scrapers/twitter/data/raw/<bucket>/...json`
- Stage files:
  - `scrapers/twitter/data/normalized/normalized_<run>.json`
  - `scrapers/twitter/data/enriched/deduped_<run>.json`
  - `scrapers/twitter/data/enriched/fast_relevance_<run>.json`
  - `scrapers/twitter/data/enriched/classified_<run>.json`
  - `scrapers/twitter/data/final/posts_final_<run>.json`
  - `scrapers/twitter/data/final/watchlist_<run>.json`

## Google Sheets tabs

- `x_posts`
- `x_post_query_map`
- `x_wave_summary`
- `x_watchlist`
