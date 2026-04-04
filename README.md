# Claude Growth Parsing Pipeline (Apify + OpenAI + Google Sheets)

This pipeline does exactly what you requested:
1. Pulls YouTube videos from Apify using queries in `queries_only.txt`
2. Deduplicates videos and keeps query-to-video mapping
3. AI-labels classification fields using OpenAI
4. Computes growth metrics (`virality_ratio`, engagement ratios, etc.)
5. Derives creator importance from video-level outcomes
6. Writes results to Google Sheets

## Files

- `pipeline.py`: main pipeline
- `queries_only.txt`: query list (one query per line)
- `.env.example`: required environment variables
- `requirements.txt`: Python dependencies

## Prerequisites

- Python 3.10+
- Apify account + actor that supports YouTube search
- OpenAI API key
- Google Cloud service account with Sheets access

## 1) Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 2) Configure environment

```bash
cp .env.example .env
```

Edit `.env` and fill:
- `APIFY_TOKEN`
- `APIFY_ACTOR_ID`
- `OPENAI_API_KEY`
- `GOOGLE_SERVICE_ACCOUNT_FILE`
- `GOOGLE_SHEETS_SPREADSHEET_ID`

Optional for exact median baseline:
- `YOUTUBE_API_KEY`
- `YOUTUBE_USE_API_FOR_CHANNEL_MEDIAN=true`

Optional HTTP tuning (already used by the script):
- `HTTP_CONNECT_TIMEOUT_SECONDS` (default 10)
- `HTTP_READ_TIMEOUT_SECONDS` (default 120)
- `HTTP_MAX_RETRIES` (default 4)
- `HTTP_POOL_CONNECTIONS` (default 20)
- `HTTP_POOL_MAXSIZE` (default 50)

Apify spend controls:
- `APIFY_USE_CACHE` (default true) keeps query results locally and avoids rerunning the same query on later executions.
- `APIFY_CACHE_DIR` (default `.cache/apify`) is where cached query results are stored.

Resume/continuity controls:
- `PIPELINE_RESUME_ENABLED` (default true) resumes from the last completed query.
- `PIPELINE_STATE_DIR` (default `.state`) stores checkpoint files (`state.json`, `videos.json`, `bridge.json`).

YouTube channel stats cache:
- `YOUTUBE_CHANNEL_CACHE_DIR` (default `.cache/youtube_channel_stats`)
- `YOUTUBE_CHANNEL_CACHE_TTL_DAYS` (default 7)
- `YOUTUBE_EXCLUDE_SHORTS_FOR_MEDIAN` (default true)
- `YOUTUBE_MIN_VIDEO_SECONDS_FOR_MEDIAN` (default 180)

### Important: actor input template

`APIFY_ACTOR_INPUT_TEMPLATE` must match your chosen actor schema.

Default template in `.env.example` works for many YouTube search actors:

```json
{"searchQueries":["{{query}}"],"maxResults":{{max_results}},"sort":"relevance","dateFilter":"year","type":"video"}
```

If your actor uses different fields, update this template only (no code changes needed).

Transcript control:
- `INCLUDE_TRANSCRIPT=false` (default) disables transcript usage in relevance checks and AI labeling context.
- This reduces token usage and usually lowers runtime/cost.
- If your actor supports transcript flags, the pipeline will set common keys like `includeTranscript=false` automatically.

## 3) Google Sheets setup

1. Create a Google service account in Google Cloud.
2. Download JSON key to your project folder, e.g. `service_account.json`.
3. Share the target Google Sheet with the service account email as Editor.
4. Put the spreadsheet ID in `.env`.

## 4) Run

```bash
python pipeline.py
```

The script creates/overwrites these tabs:
- `videos`
- `video_query_map`
- `creator_scores`

## Output details

### `videos`
Contains raw fields, AI labels, and computed metrics.

Includes growth-inference label:
- `growth_mechanism` (`comparison_led`, `workflow_led`, `opinion_led`, `news_led`, `roundup_led`, `tutorial_led`, `unknown`)

### `video_query_map`
Bridge table of which query/bucket surfaced each video.

### `creator_scores`
Creator ranking derived from:
- overperforming Claude videos
- bucket coverage
- number of Claude-related videos
- median virality on Claude videos

## Notes

- The pipeline is video-first and derives creators from results.
- `competitors_mentioned` is primarily rule-based from text.
- `winner_claimed` is forced to `not_applicable` for non-comparison videos.
- Requests are optimized with a persistent `requests.Session`, connection pooling, retries, and exponential backoff for transient Apify/API errors.
- Equivalent query text is executed once per run (query dedup), then mapped back to all matching bucket/query variants.
- Cached query responses are reused across runs to reduce repeat Apify actor executions.
- After each completed query, the pipeline syncs Google Sheets and saves local checkpoint state.
- If execution stops, rerun the script and it continues from the next unfinished query.
- With transcript disabled, `is_claude_related` uses title/description only.
- `channel_median_views_recent_10` uses exact latest 10 uploads per channel when `YOUTUBE_API_KEY` is set; otherwise it falls back to sample-based median from collected videos.
- By default, median uses latest 10 long-form videos (Shorts excluded by duration threshold).
- `channel_median_source` shows whether each row used `youtube_api_last10` or `fallback_in_dataset`.

## YouTube API Quota (for exact median)

Per channel enrichment requires approximately:
- `channels.list`: 1 unit
- `playlistItems.list`: 1 unit
- `videos.list`: 1 unit

Total: about 3 quota units per unique channel (before cache).
With default YouTube API quota of 10,000 units/day, this supports roughly 3,300 unique channels/day.

## Troubleshooting

- If Apify run fails: verify `APIFY_ACTOR_ID` and input template fields.
- If no rows in Sheets: verify service account access and spreadsheet ID.
- If OpenAI errors: verify API key, model name, and quota.
