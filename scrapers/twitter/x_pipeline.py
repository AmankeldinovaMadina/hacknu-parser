import hashlib
import json
import os
import re
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import gspread
import requests
import yaml
from dotenv import load_dotenv
from gspread.exceptions import APIError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

CONTENT_CATEGORY_OPTIONS = [
    "comparison",
    "tutorial_demo",
    "use_case",
    "information",
    "opinion_reaction",
    "showcase_output",
]

TOPIC_OPTIONS = [
    "developer_tools_coding_workflow",
    "business_automation_operations",
    "personal_productivity",
    "content_creation_social_media",
    "solo_building_indiehacking",
    "ai_philosophy_future_of_work",
    "experimental_projects",
    "finance",
    "self_tracking_personal_data",
    "general_tech_interest",
]

HOOK_TYPE_OPTIONS = [
    "comparison",
    "surprising_result",
    "tutorial_promise",
    "productivity_gain",
    "hot_take",
    "news_update",
    "experiment",
    "personal_story",
    "ranking",
    "controversy",
]

WINNER_OPTIONS = [
    "claude",
    "competitor",
    "mixed",
    "no_clear_winner",
    "not_applicable",
]

EVENT_TYPE_OPTIONS = [
    "launch_release",
    "feature_update",
    "comparison_wave",
    "creator_trend",
    "benchmark_news",
    "controversy",
    "general_discussion",
    "unknown",
]

COMPETITOR_OPTIONS = [
    "chatgpt",
    "gemini",
    "grok",
    "perplexity",
    "copilot",
    "deepseek",
    "other",
    "none",
]

CLAUDE_TERMS = {"claude", "anthropic claude", "claude ai"}
COMPETITOR_TERMS = {
    "chatgpt",
    "openai",
    "gemini",
    "grok",
    "perplexity",
    "copilot",
    "deepseek",
}


@dataclass
class QuerySpec:
    bucket_id: str
    bucket_name: str
    query_text: str


class PipelineConfig:
    def __init__(self) -> None:
        load_dotenv()

        self.use_twitterapi_io = (
            os.getenv("X_USE_TWITTERAPI_IO", "true").lower() == "true"
        )
        self.twitterapi_io_api_key = os.getenv("TWITTERAPI_IO_API_KEY") or os.getenv(
            "twitter-api", ""
        )
        self.twitterapi_base_url = os.getenv(
            "TWITTERAPI_IO_BASE_URL", "https://api.twitterapi.io"
        )
        self.twitterapi_query_type = os.getenv("TWITTERAPI_IO_QUERY_TYPE", "Latest")
        self.twitterapi_max_pages = int(os.getenv("TWITTERAPI_IO_MAX_PAGES", "5"))
        self.twitterapi_page_sleep_seconds = float(
            os.getenv("TWITTERAPI_IO_PAGE_SLEEP_SECONDS", "0.5")
        )

        self.apify_token = require_env("APIFY_TOKEN")
        self.apify_actor_id = os.getenv("X_APIFY_ACTOR_ID", "apidojo/tweet-scraper")
        self.apify_actor_input_template = os.getenv(
            "X_APIFY_ACTOR_INPUT_TEMPLATE",
            '{"searchTerms":["{{query}}"],"maxItems":{{max_results}}}',
        )
        self.apify_max_results_per_query = int(
            os.getenv("X_APIFY_MAX_RESULTS_PER_QUERY", "50")
        )
        self.apify_wait_seconds = int(os.getenv("X_APIFY_WAIT_SECONDS", "300"))
        self.apify_sort = os.getenv("X_APIFY_SORT", "Latest + Top")
        self.apify_tweet_language = os.getenv("X_APIFY_TWEET_LANGUAGE", "").strip()
        self.apify_include_search_terms = (
            os.getenv("X_APIFY_INCLUDE_SEARCH_TERMS", "true").lower() == "true"
        )
        self.strip_until_from_query = (
            os.getenv("X_STRIP_UNTIL_FROM_QUERY", "true").lower() == "true"
        )
        self.apify_input_fallback_enabled = (
            os.getenv("X_APIFY_INPUT_FALLBACK_ENABLED", "false").lower() == "true"
        )
        self.max_queries_per_run = int(os.getenv("X_MAX_QUERIES_PER_RUN", "5"))
        self.stop_after_consecutive_failures = int(
            os.getenv("X_STOP_AFTER_CONSECUTIVE_FAILURES", "3")
        )
        self.stop_after_demo_only_queries = int(
            os.getenv("X_STOP_AFTER_DEMO_ONLY_QUERIES", "2")
        )

        self.http_connect_timeout_seconds = int(
            os.getenv("HTTP_CONNECT_TIMEOUT_SECONDS", "10")
        )
        self.http_read_timeout_seconds = int(
            os.getenv("HTTP_READ_TIMEOUT_SECONDS", "120")
        )
        self.http_max_retries = int(os.getenv("HTTP_MAX_RETRIES", "4"))
        self.http_pool_connections = int(os.getenv("HTTP_POOL_CONNECTIONS", "20"))
        self.http_pool_maxsize = int(os.getenv("HTTP_POOL_MAXSIZE", "50"))

        self.openai_api_key = os.getenv("OPENAI_API_KEY", "")
        self.openai_model = os.getenv("OPENAI_MODEL", "gpt-4.1-mini")
        self.enable_llm_classification = (
            os.getenv("X_ENABLE_LLM_CLASSIFICATION", "true").lower() == "true"
        )

        self.google_service_account_file = require_env("GOOGLE_SERVICE_ACCOUNT_FILE")
        self.google_sheets_spreadsheet_id = os.getenv(
            "X_GOOGLE_SHEETS_SPREADSHEET_ID"
        ) or require_env("GOOGLE_SHEETS_SPREADSHEET_ID")

        self.queries_file = os.getenv(
            "X_QUERY_CONFIG", "scrapers/twitter/config/queries.yaml"
        )
        self.thresholds_file = os.getenv(
            "X_THRESHOLDS_FILE", "scrapers/twitter/config/thresholds.yaml"
        )
        self.output_dir = Path(os.getenv("X_OUTPUT_DIR", "scrapers/twitter/data"))
        self.run_label = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        self.apify_use_cache = os.getenv("X_APIFY_USE_CACHE", "true").lower() == "true"
        self.apify_cache_dir = Path(
            os.getenv("X_APIFY_CACHE_DIR", "scrapers/twitter/.cache/apify")
        )
        self.pipeline_resume_enabled = (
            os.getenv("X_PIPELINE_RESUME_ENABLED", "true").lower() == "true"
        )
        self.pipeline_state_dir = Path(
            os.getenv("X_PIPELINE_STATE_DIR", "scrapers/twitter/.state")
        )
        self.sync_after_each_query = (
            os.getenv("X_SYNC_AFTER_EACH_QUERY", "true").lower() == "true"
        )
        self.label_cache_file = Path(
            os.getenv("X_LABEL_CACHE_FILE", "scrapers/twitter/.cache/label_cache.json")
        )
        self.skip_demo_results = (
            os.getenv("X_SKIP_DEMO_RESULTS", "true").lower() == "true"
        )
        self.require_valuable_fields = (
            os.getenv("X_REQUIRE_VALUABLE_FIELDS", "true").lower() == "true"
        )

        only_buckets = os.getenv("X_ONLY_BUCKETS", "").strip()
        self.only_buckets = (
            {b.strip() for b in only_buckets.split(",") if b.strip()}
            if only_buckets
            else set()
        )

        self.sheet_posts = os.getenv("X_SHEET_POSTS_TAB", "x_posts")
        self.sheet_claude_posts = os.getenv(
            "X_SHEET_CLAUDE_POSTS_TAB", "x_claude_posts"
        )
        self.sheet_query_map = os.getenv("X_SHEET_QUERY_MAP_TAB", "x_post_query_map")
        self.sheet_waves = os.getenv("X_SHEET_WAVES_TAB", "x_wave_summary")
        self.sheet_watchlist = os.getenv("X_SHEET_WATCHLIST_TAB", "x_watchlist")
        self.sheet_status = os.getenv("X_SHEET_STATUS_TAB", "x_pipeline_status")

        # apidojo/tweet-scraper is optimized for 50+ tweets per query and up to 5 batched queries.
        if self.apify_actor_id == "apidojo/tweet-scraper":
            if self.apify_max_results_per_query < 50:
                self.apify_max_results_per_query = 50
            if self.max_queries_per_run > 5:
                self.max_queries_per_run = 5


def require_env(key: str) -> str:
    value = os.getenv(key)
    if not value:
        raise ValueError(f"Missing required environment variable: {key}")
    return value


def load_yaml(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        loaded = yaml.safe_load(f) or {}
    if not isinstance(loaded, dict):
        raise ValueError(f"YAML file must contain a mapping at top level: {path}")
    return loaded


def slugify(value: str) -> str:
    value = re.sub(r"[^a-zA-Z0-9]+", "_", value.strip().lower())
    value = re.sub(r"_+", "_", value).strip("_")
    return value[:80] or "query"


def save_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, indent=2)


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def query_key(bucket_id: str, query_text: str) -> str:
    compact = re.sub(r"\s+", " ", query_text.strip().lower())
    return f"{bucket_id}|{compact}"


def cache_file_path(
    cache_dir: Path, bucket_id: str, query_text: str, max_results: int
) -> Path:
    payload = f"{bucket_id}|{query_text.strip().lower()}|{max_results}"
    digest = hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]
    return cache_dir / f"{digest}.json"


def state_paths(state_dir: Path) -> Tuple[Path, Path, Path]:
    return (
        state_dir / "state.json",
        state_dir / "normalized_posts.json",
        state_dir / "raw_records.json",
    )


def load_checkpoint(
    cfg: PipelineConfig,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]], List[Dict[str, Any]]]:
    state_path, normalized_path, raw_path = state_paths(cfg.pipeline_state_dir)
    state = load_json(
        state_path,
        {
            "completed_query_keys": [],
            "updated_at": "",
        },
    )
    normalized_posts = load_json(normalized_path, [])
    raw_records = load_json(raw_path, [])
    return state, normalized_posts, raw_records


def save_checkpoint(
    cfg: PipelineConfig,
    state: Dict[str, Any],
    normalized_posts: List[Dict[str, Any]],
    raw_records: List[Dict[str, Any]],
) -> None:
    state_path, normalized_path, raw_path = state_paths(cfg.pipeline_state_dir)
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    save_json(state_path, state)
    save_json(normalized_path, normalized_posts)
    save_json(raw_path, raw_records)


def create_http_session(cfg: PipelineConfig) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=cfg.http_max_retries,
        connect=cfg.http_max_retries,
        read=cfg.http_max_retries,
        backoff_factor=0.8,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["GET", "POST"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=cfg.http_pool_connections,
        pool_maxsize=cfg.http_pool_maxsize,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"Connection": "keep-alive"})
    return session


def build_actor_input(template: str, query: str, max_results: int) -> Dict[str, Any]:
    rendered = template.replace("{{max_results}}", str(max_results))

    # Support both "{{query}}" and {{query}} placeholder styles safely.
    rendered = rendered.replace('"{{query}}"', json.dumps(query))
    rendered = rendered.replace("{{query}}", json.dumps(query)[1:-1])

    try:
        data = json.loads(rendered)
    except json.JSONDecodeError as e:
        raise ValueError(
            "X_APIFY_ACTOR_INPUT_TEMPLATE is invalid JSON after replacement"
        ) from e
    return data


def sanitize_query(query: str, strip_until: bool) -> str:
    q = re.sub(r"\s+", " ", query.strip())
    if strip_until:
        q = re.sub(r"\s*until:\d{4}-\d{2}-\d{2}", "", q, flags=re.IGNORECASE)
        q = re.sub(r"\s+", " ", q).strip()
    return q


def finalize_actor_input(
    cfg: PipelineConfig, actor_input: Dict[str, Any], query: str
) -> Dict[str, Any]:
    q = sanitize_query(query, cfg.strip_until_from_query)

    # Normalize search term shape to actor's preferred input field.
    if "searchTerms" not in actor_input:
        if isinstance(actor_input.get("searchQueries"), list):
            actor_input["searchTerms"] = actor_input["searchQueries"]
        elif isinstance(actor_input.get("queries"), list):
            actor_input["searchTerms"] = actor_input["queries"]
        else:
            actor_input["searchTerms"] = [q]

    if not isinstance(actor_input.get("searchTerms"), list):
        actor_input["searchTerms"] = [str(actor_input.get("searchTerms") or q)]

    if not actor_input["searchTerms"]:
        actor_input["searchTerms"] = [q]

    actor_input["searchTerms"] = [
        sanitize_query(str(x), cfg.strip_until_from_query)
        for x in actor_input["searchTerms"]
    ]

    # Apply budget-safe defaults unless user explicitly overrides in template.
    actor_input.setdefault("maxItems", cfg.apify_max_results_per_query)
    actor_input.setdefault("sort", cfg.apify_sort)
    if cfg.apify_include_search_terms:
        actor_input.setdefault("includeSearchTerms", True)
    if cfg.apify_tweet_language:
        actor_input.setdefault("tweetLanguage", cfg.apify_tweet_language)

    return actor_input


def build_actor_input_candidates(
    cfg: PipelineConfig, query: str
) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []

    # Primary user-provided template.
    candidates.append(
        finalize_actor_input(
            cfg,
            build_actor_input(
                cfg.apify_actor_input_template,
                query,
                cfg.apify_max_results_per_query,
            ),
            query,
        )
    )

    # Optional fallback schemas for X actors in Apify marketplace.
    if cfg.apify_input_fallback_enabled:
        candidates.extend(
            [
                finalize_actor_input(
                    cfg,
                    {
                        "searchTerms": [query],
                        "maxItems": cfg.apify_max_results_per_query,
                    },
                    query,
                ),
                finalize_actor_input(
                    cfg,
                    {"queries": [query], "maxItems": cfg.apify_max_results_per_query},
                    query,
                ),
                finalize_actor_input(
                    cfg,
                    {
                        "searchQueries": [query],
                        "maxItems": cfg.apify_max_results_per_query,
                    },
                    query,
                ),
                finalize_actor_input(
                    cfg,
                    {"searchTerms": query, "maxItems": cfg.apify_max_results_per_query},
                    query,
                ),
                {
                    "queries": query,
                    "maxItems": cfg.apify_max_results_per_query,
                    "sort": "Latest",
                },
            ]
        )

    # Deduplicate exact payloads while preserving order.
    dedup: List[Dict[str, Any]] = []
    seen = set()
    for c in candidates:
        key = json.dumps(c, sort_keys=True)
        if key in seen:
            continue
        seen.add(key)
        dedup.append(c)
    return dedup


def run_apify_actor(
    session: requests.Session,
    cfg: PipelineConfig,
    actor_input: Dict[str, Any],
) -> List[Dict[str, Any]]:
    actor_id_path = cfg.apify_actor_id.replace("/", "~")
    run_url = (
        f"https://api.apify.com/v2/acts/{actor_id_path}/runs?token={cfg.apify_token}"
    )
    resp = session.post(
        run_url,
        json=actor_input,
        timeout=(cfg.http_connect_timeout_seconds, cfg.http_read_timeout_seconds),
    )
    if resp.status_code >= 400:
        body = (resp.text or "")[:500]
        raise RuntimeError(
            f"Apify run start failed ({resp.status_code}): {body} | input={json.dumps(actor_input)[:300]}"
        )
    run_data = resp.json().get("data", {})
    run_id = run_data.get("id")
    if not run_id:
        return []

    started_at = time.time()
    while True:
        if time.time() - started_at > cfg.apify_wait_seconds:
            raise TimeoutError(f"Apify run timeout after {cfg.apify_wait_seconds}s")

        status_resp = session.get(
            f"https://api.apify.com/v2/actor-runs/{run_id}?token={cfg.apify_token}",
            timeout=(cfg.http_connect_timeout_seconds, cfg.http_read_timeout_seconds),
        )
        status_resp.raise_for_status()
        status_data = status_resp.json().get("data", {})
        status = status_data.get("status")

        if status == "SUCCEEDED":
            dataset_id = status_data.get("defaultDatasetId")
            if not dataset_id:
                return []
            items_resp = session.get(
                f"https://api.apify.com/v2/datasets/{dataset_id}/items?token={cfg.apify_token}&clean=true",
                timeout=(
                    cfg.http_connect_timeout_seconds,
                    cfg.http_read_timeout_seconds,
                ),
            )
            items_resp.raise_for_status()
            data = items_resp.json()
            return data if isinstance(data, list) else []

        if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
            return []

        time.sleep(3)


class TwitterAPIServiceDiscontinued(RuntimeError):
    """The configured TwitterAPI.io search service is permanently unavailable."""


def run_twitterapi_search(
    session: requests.Session,
    cfg: PipelineConfig,
    actor_input: Dict[str, Any],
) -> List[Dict[str, Any]]:
    if not cfg.twitterapi_io_api_key:
        raise RuntimeError("TWITTERAPI_IO_API_KEY (or twitter-api) is missing")

    search_terms = actor_input.get("searchTerms") or []
    if isinstance(search_terms, str):
        search_terms = [search_terms]
    if not isinstance(search_terms, list) or not search_terms:
        raise RuntimeError("searchTerms is required for twitterapi.io advanced_search")

    query = str(search_terms[0]).strip()
    if not query:
        raise RuntimeError("searchTerms[0] must be non-empty")

    headers = {"X-API-Key": cfg.twitterapi_io_api_key}
    endpoint = f"{cfg.twitterapi_base_url.rstrip('/')}/twitter/tweet/advanced_search"
    cursor = ""
    out: List[Dict[str, Any]] = []

    for _ in range(max(1, cfg.twitterapi_max_pages)):
        params = {
            "query": query,
            "queryType": cfg.twitterapi_query_type,
            "cursor": cursor,
        }
        resp = session.get(
            endpoint,
            headers=headers,
            params=params,
            timeout=(cfg.http_connect_timeout_seconds, cfg.http_read_timeout_seconds),
        )
        if (
            resp.status_code == 410
            and cfg.twitterapi_base_url.rstrip("/").lower() == "https://api.twitterapi.io"
        ):
            raise TwitterAPIServiceDiscontinued(
                "TwitterAPI.io advanced search was discontinued (HTTP 410). "
                "Stopping before syncing this query. Check the collection provider."
            )
        if resp.status_code >= 400:
            body = (resp.text or "")[:500]
            raise RuntimeError(
                f"twitterapi.io advanced_search failed ({resp.status_code}): {body}"
            )

        data = resp.json() if resp.content else {}
        tweets = data.get("tweets", []) if isinstance(data, dict) else []
        if isinstance(tweets, list):
            out.extend([t for t in tweets if isinstance(t, dict)])

        if not isinstance(data, dict) or not data.get("has_next_page"):
            break
        cursor = str(data.get("next_cursor") or "").strip()
        if not cursor:
            break
        time.sleep(max(0.0, cfg.twitterapi_page_sleep_seconds))

    return out


def run_apify_actor_with_cache(
    session: requests.Session,
    cfg: PipelineConfig,
    query: QuerySpec,
    actor_inputs: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], str]:
    cache_path = cache_file_path(
        cfg.apify_cache_dir,
        query.bucket_id,
        query.query_text,
        cfg.apify_max_results_per_query,
    )

    if cfg.apify_use_cache and cache_path.exists():
        cached = load_json(cache_path, [])
        if isinstance(cached, list):
            if has_real_items(cached, cfg.skip_demo_results):
                return cached, {}, "cache_hit"

    last_items: List[Dict[str, Any]] = []
    last_input: Dict[str, Any] = {}
    for candidate in actor_inputs:
        last_input = candidate
        if cfg.use_twitterapi_io and cfg.twitterapi_io_api_key:
            items = run_twitterapi_search(session, cfg, candidate)
            mode_status = "twitterapi_live_success"
        else:
            items = run_apify_actor(session, cfg, candidate)
            mode_status = "live_success"
        last_items = items
        if has_real_items(items, cfg.skip_demo_results):
            if cfg.apify_use_cache:
                save_json(cache_path, items)
            return items, candidate, mode_status

    return last_items, last_input, "live_no_real_items"


def is_demo_item(item: Any) -> bool:
    return isinstance(item, dict) and item.get("demo") is True


def is_no_results_item(item: Any) -> bool:
    return isinstance(item, dict) and item.get("noResults") is True


def has_real_items(items: List[Dict[str, Any]], skip_demo_results: bool) -> bool:
    if not isinstance(items, list) or not items:
        return False
    if not skip_demo_results:
        return True
    return any((not is_demo_item(x)) and (not is_no_results_item(x)) for x in items)


def extract_candidate_items(items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue

        nested = item.get("tweets")
        if isinstance(nested, list):
            out.extend([x for x in nested if isinstance(x, dict)])
            continue

        nested = item.get("data")
        if isinstance(nested, list):
            out.extend([x for x in nested if isinstance(x, dict)])
            continue

        out.append(item)
    return out


def is_valid_post_item(
    item: Dict[str, Any],
    skip_demo_results: bool,
    require_valuable_fields: bool,
) -> bool:
    if skip_demo_results and is_demo_item(item):
        return False
    if is_no_results_item(item):
        return False
    text = (
        item.get("text")
        or item.get("fullText")
        or item.get("full_text")
        or item.get("tweetText")
        or get_nested(item, "legacy", "full_text")
        or get_nested(item, "legacy", "text")
    )

    has_identity = bool(
        item.get("id")
        or item.get("id_str")
        or item.get("tweetId")
        or item.get("rest_id")
        or item.get("url")
        or item.get("permanentUrl")
    )

    if not require_valuable_fields:
        return has_identity or (isinstance(text, str) and bool(text.strip()))

    if has_identity and isinstance(text, str) and bool(text.strip()):
        return True
    return False


def parse_queries(cfg: PipelineConfig) -> List[QuerySpec]:
    payload = load_yaml(cfg.queries_file)
    buckets = payload.get("buckets", [])
    out: List[QuerySpec] = []

    for bucket in buckets:
        bucket_id = str(bucket.get("id", "")).strip()
        bucket_name = str(bucket.get("name", "")).strip() or bucket_id
        if not bucket_id:
            continue
        if (
            cfg.only_buckets
            and bucket_id not in cfg.only_buckets
            and bucket_name not in cfg.only_buckets
        ):
            continue

        for q in bucket.get("queries", []) or []:
            qtext = str(q).strip()
            if not qtext:
                continue
            out.append(
                QuerySpec(
                    bucket_id=bucket_id, bucket_name=bucket_name, query_text=qtext
                )
            )

    if not out:
        raise RuntimeError("No queries found in X_QUERY_CONFIG after filtering")
    return out


def get_nested(data: Dict[str, Any], *keys: str) -> Any:
    cur: Any = data
    for key in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return cur


def infer_post_form(raw: Dict[str, Any]) -> str:
    if raw.get("isQuote"):
        return "quote_post"
    if raw.get("inReplyToId") or raw.get("in_reply_to_status_id"):
        return "reply"
    media = raw.get("media") or raw.get("extendedEntities", {}).get("media") or []
    if any((m.get("type") == "video") for m in media if isinstance(m, dict)):
        return "video_post"
    if media:
        return "image_post"
    return "single_post"


def infer_media_type(raw: Dict[str, Any]) -> str:
    media = raw.get("media") or raw.get("extendedEntities", {}).get("media") or []
    if not media:
        return "text_only"
    types = {m.get("type") for m in media if isinstance(m, dict)}
    if not types:
        return "unknown"
    if len(types) > 1:
        return "mixed"
    only = next(iter(types))
    return only if only in {"image", "video", "gif"} else "unknown"


def normalize_post(raw: Dict[str, Any], query: QuerySpec) -> Dict[str, Any]:
    author = (
        raw.get("author")
        or raw.get("user")
        or raw.get("tweetAuthor")
        or get_nested(raw, "core", "user_results", "result", "legacy")
        or {}
    )

    entities = raw.get("entities") or get_nested(raw, "legacy", "entities") or {}

    hashtags = raw.get("hashtags") or entities.get("hashtags") or []
    if hashtags and isinstance(hashtags[0], dict):
        hashtags = [
            h.get("text") or h.get("tag")
            for h in hashtags
            if h.get("text") or h.get("tag")
        ]

    mentions = raw.get("mentions") or entities.get("user_mentions") or []
    if mentions and isinstance(mentions[0], dict):
        mentions = [
            m.get("userName") or m.get("screen_name") or m.get("username")
            for m in mentions
        ]

    urls = raw.get("urls") or entities.get("urls") or []
    if urls and isinstance(urls[0], dict):
        urls = [
            u.get("expanded")
            or u.get("expandedUrl")
            or u.get("expanded_url")
            or u.get("url")
            for u in urls
        ]

    legacy = raw.get("legacy") or {}

    post_id = (
        raw.get("id")
        or raw.get("id_str")
        or raw.get("tweetId")
        or raw.get("rest_id")
        or legacy.get("id_str")
    )
    post_url = raw.get("url") or raw.get("permanentUrl") or raw.get("tweetUrl")
    if (
        not post_url
        and post_id
        and (author.get("userName") or author.get("screen_name"))
    ):
        post_url = f"https://x.com/{author.get('userName') or author.get('screen_name')}/status/{post_id}"

    created_at = (
        raw.get("createdAt") or raw.get("created_at") or legacy.get("created_at")
    )

    post_text = (
        raw.get("text")
        or raw.get("fullText")
        or raw.get("full_text")
        or raw.get("tweetText")
        or legacy.get("full_text")
        or legacy.get("text")
    )

    return {
        "platform": "x",
        "source_bucket": query.bucket_id,
        "source_bucket_name": query.bucket_name,
        "source_query": query.query_text,
        "matched_buckets": [query.bucket_id],
        "matched_queries": [query.query_text],
        "post_id": post_id,
        "post_url": post_url,
        "conversation_id": raw.get("conversationId") or raw.get("conversation_id"),
        "in_reply_to_id": raw.get("inReplyToId") or raw.get("in_reply_to_status_id"),
        "post_text": post_text,
        "post_form": infer_post_form(raw),
        "media_type": infer_media_type(raw),
        "hashtags": [h for h in hashtags if h],
        "mentioned_accounts": [m for m in mentions if m],
        "urls": [u for u in urls if u],
        "is_reply": (raw.get("inReplyToId") is not None)
        or (raw.get("in_reply_to_status_id") is not None),
        "is_quote": bool(raw.get("isQuote") or raw.get("is_quote_status")),
        "language": raw.get("lang") or raw.get("language"),
        "publish_timestamp": created_at,
        "author_handle": author.get("userName")
        or author.get("screen_name")
        or author.get("username"),
        "author_name": author.get("name") or author.get("screen_name"),
        "author_profile_url": author.get("url")
        or (
            f"https://x.com/{author.get('userName') or author.get('screen_name')}"
            if (author.get("userName") or author.get("screen_name"))
            else None
        ),
        "author_followers": author.get("followers")
        or author.get("followersCount")
        or author.get("followers_count"),
        "author_verified": author.get("isVerified")
        or author.get("verified")
        or author.get("blue"),
        "reply_count": raw.get("replyCount")
        or raw.get("reply_count")
        or legacy.get("reply_count"),
        "repost_count": raw.get("retweetCount")
        or raw.get("repostCount")
        or raw.get("retweet_count")
        or legacy.get("retweet_count"),
        "like_count": raw.get("likeCount")
        or raw.get("favorite_count")
        or legacy.get("favorite_count"),
        "quote_count": raw.get("quoteCount")
        or raw.get("quote_count")
        or legacy.get("quote_count"),
        "view_count": raw.get("viewCount")
        or get_nested(raw, "ext_views", "count")
        or legacy.get("views"),
        "mentions_claude_in_text": None,
        "claude_mention_strength": None,
        "is_claude_relevant": None,
        "content_category": None,
        "primary_topic": None,
        "secondary_topics": None,
        "competitors_mentioned": None,
        "hook_type": None,
        "winner_claimed": None,
        "contains_screenshot": None,
        "contains_benchmark_reference": None,
        "contains_workflow_claim": None,
        "contains_result_claim": None,
        "engagement_total": None,
        "discussion_ratio": None,
        "amplification_ratio": None,
        "engagement_rate_vs_views": None,
        "engagement_rate_vs_followers": None,
        "virality_ratio": None,
        "event_type": None,
        "wave_id": None,
        "spike_phase": None,
    }


def deduplicate(posts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen: Dict[str, Dict[str, Any]] = {}
    for post in posts:
        post_id = str(post.get("post_id") or post.get("post_url") or "").strip()
        if not post_id:
            raw = post.get("post_text") or ""
            if not str(raw).strip():
                continue
            post_id = hashlib.sha1(raw.encode("utf-8")).hexdigest()

        if post_id not in seen:
            seen[post_id] = post
            continue

        existing = seen[post_id]
        existing["matched_buckets"] = sorted(
            list(set(existing["matched_buckets"] + post["matched_buckets"]))
        )
        existing["matched_queries"] = sorted(
            list(set(existing["matched_queries"] + post["matched_queries"]))
        )

    return list(seen.values())


def fast_relevance(post: Dict[str, Any]) -> Dict[str, Any]:
    text = (post.get("post_text") or "").lower()
    mentions_claude = any(term in text for term in CLAUDE_TERMS)
    competitors = [c for c in COMPETITOR_TERMS if c in text]

    post["mentions_claude_in_text"] = mentions_claude
    post["competitors_mentioned_fast"] = competitors
    if not mentions_claude:
        post["claude_mention_strength"] = None
        post["is_claude_relevant"] = "no"
    return post


def normalize_choice(value: Any, options: List[str], default: str) -> str:
    if isinstance(value, str) and value in options:
        return value
    return default


def normalize_multi(value: Any, options: List[str], max_len: int) -> List[str]:
    if not isinstance(value, list):
        return []
    cleaned: List[str] = []
    seen = set()
    for item in value:
        if not isinstance(item, str) or item not in options or item in seen:
            continue
        seen.add(item)
        cleaned.append(item)
    return cleaned[:max_len]


def parse_json_object(value: str) -> Dict[str, Any]:
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def post_cache_key(post: Dict[str, Any]) -> str:
    post_id = str(post.get("post_id") or "").strip()
    if post_id:
        return f"id:{post_id}"
    text = str(post.get("post_text") or "")
    return "txt:" + hashlib.sha1(text.encode("utf-8")).hexdigest()


def llm_relevance_label(
    client: Any, model: str, post: Dict[str, Any]
) -> Dict[str, str]:
    prompt = (
        "You are classifying tweets about Claude AI. Return JSON only with keys "
        "claude_mention_strength and is_claude_relevant. Allowed claude_mention_strength values: "
        "primary_subject, major_secondary_subject, minor_mention. Allowed is_claude_relevant values: "
        "yes_primary, yes_secondary, no."
    )
    user_payload = {
        "text": post.get("post_text", ""),
        "competitors": post.get("competitors_mentioned_fast", []),
    }

    completion = client.chat.completions.create(
        model=model,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": prompt},
            {"role": "user", "content": json.dumps(user_payload)},
        ],
    )

    content = completion.choices[0].message.content or "{}"
    parsed = parse_json_object(content)
    strength = normalize_choice(
        parsed.get("claude_mention_strength"),
        ["primary_subject", "major_secondary_subject", "minor_mention"],
        "minor_mention",
    )
    relevant = normalize_choice(
        parsed.get("is_claude_relevant"),
        ["yes_primary", "yes_secondary", "no"],
        "no",
    )
    return {
        "claude_mention_strength": strength,
        "is_claude_relevant": relevant,
    }


def llm_classify_post(client: Any, model: str, post: Dict[str, Any]) -> Dict[str, Any]:
    prompt = (
        "You are labeling tweets about Claude AI for growth analysis. Return valid JSON only. "
        "Allowed values: "
        "content_category: comparison|tutorial_demo|use_case|information|opinion_reaction|showcase_output; "
        "primary_topic: " + "|".join(TOPIC_OPTIONS) + "; "
        "secondary_topics: array using primary_topic options, max 2; "
        "competitors_mentioned: array values chatgpt|gemini|grok|perplexity|copilot|deepseek|other|none; "
        "hook_type: comparison|surprising_result|tutorial_promise|productivity_gain|hot_take|news_update|experiment|personal_story|ranking|controversy; "
        "winner_claimed: claude|competitor|mixed|no_clear_winner|not_applicable; "
        "contains_screenshot, contains_benchmark_reference, contains_workflow_claim, contains_result_claim as booleans; "
        "event_type: launch_release|feature_update|comparison_wave|creator_trend|benchmark_news|controversy|general_discussion|unknown."
    )

    user_payload = {
        "text": post.get("post_text", ""),
        "post_form": post.get("post_form"),
        "author_followers": post.get("author_followers"),
    }

    completion = client.chat.completions.create(
        model=model,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": prompt},
            {"role": "user", "content": json.dumps(user_payload)},
        ],
    )

    content = completion.choices[0].message.content or "{}"
    parsed = parse_json_object(content)

    category = normalize_choice(
        parsed.get("content_category"), CONTENT_CATEGORY_OPTIONS, "information"
    )
    primary_topic = normalize_choice(
        parsed.get("primary_topic"), TOPIC_OPTIONS, "general_tech_interest"
    )
    secondary_topics = normalize_multi(parsed.get("secondary_topics"), TOPIC_OPTIONS, 2)
    secondary_topics = [x for x in secondary_topics if x != primary_topic][:2]

    competitors = normalize_multi(
        parsed.get("competitors_mentioned"), COMPETITOR_OPTIONS, 8
    )
    if not competitors:
        competitors = ["none"]

    hook_type = normalize_choice(
        parsed.get("hook_type"), HOOK_TYPE_OPTIONS, "news_update"
    )
    winner = normalize_choice(
        parsed.get("winner_claimed"), WINNER_OPTIONS, "not_applicable"
    )
    if category != "comparison":
        winner = "not_applicable"

    event_type = normalize_choice(
        parsed.get("event_type"), EVENT_TYPE_OPTIONS, "unknown"
    )

    return {
        "content_category": category,
        "primary_topic": primary_topic,
        "secondary_topics": secondary_topics,
        "competitors_mentioned": competitors,
        "hook_type": hook_type,
        "winner_claimed": winner,
        "contains_screenshot": bool(parsed.get("contains_screenshot", False)),
        "contains_benchmark_reference": bool(
            parsed.get("contains_benchmark_reference", False)
        ),
        "contains_workflow_claim": bool(parsed.get("contains_workflow_claim", False)),
        "contains_result_claim": bool(parsed.get("contains_result_claim", False)),
        "event_type": event_type,
    }


def classify_posts(
    posts: List[Dict[str, Any]],
    cfg: PipelineConfig,
    label_cache: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    if not cfg.enable_llm_classification:
        for post in posts:
            # Rule-based fallback so low-cost runs still keep Claude posts.
            if post.get("mentions_claude_in_text") and post.get(
                "is_claude_relevant"
            ) not in {
                "yes_primary",
                "yes_secondary",
            }:
                post["claude_mention_strength"] = (
                    post.get("claude_mention_strength") or "primary_subject"
                )
                post["is_claude_relevant"] = "yes_primary"

            if post.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}:
                if post.get("content_category") not in CONTENT_CATEGORY_OPTIONS:
                    post["content_category"] = "information"
                    post["primary_topic"] = "general_tech_interest"
                    post["secondary_topics"] = []
                    post["competitors_mentioned"] = post.get(
                        "competitors_mentioned_fast", []
                    ) or ["none"]
                    post["hook_type"] = "news_update"
                    post["winner_claimed"] = "not_applicable"
                    post["contains_screenshot"] = False
                    post["contains_benchmark_reference"] = False
                    post["contains_workflow_claim"] = False
                    post["contains_result_claim"] = False
                    post["event_type"] = "unknown"
        return posts

    if not cfg.openai_api_key:
        raise ValueError("X_ENABLE_LLM_CLASSIFICATION=true requires OPENAI_API_KEY")

    from openai import OpenAI

    client = OpenAI(api_key=cfg.openai_api_key)

    for idx, post in enumerate(posts, start=1):
        cache_key = post_cache_key(post)
        cached_labels = label_cache.get(cache_key)
        if cached_labels:
            post.update(cached_labels)

        if (
            post.get("is_claude_relevant") == "no"
            and post.get("claude_mention_strength") is not None
        ):
            continue

        needs_relevance = post.get("is_claude_relevant") not in {
            "yes_primary",
            "yes_secondary",
            "no",
        }

        if post.get("mentions_claude_in_text") and needs_relevance:
            rel = llm_relevance_label(client, cfg.openai_model, post)
            post.update(rel)
        else:
            if post.get("mentions_claude_in_text") is False:
                post["claude_mention_strength"] = None
                post["is_claude_relevant"] = "no"
                label_cache[cache_key] = {
                    "claude_mention_strength": None,
                    "is_claude_relevant": "no",
                }
                continue

        needs_content = post.get("content_category") not in CONTENT_CATEGORY_OPTIONS
        if (
            post.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}
            and needs_content
        ):
            labels = llm_classify_post(client, cfg.openai_model, post)
            post.update(labels)

        label_cache[cache_key] = {
            "claude_mention_strength": post.get("claude_mention_strength"),
            "is_claude_relevant": post.get("is_claude_relevant"),
            "content_category": post.get("content_category"),
            "primary_topic": post.get("primary_topic"),
            "secondary_topics": post.get("secondary_topics"),
            "competitors_mentioned": post.get("competitors_mentioned"),
            "hook_type": post.get("hook_type"),
            "winner_claimed": post.get("winner_claimed"),
            "contains_screenshot": post.get("contains_screenshot"),
            "contains_benchmark_reference": post.get("contains_benchmark_reference"),
            "contains_workflow_claim": post.get("contains_workflow_claim"),
            "contains_result_claim": post.get("contains_result_claim"),
            "event_type": post.get("event_type"),
        }

        if idx % 50 == 0:
            print(f"  classified {idx}/{len(posts)} posts")

    return posts


def compute_engagement_metrics(post: Dict[str, Any]) -> Dict[str, Any]:
    likes = int(post.get("like_count") or 0)
    replies = int(post.get("reply_count") or 0)
    reposts = int(post.get("repost_count") or 0)
    quotes = int(post.get("quote_count") or 0)
    views = int(post.get("view_count") or 0)
    followers = int(post.get("author_followers") or 0)

    engagement_total = likes + replies + reposts + quotes
    post["engagement_total"] = engagement_total
    post["discussion_ratio"] = round((replies + quotes) / max(likes, 1), 6)
    post["amplification_ratio"] = round((reposts + quotes) / max(likes, 1), 6)
    post["engagement_rate_vs_views"] = (
        round(engagement_total / views, 6) if views > 0 else None
    )
    post["engagement_rate_vs_followers"] = (
        round(engagement_total / followers, 6) if followers > 0 else None
    )
    return post


def compute_virality(posts: List[Dict[str, Any]]) -> None:
    author_to_engagements: Dict[str, List[int]] = defaultdict(list)
    for p in posts:
        handle = (p.get("author_handle") or "").strip().lower()
        if not handle:
            continue
        engagement = p.get("engagement_total")
        if isinstance(engagement, int):
            author_to_engagements[handle].append(engagement)

    baselines: Dict[str, float] = {}
    for handle, vals in author_to_engagements.items():
        vals_sorted = sorted(vals, reverse=True)
        recent = vals_sorted[:10]
        if len(recent) >= 3:
            baselines[handle] = statistics.median(recent)

    for p in posts:
        handle = (p.get("author_handle") or "").strip().lower()
        baseline = baselines.get(handle)
        engagement = p.get("engagement_total")
        p["virality_ratio"] = (
            round(engagement / baseline, 4)
            if (baseline and isinstance(engagement, int))
            else None
        )


def detect_waves(
    posts: List[Dict[str, Any]], min_cluster_size: int
) -> List[Dict[str, Any]]:
    relevant = [
        p
        for p in posts
        if p.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}
    ]
    by_day: Dict[str, int] = defaultdict(int)
    for p in relevant:
        ts = str(p.get("publish_timestamp") or "")
        day = ts[:10] if len(ts) >= 10 else ""
        if day:
            by_day[day] += 1

    if not by_day:
        return posts

    peak = max(by_day.values())
    peak_threshold = max(1, int(peak * 0.6))
    days = sorted(by_day.keys())
    peak_seen = False
    phase_by_day: Dict[str, str] = {}

    for day in days:
        count = by_day[day]
        if count >= peak_threshold:
            phase_by_day[day] = "peak"
            peak_seen = True
        elif not peak_seen:
            phase_by_day[day] = "early"
        else:
            phase_by_day[day] = "late"

    for p in posts:
        ts = str(p.get("publish_timestamp") or "")
        day = ts[:10] if len(ts) >= 10 else ""
        if not day or by_day.get(day, 0) < min_cluster_size:
            p["spike_phase"] = "standalone"
            p["wave_id"] = None
            continue
        p["spike_phase"] = phase_by_day.get(day, "standalone")
        p["wave_id"] = f"wave_{day[:7]}"

    return posts


def should_promote(
    author_handle: str, posts: List[Dict[str, Any]], thresholds: Dict[str, Any]
) -> bool:
    author_posts = [
        p
        for p in posts
        if (p.get("author_handle") or "").lower() == author_handle.lower()
        and p.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}
    ]

    if len(author_posts) >= int(thresholds.get("min_claude_relevant_posts", 3)):
        return True

    buckets = {p.get("source_bucket") for p in author_posts if p.get("source_bucket")}
    if len(buckets) >= int(thresholds.get("appears_in_n_buckets", 2)):
        return True

    for p in author_posts:
        if (p.get("virality_ratio") or 0) >= float(
            thresholds.get("min_virality_ratio", 2.5)
        ):
            return True
        if (p.get("engagement_total") or 0) >= int(
            thresholds.get("min_engagement_total_single_post", 500)
        ):
            return True

    return False


def build_watchlist(
    posts: List[Dict[str, Any]], thresholds: Dict[str, Any]
) -> List[Dict[str, Any]]:
    handles = sorted(
        {
            (p.get("author_handle") or "").strip()
            for p in posts
            if p.get("author_handle")
        }
    )
    out: List[Dict[str, Any]] = []

    for handle in handles:
        author_posts = [
            p
            for p in posts
            if (p.get("author_handle") or "").strip().lower() == handle.lower()
            and p.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}
        ]
        if not author_posts:
            continue
        if not should_promote(handle, posts, thresholds):
            continue

        out.append(
            {
                "author_handle": handle,
                "author_name": author_posts[0].get("author_name"),
                "claude_relevant_posts": len(author_posts),
                "max_engagement_total": max(
                    p.get("engagement_total") or 0 for p in author_posts
                ),
                "max_virality_ratio": max(
                    (p.get("virality_ratio") or 0) for p in author_posts
                ),
                "bucket_coverage": len(
                    {
                        p.get("source_bucket")
                        for p in author_posts
                        if p.get("source_bucket")
                    }
                ),
            }
        )

    out.sort(
        key=lambda x: (
            x["max_virality_ratio"],
            x["max_engagement_total"],
            x["claude_relevant_posts"],
        ),
        reverse=True,
    )
    return out


def stringify(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        return ", ".join(str(x) for x in value)
    return str(value)


def write_sheet(
    spreadsheet: gspread.Spreadsheet, tab_name: str, rows: List[Dict[str, Any]]
) -> None:
    if not rows:
        rows = [{"status": "no_data"}]

    headers = list(rows[0].keys())
    matrix = [headers]
    for row in rows:
        matrix.append([stringify(row.get(h)) for h in headers])

    try:
        ws = spreadsheet.worksheet(tab_name)
    except gspread.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(
            title=tab_name,
            rows=max(100, len(matrix) + 10),
            cols=max(26, len(headers) + 5),
        )

    ws.clear()

    # Sheets API often enforces per-minute write quotas; retry with backoff on 429.
    delays = [0, 2, 5, 10]
    last_error: Optional[Exception] = None
    for delay in delays:
        if delay > 0:
            time.sleep(delay)
        try:
            ws.update(matrix)
            return
        except APIError as e:
            last_error = e
            if "429" not in str(e):
                raise

    if last_error:
        raise last_error


def build_cache_fallback_tables(
    raw_payloads: List[Dict[str, Any]],
) -> Tuple[
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    List[Dict[str, Any]],
]:
    if not raw_payloads:
        return [], [], [], []

    fallback_posts: List[Dict[str, Any]] = []
    fallback_map: List[Dict[str, Any]] = []
    bucket_rollup: Dict[str, Dict[str, Any]] = {}

    for r in raw_payloads:
        items = r.get("items", []) if isinstance(r.get("items"), list) else []
        items_count = len(items)
        candidate_items_count = int(r.get("candidate_items_count") or 0)
        valid_items_count = int(r.get("valid_items_count") or 0)
        skipped_demo_count = int(r.get("skipped_demo_count") or 0)
        skipped_no_results_count = int(r.get("skipped_no_results_count") or 0)
        skipped_invalid_count = int(r.get("skipped_invalid_count") or 0)

        fallback_posts.append(
            {
                "record_type": "cache_fallback",
                "run_label": r.get("run_label"),
                "bucket_id": r.get("bucket_id"),
                "query": r.get("query"),
                "collection_status": r.get("collection_status") or "unknown",
                "collect_failed": bool(r.get("collect_failed")),
                "items_count": items_count,
                "candidate_items_count": candidate_items_count,
                "valid_items_count": valid_items_count,
                "skipped_demo_count": skipped_demo_count,
                "skipped_no_results_count": skipped_no_results_count,
                "skipped_invalid_count": skipped_invalid_count,
                "note": "No valid tweet rows yet; showing cached collection diagnostics.",
            }
        )

        fallback_map.append(
            {
                "record_type": "cache_fallback",
                "run_label": r.get("run_label"),
                "source_bucket": r.get("bucket_id"),
                "query": r.get("query"),
                "items_count": items_count,
                "valid_items_count": valid_items_count,
            }
        )

        bucket = str(r.get("bucket_id") or "unknown")
        if bucket not in bucket_rollup:
            bucket_rollup[bucket] = {
                "bucket_id": bucket,
                "queries": 0,
                "items_count": 0,
                "valid_items_count": 0,
                "skipped_demo_count": 0,
            }
        row = bucket_rollup[bucket]
        row["queries"] += 1
        row["items_count"] += items_count
        row["valid_items_count"] += valid_items_count
        row["skipped_demo_count"] += skipped_demo_count
        row.setdefault("skipped_no_results_count", 0)
        row["skipped_no_results_count"] += skipped_no_results_count

    fallback_waves = []
    for _, row in bucket_rollup.items():
        fallback_waves.append(
            {
                "record_type": "cache_fallback",
                "wave_id": f"bucket_{row['bucket_id']}_cache_summary",
                "posts": row["items_count"],
                "unique_authors": 0,
                "avg_engagement_total": 0,
                "queries": row["queries"],
                "valid_items_count": row["valid_items_count"],
                "skipped_demo_count": row["skipped_demo_count"],
                "skipped_no_results_count": row["skipped_no_results_count"],
            }
        )

    fallback_watchlist = [
        {
            "record_type": "cache_fallback",
            "author_handle": "n/a",
            "author_name": "n/a",
            "claude_relevant_posts": 0,
            "max_engagement_total": 0,
            "max_virality_ratio": 0,
            "bucket_coverage": 0,
            "note": "No valid tweet-level rows in cache yet.",
        }
    ]

    return fallback_posts, fallback_map, fallback_waves, fallback_watchlist


def sync_to_sheets(
    cfg: PipelineConfig,
    all_posts: List[Dict[str, Any]],
    final_posts: List[Dict[str, Any]],
    watchlist: List[Dict[str, Any]],
    status_rows: List[Dict[str, Any]],
    raw_payloads: List[Dict[str, Any]],
) -> None:
    gc = gspread.service_account(filename=cfg.google_service_account_file)
    spreadsheet = gc.open_by_key(cfg.google_sheets_spreadsheet_id)

    post_query_map: List[Dict[str, Any]] = []
    for p in all_posts:
        for b in p.get("matched_buckets", []):
            post_query_map.append(
                {
                    "post_id": p.get("post_id"),
                    "post_url": p.get("post_url"),
                    "source_bucket": b,
                    "author_handle": p.get("author_handle"),
                }
            )

    wave_summary: Dict[str, Dict[str, Any]] = {}
    for p in final_posts:
        wave_id = p.get("wave_id")
        if not wave_id:
            continue
        if wave_id not in wave_summary:
            wave_summary[wave_id] = {
                "wave_id": wave_id,
                "posts": 0,
                "authors": set(),
                "avg_engagement_total": 0.0,
            }
        row = wave_summary[wave_id]
        row["posts"] += 1
        if p.get("author_handle"):
            row["authors"].add(p.get("author_handle"))
        row["avg_engagement_total"] += float(p.get("engagement_total") or 0)

    wave_rows: List[Dict[str, Any]] = []
    for _, row in wave_summary.items():
        posts_count = row["posts"]
        avg = round(row["avg_engagement_total"] / posts_count, 2) if posts_count else 0
        wave_rows.append(
            {
                "wave_id": row["wave_id"],
                "posts": posts_count,
                "unique_authors": len(row["authors"]),
                "avg_engagement_total": avg,
            }
        )

    wave_rows.sort(key=lambda x: x["posts"], reverse=True)

    if all_posts:
        rows_posts = all_posts
        rows_claude_posts = final_posts
        rows_map = post_query_map
        rows_waves = wave_rows
        rows_watchlist = watchlist
    else:
        (
            rows_posts,
            rows_map,
            rows_waves,
            rows_watchlist,
        ) = build_cache_fallback_tables(raw_payloads)
        rows_claude_posts = []

    write_sheet(spreadsheet, cfg.sheet_posts, rows_posts)
    write_sheet(spreadsheet, cfg.sheet_claude_posts, rows_claude_posts)
    write_sheet(spreadsheet, cfg.sheet_query_map, rows_map)
    write_sheet(spreadsheet, cfg.sheet_waves, rows_waves)
    write_sheet(spreadsheet, cfg.sheet_watchlist, rows_watchlist)
    write_sheet(spreadsheet, cfg.sheet_status, status_rows)


def process_and_sync(
    cfg: PipelineConfig,
    normalized_posts: List[Dict[str, Any]],
    thresholds_cfg: Dict[str, Any],
    label_cache: Dict[str, Dict[str, Any]],
    raw_payloads: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    deduped = deduplicate(normalized_posts)
    for post in deduped:
        fast_relevance(post)

    classify_posts(deduped, cfg, label_cache)
    save_json(cfg.label_cache_file, label_cache)

    filtered = [
        p
        for p in deduped
        if p.get("is_claude_relevant") in {"yes_primary", "yes_secondary"}
    ]

    for post in filtered:
        compute_engagement_metrics(post)
    compute_virality(filtered)

    wave_cfg = (
        thresholds_cfg.get("wave_detection", {})
        if isinstance(thresholds_cfg, dict)
        else {}
    )
    min_cluster_size = int(wave_cfg.get("min_cluster_size", 5))
    detect_waves(filtered, min_cluster_size=min_cluster_size)

    watchlist_thresholds = (
        thresholds_cfg.get("watchlist_promotion", {})
        if isinstance(thresholds_cfg, dict)
        else {}
    )
    watchlist = build_watchlist(filtered, watchlist_thresholds)

    save_json(
        cfg.output_dir / "normalized" / "normalized_latest.json", normalized_posts
    )
    save_json(cfg.output_dir / "enriched" / "deduped_latest.json", deduped)
    save_json(cfg.output_dir / "enriched" / "classified_latest.json", filtered)
    save_json(cfg.output_dir / "final" / "posts_final_latest.json", filtered)
    save_json(cfg.output_dir / "final" / "watchlist_latest.json", watchlist)

    status_rows: List[Dict[str, Any]] = []
    for r in raw_payloads[-500:]:
        status_rows.append(
            {
                "run_label": r.get("run_label"),
                "bucket_id": r.get("bucket_id"),
                "query": r.get("query"),
                "collection_status": r.get("collection_status"),
                "collect_failed": r.get("collect_failed"),
                "items_count": len(
                    r.get("items", []) if isinstance(r.get("items"), list) else []
                ),
                "candidate_items_count": r.get("candidate_items_count"),
                "valid_items_count": r.get("valid_items_count"),
                "skipped_demo_count": r.get("skipped_demo_count"),
                "skipped_no_results_count": r.get("skipped_no_results_count"),
                "skipped_invalid_count": r.get("skipped_invalid_count"),
                "warning": r.get("warning", ""),
                "actor_input_used": r.get("actor_input_used"),
            }
        )

    sync_to_sheets(cfg, deduped, filtered, watchlist, status_rows, raw_payloads)
    return deduped, filtered, watchlist


def execute_pipeline() -> None:
    cfg = PipelineConfig()
    session = create_http_session(cfg)
    queries = parse_queries(cfg)
    thresholds_cfg = load_yaml(cfg.thresholds_file)
    label_cache = load_json(cfg.label_cache_file, {})
    if not isinstance(label_cache, dict):
        label_cache = {}

    state, normalized, raw_payloads = load_checkpoint(cfg)
    completed_query_keys = set(state.get("completed_query_keys", []))

    print(f"Running X pipeline with actor: {cfg.apify_actor_id}")
    print(f"Loaded {len(queries)} queries")

    if cfg.pipeline_resume_enabled and completed_query_keys:
        print(
            f"Resume enabled. Completed queries in checkpoint: {len(completed_query_keys)}"
        )

    pending_queries = [
        q
        for q in queries
        if (not cfg.pipeline_resume_enabled)
        or query_key(q.bucket_id, q.query_text) not in completed_query_keys
    ]

    if cfg.max_queries_per_run > 0:
        pending_queries = pending_queries[: cfg.max_queries_per_run]

    if not pending_queries:
        print("No pending queries. Syncing from checkpoint state.")
        deduped, filtered, watchlist = process_and_sync(
            cfg,
            normalized,
            thresholds_cfg,
            label_cache,
            raw_payloads,
        )
        print("Done.")
        print(f"raw records: {len(raw_payloads)}")
        print(f"normalized posts: {len(normalized)}")
        print(f"deduped posts: {len(deduped)}")
        print(f"claude-relevant posts: {len(filtered)}")
        print(f"watchlist accounts: {len(watchlist)}")
        return

    consecutive_failures = 0
    consecutive_demo_only = 0

    for i, query in enumerate(pending_queries, start=1):
        print(f"[{i}/{len(pending_queries)}] {query.bucket_id} {query.query_text}")
        actor_inputs = build_actor_input_candidates(cfg, query.query_text)

        items: List[Dict[str, Any]] = []
        collect_failed = False
        collection_status = "unknown"
        actor_input_used: Dict[str, Any] = {}
        try:
            items, actor_input_used, collection_status = run_apify_actor_with_cache(
                session,
                cfg,
                query,
                actor_inputs,
            )
        except TwitterAPIServiceDiscontinued:
            # A normal collection failure still clears and rewrites the Sheets tabs.
            raise
        except Exception as e:
            print(f"  collect failed: {e}")
            collect_failed = True
            collection_status = "live_failed"

        candidate_items = extract_candidate_items(items)
        valid_items = [
            x
            for x in candidate_items
            if is_valid_post_item(
                x,
                cfg.skip_demo_results,
                cfg.require_valuable_fields,
            )
        ]
        skipped_demo = len([x for x in candidate_items if is_demo_item(x)])
        skipped_no_results = len([x for x in candidate_items if is_no_results_item(x)])
        skipped_invalid = max(
            0,
            len(candidate_items) - len(valid_items) - skipped_demo - skipped_no_results,
        )
        warning = ""

        if items and not valid_items:
            warning = (
                "actor returned items but none looked like real tweets "
                f"(demo_skipped={skipped_demo}, no_results_markers={skipped_no_results}, invalid_skipped={skipped_invalid}). "
                "Try sort=Top or Latest + Top and remove until: from queries."
            )
            print("  warning: " + warning)

        raw_record = {
            "bucket_id": query.bucket_id,
            "bucket_name": query.bucket_name,
            "query": query.query_text,
            "actor_input": actor_inputs[0],
            "actor_input_used": actor_input_used,
            "items": items,
            "candidate_items_count": len(candidate_items),
            "valid_items_count": len(valid_items),
            "skipped_demo_count": skipped_demo,
            "skipped_no_results_count": skipped_no_results,
            "skipped_invalid_count": skipped_invalid,
            "collect_failed": collect_failed,
            "collection_status": collection_status,
            "warning": warning,
            "run_label": cfg.run_label,
        }
        raw_payloads.append(raw_record)

        raw_path = (
            cfg.output_dir
            / "raw"
            / query.bucket_id
            / f"{slugify(query.query_text)}_{cfg.run_label}.json"
        )
        save_json(raw_path, raw_record)

        for item in valid_items:
            normalized.append(normalize_post(item, query))

        has_retryable_empty_result = bool(items) and not bool(valid_items)
        if not collect_failed and not has_retryable_empty_result:
            completed_query_keys.add(query_key(query.bucket_id, query.query_text))

        if collect_failed:
            consecutive_failures += 1
        else:
            consecutive_failures = 0

        if (
            candidate_items
            and not valid_items
            and (skipped_demo + skipped_no_results == len(candidate_items))
        ):
            consecutive_demo_only += 1
        else:
            consecutive_demo_only = 0

        state["completed_query_keys"] = sorted(completed_query_keys)
        save_checkpoint(cfg, state, normalized, raw_payloads)

        if cfg.sync_after_each_query:
            deduped, filtered, watchlist = process_and_sync(
                cfg,
                normalized,
                thresholds_cfg,
                label_cache,
                raw_payloads,
            )
            print(
                "  synced checkpoint to sheets "
                f"(deduped={len(deduped)}, relevant={len(filtered)}, watchlist={len(watchlist)})"
            )

        if (
            cfg.stop_after_consecutive_failures > 0
            and consecutive_failures >= cfg.stop_after_consecutive_failures
        ):
            print(
                "Stopping early to protect budget: "
                f"{consecutive_failures} consecutive collection failures."
            )
            break

        if (
            cfg.stop_after_demo_only_queries > 0
            and consecutive_demo_only >= cfg.stop_after_demo_only_queries
        ):
            print(
                "Stopping early to protect budget: "
                f"{consecutive_demo_only} consecutive demo-only query results."
            )
            break

    deduped, filtered, watchlist = process_and_sync(
        cfg,
        normalized,
        thresholds_cfg,
        label_cache,
        raw_payloads,
    )

    save_json(
        cfg.output_dir / "normalized" / f"normalized_{cfg.run_label}.json", normalized
    )
    save_json(cfg.output_dir / "enriched" / f"deduped_{cfg.run_label}.json", deduped)
    save_json(
        cfg.output_dir / "enriched" / f"classified_{cfg.run_label}.json", filtered
    )
    save_json(cfg.output_dir / "final" / f"posts_final_{cfg.run_label}.json", filtered)
    save_json(cfg.output_dir / "final" / f"watchlist_{cfg.run_label}.json", watchlist)

    print("Done.")
    print(f"raw records: {len(raw_payloads)}")
    print(f"normalized posts: {len(normalized)}")
    print(f"deduped posts: {len(deduped)}")
    print(f"claude-relevant posts: {len(filtered)}")
    print(f"watchlist accounts: {len(watchlist)}")


if __name__ == "__main__":
    execute_pipeline()
