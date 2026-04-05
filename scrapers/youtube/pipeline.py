import hashlib
import json
import os
import re
import statistics
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import gspread
import requests
from dotenv import load_dotenv
from openai import OpenAI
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

GROWTH_MECHANISM_OPTIONS = [
    "comparison_led",
    "workflow_led",
    "opinion_led",
    "news_led",
    "roundup_led",
    "tutorial_led",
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


class PipelineConfig:
    def __init__(self) -> None:
        load_dotenv()

        self.apify_token = require_env("APIFY_TOKEN")
        self.apify_actor_id = require_env("APIFY_ACTOR_ID")
        self.apify_actor_input_template = os.getenv(
            "APIFY_ACTOR_INPUT_TEMPLATE",
            '{"searchQueries":["{{query}}"],"maxResults":{{max_results}},"sort":"relevance","dateFilter":"year","type":"video"}',
        )
        self.include_transcript = (
            os.getenv("INCLUDE_TRANSCRIPT", "false").lower() == "true"
        )
        self.apify_max_results_per_query = int(
            os.getenv("APIFY_MAX_RESULTS_PER_QUERY", "30")
        )
        self.apify_wait_seconds = int(os.getenv("APIFY_WAIT_SECONDS", "300"))
        self.http_connect_timeout_seconds = int(
            os.getenv("HTTP_CONNECT_TIMEOUT_SECONDS", "10")
        )
        self.http_read_timeout_seconds = int(
            os.getenv("HTTP_READ_TIMEOUT_SECONDS", "120")
        )
        self.http_max_retries = int(os.getenv("HTTP_MAX_RETRIES", "4"))
        self.http_pool_connections = int(os.getenv("HTTP_POOL_CONNECTIONS", "20"))
        self.http_pool_maxsize = int(os.getenv("HTTP_POOL_MAXSIZE", "50"))
        self.apify_use_cache = os.getenv("APIFY_USE_CACHE", "true").lower() == "true"
        self.apify_cache_dir = os.getenv("APIFY_CACHE_DIR", ".cache/apify")
        self.pipeline_state_dir = os.getenv("PIPELINE_STATE_DIR", ".state")
        self.pipeline_resume_enabled = (
            os.getenv("PIPELINE_RESUME_ENABLED", "true").lower() == "true"
        )
        self.youtube_api_key = os.getenv("YOUTUBE_API_KEY", "")
        self.youtube_use_api_for_channel_median = (
            os.getenv("YOUTUBE_USE_API_FOR_CHANNEL_MEDIAN", "true").lower() == "true"
        )
        self.youtube_channel_cache_dir = os.getenv(
            "YOUTUBE_CHANNEL_CACHE_DIR", ".cache/youtube_channel_stats"
        )
        self.youtube_channel_cache_ttl_days = int(
            os.getenv("YOUTUBE_CHANNEL_CACHE_TTL_DAYS", "7")
        )
        self.youtube_exclude_shorts_for_median = (
            os.getenv("YOUTUBE_EXCLUDE_SHORTS_FOR_MEDIAN", "true").lower() == "true"
        )
        self.youtube_min_video_seconds_for_median = int(
            os.getenv("YOUTUBE_MIN_VIDEO_SECONDS_FOR_MEDIAN", "180")
        )

        self.openai_api_key = require_env("OPENAI_API_KEY")
        self.openai_model = os.getenv("OPENAI_MODEL", "gpt-4.1-mini")

        self.google_service_account_file = require_env("GOOGLE_SERVICE_ACCOUNT_FILE")
        self.google_sheets_spreadsheet_id = require_env("GOOGLE_SHEETS_SPREADSHEET_ID")

        self.query_file = os.getenv("QUERY_FILE", "scrapers/youtube/queries_only.txt")


def require_env(key: str) -> str:
    value = os.getenv(key)
    if not value:
        raise ValueError(f"Missing required environment variable: {key}")
    return value


def parse_queries(path: str) -> List[Dict[str, str]]:
    with open(path, "r", encoding="utf-8") as f:
        lines = [line.rstrip("\n") for line in f]

    bucket = "unbucketed"
    bucket_name = "Unbucketed"
    queries: List[Dict[str, str]] = []

    heading_pattern = re.compile(r"^###\s+Bucket\s+([A-Z]):\s*(.+)$")
    bullet_pattern = re.compile(r"^\s*-\s+(.+)$")

    for line in lines:
        heading_match = heading_pattern.match(line.strip())
        if heading_match:
            bucket = heading_match.group(1)
            bucket_name = heading_match.group(2).strip()
            continue

        bullet_match = bullet_pattern.match(line)
        if bullet_match:
            query_text = bullet_match.group(1).strip()
            if query_text:
                queries.append(
                    {
                        "query_text": query_text,
                        "bucket_id": bucket,
                        "bucket_name": bucket_name,
                    }
                )

    if queries:
        return queries

    # Fallback parser for plain line-based files.
    for line in lines:
        q = line.strip()
        if not q or q.startswith("#"):
            continue
        queries.append(
            {
                "query_text": q,
                "bucket_id": "unbucketed",
                "bucket_name": "Unbucketed",
            }
        )

    return queries


def build_actor_input(
    template: str,
    query: str,
    max_results: int,
    include_transcript: bool,
) -> Dict[str, Any]:
    rendered = template.replace("{{query}}", query).replace(
        "{{max_results}}", str(max_results)
    )
    try:
        actor_input = json.loads(rendered)
    except json.JSONDecodeError as e:
        raise ValueError(
            "APIFY_ACTOR_INPUT_TEMPLATE is not valid JSON after placeholder replacement."
        ) from e

    if not include_transcript:
        # Best-effort transcript disabling for common actor input keys.
        for key in [
            "includeTranscript",
            "includeSubtitles",
            "includeCaptions",
            "captureTranscript",
            "captureSubtitles",
        ]:
            if key in actor_input:
                actor_input[key] = False

    return actor_input


def query_key(query_text: str) -> str:
    return re.sub(r"\s+", " ", query_text.strip().lower())


def cache_file_path(cache_dir: str, query_text: str, max_results: int) -> Path:
    payload = f"{query_key(query_text)}|{max_results}"
    digest = hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]
    return Path(cache_dir) / f"{digest}.json"


def state_paths(state_dir: str) -> Tuple[Path, Path, Path]:
    base = Path(state_dir)
    return (
        base / "state.json",
        base / "videos.json",
        base / "bridge.json",
    )


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(value, f)


def load_checkpoint(
    state_dir: str,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]], List[Dict[str, str]]]:
    state_path, videos_path, bridge_path = state_paths(state_dir)
    state = load_json(
        state_path,
        {
            "completed_query_keys": [],
            "updated_at": "",
        },
    )
    videos = load_json(videos_path, [])
    bridge = load_json(bridge_path, [])
    return state, videos, bridge


def save_checkpoint(
    state_dir: str,
    state: Dict[str, Any],
    videos: List[Dict[str, Any]],
    bridge: List[Dict[str, str]],
) -> None:
    state_path, videos_path, bridge_path = state_paths(state_dir)
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    save_json(state_path, state)
    save_json(videos_path, videos)
    save_json(bridge_path, bridge)


def merge_into_state(
    existing_videos: List[Dict[str, Any]],
    existing_bridge: List[Dict[str, str]],
    new_records: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, str]]]:
    by_id: Dict[str, Dict[str, Any]] = {
        v["video_id"]: v for v in existing_videos if "video_id" in v
    }

    for r in new_records:
        video_id = r["video_id"]
        existing = by_id.get(video_id)
        if not existing:
            by_id[video_id] = r.copy()
            continue

        for key, val in r.items():
            if existing.get(key) in (None, "") and val not in (None, ""):
                existing[key] = val

    bridge_rows = existing_bridge + [
        {
            "video_id": r["video_id"],
            "query_text": r["query_text"],
            "bucket_id": r["bucket_id"],
            "bucket_name": r["bucket_name"],
        }
        for r in new_records
    ]
    dedup_bridge = list(
        {
            (b["video_id"], b["query_text"], b["bucket_id"]): b for b in bridge_rows
        }.values()
    )

    return list(by_id.values()), dedup_bridge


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


def run_apify_actor(
    session: requests.Session,
    token: str,
    actor_id: str,
    actor_input: Dict[str, Any],
    wait_seconds: int,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
) -> List[Dict[str, Any]]:
    actor_id_path = actor_id.replace("/", "~")
    run_url = f"https://api.apify.com/v2/acts/{actor_id_path}/runs?token={token}"
    resp = session.post(
        run_url,
        json=actor_input,
        timeout=(connect_timeout_seconds, read_timeout_seconds),
    )
    resp.raise_for_status()
    run_data = resp.json()["data"]

    run_id = run_data["id"]
    started_at = time.time()

    while True:
        get_url = f"https://api.apify.com/v2/actor-runs/{run_id}?token={token}"
        status_resp = session.get(
            get_url,
            timeout=(connect_timeout_seconds, read_timeout_seconds),
        )
        status_resp.raise_for_status()
        status_data = status_resp.json()["data"]
        status = status_data["status"]

        if status == "SUCCEEDED":
            dataset_id = status_data.get("defaultDatasetId")
            if not dataset_id:
                return []
            items_url = (
                f"https://api.apify.com/v2/datasets/{dataset_id}/items"
                f"?token={token}&clean=true&format=json"
            )
            items_resp = session.get(
                items_url,
                timeout=(connect_timeout_seconds, read_timeout_seconds),
            )
            items_resp.raise_for_status()
            return items_resp.json()

        if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
            raise RuntimeError(f"Apify actor run ended with status: {status}")

        if time.time() - started_at > wait_seconds:
            raise TimeoutError("Apify actor run timed out.")

        time.sleep(5)


def parse_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        cleaned = re.sub(r"[^0-9]", "", value)
        if not cleaned:
            return None
        return int(cleaned)
    return None


def normalize_video(
    item: Dict[str, Any],
    query: Dict[str, str],
    include_transcript: bool,
) -> Dict[str, Any]:
    video_url = item.get("url") or item.get("videoUrl") or item.get("webpage_url") or ""
    title = item.get("title") or item.get("name") or ""
    description = item.get("description") or ""
    transcript_text = ""
    if include_transcript:
        transcript_text = (
            item.get("transcript")
            or item.get("transcript_text")
            or item.get("subtitlesText")
            or item.get("captions")
            or ""
        )

    raw_video_id = item.get("id") or item.get("videoId") or extract_video_id(video_url)
    video_id = raw_video_id or hash_url(video_url)

    return {
        "video_id": str(video_id),
        "video_url": str(video_url),
        "video_title": str(title),
        "video_description": str(description),
        "channel_id": str(item.get("channelId") or item.get("ownerChannelId") or ""),
        "channel_name": str(
            item.get("channelName")
            or item.get("channelTitle")
            or item.get("ownerChannelName")
            or ""
        ),
        "channel_url": str(item.get("channelUrl") or item.get("ownerChannelUrl") or ""),
        "channel_subscribers": parse_int(
            item.get("channelSubscriberCount")
            or item.get("subscriberCount")
            or item.get("channel_subscribers")
        ),
        "publish_timestamp": str(
            item.get("publishedAt")
            or item.get("publishDate")
            or item.get("uploadDate")
            or item.get("date")
            or ""
        ),
        "views": parse_int(
            item.get("viewCount") or item.get("views") or item.get("view_count")
        ),
        "likes": parse_int(
            item.get("likeCount") or item.get("likes") or item.get("like_count")
        ),
        "comments_count": parse_int(
            item.get("commentCount")
            or item.get("commentsCount")
            or item.get("comments_count")
        ),
        "transcript_text": str(transcript_text),
        "query_text": query["query_text"],
        "bucket_id": query["bucket_id"],
        "bucket_name": query["bucket_name"],
    }


def extract_video_id(url: str) -> str:
    if not url:
        return ""
    patterns = [
        r"v=([a-zA-Z0-9_-]{8,})",
        r"youtu\.be/([a-zA-Z0-9_-]{8,})",
        r"/shorts/([a-zA-Z0-9_-]{8,})",
    ]
    for p in patterns:
        match = re.search(p, url)
        if match:
            return match.group(1)
    return ""


def hash_url(url: str) -> str:
    return "hash_" + hashlib.sha1(url.encode("utf-8")).hexdigest()[:16]


def merge_records(
    records: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, str]]]:
    by_id: Dict[str, Dict[str, Any]] = {}
    bridge_rows: List[Dict[str, str]] = []

    for r in records:
        video_id = r["video_id"]
        existing = by_id.get(video_id)
        if not existing:
            by_id[video_id] = r.copy()
        else:
            for key, val in r.items():
                if existing.get(key) in (None, "") and val not in (None, ""):
                    existing[key] = val

        bridge_rows.append(
            {
                "video_id": video_id,
                "query_text": r["query_text"],
                "bucket_id": r["bucket_id"],
                "bucket_name": r["bucket_name"],
            }
        )

    unique_bridge = list(
        {
            (b["video_id"], b["query_text"], b["bucket_id"]): b for b in bridge_rows
        }.values()
    )
    return list(by_id.values()), unique_bridge


def is_claude_related(video: Dict[str, Any], include_transcript: bool) -> bool:
    title = (video.get("video_title") or "").lower()
    description = (video.get("video_description") or "").lower()
    transcript = (video.get("transcript_text") or "").lower()

    if "claude" in title or "anthropic" in title:
        return True
    if "claude" in description or "anthropic" in description:
        return True

    if include_transcript:
        transcript_hits = len(re.findall(r"\bclaude\b", transcript))
        if transcript_hits >= 2:
            return True

    return False


def detect_competitors(text: str) -> List[str]:
    text_low = text.lower()
    found: List[str] = []
    patterns = {
        "chatgpt": [
            r"\bchatgpt\b",
            r"\bgpt[-\s]?4\b",
            r"\bgpt[-\s]?4o\b",
            r"\bo1\b",
            r"\bo3\b",
        ],
        "gemini": [r"\bgemini\b"],
        "grok": [r"\bgrok\b"],
        "perplexity": [r"\bperplexity\b"],
        "copilot": [r"\bcopilot\b", r"\bgithub copilot\b"],
        "deepseek": [r"\bdeepseek\b"],
    }
    for competitor, pats in patterns.items():
        if any(re.search(p, text_low) for p in pats):
            found.append(competitor)

    if not found:
        return ["none"]
    return sorted(set(found))


def normalize_choice(value: Any, options: List[str], default: str) -> str:
    if isinstance(value, str) and value in options:
        return value
    return default


def normalize_multi(value: Any, options: List[str], max_len: int) -> List[str]:
    if not isinstance(value, list):
        return []
    filtered = [x for x in value if isinstance(x, str) and x in options]
    # Preserve order and remove duplicates.
    seen = set()
    ordered = []
    for item in filtered:
        if item in seen:
            continue
        seen.add(item)
        ordered.append(item)
    return ordered[:max_len]


def ai_label_video(
    client: OpenAI,
    model: str,
    video: Dict[str, Any],
    include_transcript: bool,
) -> Dict[str, Any]:
    text = (
        f"Title: {video.get('video_title', '')}\n"
        f"Description: {video.get('video_description', '')}\n"
    )
    if include_transcript:
        text += f"Transcript: {video.get('transcript_text', '')[:12000]}"

    system = (
        "You are a senior growth analyst for creator intelligence. "
        "Your objective is to identify how Claude spreads, not just classify topics. "
        "Prioritize distribution mechanism inference (comparison-led, workflow-led, opinion-led, etc.) "
        "using title/description/transcript evidence. "
        "You are a strict YouTube taxonomy labeler. "
        "Return JSON only with exactly these keys: "
        "content_category, primary_topic, secondary_topics, hook_type, contains_demo, "
        "output_showcased, winner_claimed, event_type, growth_mechanism. "
        "Use only allowed option values."
    )

    user = {
        "allowed_options": {
            "content_category": CONTENT_CATEGORY_OPTIONS,
            "primary_topic": TOPIC_OPTIONS,
            "secondary_topics": TOPIC_OPTIONS,
            "hook_type": HOOK_TYPE_OPTIONS,
            "contains_demo": ["yes", "no"],
            "output_showcased": ["yes", "no"],
            "winner_claimed": WINNER_OPTIONS,
            "event_type": EVENT_TYPE_OPTIONS,
            "growth_mechanism": GROWTH_MECHANISM_OPTIONS,
        },
        "rules": {
            "primary_topic_exactly_one": True,
            "secondary_topics_max": 2,
            "secondary_not_primary": True,
            "winner_claimed_not_applicable_if_not_comparison": True,
            "growth_mechanism_one_value": True,
            "growth_mechanism_examples": {
                "comparison_led": "growth driven by Claude vs competitor framing",
                "workflow_led": "growth driven by real usage/workflow demonstration",
                "opinion_led": "growth driven by hot takes, switching narratives, strong personal stance",
                "news_led": "growth driven by launch/update/benchmark news",
                "roundup_led": "growth driven by multi-tool list/ranking inclusion",
                "tutorial_led": "growth driven by educational how-to intent",
            },
        },
        "video_text": text,
    }

    completion = client.chat.completions.create(
        model=model,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": json.dumps(user)},
        ],
    )

    raw = completion.choices[0].message.content
    parsed = json.loads(raw)

    content_category = normalize_choice(
        parsed.get("content_category"), CONTENT_CATEGORY_OPTIONS, "information"
    )
    primary_topic = normalize_choice(
        parsed.get("primary_topic"), TOPIC_OPTIONS, "general_tech_interest"
    )
    secondary_topics = normalize_multi(parsed.get("secondary_topics"), TOPIC_OPTIONS, 2)
    secondary_topics = [x for x in secondary_topics if x != primary_topic][:2]

    hook_type = normalize_choice(
        parsed.get("hook_type"), HOOK_TYPE_OPTIONS, "news_update"
    )
    contains_demo = normalize_choice(parsed.get("contains_demo"), ["yes", "no"], "no")
    output_showcased = normalize_choice(
        parsed.get("output_showcased"), ["yes", "no"], "no"
    )
    winner_claimed = normalize_choice(
        parsed.get("winner_claimed"), WINNER_OPTIONS, "not_applicable"
    )

    event_type = normalize_choice(
        parsed.get("event_type"), EVENT_TYPE_OPTIONS, "unknown"
    )
    growth_mechanism = normalize_choice(
        parsed.get("growth_mechanism"), GROWTH_MECHANISM_OPTIONS, "unknown"
    )

    if content_category != "comparison":
        winner_claimed = "not_applicable"

    return {
        "content_category": content_category,
        "primary_topic": primary_topic,
        "secondary_topics": secondary_topics,
        "hook_type": hook_type,
        "contains_demo": contains_demo,
        "output_showcased": output_showcased,
        "winner_claimed": winner_claimed,
        "event_type": event_type,
        "growth_mechanism": growth_mechanism,
    }


def parse_datetime(value: str) -> Optional[datetime]:
    if not value:
        return None
    candidates = [
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d",
    ]
    for fmt in candidates:
        try:
            if fmt.endswith("Z"):
                return datetime.strptime(value, fmt)
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def parse_iso8601_duration_seconds(duration: str) -> Optional[int]:
    # YouTube duration example: PT15M33S, PT42S, PT1H2M
    if not duration or not duration.startswith("PT"):
        return None
    match = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", duration)
    if not match:
        return None
    hours = int(match.group(1) or 0)
    minutes = int(match.group(2) or 0)
    seconds = int(match.group(3) or 0)
    return hours * 3600 + minutes * 60 + seconds


def channel_cache_path(cache_dir: str, channel_id: str) -> Path:
    digest = hashlib.sha1(channel_id.encode("utf-8")).hexdigest()[:16]
    return Path(cache_dir) / f"{digest}.json"


def get_recent_channel_views_from_youtube(
    cfg: PipelineConfig,
    session: requests.Session,
    api_key: str,
    channel_id: str,
    connect_timeout_seconds: int,
    read_timeout_seconds: int,
) -> List[int]:
    channels_url = "https://www.googleapis.com/youtube/v3/channels"
    channels_params = {
        "part": "contentDetails",
        "id": channel_id,
        "key": api_key,
    }
    ch_resp = session.get(
        channels_url,
        params=channels_params,
        timeout=(connect_timeout_seconds, read_timeout_seconds),
    )
    ch_resp.raise_for_status()
    ch_data = ch_resp.json()
    items = ch_data.get("items", [])
    if not items:
        return []

    uploads_playlist_id = (
        items[0].get("contentDetails", {}).get("relatedPlaylists", {}).get("uploads")
    )
    if not uploads_playlist_id:
        return []

    playlist_url = "https://www.googleapis.com/youtube/v3/playlistItems"
    playlist_params = {
        "part": "contentDetails",
        "playlistId": uploads_playlist_id,
        "maxResults": 50,
        "key": api_key,
    }
    pl_resp = session.get(
        playlist_url,
        params=playlist_params,
        timeout=(connect_timeout_seconds, read_timeout_seconds),
    )
    pl_resp.raise_for_status()
    pl_data = pl_resp.json()
    video_ids = [
        x.get("contentDetails", {}).get("videoId")
        for x in pl_data.get("items", [])
        if x.get("contentDetails", {}).get("videoId")
    ]
    if not video_ids:
        return []

    videos_url = "https://www.googleapis.com/youtube/v3/videos"
    videos_params = {
        "part": "statistics,contentDetails",
        "id": ",".join(video_ids),
        "key": api_key,
    }
    vids_resp = session.get(
        videos_url,
        params=videos_params,
        timeout=(connect_timeout_seconds, read_timeout_seconds),
    )
    vids_resp.raise_for_status()
    vids_data = vids_resp.json()

    by_video_id: Dict[str, Dict[str, Any]] = {
        x.get("id", ""): x for x in vids_data.get("items", []) if x.get("id")
    }

    selected_views: List[int] = []
    fallback_views: List[int] = []

    for video_id in video_ids:
        item = by_video_id.get(video_id)
        if not item:
            continue

        view_count = item.get("statistics", {}).get("viewCount")
        try:
            if view_count is None:
                continue
            views_int = int(view_count)
        except (TypeError, ValueError):
            continue

        fallback_views.append(views_int)

        if cfg.youtube_exclude_shorts_for_median:
            duration = item.get("contentDetails", {}).get("duration", "")
            seconds = parse_iso8601_duration_seconds(duration)
            if seconds is None or seconds < cfg.youtube_min_video_seconds_for_median:
                continue

        selected_views.append(views_int)
        if len(selected_views) >= 10:
            break

    if len(selected_views) >= 10:
        return selected_views[:10]

    # Fallback if there are not enough long-form uploads in recent window.
    return fallback_views[:10]


def get_cached_or_fetch_channel_median(
    cfg: PipelineConfig,
    session: requests.Session,
    channel_id: str,
) -> Optional[float]:
    if not cfg.youtube_api_key or not channel_id:
        return None

    selection_mode = (
        f"longform_{cfg.youtube_min_video_seconds_for_median}s"
        if cfg.youtube_exclude_shorts_for_median
        else "all_uploads"
    )

    cache_path = channel_cache_path(cfg.youtube_channel_cache_dir, channel_id)
    if cache_path.exists():
        cached = load_json(cache_path, {})
        cached_mode = cached.get("selection_mode")
        fetched_at = cached.get("fetched_at")
        if fetched_at and cached_mode == selection_mode:
            fetched_dt = parse_datetime(fetched_at)
            if fetched_dt is not None:
                if fetched_dt.tzinfo is None:
                    fetched_dt = fetched_dt.replace(tzinfo=timezone.utc)
                if datetime.now(timezone.utc) - fetched_dt <= timedelta(
                    days=cfg.youtube_channel_cache_ttl_days
                ):
                    median_val = cached.get("median_views_recent_10")
                    return float(median_val) if median_val is not None else None

    try:
        views = get_recent_channel_views_from_youtube(
            cfg,
            session,
            cfg.youtube_api_key,
            channel_id,
            cfg.http_connect_timeout_seconds,
            cfg.http_read_timeout_seconds,
        )
    except requests.RequestException:
        return None

    median_val: Optional[float] = statistics.median(views) if views else None
    save_json(
        cache_path,
        {
            "channel_id": channel_id,
            "median_views_recent_10": median_val,
            "views_recent_10": views,
            "selection_mode": selection_mode,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    return median_val


def compute_metrics(
    videos: List[Dict[str, Any]],
    cfg: PipelineConfig,
    session: requests.Session,
) -> None:
    channel_videos: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

    for v in videos:
        channel_key = v.get("channel_id") or v.get("channel_name") or "unknown"
        channel_videos[channel_key].append(v)

    fallback_channel_medians: Dict[str, Optional[float]] = {}
    for channel_key, items in channel_videos.items():
        sorted_items = sorted(
            items,
            key=lambda x: parse_datetime(x.get("publish_timestamp", ""))
            or datetime.min,
            reverse=True,
        )
        recent = sorted_items[:10]
        recent_views = [x["views"] for x in recent if isinstance(x.get("views"), int)]
        fallback_channel_medians[channel_key] = (
            statistics.median(recent_views) if recent_views else None
        )

    api_channel_medians: Dict[str, Optional[float]] = {}
    use_api = cfg.youtube_use_api_for_channel_median and bool(cfg.youtube_api_key)
    if use_api:
        unique_channel_ids = sorted(
            {
                (v.get("channel_id") or "").strip()
                for v in videos
                if (v.get("channel_id") or "").strip()
            }
        )
        for channel_id in unique_channel_ids:
            api_channel_medians[channel_id] = get_cached_or_fetch_channel_median(
                cfg,
                session,
                channel_id,
            )

    for v in videos:
        channel_key = v.get("channel_id") or v.get("channel_name") or "unknown"
        channel_id = (v.get("channel_id") or "").strip()
        med = (
            api_channel_medians.get(channel_id)
            if channel_id and channel_id in api_channel_medians
            else fallback_channel_medians[channel_key]
        )
        med_source = (
            "youtube_api_last10"
            if channel_id
            and channel_id in api_channel_medians
            and api_channel_medians.get(channel_id) is not None
            else "fallback_in_dataset"
        )
        if med is None:
            med = fallback_channel_medians[channel_key]
            med_source = "fallback_in_dataset"
        views = v.get("views")
        likes = v.get("likes") or 0
        comments = v.get("comments_count") or 0

        v["channel_median_views_recent_10"] = med
        v["channel_median_source"] = med_source
        v["virality_ratio"] = (
            round(views / med, 4)
            if (isinstance(views, int) and med and med > 0)
            else None
        )
        v["engagement_total"] = likes + comments
        v["likes_to_views_ratio"] = (
            round(likes / views, 6) if isinstance(views, int) and views > 0 else None
        )
        v["comments_to_views_ratio"] = (
            round(comments / views, 6) if isinstance(views, int) and views > 0 else None
        )
        v["is_overperforming"] = (
            "yes" if (v.get("virality_ratio") and v["virality_ratio"] >= 1.8) else "no"
        )


def derive_creator_scores(
    videos: List[Dict[str, Any]], bridge_rows: List[Dict[str, str]]
) -> List[Dict[str, Any]]:
    claude_videos = [v for v in videos if v.get("is_claude_related") == "yes"]
    if not claude_videos:
        return []

    buckets_by_video = defaultdict(set)
    for b in bridge_rows:
        buckets_by_video[b["video_id"]].add(b["bucket_id"])

    by_creator: Dict[str, Dict[str, Any]] = {}
    for v in claude_videos:
        creator = v.get("channel_name") or v.get("channel_id") or "unknown"
        if creator not in by_creator:
            by_creator[creator] = {
                "channel_name": v.get("channel_name", ""),
                "channel_id": v.get("channel_id", ""),
                "claude_related_video_count": 0,
                "overperforming_video_count": 0,
                "bucket_coverage": set(),
                "virality_values": [],
                "has_comparison": False,
                "has_workflow": False,
            }

        row = by_creator[creator]
        row["claude_related_video_count"] += 1
        if v.get("is_overperforming") == "yes":
            row["overperforming_video_count"] += 1

        row["bucket_coverage"].update(buckets_by_video.get(v["video_id"], set()))
        if isinstance(v.get("virality_ratio"), (float, int)):
            row["virality_values"].append(float(v["virality_ratio"]))

        if v.get("content_category") == "comparison":
            row["has_comparison"] = True
        if v.get("content_category") in {"tutorial_demo", "use_case"}:
            row["has_workflow"] = True

    results = []
    for _, row in by_creator.items():
        bucket_coverage_count = len(row["bucket_coverage"])
        median_virality = (
            round(statistics.median(row["virality_values"]), 4)
            if row["virality_values"]
            else None
        )
        score = (
            row["overperforming_video_count"] * 3
            + bucket_coverage_count * 2
            + row["claude_related_video_count"] * 1
            + (1 if row["has_comparison"] and row["has_workflow"] else 0)
        )

        results.append(
            {
                "channel_name": row["channel_name"],
                "channel_id": row["channel_id"],
                "claude_related_video_count": row["claude_related_video_count"],
                "overperforming_video_count": row["overperforming_video_count"],
                "bucket_coverage_count": bucket_coverage_count,
                "median_virality_ratio_on_claude_videos": median_virality,
                "creator_score": score,
            }
        )

    results.sort(
        key=lambda x: (
            x["creator_score"],
            x["overperforming_video_count"],
            x["bucket_coverage_count"],
        ),
        reverse=True,
    )
    return results


def stringify(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        return ", ".join(str(x) for x in value)
    return str(value)


def write_sheet(
    spreadsheet: gspread.Spreadsheet, worksheet_name: str, rows: List[Dict[str, Any]]
) -> None:
    if not rows:
        rows = [{"status": "no_data"}]

    headers = list(rows[0].keys())
    matrix = [headers]
    for row in rows:
        matrix.append([stringify(row.get(h)) for h in headers])

    try:
        ws = spreadsheet.worksheet(worksheet_name)
    except gspread.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(
            title=worksheet_name,
            rows=max(100, len(matrix) + 10),
            cols=max(26, len(headers) + 5),
        )

    ws.clear()
    ws.update(matrix)


def ensure_labels(
    videos: List[Dict[str, Any]],
    client: OpenAI,
    model: str,
    include_transcript: bool,
) -> None:
    for i, v in enumerate(videos, start=1):
        if "is_claude_related" not in v:
            v["is_claude_related"] = (
                "yes" if is_claude_related(v, include_transcript) else "no"
            )

        if v["is_claude_related"] != "yes":
            if "content_category" not in v:
                v.update(
                    {
                        "content_category": "information",
                        "primary_topic": "general_tech_interest",
                        "secondary_topics": [],
                        "hook_type": "news_update",
                        "contains_demo": "no",
                        "output_showcased": "no",
                        "winner_claimed": "not_applicable",
                        "event_type": "unknown",
                        "growth_mechanism": "unknown",
                    }
                )
            if "competitors_mentioned" not in v:
                v["competitors_mentioned"] = ["none"]
            continue

        if "content_category" not in v:
            print(f"  AI labeling [{i}/{len(videos)}]: {v.get('video_title', '')[:70]}")
            labeled = ai_label_video(client, model, v, include_transcript)
            v.update(labeled)

        if "competitors_mentioned" not in v:
            comp_text_parts = [
                v.get("video_title", ""),
                v.get("video_description", ""),
            ]
            if include_transcript:
                comp_text_parts.append(v.get("transcript_text", ""))
            comp_text = "\n".join(comp_text_parts)
            v["competitors_mentioned"] = detect_competitors(comp_text)


def sync_sheets(
    cfg: PipelineConfig,
    http_session: requests.Session,
    videos: List[Dict[str, Any]],
    bridge_rows: List[Dict[str, str]],
) -> None:
    compute_metrics(videos, cfg, http_session)
    creator_scores = derive_creator_scores(videos, bridge_rows)

    gc = gspread.service_account(filename=cfg.google_service_account_file)
    spreadsheet = gc.open_by_key(cfg.google_sheets_spreadsheet_id)

    video_rows = []
    for v in videos:
        video_rows.append(
            {
                "video_id": v.get("video_id"),
                "video_url": v.get("video_url"),
                "video_title": v.get("video_title"),
                "video_description": v.get("video_description"),
                "channel_id": v.get("channel_id"),
                "channel_name": v.get("channel_name"),
                "channel_url": v.get("channel_url"),
                "channel_subscribers": v.get("channel_subscribers"),
                "publish_timestamp": v.get("publish_timestamp"),
                "views": v.get("views"),
                "likes": v.get("likes"),
                "comments_count": v.get("comments_count"),
                "transcript_text": v.get("transcript_text"),
                "is_claude_related": v.get("is_claude_related"),
                "content_category": v.get("content_category"),
                "primary_topic": v.get("primary_topic"),
                "secondary_topics": v.get("secondary_topics"),
                "competitors_mentioned": v.get("competitors_mentioned"),
                "hook_type": v.get("hook_type"),
                "contains_demo": v.get("contains_demo"),
                "output_showcased": v.get("output_showcased"),
                "winner_claimed": v.get("winner_claimed"),
                "event_type": v.get("event_type"),
                "growth_mechanism": v.get("growth_mechanism"),
                "channel_median_views_recent_10": v.get(
                    "channel_median_views_recent_10"
                ),
                "channel_median_source": v.get("channel_median_source"),
                "virality_ratio": v.get("virality_ratio"),
                "engagement_total": v.get("engagement_total"),
                "likes_to_views_ratio": v.get("likes_to_views_ratio"),
                "comments_to_views_ratio": v.get("comments_to_views_ratio"),
                "is_overperforming": v.get("is_overperforming"),
            }
        )

    write_sheet(spreadsheet, "videos", video_rows)
    write_sheet(spreadsheet, "video_query_map", bridge_rows)
    write_sheet(spreadsheet, "creator_scores", creator_scores)


def main() -> None:
    cfg = PipelineConfig()
    http_session = create_http_session(cfg)
    queries = parse_queries(cfg.query_file)
    if not queries:
        raise RuntimeError("No queries found in query file.")

    state, checkpoint_videos, checkpoint_bridge = load_checkpoint(
        cfg.pipeline_state_dir
    )
    completed_query_keys = set(state.get("completed_query_keys", []))

    grouped_queries: Dict[str, List[Dict[str, str]]] = defaultdict(list)
    for q in queries:
        grouped_queries[query_key(q["query_text"])].append(q)

    unique_queries = [rows[0] for rows in grouped_queries.values()]
    pending_queries = [
        q
        for q in unique_queries
        if (not cfg.pipeline_resume_enabled)
        or query_key(q["query_text"]) not in completed_query_keys
    ]

    if not pending_queries:
        print("No pending queries. Syncing sheets from checkpoint data.")
        client = OpenAI(api_key=cfg.openai_api_key)
        ensure_labels(
            checkpoint_videos,
            client,
            cfg.openai_model,
            cfg.include_transcript,
        )
        sync_sheets(cfg, http_session, checkpoint_videos, checkpoint_bridge)
        print("Done. Wrote worksheets: videos, video_query_map, creator_scores")
        return

    videos = checkpoint_videos
    bridge_rows = checkpoint_bridge
    client = OpenAI(api_key=cfg.openai_api_key)

    for idx, query in enumerate(pending_queries, start=1):
        print(f"[{idx}/{len(pending_queries)}] Running query: {query['query_text']}")

        cache_path = cache_file_path(
            cfg.apify_cache_dir,
            query["query_text"],
            cfg.apify_max_results_per_query,
        )

        if cfg.apify_use_cache and cache_path.exists():
            with cache_path.open("r", encoding="utf-8") as f:
                items: List[Dict[str, Any]] = json.load(f)
            print(f"  Loaded {len(items)} items from cache")
        else:
            actor_input = build_actor_input(
                cfg.apify_actor_input_template,
                query["query_text"],
                cfg.apify_max_results_per_query,
                cfg.include_transcript,
            )
            items = run_apify_actor(
                http_session,
                cfg.apify_token,
                cfg.apify_actor_id,
                actor_input,
                cfg.apify_wait_seconds,
                cfg.http_connect_timeout_seconds,
                cfg.http_read_timeout_seconds,
            )
            print(f"  Retrieved {len(items)} raw items")

            if cfg.apify_use_cache:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                with cache_path.open("w", encoding="utf-8") as f:
                    json.dump(items, f)
                print(f"  Saved cache: {cache_path}")

        variants = grouped_queries[query_key(query["query_text"])]
        normalized_records: List[Dict[str, Any]] = []
        for variant in variants:
            for item in items:
                normalized_records.append(
                    normalize_video(item, variant, cfg.include_transcript)
                )

        videos, bridge_rows = merge_into_state(videos, bridge_rows, normalized_records)
        print(f"  Total unique videos so far: {len(videos)}")

        ensure_labels(videos, client, cfg.openai_model, cfg.include_transcript)
        sync_sheets(cfg, http_session, videos, bridge_rows)

        completed_query_keys.add(query_key(query["query_text"]))
        state["completed_query_keys"] = sorted(completed_query_keys)
        save_checkpoint(cfg.pipeline_state_dir, state, videos, bridge_rows)
        print("  Progress saved to checkpoint and Google Sheets")

    print("Done. Wrote worksheets: videos, video_query_map, creator_scores")


if __name__ == "__main__":
    main()
