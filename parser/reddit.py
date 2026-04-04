#!/usr/bin/env python3
"""Collect Claude-related Reddit submissions using the PullPush API."""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests


PULLPUSH_SUBMISSION_ENDPOINT = "https://api.pullpush.io/reddit/search/submission/"
DEFAULT_SORT = "desc"
DEFAULT_SIZE_PER_QUERY = 20
DEFAULT_DAYS_BACK = 7
DEFAULT_OUTPUT_PREFIX = "reddit_claude_pullpush"
REQUEST_TIMEOUT_SECONDS = 20
REQUEST_RETRIES = 4
RETRY_BASE_SLEEP_SECONDS = 1.0
QUERY_DELAY_SECONDS = 0.4

QUERY_BUCKETS: dict[str, list[str]] = {
    "direct_claude": [
        "Claude Code for",
        "I use Claude for",
        "Claude helped me",
        "using Claude for research",
        "using Claude for studying",
    ],
    "comparison": [
        "Claude vs ChatGPT",
        "Claude Code vs Cursor",
        "Claude Pro vs ChatGPT Plus",
        "Opus 4.5 vs Sonnet 4.6",
        "best AI for coding Claude or ChatGPT",
    ],
    "workflow_use_case": [
        "Claude Code workflow",
        "Claude agents",
        "Claude Code best practices",
        "ChatGPT Claude Cursor workflow",
        "Claude subagents",
    ],
    "news": [
        "Claude Sonnet 4.6",
        "Claude Opus 4.5",
        "Claude Code update",
        "Claude 1M context",
        "Claude API update",
    ],
    "trend_roundup": [
        "my AI workflow",
        "AI stack 2026",
        "best AI tools 2026",
        "favorite AI agents",
        "what AI tools are you using",
    ],
    "reaction_opinion": [
        "Claude is overrated",
        "Claude is bad at coding",
        "Claude Pro worth it",
        "Claude hallucinated",
        "Claude impressed me",
    ],
}

COLUMNS = [
    "bucket",
    "query",
    "post_id",
    "post_title",
    "selftext",
    "author_username",
    "subreddit",
    "post_url",
    "permalink",
    "created_utc",
    "created_at",
    "score",
    "upvote_ratio",
    "num_comments",
    "is_self",
    "link_flair_text",
    "age_in_days",
    "engagement_score",
]


def _safe_int(value: Any) -> int | None:
    """Convert a value to int where possible."""
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _safe_float(value: Any) -> float | None:
    """Convert a value to float where possible."""
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def get_cutoff_timestamp(days_back: int) -> int:
    """Return Unix timestamp cutoff for now minus days_back in UTC."""
    if days_back <= 0:
        raise ValueError("days_back must be a positive integer.")
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=days_back)
    return int(cutoff_dt.timestamp())


def build_search_params(
    query: str,
    field: str,
    size: int,
    sort: str,
    days_back: int,
) -> dict[str, Any]:
    """Build a fresh PullPush submission-search params dict for each request."""
    params: dict[str, Any] = {
        "size": size,
        "sort": sort,
        "sort_type": "created_utc",
        "after": get_cutoff_timestamp(days_back),
    }

    if field in {"q", "title", "selftext"}:
        params[field] = query
    else:
        params["q"] = query

    return params


def _normalize_permalink(item: dict[str, Any]) -> str | None:
    """Normalize permalink when available."""
    permalink = item.get("permalink")
    if isinstance(permalink, str) and permalink.strip():
        clean = permalink.strip()
        if clean.startswith("http://") or clean.startswith("https://"):
            return clean
        if clean.startswith("/"):
            return clean
        return f"/{clean}"
    return None


def _build_post_url(permalink: str | None, item: dict[str, Any]) -> str | None:
    """Build canonical post URL when possible."""
    if permalink:
        if permalink.startswith("http://") or permalink.startswith("https://"):
            return permalink
        return f"https://www.reddit.com{permalink}"

    for key in ("full_link", "url"):
        value = item.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def fetch_pullpush_submissions(
    query: str,
    size: int,
    sort: str,
    days_back: int = DEFAULT_DAYS_BACK,
    field: str = "q",
    bucket: str | None = None,
    debug: bool = False,
) -> list[dict[str, Any]]:
    """Fetch submissions from PullPush with retries and 429-aware backoff."""
    for attempt in range(1, REQUEST_RETRIES + 1):
        params = build_search_params(
            query=query,
            field=field,
            size=size,
            sort=sort,
            days_back=days_back,
        )
        if debug:
            print(
                f"[DEBUG] bucket={bucket or 'unknown'} query={query!r} params={params}",
                file=sys.stderr,
            )

        try:
            response = requests.get(
                PULLPUSH_SUBMISSION_ENDPOINT,
                params=params,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            if response.status_code == 429:
                if attempt == REQUEST_RETRIES:
                    print(
                        f"Warning: rate-limited for query {query!r} after {REQUEST_RETRIES} attempts.",
                        file=sys.stderr,
                    )
                    return []
                backoff = RETRY_BASE_SLEEP_SECONDS * (2 ** (attempt - 1))
                time.sleep(backoff)
                continue

            response.raise_for_status()
            payload = response.json()
        except requests.RequestException as exc:
            if attempt == REQUEST_RETRIES:
                print(
                    f"Warning: request failed for query {query!r}: {exc}",
                    file=sys.stderr,
                )
                return []
            backoff = RETRY_BASE_SLEEP_SECONDS * (2 ** (attempt - 1))
            time.sleep(backoff)
            continue
        except json.JSONDecodeError as exc:
            if attempt == REQUEST_RETRIES:
                print(
                    f"Warning: invalid JSON for query {query!r}: {exc}",
                    file=sys.stderr,
                )
                return []
            backoff = RETRY_BASE_SLEEP_SECONDS * (2 ** (attempt - 1))
            time.sleep(backoff)
            continue

        data = payload.get("data", [])
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        print(
            f"Warning: unexpected payload structure for query {query!r}.",
            file=sys.stderr,
        )
        return []

    return []


def normalize_submission(item: dict[str, Any], bucket: str, query: str) -> dict[str, Any]:
    """Normalize a PullPush submission into a consistent record."""
    created_utc = _safe_int(item.get("created_utc"))
    created_at = (
        datetime.fromtimestamp(created_utc, tz=timezone.utc).isoformat()
        if created_utc is not None
        else None
    )
    author = item.get("author")
    if not isinstance(author, str) or author.lower() in {"[deleted]", "deleted", ""}:
        author_username = None
    else:
        author_username = author

    permalink = _normalize_permalink(item)
    post_url = _build_post_url(permalink, item)
    post_id = item.get("id") or item.get("post_id") or item.get("link_id")
    score = _safe_int(item.get("score")) or 0
    num_comments = _safe_int(item.get("num_comments")) or 0
    age_in_days: float | None = None
    if created_utc is not None:
        age_in_days = round(
            (datetime.now(timezone.utc) - datetime.fromtimestamp(created_utc, tz=timezone.utc)).total_seconds()
            / 86400,
            2,
        )

    return {
        "bucket": bucket,
        "query": query,
        "post_id": post_id,
        "post_title": item.get("title"),
        "selftext": item.get("selftext"),
        "author_username": author_username,
        "subreddit": item.get("subreddit"),
        "post_url": post_url,
        "permalink": permalink,
        "created_utc": created_utc,
        "created_at": created_at,
        "score": score,
        "upvote_ratio": _safe_float(item.get("upvote_ratio")),
        "num_comments": num_comments,
        "is_self": item.get("is_self"),
        "link_flair_text": item.get("link_flair_text"),
        "age_in_days": age_in_days,
        "engagement_score": score + (2 * num_comments),
    }


def collect_all_posts(
    query_buckets: dict[str, list[str]],
    size_per_query: int,
    sort: str,
    days_back: int = DEFAULT_DAYS_BACK,
    field: str = "q",
    debug: bool = False,
) -> list[dict[str, Any]]:
    """Collect normalized rows across all query buckets."""
    rows: list[dict[str, Any]] = []
    for bucket, queries in query_buckets.items():
        for query in queries:
            items = fetch_pullpush_submissions(
                query=query,
                size=size_per_query,
                sort=sort,
                days_back=days_back,
                field=field,
                bucket=bucket,
                debug=debug,
            )
            rows.extend(normalize_submission(item, bucket, query) for item in items)
            time.sleep(QUERY_DELAY_SECONDS)
    return rows


def filter_recent_posts(rows: list[dict[str, Any]], days_back: int) -> list[dict[str, Any]]:
    """Filter rows to the last N days using created_utc."""
    cutoff_ts = get_cutoff_timestamp(days_back)
    now_utc = datetime.now(timezone.utc)
    filtered: list[dict[str, Any]] = []

    for row in rows:
        created_utc = _safe_int(row.get("created_utc"))
        if created_utc is None or created_utc < cutoff_ts:
            continue
        created_dt = datetime.fromtimestamp(created_utc, tz=timezone.utc)
        row_copy = dict(row)
        row_copy["created_at"] = created_dt.isoformat()
        row_copy["age_in_days"] = round((now_utc - created_dt).total_seconds() / 86400, 2)
        filtered.append(row_copy)

    return filtered


def build_dataframe(rows: list[dict[str, Any]]) -> pd.DataFrame:
    """Build an analysis-ready DataFrame."""
    if not rows:
        return pd.DataFrame(columns=COLUMNS)
    df = pd.DataFrame(rows)
    for column in COLUMNS:
        if column not in df.columns:
            df[column] = None
    df = df.loc[:, COLUMNS]
    return df.sort_values(
        by=["engagement_score", "score", "num_comments"],
        ascending=[False, False, False],
        na_position="last",
    ).reset_index(drop=True)


def save_outputs(df: pd.DataFrame, output_prefix: str) -> None:
    """Save DataFrame to CSV and JSON."""
    output_base = Path(output_prefix)
    output_base.parent.mkdir(parents=True, exist_ok=True)
    csv_path = output_base.with_suffix(".csv")
    json_path = output_base.with_suffix(".json")
    df.to_csv(csv_path, index=False)
    json_path.write_text(
        json.dumps(df.to_dict(orient="records"), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def _deduplicate_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate by post_id while preserving order."""
    deduped: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for row in rows:
        post_id = row.get("post_id")
        if isinstance(post_id, str) and post_id:
            if post_id in seen_ids:
                continue
            seen_ids.add(post_id)
        deduped.append(row)
    return deduped


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(
        description="Collect Claude-related Reddit submissions with PullPush."
    )
    parser.add_argument("--days-back", type=int, default=DEFAULT_DAYS_BACK)
    parser.add_argument("--size-per-query", type=int, default=DEFAULT_SIZE_PER_QUERY)
    parser.add_argument("--sort", default=DEFAULT_SORT)
    parser.add_argument("--output-prefix", default=DEFAULT_OUTPUT_PREFIX)
    parser.add_argument("--field", choices=["q", "title", "selftext"], default="q")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()

    if args.days_back <= 0:
        print("Error: --days-back must be a positive integer.", file=sys.stderr)
        return
    if args.size_per_query <= 0:
        print("Error: --size-per-query must be a positive integer.", file=sys.stderr)
        return

    rows = collect_all_posts(
        query_buckets=QUERY_BUCKETS,
        size_per_query=args.size_per_query,
        sort=args.sort,
        days_back=args.days_back,
        field=args.field,
        debug=args.debug,
    )
    before_dedup = len(rows)
    rows = _deduplicate_rows(rows)
    after_dedup = len(rows)
    rows = filter_recent_posts(rows, days_back=args.days_back)
    after_date_filter = len(rows)
    df = build_dataframe(rows)
    save_outputs(df, args.output_prefix)

    counts = Counter(row.get("bucket") for row in rows if row.get("bucket"))
    print(f"Total rows collected before dedup: {before_dedup}")
    print(f"Total rows after dedup: {after_dedup}")
    print(f"Total rows after date filter: {after_date_filter}")
    print("Counts by bucket:")
    for bucket in QUERY_BUCKETS:
        print(f"  {bucket}: {counts.get(bucket, 0)}")


if __name__ == "__main__":
    main()

# Example usage:
# python parser/reddit.py
# python parser/reddit.py --days-back 7 --size-per-query 20 --sort desc
# python parser/reddit.py --days-back 60 --size-per-query 15 --output-prefix claude_recent
# python parser/reddit.py --field title --debug
