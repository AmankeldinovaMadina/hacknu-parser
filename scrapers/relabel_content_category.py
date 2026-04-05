import argparse
import concurrent.futures
import hashlib
import json
import os
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import gspread
from dotenv import load_dotenv
from openai import OpenAI

CATEGORIES = [
    "tutorial",
    "news",
    "workflow",
    "opinion",
    "comparison",
    "use case",
    "release",
    "roundup",
]

DEFAULT_CACHE_PATH = Path(".state/relabel_content_category_cache.json")
DEFAULT_REPORT_PATH = Path(".state/relabel_content_category_last_run.json")


def col_to_a1(col_index_1_based: int) -> str:
    letters = ""
    n = col_index_1_based
    while n > 0:
        n, rem = divmod(n - 1, 26)
        letters = chr(65 + rem) + letters
    return letters


def load_json(path: Path, fallback):
    if not path.exists():
        return fallback
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return fallback


def save_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def build_classifier_prompt(source_type: str, row: Dict[str, str]) -> str:
    definitions = {
        "tutorial": "Step-by-step teaching, guidance, how-to, or instructional explanation.",
        "news": "Informational update about an event, change, development, or external happening.",
        "workflow": "Practical process for getting work done, often with repeated routine or system.",
        "opinion": "Personal viewpoint, reaction, hot take, praise, criticism, or subjective judgment.",
        "comparison": "Direct or implied evaluation of two or more tools/products/options.",
        "use case": "Specific task/problem scenario where a tool is applied.",
        "release": "New launch/version/feature rollout announcement-focused content.",
        "roundup": "List-style summary of multiple tools/resources/options (top N, best-of, stack list).",
    }

    # Keep prompt compact for speed while preserving the strongest semantic fields.
    safe_row: Dict[str, str] = {}
    if source_type == "youtube":
        preferred = [
            "video_title",
            "video_description",
            "transcript_text",
            "source_query",
            "bucket_ids",
            "channel_name",
            "is_claude_related",
            "hook_type",
        ]
    else:
        preferred = [
            "post_text",
            "source_query",
            "matched_buckets",
            "matched_queries",
            "post_form",
            "author_handle",
            "is_claude_relevant",
            "hook_type",
        ]

    for k in preferred:
        if k not in row:
            continue
        v = row.get(k)
        if v is None:
            continue
        text = str(v).strip()
        if not text:
            continue
        cap = 500
        if k.lower() in {"transcript_text", "video_description", "post_text"}:
            cap = 1500
        safe_row[k] = text[:cap]

    row_blob = json.dumps(safe_row, ensure_ascii=False)
    category_text = "\n".join([f"- {k}: {v}" for k, v in definitions.items()])

    return (
        "You are a senior growth intelligence labeling specialist. "
        "Classify ONE item into exactly one content_category using the label set below.\n\n"
        f"Source type: {source_type}\n"
        "Allowed labels (exact string, lowercase):\n"
        f"{category_text}\n\n"
        "Decision protocol:\n"
        "1) Use semantic intent over keyword matching.\n"
        "2) If multiple labels fit, choose the dominant intent.\n"
        "3) Prefer 'release' when launch/update is the main point.\n"
        "4) Prefer 'comparison' when evaluating alternatives is central.\n"
        "5) Prefer 'workflow' for repeatable operational process content.\n"
        "6) Prefer 'use case' for a specific scenario/problem framing.\n"
        "7) Prefer 'roundup' for list-style multi-option summaries.\n"
        "8) Prefer 'tutorial' for instruction/how-to structure.\n"
        "9) Prefer 'opinion' for subjective takes without strong instructional/news frame.\n"
        "10) Use 'news' for neutral informative updates when not clearly a release post.\n\n"
        "Return strict JSON only with keys: content_category, confidence, rationale.\n"
        "- content_category must be one of the allowed labels exactly\n"
        "- confidence must be a float from 0 to 1\n"
        "- rationale must be concise (max 25 words)\n\n"
        f"Item data (all available fields):\n{row_blob}"
    )


def classify_row(
    client: OpenAI,
    model: str,
    source_type: str,
    row: Dict[str, str],
    cache: Dict[str, Dict[str, str]],
    temperature: float,
    cache_lock: Optional[threading.Lock] = None,
) -> Tuple[str, float, str]:
    payload = {
        "source_type": source_type,
        "row": row,
    }
    payload_hash = hashlib.sha256(
        json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()

    if cache_lock is not None:
        with cache_lock:
            cached = cache.get(payload_hash)
    else:
        cached = cache.get(payload_hash)
    if cached and cached.get("content_category") in CATEGORIES:
        return (
            cached["content_category"],
            float(cached.get("confidence", 0.0)),
            str(cached.get("rationale", "")),
        )

    prompt = build_classifier_prompt(source_type, row)
    response = client.chat.completions.create(
        model=model,
        temperature=temperature,
        response_format={"type": "json_object"},
        messages=[
            {
                "role": "system",
                "content": "You are an exact JSON classifier. Return only valid JSON.",
            },
            {"role": "user", "content": prompt},
        ],
    )
    content = (response.choices[0].message.content or "{}").strip()
    parsed = json.loads(content)

    label = str(parsed.get("content_category", "")).strip().lower()
    confidence = float(parsed.get("confidence", 0.0) or 0.0)
    rationale = str(parsed.get("rationale", "")).strip()

    if label not in CATEGORIES:
        label = "opinion"
        rationale = "Fallback: model returned invalid label"
        confidence = 0.0

    if cache_lock is not None:
        with cache_lock:
            cache[payload_hash] = {
                "content_category": label,
                "confidence": confidence,
                "rationale": rationale,
            }
    else:
        cache[payload_hash] = {
            "content_category": label,
            "confidence": confidence,
            "rationale": rationale,
        }

    return label, confidence, rationale


def ensure_column(worksheet, header: List[str], column_name: str) -> int:
    if column_name in header:
        return header.index(column_name) + 1

    col_idx = len(header) + 1
    worksheet.update_cell(1, col_idx, column_name)
    header.append(column_name)
    return col_idx


def apply_content_category_updates(
    worksheet,
    header: List[str],
    rows: List[List[str]],
    labels_by_row_1_based: Dict[int, str],
    target_column: str,
) -> int:
    col_idx = ensure_column(worksheet, header, target_column)
    col_letter = col_to_a1(col_idx)

    current_values: List[str] = []
    for r in rows:
        if len(r) >= col_idx:
            current_values.append(r[col_idx - 1])
        else:
            current_values.append("")

    changed = 0
    for row_num, label in labels_by_row_1_based.items():
        i = row_num - 2
        if i < 0 or i >= len(current_values):
            continue
        if current_values[i] != label:
            current_values[i] = label
            changed += 1

    if not current_values:
        return 0

    end_row = len(current_values) + 1
    rng = f"{col_letter}2:{col_letter}{end_row}"
    worksheet.update(range_name=rng, values=[[v] for v in current_values], value_input_option="RAW")
    return changed


def row_to_dict(header: List[str], row: List[str]) -> Dict[str, str]:
    padded = row + [""] * max(0, len(header) - len(row))
    return {k: padded[i] for i, k in enumerate(header)}


def process_youtube_sheet(
    worksheet,
    client: OpenAI,
    model: str,
    cache: Dict[str, Dict[str, str]],
    overwrite: bool,
    limit: int,
    temperature: float,
    workers: int,
    cache_lock: Optional[threading.Lock],
    all_rows: bool,
) -> Dict[str, int]:
    values = worksheet.get_all_values()
    if not values:
        return {"scanned": 0, "classified": 0, "updated": 0}

    header = values[0]
    rows = values[1:]

    updates: Dict[int, str] = {}
    candidates: List[Tuple[int, Dict[str, str]]] = []
    scanned = 0
    classified = 0

    for idx, row in enumerate(rows, start=2):
        row_dict = row_to_dict(header, row)
        scanned += 1

        if not all_rows:
            if str(row_dict.get("is_claude_related", "")).strip().lower() not in {
                "yes",
                "true",
                "1",
            }:
                continue

        existing = str(row_dict.get("content_category", "")).strip().lower()
        if (not overwrite) and existing in CATEGORIES:
            continue

        candidates.append((idx, row_dict))

    if limit > 0:
        candidates = candidates[:limit]

    def _worker(item: Tuple[int, Dict[str, str]]) -> Tuple[int, str]:
        row_idx, row_dict = item
        label, _confidence, _rationale = classify_row(
            client,
            model,
            "youtube",
            row_dict,
            cache,
            temperature,
            cache_lock=cache_lock,
        )
        return row_idx, label

    if workers <= 1:
        for item in candidates:
            row_idx, label = _worker(item)
            updates[row_idx] = label
            classified += 1
            if classified % 25 == 0:
                print(f"youtube classified {classified}")
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            for row_idx, label in pool.map(_worker, candidates):
                updates[row_idx] = label
                classified += 1
                if classified % 25 == 0:
                    print(f"youtube classified {classified}")

    updated = apply_content_category_updates(
        worksheet,
        header,
        rows,
        updates,
        target_column="content_category",
    )

    return {"scanned": scanned, "classified": classified, "updated": updated}


def process_twitter_sheet(
    worksheet,
    client: OpenAI,
    model: str,
    cache: Dict[str, Dict[str, str]],
    overwrite: bool,
    limit: int,
    temperature: float,
    workers: int,
    cache_lock: Optional[threading.Lock],
) -> Dict[str, int]:
    values = worksheet.get_all_values()
    if not values:
        return {"scanned": 0, "classified": 0, "updated": 0}

    header = values[0]
    rows = values[1:]

    updates: Dict[int, str] = {}
    candidates: List[Tuple[int, Dict[str, str]]] = []
    scanned = 0
    classified = 0

    for idx, row in enumerate(rows, start=2):
        row_dict = row_to_dict(header, row)
        scanned += 1

        text = str(row_dict.get("post_text", "")).strip()
        if not text:
            continue

        existing = str(row_dict.get("content_category", "")).strip().lower()
        if (not overwrite) and existing in CATEGORIES:
            continue

        candidates.append((idx, row_dict))

    if limit > 0:
        candidates = candidates[:limit]

    def _worker(item: Tuple[int, Dict[str, str]]) -> Tuple[int, str]:
        row_idx, row_dict = item
        label, _confidence, _rationale = classify_row(
            client,
            model,
            "twitter",
            row_dict,
            cache,
            temperature,
            cache_lock=cache_lock,
        )
        return row_idx, label

    if workers <= 1:
        for item in candidates:
            row_idx, label = _worker(item)
            updates[row_idx] = label
            classified += 1
            if classified % 50 == 0:
                print(f"{worksheet.title} classified {classified}")
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            for row_idx, label in pool.map(_worker, candidates):
                updates[row_idx] = label
                classified += 1
                if classified % 50 == 0:
                    print(f"{worksheet.title} classified {classified}")

    updated = apply_content_category_updates(
        worksheet,
        header,
        rows,
        updates,
        target_column="content_category",
    )

    return {"scanned": scanned, "classified": classified, "updated": updated}


def get_worksheet_or_none(spreadsheet, title: str):
    try:
        return spreadsheet.worksheet(title)
    except Exception:
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Relabel YouTube and Twitter sheet rows into unified content_category taxonomy"
    )
    parser.add_argument("--model", default=os.getenv("OPENAI_MODEL", "gpt-4.1-mini"))
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--youtube-all-rows", action="store_true")
    parser.add_argument("--limit-youtube", type=int, default=0)
    parser.add_argument("--limit-twitter", type=int, default=0)
    parser.add_argument("--twitter-tabs", default="x_posts (main),x_claude_posts")
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--cache-file", default=str(DEFAULT_CACHE_PATH))
    parser.add_argument("--report-file", default=str(DEFAULT_REPORT_PATH))
    return parser.parse_args()


def main() -> None:
    load_dotenv(override=True)
    args = parse_args()

    openai_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not openai_key:
        raise RuntimeError("OPENAI_API_KEY is missing")

    sa_file = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE", "").strip()
    yt_sheet_id = os.getenv("GOOGLE_SHEETS_SPREADSHEET_ID", "").strip()
    x_sheet_id = os.getenv("X_GOOGLE_SHEETS_SPREADSHEET_ID", "").strip()
    if not sa_file or not yt_sheet_id or not x_sheet_id:
        raise RuntimeError(
            "Missing one of GOOGLE_SERVICE_ACCOUNT_FILE, GOOGLE_SHEETS_SPREADSHEET_ID, X_GOOGLE_SHEETS_SPREADSHEET_ID"
        )

    cache_path = Path(args.cache_file)
    report_path = Path(args.report_file)
    cache = load_json(cache_path, {})
    if not isinstance(cache, dict):
        cache = {}
    cache_lock = threading.Lock()

    client = OpenAI(api_key=openai_key)
    gc = gspread.service_account(filename=sa_file)

    youtube_spreadsheet = gc.open_by_key(yt_sheet_id)
    twitter_spreadsheet = gc.open_by_key(x_sheet_id)

    started_at = time.time()
    run_report = {
        "started_at_unix": int(started_at),
        "model": args.model,
        "overwrite": bool(args.overwrite),
        "categories": CATEGORIES,
        "youtube": {},
        "twitter": {},
    }

    yt_ws = get_worksheet_or_none(youtube_spreadsheet, "videos")
    if yt_ws is None:
        raise RuntimeError("YouTube worksheet 'videos' was not found")

    print("Processing youtube/videos ...")
    yt_result = process_youtube_sheet(
        yt_ws,
        client,
        args.model,
        cache,
        overwrite=args.overwrite,
        limit=args.limit_youtube,
        temperature=args.temperature,
        workers=max(1, int(args.workers)),
        cache_lock=cache_lock,
        all_rows=bool(args.youtube_all_rows),
    )
    run_report["youtube"]["videos"] = yt_result
    print(f"youtube/videos -> {yt_result}")
    save_json(cache_path, cache)

    requested_tabs = [x.strip() for x in args.twitter_tabs.split(",") if x.strip()]
    for tab in requested_tabs:
        ws = get_worksheet_or_none(twitter_spreadsheet, tab)
        if ws is None:
            print(f"Skipping missing twitter tab: {tab}")
            continue

        print(f"Processing twitter/{tab} ...")
        tw_result = process_twitter_sheet(
            ws,
            client,
            args.model,
            cache,
            overwrite=args.overwrite,
            limit=args.limit_twitter,
            temperature=args.temperature,
            workers=max(1, int(args.workers)),
            cache_lock=cache_lock,
        )
        run_report["twitter"][tab] = tw_result
        print(f"twitter/{tab} -> {tw_result}")
        save_json(cache_path, cache)

    run_report["finished_at_unix"] = int(time.time())
    run_report["duration_seconds"] = run_report["finished_at_unix"] - run_report["started_at_unix"]
    run_report["cache_entries"] = len(cache)
    save_json(report_path, run_report)

    print("Done.")
    print(json.dumps(run_report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
