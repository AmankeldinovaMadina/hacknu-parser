# Claude YouTube Parsing Plan (Video-First)

Goal: parse videos first, then derive which creators actually drive Claude growth.

## Phase 1: Query Buckets

Collect videos from five intent buckets. Keep bucket id in the dataset so a video can belong to multiple buckets.

### Bucket A: Direct Claude
- Claude
- Claude AI
- Claude 4
- Anthropic Claude
- Claude review
- Claude tutorial
- How I use Claude

### Bucket B: Comparisons
- Claude vs ChatGPT
- Claude vs Gemini
- best AI for coding
- best AI for writing
- best AI for research
- best AI tools for developers
- AI tools compared

### Bucket C: Workflows / Use Cases
- Claude for coding
- Claude for writing
- Claude for research
- Claude for productivity
- Claude for studying
- Claude for product managers
- Claude for content creation

### Bucket D: Trend / Roundup
- best AI tools 2026
- AI tools for founders
- AI tools for students
- top AI tools for developers
- AI tools for creators
- ChatGPT Claude Gemini comparison

### Bucket E: Reaction / Opinion
- Why Claude is better
- Why I switched to Claude
- Claude is underrated
- Claude is overhyped
- My thoughts on Claude
- Claude changed my workflow

### Bucket F: News / Releases / Announcements
- Claude news
- Anthropic news
- Claude release
- Claude update
- Claude new features
- Claude launch
- Anthropic Claude update
- Claude benchmark
- Claude announcement
- Claude 4 news
- Anthropic release
- Claude latest updates


## Phase 2: Collection Rules

For each query, collect top N videos (recommended N=30), then deduplicate by video_id.

Store at least:
- query_text
- bucket_id
- rank_in_query
- collected_at
- video_id, video_title, video_description, channel_id, channel_name, publish_timestamp
- views, likes, comments_count, transcript_text

Dedup rule:
- Keep one row per video_id in master table.
- Preserve many-to-many mapping in a bridge table: video_id x query_text x bucket_id.

## Phase 3: Relevance Filter (Claude-Related)

Mark `is_claude_related` as yes/no.

Set `yes` when at least one is true:
- Claude appears in title, or
- Claude appears in description, or
- Transcript has meaningful Claude discussion (not just a passing mention).

Set `no` for brief mentions only.

## Phase 4: Video Labeling

AI-label only videos where `is_claude_related=yes`.

Required labels:
- content_category
- primary_topic
- secondary_topics (0-2)
- competitors_mentioned
- hook_type
- contains_demo
- output_showcased
- winner_claimed

Compute performance metrics:
- channel_median_views_recent_10
- virality_ratio = views / channel_median_views_recent_10
- engagement_total = likes + comments_count
- likes_to_views_ratio
- comments_to_views_ratio

Overperforming rule (initial):
- virality_ratio >= 1.8

## Phase 5: Derive Creator Importance (After Videos)

Create creator score from video outcomes.

Suggested creator scoring:
- +3 per overperforming Claude-related video
- +2 per unique bucket where creator appears with Claude-related videos
- +1 per additional Claude-related video
- +1 bonus if creator has both comparison and workflow Claude videos

Rank creators by:
- overperforming_video_count
- bucket_coverage_count
- claude_related_video_count
- median_virality_ratio_on_claude_videos

## Creator Inclusion Rule

A creator is included for deep parsing if any is true:
- >= 3 Claude-related videos, or
- >= 2 overperforming Claude-related videos, or
- appears in >= 3 distinct query buckets.

## Creator Exclusion Rule (First Pass)

Exclude or deprioritize:
- pure entertainment channels
- generic news channels with no product workflow depth
- channels with only shallow listicles and no Claude depth

## Stop Conditions (First Dataset)

Stop first collection wave when all are true:
- At least 10 queries run (seed set below)
- At least 200 unique videos collected
- At least 120 Claude-related videos after filtering
- At least 30 creators with >= 2 Claude-related videos
- At least 10 creators with >= 1 overperforming Claude-related video

## Seed Query Set (Run First)

1. Claude
2. Claude vs ChatGPT
3. Claude for coding
4. Claude for writing
5. Claude for research
6. best AI tools
7. best AI for developers
8. why I use Claude
9. Claude review
10. Claude tutorial

## Output You Want

1. Video table with labels + metrics
2. Video-query bridge table (which bucket/query surfaced each video)
3. Creator leaderboard derived from video performance
4. Wave map (event_type, wave_id, spike_phase) after time clustering

Principle: first find where Claude spreads at video level, then identify creators who repeatedly cause that spread.
