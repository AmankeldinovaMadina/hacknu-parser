import os
import unittest
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scrapers.twitter import x_pipeline as pipeline


class SearchFailureTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(TemporaryDirectory()))
        env = {
            "TWITTERAPI_IO_API_KEY": "test-only",
            "APIFY_TOKEN": "test-only",
            "GOOGLE_SERVICE_ACCOUNT_FILE": "unused",
            "GOOGLE_SHEETS_SPREADSHEET_ID": "unused",
            "X_PIPELINE_STATE_DIR": str(self.root / "state"),
            "X_APIFY_CACHE_DIR": str(self.root / "cache"),
            "X_LABEL_CACHE_FILE": str(self.root / "labels.json"),
            "X_OUTPUT_DIR": str(self.root / "data"),
            "TWITTERAPI_IO_PAGE_SLEEP_SECONDS": "0",
        }
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        stack.enter_context(patch.object(pipeline, "load_dotenv"))
        stack.enter_context(patch.object(pipeline, "load_yaml", return_value={}))
        queries = [pipeline.QuerySpec("tools", "Tools", q) for q in ("one", "two")]
        stack.enter_context(patch.object(pipeline, "parse_queries", return_value=queries))
        self.get = stack.enter_context(patch.object(pipeline.requests.Session, "get"))
        self.sync = stack.enter_context(
            patch.object(pipeline, "process_and_sync", return_value=([], [], []))
        )

    def test_discontinued_search_stops_before_checkpoint_or_sync(self):
        self.get.return_value = Mock(
            status_code=410, text='{"code":"service_discontinued"}'
        )
        with self.assertRaisesRegex(RuntimeError, "410"):
            pipeline.execute_pipeline()
        self.get.assert_called_once()
        self.sync.assert_not_called()
        self.assertFalse((self.root / "state" / "state.json").exists())

    def test_discontinued_next_page_does_not_publish_partial_results(self):
        page = Mock(status_code=200, content=b"json")
        page.json.return_value = {
            "tweets": [{"id": "1"}],
            "has_next_page": True,
            "next_cursor": "next",
        }
        self.get.side_effect = [page, Mock(status_code=410)]
        with self.assertRaisesRegex(RuntimeError, "410"):
            pipeline.execute_pipeline()
        self.assertEqual(self.get.call_args.kwargs["params"]["cursor"], "next")
        self.sync.assert_not_called()
        self.assertFalse(list((self.root / "cache").glob("*.json")))

    def test_other_failures_still_follow_the_query_failure_policy(self):
        for host, status in [
            ("https://custom.invalid", 410),
            ("https://api.twitterapi.io", 503),
        ]:
            with self.subTest(host=host, status=status):
                os.environ["TWITTERAPI_IO_BASE_URL"] = host
                self.get.reset_mock()
                self.get.return_value = Mock(status_code=status, text="error")
                pipeline.execute_pipeline()
                self.assertEqual(self.get.call_count, 2)
