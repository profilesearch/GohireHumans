"""feed.xml and atom.xml must be exactly what scripts/generate_feeds.py derives from the blog pages.

The factual-copy contracts read the pages (.html, .json, .txt), not the feeds. The feeds repeat each
post's title and description, so they are only covered while they equal the generator's output. A feed
that was edited by hand, or not regenerated after a page was corrected, keeps publishing the old claim
(recorded case: the feed description for the Fiverr/Upwork comparison still carried the retired Upwork
fee figures until it was regenerated with the page correction). Only the build date may differ.
"""
import contextlib
import importlib.util
import io
import re
import shutil
import tempfile
import unittest
from itertools import zip_longest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / "frontend"
BUILD_DATE = re.compile(r"^(    <lastBuildDate>|  <updated>)[^<]*", re.M)


def generated_feeds():
    """Run the real generator against a copy of the blog pages; nothing in the repository is written."""
    spec = importlib.util.spec_from_file_location("generate_feeds_under_test", ROOT / "scripts/generate_feeds.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copytree(FRONTEND / "blog", Path(tmp) / "blog")
        module.FRONTEND = Path(tmp)
        with contextlib.redirect_stdout(io.StringIO()):
            module.main()
        return {name: (Path(tmp) / name).read_text(encoding="utf-8") for name in ("feed.xml", "atom.xml")}


class FeedsMatchBlogPagesTests(unittest.TestCase):
    def test_committed_feeds_equal_generator_output_except_build_date(self):
        for name, expected in generated_feeds().items():
            with self.subTest(feed=name):
                committed = (FRONTEND / name).read_text(encoding="utf-8")
                self.assertEqual(len(BUILD_DATE.findall(committed)), 1, "one build-date line expected")
                pairs = zip_longest(BUILD_DATE.sub(r"\1", committed).splitlines(),
                                    BUILD_DATE.sub(r"\1", expected).splitlines())
                drift = [f"line {number}: feed has {feed!r}, the pages give {pages!r}"
                         for number, (feed, pages) in enumerate(pairs, 1) if feed != pages]
                self.assertEqual(drift[:5], [], f"frontend/{name} is stale: run python3 "
                                                "scripts/generate_feeds.py and commit the result")

    def test_a_stale_feed_description_is_caught(self):
        feeds = generated_feeds()
        item = re.search(r"<description>([^<]+)</description>\s*<pubDate>", feeds["feed.xml"])
        stale = feeds["feed.xml"].replace(item.group(1), "An older description of the same post.")
        self.assertNotEqual(BUILD_DATE.sub(r"\1", stale), BUILD_DATE.sub(r"\1", feeds["feed.xml"]))
        moved = BUILD_DATE.sub(r"\g<1>Thu, 01 Jan 2026 00:00:00 +0000", feeds["feed.xml"])
        self.assertEqual(BUILD_DATE.sub(r"\1", moved), BUILD_DATE.sub(r"\1", feeds["feed.xml"]))


if __name__ == "__main__":
    unittest.main()
