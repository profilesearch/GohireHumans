"""The GPU jobs trial page: each draft must ask for what the job needs, be accepted by the job
filters as written, and sit in a category the job form knows. The page must not claim what the
product cannot do (upload, private messages, rental by the hour, access to an owner's computer).
"""
import re
import unittest
from urllib.parse import parse_qs, urlsplit

import api_core
from test_task_demand_pages import FRONTEND, Page

SOURCE = (FRONTEND / "hire/gpu-jobs.html")
NEEDS = {
    "GPU job: render my 3D animation": ("Program and exact version:", "Link to the project files", "Number of frames:",
                      "Resolution", "Output format:", "First check: deliver one finished frame"),
    "GPU job: train an AI model on my data": ("Base model and its license:", "Link to the training data", "I may use this data because:",
                         "File to send back", "How I will judge it", "First check: deliver the results of a short trial run"),
    "GPU job: transcribe my audio recordings": ("Hours of audio:", "Languages:", "Number of speakers:", "Link to the recordings",
                      "I may share these recordings because:", "Output format", "How accurate it must be, and who checks it:",
                      "First check: deliver the first ten minutes"),
}
EVERY = ("anyone can open this link", "In your application, tell me", "graphics card and its memory",
         "Delete my files")


class GpuJobsPageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = SOURCE.read_text(encoding="utf-8")
        cls.drafts = {}
        for anchor in Page(cls.source).anchors:
            fragment = urlsplit(anchor["href"]).fragment
            if fragment.startswith("/post-job?draft_title="):
                query = {k: v[0] for k, v in parse_qs(fragment.partition("?")[2]).items()}
                cls.drafts[query["draft_title"]] = query

    def test_each_job_type_asks_for_what_the_job_needs(self):
        self.assertEqual(set(self.drafts), set(NEEDS))
        for title, needs in NEEDS.items():
            for phrase in needs + EVERY:
                with self.subTest(title=title, phrase=phrase):
                    self.assertIn(phrase, self.drafts[title]["draft_description"])

    def test_the_job_form_accepts_every_draft(self):
        for title, draft in self.drafts.items():
            with self.subTest(title=title):
                # The category decides the fee, so every draft must carry it.
                self.assertEqual(draft["draft_category"], api_core.GPU_CATEGORY)
                self.assertTrue(draft["draft_title"].startswith("GPU job: "))  # one word finds them all in search
                self.assertLessEqual(len(draft["draft_title"]), 100)
                self.assertNotIn("draft_budget", draft)  # the buyer sets the price
                text = " ".join(draft[k] for k in ("draft_title", "draft_description", "draft_skills"))
                self.assertEqual(api_core.check_content_safety(text), (True, None))
                self.assertEqual(api_core.check_payment_circumvention(text), (True, None))
                self.assertIsNone(api_core.offplatform_contact_rule(text))

    def test_no_price_or_unsupported_claim(self):
        main = self.source[self.source.index("<main"):self.source.index("</main>")]
        # Dollar figures are the fee and its worked examples, never a suggested price.
        examples = re.findall(r"<tr><td>\$([\d,]+)</td><td>\$([\d.]+)</td><td>\$([\d,.]+)</td></tr>", main)
        self.assertEqual(len(examples), 4)
        for payout, fee, total in examples:
            charge = api_core.buyer_charge_breakdown_cents(int(payout.replace(",", "")), api_core.GPU_FEE_POLICY)
            self.assertEqual((round(float(fee) * 100), round(float(total.replace(",", "")) * 100)),
                             (charge["processing_fee_cents"], charge["total_cents"]))
        self.assertEqual(set(re.findall(r"\$[\d.,]*\d", re.sub(r"<table.*?</table>", "", main, flags=re.S))), {"$2.63", "$350"})
        self.assertIsNone(re.search(r"\b(?:hundreds|thousands|dozens) of\b|\bper hour\b|\brated\b", main, re.I))
        for phrase in ("You don't rent a computer by the hour", "Nobody else gets access to your computer"):
            self.assertIn(phrase, main)


if __name__ == "__main__":
    unittest.main()
