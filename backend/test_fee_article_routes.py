from pathlib import Path
import unittest


class FeeArticleRoutes(unittest.TestCase):
    def test_payment_and_fee_answers_offer_calculation_and_scope_near_top(self):
        blog = Path(__file__).resolve().parents[1] / 'frontend' / 'blog'
        for article in ('best-freelance-platforms-escrow', 'freelancers-switching-lower-fee-platforms'):
            with self.subTest(article=article):
                intro = (blog / (article + '.html')).read_text().split('<div class="prose">')[1].split('<h2>')[0]
                self.assertIn('href="/tools/fee-calculator.html"', intro)
                self.assertIn('href="/pricing.html"', intro)
                self.assertIn('not an escrow', intro)
                self.assertIn('href="https://stripe.com/pricing"', intro)
