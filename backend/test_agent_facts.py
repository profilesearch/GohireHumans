"""Guard the static copies as well as the generated, claim-reviewed agent reference."""
import json
import unittest

from test_agent_publication import FRONTEND, GUIDES, PAGES, plain, schemas, source
from test_trust_wording import visible_faq_cards


class PublicFacts(unittest.TestCase):
    def test_machine_summaries_separate_permissions_and_payment_timing(self):
        for name in ('llms.txt', 'llms-full.txt'):
            with self.subTest(name=name):
                summary = source(name)
                for phrase in ('Draft locally.', 'publishes a real listing', 'before posting',
                               'charged at hire or order', 'payout is separate', 'without a key',
                               'write-scoped key', 'Stripe verifies identity and bank details for payouts'):
                    self.assertIn(phrase, summary)

    def test_context_links_outside_navigation(self):
        for name in PAGES:
            with self.subTest(name=name):
                main = source(name).split('<main', 1)[1].split('</main>', 1)[0]
                for page in ('pricing', 'trust-safety'):
                    self.assertIn(f'href="/{page}.html"', main)

    def test_fact_sheet_reaches_the_right_answers(self):
        sheet = FRONTEND.parent / 'scripts/templates/public-facts.json'
        self.assertTrue(sheet.is_file(), 'Maintain a single source for public facts')
        facts = json.loads(sheet.read_text(encoding='utf-8'))
        for name in ('llms.txt', 'llms-full.txt', *GUIDES):
            with self.subTest(name=name):
                body = source(name)
                if name in GUIDES:
                    body = plain(body.split('<main', 1)[1].split('</main>', 1)[0])
                for field in ('fees', 'timing', 'access', 'publication', 'verification', 'support'):
                    self.assertIn(facts[field], body)
                if name.endswith('.txt'):
                    self.assertEqual([line for line in body.splitlines() if line.startswith('Last reviewed:')],
                                     ['Last reviewed: ' + facts['reviewed']])
        faq, = [node for node in schemas('faq.html') if node['@type'] == 'FAQPage']
        for answers in (dict(visible_faq_cards(source('faq.html'))),
                        {q['name']: q['acceptedAnswer']['text'] for q in faq['mainEntity']}):
            for key, question in [('timing', 'How do payments work?'),
                                  ('fees', 'How much does GoHireHumans cost?'),
                                  ('verification', 'What trust signals can worker profiles show?'),
                                  ('access', 'Can AI agents use GoHireHumans?'),
                                  ('publication', 'Can AI agents use GoHireHumans?')]:
                self.assertIn(facts[key], answers[question])
        how = source('how-it-works.html')
        for key in ('timing', 'publication'):
            self.assertIn(facts[key], plain(how.split('<main', 1)[1]))
            self.assertTrue(any(facts[key] in step['text'] for node in schemas('how-it-works.html')
                                for step in node.get('step', [])))
        for name in PAGES:
            self.assertIn('mailto:' + facts['support'], source(name))
