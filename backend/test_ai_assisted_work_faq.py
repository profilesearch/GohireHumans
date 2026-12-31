"""The FAQ tells workers and buyers the rule on AI-assisted work (owner decision, 2026-12-30)."""
import unittest

from test_agent_publication import schemas, source
from test_trust_wording import visible_faq_cards

QUESTION = 'Can workers use AI to do a job?'
RULES = (
    'Yes, unless the job asks for human workers only.',
    'your application must clearly say so',
    'The account owner must approve the application before it is sent.',
    'The buyer decides who to hire.',
    'say in the job post that you want human workers only',
)


class AiAssistedWorkFaq(unittest.TestCase):
    def test_visible_and_structured_answers_state_the_whole_rule(self):
        faq, = [node for node in schemas('faq.html') if node['@type'] == 'FAQPage']
        visible = dict(visible_faq_cards(source('faq.html')))
        structured = {q['name']: q['acceptedAnswer']['text'] for q in faq['mainEntity']}
        for label, answers in (('visible', visible), ('structured', structured)):
            for rule in RULES:
                with self.subTest(copy=label, rule=rule):
                    self.assertIn(rule, answers.get(QUESTION, ''))


if __name__ == '__main__':
    unittest.main()
