"""Keep browsing, local preparation, publication and funded orders distinct."""
import html
import json
import re
import unittest
from pathlib import Path

FRONTEND = Path(__file__).resolve().parents[1] / 'frontend'
GUIDES = ('agent-onboarding.html', 'ai-integration.html', 'api-docs.html')
PAGES = (*GUIDES, 'faq.html', 'how-it-works.html')


def source(name):
    return (FRONTEND / name).read_text(encoding='utf-8')


def plain(markup):
    return ' '.join(html.unescape(re.sub('<[^>]+>', '', markup)).split())


def schemas(name):
    for data in re.findall(r'<script type="application/ld\+json">(.*?)</script>', source(name), re.S):
        root = json.loads(data)
        yield from root.get('@graph', [root])


class AgentPublication(unittest.TestCase):
    def test_no_remote_draft_claims_in_body_metadata_or_machine_copy(self):
        retired = re.compile(
            r'\b(?:post|create|save|submit)(?:s|ing)? (?:a )?(?:job |task )?draft\b'
            r'|\bdraft(?:s|ing)? (?!locally\b)[^.]{0,60}? (?:through|via|using|with|in) '
            r'(?:(?:the|GoHireHumans|REST) )*(?:API|MCP|scoped credentials)\b'
            r'|\bdraft or post jobs\b|\bprepare job drafts with scoped credentials\b', re.I)
        for name in (*PAGES, 'llms.txt', 'llms-full.txt'):
            with self.subTest(name=name):
                raw = source(name)
                for copy in (html.unescape(raw), plain(raw)):
                    self.assertEqual([m.group() for m in retired.finditer(' '.join(copy.split()))], [])

    def assert_warning(self, copy):
        for phrase in ('Draft locally', 'account-owner approval', 'publishes a real listing',
                       'does not create or fund an order'):
            self.assertIn(phrase, copy)

    def test_portal_quick_start_link_lands_on_anonymous_command(self):
        portal = source('agent-onboarding.html')
        self.assertIn('href="#quick-start"', portal)
        target = portal.split('id="quick-start"', 1)[1].split('</section>', 1)[0]
        self.assertIn('curl -X GET', target)
        self.assertNotIn('curl -X POST', target)

    def test_standalone_descriptions(self):
        for name, kind in zip(GUIDES, ('WebPage', 'HowTo', 'TechArticle')):
            with self.subTest(name=name):
                snippets = re.findall(r'<meta (?:property|name)="(?:og:|twitter:)?description" content="([^"]+)"', source(name))
                self.assertEqual(len(snippets), 3)
                node, = [item for item in schemas(name) if item['@type'] == kind]
                self.assertEqual(set(snippets), {node['description']})
                self.assert_warning(node['description'])

    def test_warning_precedes_each_post_not_just_in_hero(self):
        for name, anchor in [('agent-onboarding.html', 'approved-writes'), ('api-docs.html', 'tasks-create'),
                             ('api-docs.html', 'example-full'), ('ai-integration.html', 'step-create-task'),
                             ('how-it-works.html', 'ai-task-matched')]:
            with self.subTest(name=name, anchor=anchor):
                section = source(name).split(f'id="{anchor}"', 1)[1].split('</section>', 1)[0]
                request = re.search(r'(?:curl -X )?POST "?(?:https://[^/]+)?/(?:api/v1/)?jobs(?!/)', section)
                self.assertIsNotNone(request)
                intro = section.split('<div class="code-block ', 1)[0]
                self.assert_warning(plain(intro))

    def test_howto_and_faq_can_be_read_independently(self):
        for name in ('ai-integration.html', 'how-it-works.html'):
            with self.subTest(name=name):
                post, = [s for node in schemas(name) for s in node.get('step', []) if '/api/v1/jobs ' in s['text']]
                self.assert_warning(post['text'])
        faq, = [node for node in schemas('faq.html') if node['@type'] == 'FAQPage']
        answers = {q['name']: q['acceptedAnswer']['text'] for q in faq['mainEntity']}
        for question in ('Can AI agents use GoHireHumans?', 'Does GoHireHumans have an API?', 'Is there MCP support?'):
            with self.subTest(question=question):
                self.assert_warning(answers[question])
                self.assertIn('without a key', answers[question])
