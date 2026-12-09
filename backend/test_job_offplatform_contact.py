"""Job contact moderation through the checker and the real job routes."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_deep_audit_regressions import load_api_core, parse_cgi_output

MESSAGE = (
    "Keep contact on GoHireHumans. Remove email addresses and messaging-app contact details "
    "(Telegram, WhatsApp and similar); workers reach you through their application."
)
SCAM_DESCRIPTION = (
    "If you're interested, feel free to send me message. I'd be happy to explain the opportunity "
    "and discuss the details!\nmail: jobposter0303@example.com  TG: @examplehandle"
)
PHONE_TASK = "Call the clinic at +1 (555) 010-2233 and ask for opening hours"
TELEGRAM_TASK = "Build a Telegram bot that posts daily prices"


class JobContactCheckerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.api = load_api_core()

    def test_rejects_offplatform_contact_details(self):
        for text in (
            "jobposter0303@example.com",
            "name.surname+tag@mail.example.co.uk",
            "name @ example.com",
            "name [at] example [dot] com",
            "name(at)example(dot)com",
            "name＠example.com",
            "jobposter\u200b0303\u200c@exam\u200dple.\ufeffcom",
            "t.me/somehandle",
            "telegram.me/x",
            "wa.me/15550102233",
            "chat.whatsapp.com/abc",
            "api.whatsapp.com/send?phone=1",
            "discord.gg/abc",
            "m.me/someone",
            "line.me/ti/p/abc",
            "signal.me/#p/+1555",
            "TG: @examplehandle",
            "TG：@examplehandle",
            "tg @examplehandle",
            "Telegram: examplehandle",
            "Telegram: examplehandle\nMore details below",
            "Telegram: examplehandle. More details below",
            "Telegram @examplehandle",
            "telegram id examplehandle",
            "WhatsApp: +1 555 010 2233",
            "whatsapp +15550102233",
            "WeChat ID: abc123",
            "Skype: live:abc123",
            "my telegram is examplehandle",
            "my whatsapp number is +1555...",
            "Line ID: abc123",
            "Discord: user#1234",
            "discord username: someuser",
            "contact me on Telegram",
            "message me on WhatsApp",
            "DM me on Discord",
            "dm me on insta",
            "add me on WeChat",
            "reach us via Skype",
            "hit me up on Signal",
            "contact me via email",
            "message me through Instagram",
            "text me on Viber",
            "ping us over KakaoTalk",
            "find me on my Snapchat",
            "pm me on Facebook",
            "msg me via gmail",
            "Whats App: +1 555 010 2233",
            "weixin id: abc123",
            "viber @examplehandle",
            "my telegram id is examplehandle.",
            "Reach me here: name [at] example [dot] com today",
            SCAM_DESCRIPTION,
        ):
            with self.subTest(text=text):
                self.assertEqual(self.api.check_offplatform_contact(text), (False, MESSAGE))

    def test_allows_job_subjects_tasks_and_other_ordinary_text(self):
        for text in (
            PHONE_TASK,
            "Phone 555-010-2233 to confirm the booking",
            TELEGRAM_TASK,
            "Test my WhatsApp chatbot flows",
            "Moderate my Discord server for a week",
            "Discord: community moderator needed",
            "Telegram: bot developer needed for a 2-day task",
            "Translate a WeChat mini-program screen",
            "Clean up a Skype interview transcript",
            "Signal processing homework review",
            "Write a subject line: Welcome to the club",
            "Email marketing: write 5 emails for my newsletter",
            "Grow @acmebrand on Instagram",
            "5 posts @ $10 each",
            "Reply to mentions of @acmebrand",
            "Reach me on Monday with questions",
            "Contact me at any time through GoHireHumans",
            "Message me on the platform if anything is unclear",
            "I will review within 24 hours",
            # Prose around @ and dots is not an address.
            "Meet @ 5pm. Bring a laptop",
            "5 widgets @ 20. Deliver by Friday",
            # Social accounts are the subject of social-media work.
            "Post three reels on Instagram @acmebrand this week",
            "Follow our Instagram: @acmebrand and report broken links",
            "My Instagram is @acmebrand and needs a new bio",
            # Data and community tasks that mention account fields.
            "Each order line id must be unique in the sheet",
            "Discord username cleanup task for a 400-row export",
            "Verify each Telegram username in the sheet",
            "My Discord is growing fast and needs a second moderator",
            "Subject line: @mention test for the newsletter tool",
        ):
            with self.subTest(text=text):
                self.assertEqual(self.api.check_offplatform_contact(text), (True, None))


class JobContactRouteTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            "DATABASE_PATH": str(Path(tmp) / "jobs.db"),
            "DISABLE_AUTO_SEED": "1",
            "EMAIL_PROVIDER": "",
            "RESEND_API_KEY": "",
            "AGENTMAIL_API_KEY": "",
            "AGENTMAIL_SEND_ENABLED": "0",
            "STRIPE_SECRET_KEY": "",
        }))
        self.api = load_api_core()
        self.api.init_db()
        with contextlib.closing(self.api.get_db()) as db, db:
            db.execute("INSERT INTO users (id,email,name,password_hash) VALUES "
                       "(1,'owner@example.com','Owner','x'), (2,'worker@example.com','Worker','x')")
            db.execute("INSERT INTO sessions (user_id,token,expires_at) "
                       "VALUES (1,'job-owner-test',datetime('now','+1 day'))")
            db.execute("INSERT INTO services (worker_id,title,description,category,pricing_type,price,status) "
                       "VALUES (2,'QA service','Test websites','testing','fixed',25,'active')")

    def request(self, method, path, payload):
        raw = json.dumps(payload).encode("utf-8")
        ctx = self.api._request_ctx
        for cached in ("body_cache", "raw_body"):
            if hasattr(ctx, cached):
                delattr(ctx, cached)
        ctx.request_method = method
        ctx.path_info = path
        ctx.query_string = ""
        ctx.http_authorization = "Bearer " + "job-owner-test"
        ctx.http_x_api_key = ""
        ctx.stdin_data = raw.decode("utf-8")
        ctx.stdin_data_raw = raw
        ctx.content_type = "application/json"
        ctx.content_length = str(len(raw))
        ctx.remote_addr = "127.0.0.1"
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.api.handle_request()
        return parse_cgi_output(out.getvalue())

    def post(self, **fields):
        payload = {
            "title": "Website QA pass",
            "description": "Review a public website flow and provide notes.",
            "category": "testing",
            "budget_type": "fixed",
            "budget_amount": 25,
        }
        return self.request("POST", "/api/v1/jobs", payload | fields)

    def read_rows(self, sql, args=()):
        with contextlib.closing(self.api.get_db()) as db:
            return [tuple(row) for row in db.execute(sql, args)]

    def assert_rejected(self, response, prefix="Job rejected"):
        status, body = response
        self.assertEqual(status, 422, body)
        self.assertEqual(body["error"], f"{prefix}: {MESSAGE}")

    def test_scam_post_does_not_create_a_job_or_notify_matching_workers(self):
        status, clean = self.post()
        self.assertEqual(status, 201, clean)
        expected_jobs = [(clean["id"],)]
        expected_notices = [(2, "job_match", f"#/jobs/{clean['id']}")]
        self.assertEqual(self.read_rows("SELECT id FROM jobs"), expected_jobs)
        self.assertEqual(self.read_rows("SELECT user_id,type,link FROM notifications"), expected_notices)

        self.assert_rejected(self.post(description=SCAM_DESCRIPTION))
        self.assertEqual(self.read_rows("SELECT id FROM jobs"), expected_jobs)
        self.assertEqual(self.read_rows("SELECT user_id,type,link FROM notifications"), expected_notices)
        # The block is counted (who and which rule) without storing the text.
        self.assertEqual(
            self.read_rows("SELECT user_id,entity_type,entity_id,details FROM audit_log "
                           "WHERE action='job_rejected_offplatform_contact'"),
            [(1, "user", 1, json.dumps({"rule": "email", "route": "create"}))])

    def test_posts_accept_legitimate_phone_and_messaging_app_tasks(self):
        for description in (PHONE_TASK, TELEGRAM_TASK):
            with self.subTest(description=description):
                status, body = self.post(description=description)
                self.assertEqual(status, 201, body)
                self.assertEqual(body["description"], description)

    def test_edit_rejects_contact_details_without_changing_the_job(self):
        status, job = self.post()
        self.assertEqual(status, 201, job)
        path = f"/api/v1/jobs/{job['id']}"
        description = "Provide notes and screenshots."
        status, body = self.request("PUT", path, {"description": description})
        self.assertEqual(status, 200, body)
        self.assertEqual(body["description"], description)

        self.assert_rejected(self.request("PUT", path, {"description": description + " TG: @examplehandle"}),
                             "Job update rejected")
        self.assertEqual(self.read_rows("SELECT description FROM jobs WHERE id=?", [job["id"]]), [(description,)])
        self.assertEqual(
            self.read_rows("SELECT details FROM audit_log WHERE action='job_rejected_offplatform_contact'"),
            [(json.dumps({"rule": "handle", "route": "update"}),)])

    def test_accepted_posts_leave_no_rejection_audit_row(self):
        status, body = self.post(description=PHONE_TASK)
        self.assertEqual(status, 201, body)
        self.assertEqual(
            self.read_rows("SELECT COUNT(*) FROM audit_log WHERE action='job_rejected_offplatform_contact'"),
            [(0,)])

    def test_checker_stays_fast_on_hostile_input(self):
        import time
        hostile = (
            "a" * 60000,
            "a@" + "a" * 60000,
            "a@" + "a." * 30000,
            ("a" * 64 + " @ ") * 900,
            "a [at] " + "b [dot] " * 7000,
            "telegram: " + "a." * 30000 + "!",
            "x@" + "a-" * 30000,
        )
        for text in hostile:
            with self.subTest(prefix=text[:20]):
                started = time.perf_counter()
                self.api.offplatform_contact_rule(text)
                self.assertLess(time.perf_counter() - started, 2.0)

    def test_create_and_update_scan_title_location_and_skills(self):
        status, job = self.post()
        self.assertEqual(status, 201, job)
        path = f"/api/v1/jobs/{job['id']}"
        for fields in (
            {"title": "QA task: TG: @examplehandle"},
            {"location_detail": "name＠example.com"},
            {"required_skills": ["QA", "TG: @examplehandle"]},
        ):
            with self.subTest(method="POST", fields=fields):
                self.assert_rejected(self.post(**fields))
            with self.subTest(method="PUT", fields=fields):
                self.assert_rejected(self.request("PUT", path, fields), "Job update rejected")
