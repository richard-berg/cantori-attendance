import os
from unittest import TestCase
from unittest.mock import patch

from graph_email import REDIRECT_SETTING, _apply_redirect
from report_utils import Email


class RedirectLoggingTests(TestCase):
    def test_redirect_warns_without_logging_addresses_or_content(self):
        redirect = "operator@example.com"
        self.enterContext(patch.dict(os.environ, {REDIRECT_SETTING: redirect}))
        to = ("first@example.com", "second@example.com")
        for cc, annotation in (
            ((), "[To: first@example.com, second@example.com]"),
            (("copy@example.com",), "[To: first@example.com, second@example.com; Cc: copy@example.com]"),
        ):
            with self.subTest(cc=cc):
                email = Email("Synthetic subject", "Synthetic body", to, cc)
                with self.assertLogs(level="DEBUG") as logs:
                    redirected = _apply_redirect(email)

                self.assertEqual(redirected.subject, f"{annotation} {email.subject}")
                self.assertEqual(redirected.to, (redirect,))
                self.assertEqual(redirected.cc, ())
                self.assertEqual(redirected.body, email.body)

                output = "\n".join(logs.output)
                self.assertIn(f"WARNING:root:{REDIRECT_SETTING} is set", output)
                self.assertNotIn("@", output)
                self.assertNotIn(email.subject, output)
                self.assertNotIn(email.body, output)
