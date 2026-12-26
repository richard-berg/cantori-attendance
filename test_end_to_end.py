"""Runs every deployed function against fake_cloud, from raw upstream responses to outgoing email.

These are the tests to trust when upgrading Python or any dependency.
"""

import datetime as real
import json
import os
import sys
from unittest import skipIf
from unittest.mock import MagicMock, patch

import azure.functions as func
import httpx
from aiohttp import web
from azure.functions.http import HttpResponseConverter
from azure.functions.timer import TimerRequest
from bs4 import BeautifulSoup

import function_app
from fake_cloud import Call, FakeCloudTestCase
from graph_email import REDIRECT_SETTING

CHOIRGENIUS = "cantori.choirgenius.com"
GRAPH = "graph.microsoft.com"
SENDER = "richard.berg@cantorinewyork.com"
ATTENDANCE = "attendance@cantorinewyork.com"
SECTION_LEADERS = "sectionleaders@cantorinewyork.com"
JANARA = "janara.kellerman@cantorinewyork.com"

FUNCTIONS = {f.get_function_name(): f for f in function_app.app.get_functions()}

VOICE_PARTS = ["Soprano 1", "Alto 1", "Tenor 1", "Bass 2"]  # in board order, i.e. SATB

# Name, voice part, status for each concert cycle, chorus emails
ROSTER = [
    ("Ben Bass", "Bass 2", "Yes", "Yes", "Yes", "Yes"),
    ("Tess Tenor", "Tenor 1", "Partial", "Yes", "Yes", "Yes"),
    ("Zoë Alto", "Alto 1", "Yes", "No", "No", ""),
    ("Sam Soprano", "Soprano 1", "Yes", "Maybe", "Yes", "Yes"),
    ("May Be", "Soprano 1", "Maybe", "Yes", "Yes", "Yes"),
    ("Rita Returner", "Alto 1", "No", "Yes", "Yes", ""),
    ("Join Er", "Tenor 1", "", "Yes", "Yes", ""),
]
CYCLES = ["Oct 30-31, 2026", "Dec 20, 2026", "Mar 13-14, 2027"]

AUDITIONS = [
    ("Join Er", "2026-27", "Accepted"),
    ("New Comer", "2026-27", "Accepted"),
    ("Not Quite", "2026-27", "Declined"),
    ("Old News", "2025-26", "Accepted"),
]

# blank = hasn't marked their plans
ACTUAL = """Attendance\r
,"Fall Retreat, Day 1",Rehearsal,Rehearsal\r
,09-26-2026,10-01-2026,10-08-2026\r
Ben Bass,1,1,1\r
Tess Tenor,1,1,0.5\r
Zoë Alto,0,1,0\r
Sam Soprano,1,0,\r
May Be,1,1,1\r
""".replace("\n", "")

PROJECTED = """Forecast\r
,"Fall Retreat, Day 1",Rehearsal,Rehearsal,Rehearsal,Rehearsal\r
,09-26-2026,10-01-2026,10-08-2026,10-15-2026,10-22-2026\r
Ben Bass,1,1,1,1,1\r
Tess Tenor,1,1,0.5,0.5,\r
Zoë Alto,0,1,0,0,1\r
Sam Soprano,1,0,,,\r
May Be,1,1,1,1,1\r
""".replace("\n", "")

NEXT_CYCLE = """Forecast\r
,Rehearsal,Rehearsal\r
,11-05-2026,11-12-2026\r
Ben Bass,,\r
""".replace("\n", "")

CONCERTS = """Forecast\r
,Concert,Concert\r
,10-30-2026,10-31-2026\r
Ben Bass,1,1\r
Tess Tenor,1,1\r
Zoë Alto,0,0\r
Sam Soprano,1,0\r
May Be,1,1\r
""".replace("\n", "")

ACTIVE = [
    ("Ben Bass", "ben@example.com", "Bass 2"),
    ("Tess Tenor", "tess@elsewhere.example.com", "Tenor 1"),
    ("Zoë Alto", "zoë@example.com", "Soprano 1"),
    ("May Be", "may@example.com", "Soprano 1"),
    ("Mystery Guest", "mystery@example.com", "Alto 1"),
]


def _email(name: str) -> str:
    return f"{name.split()[0].lower()}@example.com"


def _columns(**titles_and_text: str) -> list[dict]:
    return [{"column": {"title": t}, "text": text} for t, text in titles_and_text.items()]


def _roster_board() -> dict:
    ids = {str(n + 10): part for n, part in enumerate(VOICE_PARTS)}
    settings = {
        "labels": ids,
        "labels_positions_v2": {**{id: n for n, id in enumerate(ids)}, "5": 99},
        "labels_colors": {id: {"color": f"#00000{n}", "border": "#fff"} for n, id in enumerate(ids)},
    }
    items = [
        {
            "name": name,
            "column_values": _columns(
                **{"Voice Part": part, "Email": _email(name), "Chorus Emails": emails},
                **dict(zip(CYCLES, states)),
            ),
        }
        for name, part, *states, emails in ROSTER
    ]
    return {
        "columns": [
            {"title": "Name", "settings_str": "{}"},
            {"title": "Voice Part", "settings_str": json.dumps(settings)},
        ],
        "items_page": {"items": items},
    }


def _audition_board() -> dict:
    items = [
        {"name": name, "group": {"title": group}, "column_values": _columns(EMAIL=_email(name), RESULT=result)}
        for name, group, result in AUDITIONS
    ]
    return {"items_page": {"items": items}}


def _frozen(now: real.datetime):
    """date & datetime classes that tell the given time, and otherwise work like the real ones"""

    class FrozenMeta(type):
        def __instancecheck__(cls, obj):
            return isinstance(obj, cls.__bases__[0])

    class FrozenDate(real.date, metaclass=FrozenMeta):
        @classmethod
        def today(cls):
            return now.date()

    class FrozenDatetime(real.datetime, metaclass=FrozenMeta):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    return FrozenDate, FrozenDatetime


def sections(html: str) -> dict[str, list[str]]:
    """Heading -> the singers / table rows / bullets beneath it, as a reader would see them"""
    ret: dict[str, list[str]] = {}
    current: list[str] = []
    for tag in BeautifulSoup(html, "html.parser").find_all(["h1", "h2", "tr", "a", "li", "p"]):
        text = tag.get_text(" ", strip=True)
        if tag.name in ("h1", "h2"):
            current = ret.setdefault(text, [])
        elif tag.name == "tr" and text:
            current.append(text)
        elif tag.name == "a" and tag["href"].startswith("mailto:") and not tag.find_parent("tr"):
            current.append(text)
    return ret


class EndToEndTestCase(FakeCloudTestCase):
    secrets = {"monday-api-key": "monday!", "choirgenius-user": "cg-user", "choirgenius-password": "p&ss=wörd"}
    # 10pm Thursday in New York, though already Friday in UTC (where the app runs)
    now = real.datetime(2026, 10, 9, 2, 0, tzinfo=real.timezone.utc)

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.route("POST", "api.monday.com/v2", self._monday)
        self.route("POST", f"{CHOIRGENIUS}/user/login", self._login)
        self.route("POST", f"{CHOIRGENIUS}/g4datatables_ajax_data_router", self._active_members)
        for report in ("attendance_grid_report", "attendance_grid_forecast_report"):
            self.route("GET", f"{CHOIRGENIUS}/report/{report}", self._report_form)
            self.route("POST", f"{CHOIRGENIUS}/report/{report}", self._report_export)
        self.route("POST", f"{GRAPH}/v1.0/users/{SENDER}/sendMail", self._send_mail)
        self.sent: list[dict] = []
        self.redirect_emails_to("")
        self.set_time(self.now)

    def set_time(self, now: real.datetime) -> None:
        date, datetime = _frozen(now)
        self._patch(patch.multiple(function_app, date=date, datetime=datetime))

    def redirect_emails_to(self, address: str) -> None:
        self._patch(patch.dict(os.environ, {REDIRECT_SETTING: address}))

    async def run_function(self, name: str, **kwargs) -> func.HttpResponse | None:
        if name.startswith("trigger_"):
            kwargs.setdefault("myTimer", TimerRequest(past_due=False))
        result = await FUNCTIONS[name].get_user_function()(**kwargs)
        if name.startswith("post_"):
            # Azure answers with a 500 if it can't convert whatever we returned
            HttpResponseConverter.encode(result, expected_type=None)
        return result

    def _monday(self, call: Call):
        assert call.headers["authorization"] == "monday!"
        board = {"18414062540": _roster_board, "3767283316": _audition_board}[call.json["variables"]["boardId"]]
        return {"data": {"boards": [board()]}}

    def _login(self, call: Call):
        assert call.form == {"name": "cg-user", "pass": "p&ss=wörd", "form_id": "user_login"}, call.form
        response = web.Response(status=302, headers={"Location": "/dashboard"})
        response.set_cookie("SESS123", "logged-in", path="/")
        return response

    def _check_logged_in(self, call: Call) -> None:
        assert "SESS123=logged-in" in call.headers.get("cookie", ""), "Not logged in"

    def _active_members(self, call: Call):
        self._check_logged_in(call)
        assert 'role="member"' in call.form["search[value]"]
        return {"data": [dict(zip(("whole_name", "primary_email", "voice_part", "uid"), (*m, "1"))) for m in ACTIVE]}

    def _report_form(self, call: Call):
        self._check_logged_in(call)
        css_id = f"g4event-{call.url.name.replace('_', '-')}-filter"
        return f"""<html><form id="other"><input type="hidden" name="form_token" value="wrong"></form>
            <form id="{css_id}"><div><input type="hidden" name="form_token" value="t&amp;ken">
            <input type="text" name="ignore" value="me"></div></form></html>"""

    def _report_export(self, call: Call):
        self._check_logged_in(call)
        form = call.form
        assert form["form_token"] == "t&ken" and "ignore" not in form, form
        if call.url.name == "attendance_grid_report":
            csv = ACTUAL
        elif form["event_type[]"] == "50":
            csv = CONCERTS
        elif form["range_start[date]"].startswith("11-"):
            csv = NEXT_CYCLE
        else:
            csv = PROJECTED
        return web.Response(body=csv.encode(), content_type="text/csv", charset="utf-8")

    def _send_mail(self, call: Call):
        assert call.headers["authorization"] == "Bearer token-for-graph.microsoft.com"
        self.sent.append(call.json["Message"])
        return web.Response(status=202)

    def assert_sent(self, subject: str, to: list[str], cc: list[str] = []) -> dict[str, list[str]]:
        """Asserts exactly one email went out; returns its sections"""
        self.assertEqual(len(self.sent), 1)
        return self.assert_message(self.sent[0], subject, to, cc)

    def assert_message(self, message: dict, subject: str, to: list[str], cc: list[str]):
        self.assertEqual(message["subject"], subject)
        self.assertEqual([r["emailAddress"]["address"] for r in message["toRecipients"]], to)
        self.assertEqual([r["emailAddress"]["address"] for r in message.get("ccRecipients", [])], cc)
        self.assertEqual(message["body"]["contentType"], "html")
        content = message["body"]["content"]
        for artifact in (">nan<", ">NaN<", ">None</a>", "<NA>", "Timestamp("):
            self.assertNotIn(artifact, content)
        return sections(content)


class FunctionRegistrationTests(EndToEndTestCase):
    def test_every_function_is_indexed_with_its_trigger(self):
        """An app whose functions fail to index deploys "successfully", and then does nothing"""
        actual = {}
        for name, function in FUNCTIONS.items():
            trigger = function.get_trigger().get_dict_repr()
            actual[name] = trigger.get("schedule") or (trigger["route"], [str(m) for m in trigger.get("methods", [])])

        def post(route):
            return (route, ["POST"])

        self.assertEqual(
            actual,
            {
                "debug_time_zone": ("timezone", []),
                "trigger_attendance_report": "0 0 2 * 9-12,1-5 *",
                "trigger_projected_attendance_report": "0 0 18 * 9-12,1-5 *",
                "trigger_consistency_report": "0 0 2 * * *",
                "trigger_member_nags": "0 30 13 * 9-12,1-5 Tue",
                "trigger_looking_ahead": "0 0 13 * 9-12,1-5 *",
                "post_attendance_report": post("attendance_report"),
                "post_projected_attendance_report": post("projected_attendance_report"),
                "post_consistency_report": post("consistency_report"),
                "post_member_nags": post("member_nags"),
                "post_looking_ahead_report": post("looking_ahead_report"),
                "post_welcome_emails": post("welcome_emails"),
            },
        )

    @skipIf(sys.version_info < (3, 13), "Azure's loader is only published for Python 3.13+")
    def test_azure_can_load_every_function(self):
        """The loader is stricter than the decorators, e.g. about parameters' type annotations"""
        from azure_functions_runtime.bindings.meta import load_binding_registry
        from azure_functions_runtime.functions import Registry
        from azure_functions_runtime.loader import process_indexed_function

        protos = MagicMock()  # the host's gRPC message types, of which only these values matter here
        protos.BindingInfo.configure_mock(out=1, inout=2, undefined=0)
        load_binding_registry()
        metadata, _ = process_indexed_function(protos, Registry(), list(FUNCTIONS.values()), ".")
        self.assertEqual(len(metadata), len(FUNCTIONS))

    def test_http_functions_require_a_key(self):
        for name, function in FUNCTIONS.items():
            trigger = function.get_trigger().get_dict_repr()
            if trigger["type"] == "httpTrigger":
                self.assertEqual(str(trigger["authLevel"]).upper(), "FUNCTION", name)

    async def test_past_due_timers_are_skipped(self):
        for name in FUNCTIONS:
            if name.startswith("trigger_"):
                await self.run_function(name, myTimer=TimerRequest(past_due=True))
        self.assertEqual(self.calls, [])


class ReportTests(EndToEndTestCase):
    maxDiff = None

    async def test_attendance_report(self):
        await self.run_function("trigger_attendance_report")
        report = self.assert_sent("Attendance Report for 2026-10-08", [ATTENDANCE, SENDER, SECTION_LEADERS])
        self.assertEqual(
            report,
            {
                "This Week (2026-10-08)": [
                    "Present Absent Late",
                    "Soprano 1 0 1 0",
                    "Alto 1 0 1 0",
                    "Tenor 1 1 0 1",
                    "Bass 2 1 0 0",
                    "2 2 1",
                ],
                # Zoë's absence from the retreat counts double
                "Absence details:": ["Sam Soprano AWOL? 2nd", "Zoë Alto Marked 3rd"],
                "Singers who were late:": ["Tess Tenor"],
                "This Cycle (2026-09-26 to 2026-10-31)": [],
                "4 singers have said they'll participate:": [
                    "October Roster At Risk",
                    "Soprano 1 1 0",
                    "Alto 1 1 1",
                    "Tenor 1 1 0",
                    "Bass 2 1 0",
                    "4 1",
                ],
                'Plus, 1 others are still listed as "maybe":': ["May Be"],
                "At risk (3+ projected absences):": ["Projected Total So Far Late", "Zoë Alto 4 3 0"],
                "Consistency Checks": ["May Be", "Zoë Alto", "May Be"],
            },
        )

    async def test_projected_attendance_report(self):
        self.set_time(real.datetime(2026, 10, 15, 18, 0, tzinfo=real.timezone.utc))
        await self.run_function("trigger_projected_attendance_report")
        report = self.assert_sent(
            "Projected attendance for 2026-10-15", [ATTENDANCE, SENDER, SECTION_LEADERS]
        )
        self.assertEqual(
            report,
            {
                "Rehearsal Roster for 2026-10-15": [
                    "Confirmed Marked Absent Not Marked",
                    "Soprano 1 0 0 1",
                    "Alto 1 0 1 0",
                    "Tenor 1 1 0 0",
                    "Bass 2 1 0 0",
                    "2 1 1",
                ],
                "Absence Details": [],
                "Singers who are marked absent:": ["Zoë Alto"],
                "Singers who are marked partial:": ["Tess Tenor"],
                "Singers who haven't marked their plans in ChoirGenius:": ["Sam Soprano"],
            },
        )

    async def test_projected_attendance_timer_after_last_rehearsal(self):
        self.set_time(real.datetime(2026, 10, 23, 18, 0, tzinfo=real.timezone.utc))
        self.assertIsNone(await self.run_function("trigger_projected_attendance_report"))
        self.assertEqual(self.sent, [])

    async def test_projected_attendance_timer_on_concert_day(self):
        self.set_time(real.datetime(2026, 10, 31, 18, 0, tzinfo=real.timezone.utc))
        self.assertIsNone(await self.run_function("trigger_projected_attendance_report"))
        self.assertEqual(self.sent, [])

    async def test_projected_attendance_post_without_upcoming_rehearsal(self):
        self.set_time(real.datetime(2026, 10, 23, 18, 0, tzinfo=real.timezone.utc))
        req = func.HttpRequest("POST", "https://localhost/api/projected_attendance_report", body=b"")
        response = await self.run_function("post_projected_attendance_report", req=req)
        self.assertIsNotNone(response)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.sent, [])

    async def test_projected_attendance_without_upcoming_rehearsal_has_no_preview(self):
        self.set_time(real.datetime(2026, 10, 23, 18, 0, tzinfo=real.timezone.utc))
        self.assertEqual(await function_app.build_projected_attendance_report(), (None, False))

    async def test_consistency_report(self):
        await self.run_function("trigger_consistency_report")
        report = self.assert_sent(
            "ChoirGenius vs Monday.com consistency check failed! (as of 2026-10-08 22:00:00 EDT)",
            [ATTENDANCE, SENDER],
        )
        self.assertEqual(
            {heading: singers for heading, singers in report.items() if singers},
            {
                "Audition status 'Accepted', but not in Roster": ["New Comer"],
                "ChoirGenius 'Active', but not in Roster": ["Mystery Guest"],
                "On the October roster*, but not 'Active' in CG": ["Sam Soprano"],
                "Marked themself 'Absent' for all October concerts, but appear on the roster*": ["Zoë Alto"],
                "Marked themself 'Absent' for some October concerts, but roster status is not 'Partial'": [
                    "Sam Soprano"
                ],
                "Marked themself 'Present' for all October concerts, but roster status is not 'Yes'": ["May Be"],
                "Roster status is 'Partial', but marked something else for October concerts": ["Tess Tenor"],
                "Email address mismatch": [
                    "Monday ChoirGenius",
                    "Tess Tenor tess@example.com tess@elsewhere.example.com",
                ],
                "Voice part mismatch": ["Monday ChoirGenius", "Zoë Alto Alto 1 Soprano 1"],
            },
        )

    async def test_member_nags(self):
        await self.run_function("trigger_member_nags")
        self.assertEqual(len(self.sent), 2)
        for message, first, unmarked in zip(
            self.sent, ("Sam", "Tess"), (["2026-10-08", "2026-10-15", "2026-10-22"], ["2026-10-22"])
        ):
            subject = f"{first}, please mark your Cantori attendance"
            self.assert_message(message, subject, [f"{first.lower()}@example.com"], [ATTENDANCE, SENDER])
            bullets = BeautifulSoup(message["body"]["content"], "html.parser").select_one("ul").select("li")
            self.assertEqual([b.get_text() for b in bullets], unmarked)

    async def test_looking_ahead_and_welcome_emails(self):
        self.set_time(real.datetime(2026, 10, 17, 13, 0, tzinfo=real.timezone.utc))
        await self.run_function("trigger_looking_ahead")
        report, *welcomes = self.sent
        self.assertEqual(
            self.assert_message(
                report, "Looking ahead to December (as of 2026-10-17)", [ATTENDANCE, SENDER, JANARA], []
            ),
            {
                "Looking Ahead to December": [],
                '1 singers are listed as "Maybe" for December:': ["Sam Soprano"],
                "2 members are returning for December:": ["May Be", "Rita Returner"],
                "1 accepted auditionees are on the sidelines this cycle:": ["Join Er"],
                "Not on the ChoirGenius 'Active' list, yet listed for December*:": [
                    "Sam Soprano",
                    "Rita Returner",
                    "Join Er",
                ],
                "FYI": [],
                "1 current singers aren't listed for December:": ["Zoë Alto"],
                "The rest (0) are not expected back this season:": [],
            },
        )

        expected = [
            ("Welcome back to Cantori, May!", "may@example.com"),
            ("Welcome back to Cantori, Rita!", "rita@example.com"),
            ("Welcome to Cantori, Join!", "join@example.com"),
        ]
        self.assertEqual(len(welcomes), len(expected))
        for message, (subject, to) in zip(welcomes, expected):
            self.assert_message(message, subject, [to], [ATTENDANCE, SENDER, JANARA])
            self.assertIn("Our first rehearsal is on <b>Thursday, November 5</b>", message["body"]["content"])

    async def test_post_functions_send_even_when_the_timer_would_not(self):
        self.set_time(real.datetime(2026, 10, 12, 16, 0, tzinfo=real.timezone.utc))
        reports = {
            "attendance_report": ["Attendance Report for 2026-10-08"],
            "projected_attendance_report": ["Projected attendance for 2026-10-15"],
            "looking_ahead": [],
        }
        for name in reports:
            await self.run_function(f"trigger_{name}")
        self.assertEqual(self.sent, [])

        reports["looking_ahead_report"] = ["Looking ahead to December (as of 2026-10-12)"]
        reports["welcome_emails"] = [
            "Welcome back to Cantori, May!",
            "Welcome back to Cantori, Rita!",
            "Welcome to Cantori, Join!",
        ]
        del reports["looking_ahead"]
        for name, subjects in reports.items():
            with self.subTest(name=name):
                self.sent.clear()
                req = func.HttpRequest("POST", f"https://localhost/api/{name}", body=b"")
                await self.run_function(f"post_{name}", req=req)
                self.assertEqual([m["subject"] for m in self.sent], subjects)

    async def test_redirect_setting_overrides_all_recipients(self):
        self.redirect_emails_to("operator@example.com")
        self.set_time(real.datetime(2026, 10, 17, 13, 0, tzinfo=real.timezone.utc))
        await self.run_function("trigger_attendance_report")
        for name in FUNCTIONS:
            if name.startswith("post_"):
                req = func.HttpRequest("POST", "https://localhost/api", body=b"")
                await self.run_function(name, req=req)

        self.assertGreaterEqual(len(self.sent), 9)
        for message in self.sent:
            self.assertEqual(message["toRecipients"], [{"emailAddress": {"address": "operator@example.com"}}])
            self.assertFalse(message.get("ccRecipients"))
        subjects = [m["subject"] for m in self.sent]
        self.assertIn(
            f"[To: may@example.com; Cc: {ATTENDANCE}, {SENDER}, {JANARA}] Welcome back to Cantori, May!", subjects
        )
        self.assertIn(
            f"[To: {ATTENDANCE}, {SENDER}, {SECTION_LEADERS}] Attendance Report for 2026-10-08", subjects
        )

    async def test_errors_are_emailed_to_the_maintainer(self):
        self.set_time(real.datetime(2027, 5, 1, 2, 0, tzinfo=real.timezone.utc))  # after the last concert
        await self.run_function("trigger_attendance_report")
        self.assert_sent("Error generating report", [SENDER])

    async def test_time_zones(self):
        req = func.HttpRequest("GET", "https://localhost/api/timezone", body=b"")
        response = await FUNCTIONS["debug_time_zone"].get_user_function()(req)
        self.assertEqual(response.status_code, 200)
        self.assertIn("Current UTC time: 2026-10-09 02:00:00+00:00", response.get_body().decode())
        self.assertIn("Current NYC time: 2026-10-08 22:00:00-04:00", response.get_body().decode())


class ActualAttendanceTests(EndToEndTestCase):
    def assert_report(self, day: str):
        report = self.assert_sent(f"Attendance Report for {day}", [ATTENDANCE, SENDER, SECTION_LEADERS])
        self.assertIn(f"This Week ({day})", report)
        return report

    async def post_report(self):
        req = func.HttpRequest("POST", "https://localhost/api/attendance_report", body=b"")
        await self.run_function("post_attendance_report", req=req)

    async def assert_no_report(self):
        await self.run_function("trigger_attendance_report")
        self.assertEqual(len(self.sent), 0)
        await self.post_report()
        self.assertEqual(len(self.sent), 0)

    async def test_delayed_actual_uses_local_thursday_and_real_rehearsal_date(self):
        self.set_time(real.datetime(2026, 10, 16, 2, tzinfo=real.timezone.utc))
        await self.run_function("trigger_attendance_report")
        self.assert_report("2026-10-08")
        body = self.sent[0]["body"]["content"]
        self.assertIn("then fix attendance for 2026-10-08 in ChoirGenius.", body)
        self.assertNotIn("tonight's attendance", body)

        self.sent.clear()
        self.set_time(real.datetime(2026, 10, 17, 2, tzinfo=real.timezone.utc))
        await self.run_function("trigger_attendance_report")
        self.assertEqual(len(self.sent), 0)
        await self.post_report()
        self.assert_report("2026-10-08")

    async def test_saturday_same_day_retreat(self):
        self.set_time(real.datetime(2026, 9, 27, 2, tzinfo=real.timezone.utc))
        await self.run_function("trigger_attendance_report")
        self.assert_report("2026-09-26")

    async def test_forced_report_includes_today_starting_at_seven_in_new_york(self):
        cutoff = real.datetime(2026, 10, 8, 23, tzinfo=real.timezone.utc)
        for seconds, day, end in (
            (-1, "2026-10-01", "10-08-2026"),
            (0, "2026-10-08", "10-09-2026"),
            (1800, "2026-10-08", "10-09-2026"),
        ):
            with self.subTest(seconds=seconds):
                self.set_time(cutoff + real.timedelta(seconds=seconds))
                self.sent.clear()
                self.calls.clear()
                await self.post_report()
                self.assert_report(day)
                self.assertEqual(
                    [c.form["range_end[date]"] for c in self.calls_to(CHOIRGENIUS, "POST")
                     if c.url.name == "attendance_grid_report"],
                    [end],  # ChoirGenius is queried one extra day.
                )

    async def test_no_report_before_first_rehearsal_or_without_source_rows(self):
        self.set_time(real.datetime(2026, 9, 25, 2, tzinfo=real.timezone.utc))
        await self.assert_no_report()
        self.set_time(self.now)
        for key, csv in (("ACTUAL", ACTUAL), ("PROJECTED", PROJECTED)):
            headers = "".join(csv.splitlines(keepends=True)[:3])
            with self.subTest(key=key), patch(f"{__name__}.{key}", headers):
                await self.assert_no_report()

    async def test_delayed_report_requires_complete_singer_coverage(self):
        self.set_time(real.datetime(2026, 10, 16, 2, tzinfo=real.timezone.utc))
        for key, csv in (("ACTUAL", ACTUAL), ("PROJECTED", PROJECTED)):
            # A response can end at a valid row boundary while omitting the remaining singers.
            first_row_only = "".join(csv.splitlines(keepends=True)[:4])
            with self.subTest(key=key), patch(f"{__name__}.{key}", first_row_only):
                self.sent.clear()
                await self.assert_no_report()

    async def test_wholly_blank_latest_with_populated_history_blocks_even_forced_mail(self):
        lines = ACTUAL.splitlines()
        blank = "\r".join(lines[:3] + [line.rsplit(",", 1)[0] + "," for line in lines[3:]]) + "\r"
        with patch(__name__ + ".ACTUAL", blank):
            await self.assert_no_report()
        with patch(__name__ + ".ACTUAL", blank.replace(",\r", ",0\r")):
            await self.run_function("trigger_attendance_report")
        self.assertEqual(self.assert_report("2026-10-08")["This Week (2026-10-08)"][-1], "0 4 0")

    async def test_missing_latest_forecast_or_disagreement_about_retreat_weight(self):
        for forecast in (
            PROJECTED.replace("10-08-2026", "10-07-2026"),
            PROJECTED.replace("Fall Retreat, Day 1", "Regular Rehearsal"),
        ):
            with self.subTest(), patch(__name__ + ".PROJECTED", forecast):
                await self.assert_no_report()

    async def test_missing_join_does_not_count_as_absent_or_trigger_follow_up(self):
        for source, csv in (
            ("ACTUAL", ACTUAL.replace("Sam Soprano,1,0,\r", "")),
            ("PROJECTED", PROJECTED.replace("Sam Soprano,1,0,,,\r", "")),
        ):
            with self.subTest(source=source), patch(f"{__name__}.{source}", csv):
                self.sent.clear()
                await self.run_function("trigger_attendance_report")
                report = self.assert_report("2026-10-08")
                self.assertEqual(report["Absence details:"], ["Zoë Alto Marked 3rd"])
                self.assertEqual(report["This Week (2026-10-08)"][-1], "2 1 1")
                self.assertEqual(report["At risk (3+ projected absences):"][-1], "Zoë Alto 4 3 0")
                for warning in ("AWOL", "2nd absence"):
                    self.assertNotIn(warning, self.sent[0]["body"]["content"])

    async def test_cancelled_actual_does_not_reappear_in_projected_risk(self):
        actual = ACTUAL.replace(",Rehearsal\r", ",Rehearsal (canceled)\r")
        with patch(__name__ + ".ACTUAL", actual):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-01")
        # The retreat and one upcoming absence count. The canceled October 8 does not.
        self.assertEqual(report["At risk (3+ projected absences):"][-1], "Zoë Alto 3 2 0")

    async def test_cancelled_events_do_not_count_as_rehearsals_or_absences(self):
        actual = ACTUAL.replace("Fall Retreat, Day 1", "Canceled Fall Retreat")
        plans = PROJECTED.replace("Fall Retreat, Day 1", "Canceled Fall Retreat")
        with patch(__name__ + ".ACTUAL", actual), patch(__name__ + ".PROJECTED", plans):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-08")
        self.assertIn("This Cycle (2026-10-01 to 2026-10-31)", report)
        self.assertEqual(report["Absence details:"], ["Sam Soprano AWOL? 2nd", "Zoë Alto Marked"])
        self.assertEqual(report["At risk (3+ projected absences):"], ["Projected Total So Far Late"])
        self.sent.clear()
        cancelled = "Attendance\r,Rehearsal (Cancelled)\r,10-08-2026\rBen Bass,0\r"
        with patch(__name__ + ".ACTUAL", cancelled), patch(__name__ + ".PROJECTED", cancelled):
            await self.assert_no_report()


class ReminderEvidenceTests(EndToEndTestCase):
    async def test_missing_forecast_row_and_redirection(self):
        with patch(__name__ + ".PROJECTED", PROJECTED.replace("Sam Soprano,1,0,,,\r", "")):
            await self.run_function("trigger_member_nags")
            self.assert_sent(
                "Tess, please mark your Cantori attendance", ["tess@example.com"], [ATTENDANCE, SENDER]
            )
            self.sent.clear()
            self.redirect_emails_to("operator@example.com")
            req = func.HttpRequest("POST", "https://localhost/api/member_nags", body=b"")
            await self.run_function("post_member_nags", req=req)
            self.assert_sent(
                f"[To: tess@example.com; Cc: {ATTENDANCE}, {SENDER}] Tess, please mark your Cantori attendance",
                ["operator@example.com"],
            )

    async def test_only_upcoming_rehearsals_and_retreats_in_cycle_are_listed(self):
        forecast = (
            'Forecast\r,Rehearsal,Thursday Rehearsal,"Fall Retreat, Day 1",Rehearsal - Canceled,'
            'CANCELLED Retreat,Concert,Rehearsal,Rehearsal\r'
            ',10-07-2026,10-08-2026,10-17-2026,10-22-2026,10-24-2026,10-30-2026,10-31-2026,11-01-2026\r'
            'Ben Bass,,,,,,,,\r'
        )
        with patch(__name__ + ".PROJECTED", forecast):
            await self.run_function("trigger_member_nags")
        self.assert_sent("Ben, please mark your Cantori attendance", ["ben@example.com"], [ATTENDANCE, SENDER])
        bullets = BeautifulSoup(self.sent[0]["body"]["content"], "html.parser").select_one("ul").select("li")
        self.assertEqual([li.get_text() for li in bullets], ["2026-10-08", "2026-10-17", "2026-10-31"])

    async def test_no_rehearsals_or_no_rows_produces_no_reminders(self):
        for title in ("Concert", "Cancelled Rehearsal", "No Rehearsal", "Meeting"):
            forecast = f"Forecast\r,{title}\r,10-15-2026\rBen Bass,\r"
            with self.subTest(title=title), patch(__name__ + ".PROJECTED", forecast):
                self.sent.clear()
                await self.run_function("trigger_member_nags")
                self.assertEqual(len(self.sent), 0)
        with patch(__name__ + ".PROJECTED", "Forecast\r,Rehearsal\r,10-15-2026\r"):
            await self.run_function("trigger_member_nags")
        self.assertEqual(len(self.sent), 0)

    async def test_malformed_address_suppressed_before_redirection(self):
        self.redirect_emails_to("operator@example.com")
        with patch(__name__ + "._email", return_value="bad@example..com"):
            await self.run_function("trigger_member_nags")
        self.assertEqual(len(self.sent), 0)


class AttendanceSourceTests(EndToEndTestCase):
    async def test_incomplete_monday_roster_stops_before_attendance_lookup(self):
        paged = _roster_board()
        paged["items_page"]["cursor"] = "more"
        incomplete = _roster_board()
        incomplete["items_page"]["items"][0]["column_values"].pop()
        omitted_cycle = _roster_board()
        omitted_cycle["columns"].append({"title": CYCLES[0], "settings_str": "{}"})
        for item in omitted_cycle["items_page"]["items"]:
            item["column_values"].pop(3)
        short = _roster_board()
        short["items_count"] = len(ROSTER)
        short["items_page"]["items"].pop()
        truncated = _roster_board()
        truncated["items_page"]["items"] = truncated["items_page"]["items"][:1] * 500
        for problem, status, board in (
            ("HTTP partial", 206, _roster_board()),
            ("GraphQL errors", 200, _roster_board()),
            ("cursor", 200, paged),
            ("page limit", 200, truncated),
            ("missing column", 200, incomplete),
            ("missing cycle", 200, omitted_cycle),
            ("item count", 200, short),
            ("empty", 200, {"columns": _roster_board()["columns"], "items_page": {"items": []}}),
            ("missing page", 200, {"columns": _roster_board()["columns"]}),
        ):
            result = {"data": {"boards": [board]}}
            if problem == "GraphQL errors":
                result["errors"] = [{"message": "partial response"}]
            for name in ("trigger_attendance_report", "trigger_member_nags"):
                with self.subTest(problem=problem, name=name):
                    self.sent.clear()
                    self.calls.clear()
                    self.route("POST", "api.monday.com/v2", web.json_response(result, status=status))
                    with self.assertRaises(ValueError):
                        await self.run_function(name)
                    self.assertEqual(self.calls_to(CHOIRGENIUS), [])
                    self.assertEqual(len(self.sent), 0)

    async def test_roster_query_requests_pagination_and_rejects_http_failure(self):
        self.route("POST", "api.monday.com/v2", web.Response(status=503))
        with self.assertRaises(httpx.HTTPStatusError):
            await self.run_function("trigger_attendance_report")
        query = self.calls_to("api.monday.com", "POST")[0].json["query"]
        self.assertIn("items_count", query)
        self.assertIn("cursor", query)
        self.assertEqual(self.calls_to(CHOIRGENIUS), [])
        self.assertEqual(len(self.sent), 0)

    async def test_failed_and_partial_choirgenius_responses_never_send(self):
        for method in ("GET", "POST"):
            self.route("GET", f"{CHOIRGENIUS}/report/attendance_grid_forecast_report", self._report_form)
            for status, error in ((206, ValueError), (503, httpx.HTTPStatusError)):
                with self.subTest(method=method, status=status):
                    self.sent.clear()
                    def failed_response(call: Call, code=status):
                        body = self._report_form(call) if call.method == "GET" else PROJECTED
                        return web.Response(text=body, status=code)

                    self.route(method, f"{CHOIRGENIUS}/report/attendance_grid_forecast_report", failed_response)
                    with self.assertRaises(error):
                        await self.run_function("trigger_member_nags")
                    self.assertEqual(len(self.sent), 0)

    async def test_truncated_rows_and_nonzero_marks_that_round_to_zero_never_send(self):
        for source, name, csv in (
            ("ACTUAL", "trigger_attendance_report", ACTUAL.replace("Sam Soprano,1,0,", "Sam Soprano,1,0")),
            ("ACTUAL", "trigger_attendance_report", ACTUAL.replace("Sam Soprano,1,0,", "Sam Soprano,1,0,1e-400")),
            ("PROJECTED", "trigger_member_nags", PROJECTED.replace("Sam Soprano,1,0,,,", "Sam Soprano,1,0,,")),
        ):
            with self.subTest(source=source), patch(f"{__name__}.{source}", csv):
                self.sent.clear()
                with self.assertRaises(ValueError):
                    await self.run_function(name)
                self.assertEqual(len(self.sent), 0)
