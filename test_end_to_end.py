"""Runs every deployed function against fake_cloud, from raw upstream responses to outgoing email.

These are the tests to trust when upgrading Python or any dependency.
"""

import datetime as real
import json
import logging
import os
import sys
from collections.abc import Callable
from unittest import skipIf
from unittest.mock import MagicMock, patch

import azure.functions as func
import httpx
from aiohttp import web
from azure.functions.http import HttpResponseConverter
from azure.functions.timer import TimerRequest
from bs4 import BeautifulSoup

import function_app
import monday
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
        "items_count": len(items),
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


class MondayResponseTests(EndToEndTestCase):
    now = real.datetime(2026, 10, 17, 13, 0, tzinfo=real.timezone.utc)
    staff = ("attendance@example.com", "maintainer@example.com", "coordinator@example.com")
    consistency_staff = staff[:2]

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._patch(patch.object(function_app, "ERROR_EMAILS", ("maintainer@example.com",)))
        self._patch(patch("consistency_report.CONSISTENCY_EMAILS", self.consistency_staff))
        self._patch(patch("looking_ahead_report.LOOKING_AHEAD_EMAILS", self.staff))
        self._patch(patch("looking_ahead_report.WELCOME_CC", self.staff))

    async def _assert_board_failure(
        self, board_id: str, status: int, marker: str, name: str, mutate: Callable[[dict], None] | None = None
    ) -> None:
        failure_served = False

        def reply(call: Call):
            nonlocal failure_served
            payload = self._monday(call)
            if call.json["variables"]["boardId"] != board_id:
                return payload
            payload["data"]["boards"][0]["name"] = marker
            if mutate is not None:
                mutate(payload)
            elif status == 200:
                payload["errors"] = [{"message": marker}]
            elif status >= 400:
                payload["message"] = marker
            response = web.json_response(payload, status=status)
            failure_served = True
            return response

        self.route("POST", "api.monday.com/v2", reply)
        kwargs = {}
        if name.startswith("post_"):
            route = name.removeprefix("post_")
            kwargs["req"] = func.HttpRequest("POST", f"https://localhost/api/{route}", body=b"")
        with self.assertLogs(level="DEBUG") as logs:
            # Allow the application to reject the response without logging anything.
            logging.debug("Testing %s with a failed Monday query", name)
            with self.assertRaises(Exception) as failure:
                await self.run_function(name, **kwargs)
        self.assertTrue(failure_served, "The function failed before reaching the injected board response")
        self.assertNotIn(marker, str(failure.exception))
        self.assertFalse(any(marker in line for line in logs.output), "Monday payload logged")
        self.assertEqual(len(self.calls_to(GRAPH)), 0)
        self.assertEqual(self.sent, [])

    async def test_failed_queries_block_reports_and_welcomes(self):
        for board_id in (monday.ROSTER_BOARD_ID, monday.AUDITION_BOARD_ID):
            for status, marker in ((200, "synthetic-graphql-detail-8b21"), (503, "synthetic-http-detail-32c0")):
                for name in ("post_looking_ahead_report", "post_welcome_emails"):
                    with self.subTest(board=board_id, status=status, function=name):
                        await self._assert_board_failure(board_id, status, marker, name)

    async def test_complete_boards_with_empty_errors(self):
        def complete(call: Call):
            return {**self._monday(call), "errors": []}

        self.route("POST", "api.monday.com/v2", complete)
        await self.run_function("trigger_looking_ahead")

        self.assertEqual(len(self.sent), 4)
        staff = list(self.staff)
        self.assert_message(self.sent[0], "Looking ahead to December (as of 2026-10-17)", staff, [])
        welcomes = [
            ("Welcome back to Cantori, May!", "may@example.com"),
            ("Welcome back to Cantori, Rita!", "rita@example.com"),
            ("Welcome to Cantori, Join!", "join@example.com"),
        ]
        for message, (subject, to) in zip(self.sent[1:], welcomes, strict=True):
            self.assert_message(message, subject, [to], staff)

    async def test_empty_auditions_still_report_consistency_issues(self):
        self._patch(patch(f"{__name__}.AUDITIONS", []))

        for count in (1, 2):
            await self.run_function("trigger_consistency_report")
            self.assertEqual(len(self.sent), count)
            report = self.assert_message(
                self.sent[-1],
                "ChoirGenius vs Monday.com consistency check failed! (as of 2026-10-17 09:00:00 EDT)",
                list(self.consistency_staff),
                [],
            )
            self.assertEqual(report["Audition status 'Accepted', but not in Roster"], [])
            self.assertEqual(report["ChoirGenius 'Active', but not in Roster"], ["Mystery Guest"])
            self.assertEqual(report["On the October roster*, but not 'Active' in CG"], ["Sam Soprano"])

    async def test_empty_auditions_keep_returning_member_welcomes(self):
        self._patch(patch(f"{__name__}.AUDITIONS", []))
        staff = list(self.staff)
        returners = [("May", "may@example.com"), ("Rita", "rita@example.com"), ("Join", "join@example.com")]

        for count in (4, 8):
            await self.run_function("trigger_looking_ahead")
            self.assertEqual(len(self.sent), count)
            report, *welcomes = self.sent[-4:]
            groups = self.assert_message(report, "Looking ahead to December (as of 2026-10-17)", staff, [])
            self.assertEqual(groups["0 accepted auditionees are on the sidelines this cycle:"], [])
            self.assertEqual(groups["3 members are returning for December:"], ["May Be", "Rita Returner", "Join Er"])
            for message, (first, address) in zip(welcomes, returners, strict=True):
                self.assert_message(message, f"Welcome back to Cantori, {first}!", [address], staff)

    async def test_missing_current_concert_with_empty_auditions_blocks_mail(self):
        board = _roster_board()
        continuing = next(item for item in board["items_page"]["items"] if item["name"] == "Ben Bass")
        values = continuing["column_values"]
        values.remove(next(value for value in values if value["column"]["title"] == CYCLES[0]))
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_concert_missing_from_all_items_with_empty_auditions_blocks_mail(self):
        board = _roster_board()
        board["columns"].append({"title": CYCLES[0], "settings_str": "{}"})
        for item in board["items_page"]["items"]:
            values = item["column_values"]
            values.remove(next(value for value in values if value["column"]["title"] == CYCLES[0]))
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_missing_email_with_empty_auditions_blocks_mail(self):
        board = _roster_board()
        returning = next(item for item in board["items_page"]["items"] if item["name"] == "May Be")
        values = returning["column_values"]
        values.remove(next(value for value in values if value["column"]["title"] == "Email"))
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_invalid_name_with_empty_auditions_blocks_mail(self):
        for name in ("", "   ", False, None):
            with self.subTest(name=name):
                board = _roster_board()
                returning = next(item for item in board["items_page"]["items"] if item["name"] == "May Be")
                returning["name"] = name
                await self._assert_invalid_roster_blocks_mail(board)

    async def test_malformed_voice_part_with_empty_auditions_blocks_mail(self):
        board = _roster_board()
        singer = next(item for item in board["items_page"]["items"] if item["name"] == "Ben Bass")
        voice = next(v for v in singer["column_values"] if v["column"]["title"] == "Voice Part")
        voice["text"] = False
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_conflicting_concert_keys_with_empty_auditions_block_mail(self):
        board = _roster_board()
        singer = next(item for item in board["items_page"]["items"] if item["name"] == "Ben Bass")
        singer["column_values"].append({"column": {"title": "Oct 31, 2026"}, "text": ""})
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_invalid_email_with_empty_auditions_blocks_mail(self):
        board = _roster_board()
        returning = next(item for item in board["items_page"]["items"] if item["name"] == "May Be")
        email = next(value for value in returning["column_values"] if value["column"]["title"] == "Email")
        email["text"] = False
        await self._assert_invalid_roster_blocks_mail(board)

    async def test_boolean_current_concert_with_empty_auditions_blocks_mail(self):
        await self._assert_invalid_current_concert_blocks_mail(False)

    async def test_malformed_current_concert_with_empty_auditions_blocks_mail(self):
        for invalid in ("Yes ", "yes", " ", "Unknown", 0, [], {}):
            with self.subTest(invalid=invalid):
                await self._assert_invalid_current_concert_blocks_mail(invalid)

    async def _assert_invalid_current_concert_blocks_mail(self, invalid: object) -> None:
        board = _roster_board()
        continuing = next(item for item in board["items_page"]["items"] if item["name"] == "Ben Bass")
        values = {value["column"]["title"]: value for value in continuing["column_values"]}
        self.assertEqual(values[CYCLES[1]]["text"], "Yes")
        values[CYCLES[0]]["text"] = invalid
        await self._assert_invalid_roster_blocks_mail(board)

    async def _assert_invalid_roster_blocks_mail(self, board: dict) -> None:
        def invalid_roster(payload):
            payload["data"]["boards"][0].update(board)

        with patch(f"{__name__}.AUDITIONS", []):
            for invocation in range(2):
                for name in ("trigger_looking_ahead", "post_welcome_emails", "trigger_consistency_report"):
                    with self.subTest(invocation=invocation, function=name):
                        await self._assert_board_failure(
                            monday.ROSTER_BOARD_ID, 200, "synthetic-invalid-roster", name, invalid_roster
                        )

    async def _assert_blocked_with_empty_auditions(
        self, status: int, mutate: Callable[[dict], None] | None = None
    ) -> None:
        with patch(f"{__name__}.AUDITIONS", []):
            for board_id in (monday.ROSTER_BOARD_ID, monday.AUDITION_BOARD_ID):
                for name in ("post_consistency_report", "post_looking_ahead_report", "post_welcome_emails"):
                    with self.subTest(board=board_id, status=status, function=name):
                        await self._assert_board_failure(board_id, status, "synthetic-failure", name, mutate)

    async def test_failed_queries_with_empty_auditions_block_mail(self):
        for status in (200, 503):
            await self._assert_blocked_with_empty_auditions(status)

    async def test_partial_content_blocks_mail(self):
        await self._assert_blocked_with_empty_auditions(206)

    async def test_extra_board_with_candidates_blocks_mail(self):
        populated = _audition_board()

        def extra_board(payload):
            payload["data"]["boards"].append(populated)

        await self._assert_blocked_with_empty_auditions(200, extra_board)

    async def test_malformed_errors_block_mail(self):
        def malformed_errors(payload):
            payload["errors"] = {}

        await self._assert_blocked_with_empty_auditions(200, malformed_errors)

    async def test_missing_items_block_mail(self):
        def missing_items(payload):
            del payload["data"]["boards"][0]["items_page"]["items"]

        await self._assert_blocked_with_empty_auditions(200, missing_items)

    async def test_malformed_items_block_mail(self):
        def malformed_items(payload):
            payload["data"]["boards"][0]["items_page"]["items"] = {}

        await self._assert_blocked_with_empty_auditions(200, malformed_items)


class LookingAheadScheduleTests(EndToEndTestCase):
    staff = ("attendance@example.com", "maintainer@example.com", "coordinator@example.com")

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._patch(patch("looking_ahead_report.LOOKING_AHEAD_EMAILS", self.staff))
        self._patch(patch("looking_ahead_report.WELCOME_CC", self.staff))
        self._patch(patch.object(function_app, "ERROR_EMAILS", ("maintainer@example.com",)))

    async def test_midpoint_sends_only_the_staff_report(self):
        first_rehearsal = real.date(2026, 9, 26)  # Fall retreat in PROJECTED
        concert = real.date(2026, 10, 31)
        midpoint = first_rehearsal + (concert - first_rehearsal) // 2
        self.set_time(real.datetime.combine(midpoint, real.time(13, tzinfo=real.timezone.utc)))

        await self.run_function("trigger_looking_ahead")

        self.assert_sent("Looking ahead to December (as of 2026-10-13)", list(self.staff), [])
        self.assertEqual(len(self.calls_to(GRAPH)), 1)

    async def test_coincident_dates_send_one_report_and_one_welcome_per_eligible_singer(self):
        # The October 3 rehearsal and October 31 concert put both send dates on October 17.
        projected = "Forecast\r,Rehearsal,Rehearsal\r,10-03-2026,10-10-2026\rBen Bass,1,1\r"
        self._patch(patch(f"{__name__}.PROJECTED", projected))

        staff = list(self.staff)
        due = {
            "Looking ahead to December (as of 2026-10-17)": (staff, []),
            "Welcome to Cantori, Join!": (["join@example.com"], staff),
            "Welcome back to Cantori, May!": (["may@example.com"], staff),
            "Welcome back to Cantori, Rita!": (["rita@example.com"], staff),
        }
        for day in (16, 17, 18):
            with self.subTest(day=day):
                self.sent.clear()
                self.set_time(real.datetime(2026, 10, day, 13, tzinfo=real.timezone.utc))
                await self.run_function("trigger_looking_ahead")

                expected = due if day == 17 else {}
                self.assertCountEqual([message["subject"] for message in self.sent], expected.keys())
                for message in self.sent:
                    subject = message["subject"]
                    to, cc = expected[subject]
                    self.assert_message(message, subject, to, cc)

    async def test_final_cycle_suppresses_timers_and_forced_posts(self):
        # Two weeks before March 14, both the report and welcomes would normally be due.
        self.set_time(real.datetime(2027, 2, 28, 13, tzinfo=real.timezone.utc))
        board = _roster_board()
        for item in board["items_page"]["items"]:
            item["column_values"].extend(_columns(**{"Jul 1, 2027": "Yes"}))
        self._patch(patch(f"{__name__}._roster_board", return_value=board))

        for _ in range(2):
            await self.run_function("trigger_looking_ahead")
        self.assertEqual(len(self.calls_to(GRAPH)), 0)

        for name in ("looking_ahead_report", "welcome_emails"):
            with self.subTest(name=name):
                graph_calls_before = len(self.calls_to(GRAPH))
                req = func.HttpRequest("POST", f"https://localhost/api/{name}", body=b"")
                response = await self.run_function(f"post_{name}", req=req)
                self.assertIsNotNone(response)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(self.calls_to(GRAPH)), graph_calls_before)


class MemberGreetingTests(EndToEndTestCase):
    def assert_greeting(self, message: dict, first: str, calendar_links: list[str]) -> BeautifulSoup:
        soup = BeautifulSoup(message["body"]["content"], "html.parser")
        self.assertEqual([h.get_text() for h in soup.select("h2")], [f"Dear {first},"])
        self.assertEqual(soup.select("h2 *"), [])
        links = soup.select('a[href="https://cantori.choirgenius.com/calendar/events"]')
        self.assertEqual([link.get_text() for link in links], calendar_links)
        return soup

    async def test_reminder_preserves_literal_first_name(self):
        first = "<i>Sam</i>&Lee&amp;"
        name = f"{first} Singer"
        staff = ("attendance@example.com", "maintainer@example.com")
        self._patch(patch("member_nags.MEMBER_NAG_CC", staff))
        with patch.multiple(
            __name__,
            ROSTER=[(name, "Soprano 1", "Yes", "Yes", "Yes", "Yes")],
            PROJECTED=f"Forecast\r,Rehearsal,Rehearsal\r,10-15-2026,10-22-2026\r{name},1,\r",
            _email=lambda _: "singer@example.com",
        ):
            await self.run_function("trigger_member_nags")

        self.assert_sent(f"{first}, please mark your Cantori attendance", ["singer@example.com"], list(staff))
        soup = self.assert_greeting(self.sent[0], first, ["mark your attendance plans", "in ChoirGenius"])
        self.assertIn("through October 31", soup.get_text())
        self.assertEqual([li.get_text() for li in soup.select_one("ul").select("li")], ["2026-10-22"])

    async def test_welcomes_preserve_literal_first_names(self):
        returning = "<i>Rae</i>&Co&amp;"
        joining = "Jo<b>&Lee</b>&amp;"
        member = f"{returning} Member"
        auditionee = f"{joining} Auditionee"
        addresses = {member: "returning@example.com", auditionee: "joining@example.com"}
        staff = ("attendance@example.com", "maintainer@example.com", "coordinator@example.com")
        self._patch(patch("looking_ahead_report.WELCOME_CC", staff))
        with patch.multiple(
            __name__,
            ROSTER=[
                (member, "Alto 1", "No", "Yes", "Yes", "Yes"),
                (auditionee, "Tenor 1", "", "Yes", "Yes", "Yes"),
            ],
            AUDITIONS=[(auditionee, "2026-27", "Accepted")],
            _email=addresses.__getitem__,
        ):
            req = func.HttpRequest("POST", "https://localhost/api/welcome_emails", body=b"")
            await self.run_function("post_welcome_emails", req=req)

        expected = [
            (returning, f"Welcome back to Cantori, {returning}!", addresses[member]),
            (joining, f"Welcome to Cantori, {joining}!", addresses[auditionee]),
        ]
        self.assertEqual(len(self.sent), 2)
        for message, (first, subject, address) in zip(self.sent, expected, strict=True):
            with self.subTest(first=first):
                self.assert_message(message, subject, [address], list(staff))
                soup = self.assert_greeting(message, first, ["mark your attendance plans"])
                self.assertIn("Our first rehearsal is on Thursday, November 5.", soup.get_text())
                self.assertIn("through December 20", soup.get_text())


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

    async def test_truncated_attendance_row_stops_scheduled_reports(self):
        recipients = ("attendance@example.com", "maintainer@example.com", "sectionleaders@example.com")
        self._patch(patch("attendance_report.ATTENDANCE_EMAILS", recipients))
        self._patch(patch.object(function_app, "ERROR_EMAILS", ("maintainer@example.com",)))
        # June is outside the cycle. Only the second singer's October field is missing.
        actual = "Attendance\r,Rehearsal,Rehearsal\r,06-30-2026,10-08-2026\rBen Bass,1,1\rTess Tenor,1"
        projected = "Forecast\r,Rehearsal\r,10-08-2026\rBen Bass,1\rTess Tenor,1\r"
        with patch.multiple(__name__, ROSTER=ROSTER[:2], PROJECTED=projected):
            with patch(f"{__name__}.ACTUAL", actual + "\r"):
                for _ in range(2):
                    with self.assertRaises(ValueError):
                        await self.run_function("trigger_attendance_report")
                    self.assertEqual(self.sent, [])
                    self.assertEqual(len(self.calls_to(GRAPH)), 0)

            with patch(f"{__name__}.ACTUAL", actual + ",\r"):
                await self.run_function("trigger_attendance_report")
            report = self.assert_sent("Attendance Report for 2026-10-08", list(recipients), [])
            self.assertIn("This Cycle (2026-10-08 to 2026-10-31)", report)
            self.assertEqual(report["Absence details:"], ["Tess Tenor AWOL?"])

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

    async def test_consistency_report_switches_seasons_at_new_york_midnight(self):
        for utc_hour, local_time, concert, candidate in (
            (2, "2027-06-30 22:00:00 EDT", real.date(2027, 6, 30), "June Singer"),
            (4, "2027-07-01 00:00:00 EDT", real.date(2027, 7, 31), "July Singer"),
        ):
            with self.subTest(utc_hour=utc_hour), patch.multiple(
                sys.modules[__name__],
                CYCLES=["Dec 20, 2026", "Jun 30, 2027", "Jul 31, 2027"],
                ROSTER=[("Ben Bass", "Bass 2", "Yes", "Yes", "Yes", "Yes")],
                ACTIVE=[("Ben Bass", "ben@example.com", "Bass 2")],
                AUDITIONS=[
                    ("June Singer", "2026-27", "Accepted"),
                    ("July Singer", "2027-28", "Accepted"),
                ],
                CONCERTS=f"Forecast\r,Concert\r,{concert:%m-%d-%Y}\rBen Bass,1\r",
            ):
                self.set_time(real.datetime(2027, 7, 1, utc_hour, tzinfo=real.timezone.utc))
                self.sent.clear()
                for count in (1, 2):
                    await self.run_function("trigger_consistency_report")
                    self.assertEqual(len(self.sent), count)
                    report = self.assert_message(
                        self.sent[-1],
                        f"ChoirGenius vs Monday.com consistency check failed! (as of {local_time})",
                        [ATTENDANCE, SENDER],
                        [],
                    )
                    self.assertIn(f"On the {concert:%B} roster*, but not 'Active' in CG", report)
                    self.assertEqual(report["Audition status 'Accepted', but not in Roster"], [candidate])

    async def test_repeated_auditions_report_one_voice_mismatch(self):
        recipients = ("attendance@example.com", "maintainer@example.com")
        self._patch(patch("consistency_report.CONSISTENCY_EMAILS", recipients))
        auditions = [("Ben Bass", "2025-26", "Accepted"), ("Ben Bass", "2026-27", "Accepted")]
        self._patch(
            patch.multiple(
                __name__,
                ROSTER=[("Ben Bass", "Bass 2", "Yes", "Yes", "Yes", "Yes")],
                ACTIVE=[("Ben Bass", "ben@example.com", "Tenor 1")],
                CONCERTS="Forecast\r,Concert,Concert\r,10-30-2026,10-31-2026\rBen Bass,1,1\r",
            )
        )

        for order in (auditions, auditions[::-1]):
            with patch(f"{__name__}.AUDITIONS", order):
                for invocation in range(2):
                    with self.subTest(first_season=order[0][1], invocation=invocation):
                        self.sent.clear()
                        await self.run_function("trigger_consistency_report")
                        report = self.assert_sent(
                            "ChoirGenius vs Monday.com consistency check failed! (as of 2026-10-08 22:00:00 EDT)",
                            list(recipients),
                            [],
                        )
                        self.assertEqual(
                            {heading: rows for heading, rows in report.items() if rows},
                            {"Voice part mismatch": ["Monday ChoirGenius", "Ben Bass Bass 2 Tenor 1"]},
                        )

    def _set_consistency_fixture(self, concert_dates: str, ben_status: str = "Yes"):
        recipients = ("attendance@example.com", "maintainer@example.com")
        self._patch(patch("consistency_report.CONSISTENCY_EMAILS", recipients))
        roster = [
            ("Ben Bass", "Bass 2", ben_status, "Yes", "Yes", "Yes"),
            ("Tess Tenor", "Tenor 1", "Partial", "Yes", "Yes", "Yes"),
        ]
        self._patch(
            patch.multiple(
                __name__,
                ROSTER=roster,
                AUDITIONS=[(name, "2026-27", "Accepted") for name, *_ in roster],
                ACTIVE=[(name, _email(name), part) for name, part, *_ in roster],
                CONCERTS=(
                    f"Forecast\r,Concert,Concert\r,{concert_dates}\r"
                    "Ben Bass,1,1\r"
                    "Tess Tenor,1,0\r"
                ),
            )
        )

        return recipients

    async def _assert_clean_consistency_report(self, recipients):
        for _ in range(2):
            await self.run_function("trigger_consistency_report")
            self.assertEqual(self.sent, [])

        req = func.HttpRequest("POST", "https://localhost/api/consistency_report", body=b"")
        response = await self.run_function("post_consistency_report", req=req)
        self.assertIsNotNone(response)
        self.assertEqual(response.status_code, 200)
        report = self.assert_sent(
            "ChoirGenius vs Monday.com consistency check failed! (as of 2026-10-08 22:00:00 EDT)",
            list(recipients),
            [],
        )
        self.assertIn("Concert Attendance Issues", report)
        self.assertIn("Email address mismatch", report)
        self.assertIn("Voice part mismatch", report)
        self.assertFalse(any(report.values()), report)

    async def test_clean_consistency_report_only_sends_on_post(self):
        recipients = self._set_consistency_fixture("10-30-2026,10-31-2026")
        await self._assert_clean_consistency_report(recipients)

    async def test_pre_cycle_concerts_do_not_trigger_consistency_warnings(self):
        recipients = self._set_consistency_fixture("06-29-2026,06-30-2026", ben_status="Maybe")
        await self._assert_clean_consistency_report(recipients)

    async def test_missing_concert_date_stops_scheduled_consistency_report(self):
        self._set_consistency_fixture(",10-31-2026")
        for _ in range(2):
            with self.assertRaises(ValueError):
                await self.run_function("trigger_consistency_report")
            self.assertEqual(self.sent, [])
            self.assertEqual(len(self.calls_to(GRAPH)), 0)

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

    async def test_member_nags_for_concert_day_rehearsal(self):
        staff = ("attendance@example.com", "maintainer@example.com")
        self._patch(patch("member_nags.MEMBER_NAG_CC", staff))
        # December's blank status is unrelated. Missing Alto has no forecast row at all.
        roster = [
            ("Ben Bass", "Bass 2", "Yes", None, "Yes", "Yes"),
            ("Tess Tenor", "Tenor 1", "Partial", None, "Yes", "Yes"),
            ("Sam Soprano", "Soprano 1", "Yes", None, "Yes", "Yes"),
            ("May Be", "Soprano 1", "Maybe", "Yes", "Yes", "Yes"),
            ("Missing Alto", "Alto 1", "Yes", "Yes", "Yes", "Yes"),
        ]
        projected = (
            "Forecast\r,Rehearsal,Rehearsal,Rehearsal\r,10-15-2026,10-22-2026,10-31-2026\r"
            "Ben Bass,0,1,0.5\r"
            "Tess Tenor,,0.5,\r"
            "Sam Soprano,1,,0\r"
            "May Be,1,1,\r"
        )
        self._patch(patch.multiple(__name__, ROSTER=roster, PROJECTED=projected))

        expected = [("Sam", ["2026-10-22"]), ("Tess", ["2026-10-15", "2026-10-31"])]
        for invocation in range(2):
            with self.subTest(invocation=invocation):
                self.sent.clear()
                await self.run_function("trigger_member_nags")
                self.assertEqual(len(self.sent), len(expected))
                for message, (first, dates) in zip(self.sent, expected, strict=True):
                    subject = f"{first}, please mark your Cantori attendance"
                    self.assert_message(message, subject, [f"{first.lower()}@example.com"], list(staff))
                    soup = BeautifulSoup(message["body"]["content"], "html.parser")
                    self.assertEqual([li.get_text() for li in soup.select_one("ul").select("li")], dates)

    async def test_member_nags_ignore_blank_concert_when_rehearsals_are_marked(self):
        roster = [("Ben Bass", "Bass 2", "Yes", None, "Yes", "Yes")]
        projected = "Forecast\r,Rehearsal\r,10-22-2026\rBen Bass,1\r"
        self._patch(patch.multiple(__name__, ROSTER=roster, PROJECTED=projected))
        self._patch(patch("member_nags.MEMBER_NAG_CC", ("attendance@example.com", "maintainer@example.com")))

        await self.run_function("trigger_member_nags")
        self.assertEqual(len(self.sent), 0)

    async def test_member_nags_skip_fully_marked_singers(self):
        projected = (
            "Forecast\r,Rehearsal,Rehearsal,Rehearsal\r,10-08-2026,10-15-2026,10-22-2026\r"
            "Ben Bass,1,1,1\r"
            "Tess Tenor,0.5,0,1\r"
            "Zoë Alto,0,0,0\r"
            "Sam Soprano,1,0.5,0\r"
            "Join Er,1,1,1\r"
            # Only the October Maybe and No singers have unmarked rehearsals.
            "May Be,1,,1\r"
            "Rita Returner,1,1,\r"
        )
        self._patch(patch(f"{__name__}.PROJECTED", projected))

        for _ in range(2):
            await self.run_function("trigger_member_nags")
            self.assertEqual(self.sent, [])

        req = func.HttpRequest("POST", "https://localhost/api/member_nags", body=b"")
        response = await self.run_function("post_member_nags", req=req)
        self.assertIsNotNone(response)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.sent, [])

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


class TimerRedirectTests(EndToEndTestCase):
    redirect = "operator@example.com"
    whitespace = " \t "
    maintainer = "maintainer@example.com"
    attendance_to = ("attendance@example.com", maintainer, "sectionleaders@example.com")
    attendance_staff = ("attendance@example.com", maintainer)
    projected_send = real.datetime(2026, 10, 15, 18, 0, tzinfo=real.timezone.utc)
    consistency_subject = "ChoirGenius vs Monday.com consistency check failed! (as of 2026-10-08 22:00:00 EDT)"
    reminder_send = real.datetime(2026, 10, 13, 13, 30, tzinfo=real.timezone.utc)
    reminders = {
        "Tess, please mark your Cantori attendance": "tess@example.com",
        "Sam, please mark your Cantori attendance": "sam@example.com",
    }
    looking_ahead_to = ("attendance@example.com", maintainer, "coordinator@example.com")
    final_send = real.datetime(2026, 10, 17, 13, 0, tzinfo=real.timezone.utc)
    after_season = real.datetime(2027, 5, 1, 2, 0, tzinfo=real.timezone.utc)
    welcomes = (
        ("Welcome back to Cantori, May!", "may@example.com"),
        ("Welcome back to Cantori, Rita!", "rita@example.com"),
        ("Welcome to Cantori, Join!", "join@example.com"),
    )

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        # Use synthetic staff addresses in both the Graph payloads and redirect annotations.
        self._patch(patch("attendance_report.ATTENDANCE_EMAILS", self.attendance_to))
        self._patch(patch("projected_report.ATTENDANCE_EMAILS", self.attendance_to))
        self._patch(patch("consistency_report.CONSISTENCY_EMAILS", self.attendance_staff))
        self._patch(patch("member_nags.MEMBER_NAG_CC", self.attendance_staff))
        self._patch(patch("looking_ahead_report.LOOKING_AHEAD_EMAILS", self.looking_ahead_to))
        self._patch(patch("looking_ahead_report.WELCOME_CC", self.looking_ahead_to))
        self._patch(patch.object(function_app, "ERROR_EMAILS", (self.maintainer,)))

    async def test_redirect_due_attendance_timer(self):
        self.redirect_emails_to(self.redirect)
        await self.run_function("trigger_attendance_report")
        self.assert_sent(f"[To: {', '.join(self.attendance_to)}] Attendance Report for 2026-10-08", [self.redirect])

    async def test_whitespace_redirect_due_attendance_timer(self):
        self.redirect_emails_to(self.whitespace)
        await self.run_function("trigger_attendance_report")
        self.assert_sent("Attendance Report for 2026-10-08", list(self.attendance_to))

    async def test_redirect_due_projected_attendance_timer(self):
        self.redirect_emails_to(self.redirect)
        self.set_time(self.projected_send)
        await self.run_function("trigger_projected_attendance_report")
        self.assert_sent(f"[To: {', '.join(self.attendance_to)}] Projected attendance for 2026-10-15", [self.redirect])

    async def test_whitespace_redirect_due_projected_attendance_timer(self):
        self.redirect_emails_to(self.whitespace)
        self.set_time(self.projected_send)
        await self.run_function("trigger_projected_attendance_report")
        self.assert_sent("Projected attendance for 2026-10-15", list(self.attendance_to))

    async def test_redirect_consistency_timer(self):
        self.redirect_emails_to(self.redirect)
        await self.run_function("trigger_consistency_report")
        self.assert_sent(f"[To: {', '.join(self.attendance_staff)}] {self.consistency_subject}", [self.redirect])

    async def test_whitespace_redirect_consistency_timer(self):
        self.redirect_emails_to(self.whitespace)
        await self.run_function("trigger_consistency_report")
        self.assert_sent(self.consistency_subject, list(self.attendance_staff))

    def assert_reminders(self, to_by_subject: dict[str, str], cc: list[str]) -> None:
        self.assertCountEqual([message["subject"] for message in self.sent], to_by_subject.keys())
        for message in self.sent:
            subject = message["subject"]
            self.assert_message(message, subject, [to_by_subject[subject]], cc)

    async def test_redirect_member_nags_timer(self):
        self.redirect_emails_to(self.redirect)
        self.set_time(self.reminder_send)
        await self.run_function("trigger_member_nags")

        staff = ", ".join(self.attendance_staff)
        expected = {f"[To: {to}; Cc: {staff}] {subject}": self.redirect for subject, to in self.reminders.items()}
        self.assert_reminders(expected, [])

    async def test_whitespace_redirect_member_nags_timer(self):
        self.redirect_emails_to(self.whitespace)
        self.set_time(self.reminder_send)
        await self.run_function("trigger_member_nags")

        self.assert_reminders(self.reminders, list(self.attendance_staff))

    async def test_redirect_final_looking_ahead_timer(self):
        self.redirect_emails_to(self.redirect)
        self.set_time(self.final_send)
        await self.run_function("trigger_looking_ahead")

        staff = ", ".join(self.looking_ahead_to)
        self.assertEqual(len(self.sent), 4)
        self.assert_message(
            self.sent[0], f"[To: {staff}] Looking ahead to December (as of 2026-10-17)", [self.redirect], []
        )
        for message, (subject, to) in zip(self.sent[1:], self.welcomes, strict=True):
            self.assert_message(message, f"[To: {to}; Cc: {staff}] {subject}", [self.redirect], [])

    async def test_whitespace_redirect_final_looking_ahead_timer(self):
        self.redirect_emails_to(self.whitespace)
        self.set_time(self.final_send)
        await self.run_function("trigger_looking_ahead")

        staff = list(self.looking_ahead_to)
        self.assertEqual(len(self.sent), 4)
        self.assert_message(self.sent[0], "Looking ahead to December (as of 2026-10-17)", staff, [])
        for message, (subject, to) in zip(self.sent[1:], self.welcomes, strict=True):
            self.assert_message(message, subject, [to], staff)

    async def test_forced_looking_ahead_report_after_welcome_date(self):
        self.set_time(self.final_send + real.timedelta(days=1))
        await self.run_function("trigger_looking_ahead")
        self.assertEqual(self.sent, [])

        req = func.HttpRequest("POST", "https://localhost/api/looking_ahead_report", body=b"")
        await self.run_function("post_looking_ahead_report", req=req)
        self.assert_sent("Looking ahead to December (as of 2026-10-18)", list(self.looking_ahead_to), [])
        content = self.sent[0]["body"]["content"]
        self.assertEqual(content.count("The scheduled date for welcome notes was 2026-10-17."), 2)
        self.assertNotIn("emailed a welcome note", content)

    async def test_redirect_out_of_season_error(self):
        self.redirect_emails_to(self.redirect)
        self.set_time(self.after_season)
        await self.run_function("trigger_attendance_report")
        self.assert_sent(f"[To: {self.maintainer}] Error generating report", [self.redirect])

    async def test_whitespace_redirect_out_of_season_error(self):
        self.redirect_emails_to(self.whitespace)
        self.set_time(self.after_season)
        await self.run_function("trigger_attendance_report")
        self.assert_sent("Error generating report", [self.maintainer])


class AttendanceEvidenceCase(EndToEndTestCase):
    staff = ("attendance@example.com", "maintainer@example.com")
    recipients = (*staff, "leaders@example.com")

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._patch(patch("attendance_report.ATTENDANCE_EMAILS", self.recipients))
        self._patch(patch("member_nags.MEMBER_NAG_CC", self.staff))

    def assert_report(self, day: str):
        report = self.assert_sent(f"Attendance Report for {day}", list(self.recipients))
        self.assertIn(f"This Week ({day})", report)
        return report


class ActualAttendanceTests(AttendanceEvidenceCase):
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

    async def test_explicitly_not_cancelled_still_counts(self):
        for title in ("Rehearsal (NOT CANCELLED)", "No changes to Thursday Rehearsal"):
            actual = ACTUAL.replace(",Rehearsal\r", f",{title}\r")
            with self.subTest(title=title), patch(__name__ + ".ACTUAL", actual):
                self.sent.clear()
                await self.run_function("trigger_attendance_report")
                self.assert_report("2026-10-08")

    async def test_cancelled_actual_does_not_reappear_in_projected_risk(self):
        actual = ACTUAL.replace(",Rehearsal\r", ",Rehearsal (canceled)\r")
        with patch(__name__ + ".ACTUAL", actual):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-01")
        # The retreat and one upcoming absence count. The canceled October 8 does not.
        self.assertEqual(report["At risk (3+ projected absences):"][-1], "Zoë Alto 3 2 0")

    async def test_earlier_cancellation_overrides_stale_forecast_only_for_that_date(self):
        for title in (
            "Rehearsal (Cancelled)", "No Thursday Rehearsal", "No 7:30 PM Rehearsal", "No 7:30PM Rehearsal"
        ):
            actual = ACTUAL.replace(",Rehearsal,", f",{title},")
            with self.subTest(title=title), patch(__name__ + ".ACTUAL", actual):
                self.sent.clear()
                await self.run_function("trigger_attendance_report")
                report = self.assert_report("2026-10-08")
                self.assertEqual(report["This Week (2026-10-08)"][-1], "2 2 1")
                self.assertEqual(report["Absence details:"], ["Sam Soprano AWOL?", "Zoë Alto Marked 3rd"])
                self.assertEqual(report["At risk (3+ projected absences):"][-1], "Zoë Alto 4 3 0")
                self.assertNotIn("2nd absence", self.sent[0]["body"]["content"])

        self.sent.clear()
        with patch(__name__ + ".ACTUAL", ACTUAL.replace(",Rehearsal,", ",Meeting,")):
            await self.assert_no_report()

    async def test_earlier_forecast_cancellation_overrides_only_that_date(self):
        forecast = PROJECTED.replace(",Rehearsal,", ",No Thursday Rehearsal,", 1)
        with patch(__name__ + ".PROJECTED", forecast):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-08")
        self.assertEqual(report["Absence details:"], ["Sam Soprano AWOL?", "Zoë Alto Marked 3rd"])
        self.assertEqual(report["At risk (3+ projected absences):"][-1], "Zoë Alto 4 3 0")

    async def test_duplicate_roster_name_does_not_imply_missing_singer(self):
        with patch(__name__ + ".ROSTER", [*ROSTER, ROSTER[0]]):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-08")
        section = "Have attended rehearsal(s) this cycle, yet aren't on the current concert roster:"
        self.assertNotIn("Ben Bass", " ".join(report.get(section, [])))

    async def test_negated_retreat_does_not_increase_absence_totals(self):
        actual = ACTUAL.replace("Fall Retreat, Day 1", "No Fall Retreat")
        with patch(__name__ + ".ACTUAL", actual):
            await self.run_function("trigger_attendance_report")
        report = self.assert_report("2026-10-08")
        self.assertIn("This Cycle (2026-10-01 to 2026-10-31)", report)
        self.assertEqual(report["Absence details:"], ["Sam Soprano AWOL? 2nd", "Zoë Alto Marked"])
        self.assertEqual(report["At risk (3+ projected absences):"], ["Projected Total So Far Late"])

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


class ReminderEvidenceTests(AttendanceEvidenceCase):
    async def test_missing_forecast_row_and_redirection(self):
        with patch(__name__ + ".PROJECTED", PROJECTED.replace("Sam Soprano,1,0,,,\r", "")):
            await self.run_function("trigger_member_nags")
            self.assert_sent(
                "Tess, please mark your Cantori attendance", ["tess@example.com"], list(self.staff)
            )
            self.sent.clear()
            self.redirect_emails_to("operator@example.com")
            req = func.HttpRequest("POST", "https://localhost/api/member_nags", body=b"")
            await self.run_function("post_member_nags", req=req)
            self.assert_sent(
                f"[To: tess@example.com; Cc: {', '.join(self.staff)}] Tess, please mark your Cantori attendance",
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
        self.assert_sent("Ben, please mark your Cantori attendance", ["ben@example.com"], list(self.staff))
        bullets = BeautifulSoup(self.sent[0]["body"]["content"], "html.parser").select_one("ul").select("li")
        self.assertEqual([li.get_text() for li in bullets], ["2026-10-08", "2026-10-17", "2026-10-31"])

    async def test_no_rehearsals_or_no_rows_produces_no_reminders(self):
        for title in (
            "Concert", "Cancelled Rehearsal", "No Rehearsal", "Meeting", "No Thursday Rehearsal", "No Fall Retreat",
            "No 7:30 PM Rehearsal", "No 7:30PM Rehearsal",
        ):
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


class AttendanceSourceTests(AttendanceEvidenceCase):
    async def test_blank_optional_voice_metadata_does_not_change_mail(self):
        await self.run_function("trigger_attendance_report")
        expected = self.assert_report("2026-10-08")
        self.sent.clear()
        board = _roster_board()
        board["items_page"]["items"][-1]["column_values"][0]["text"] = ""
        with patch(__name__ + "._roster_board", return_value=board):
            await self.run_function("trigger_attendance_report")
            self.assertEqual(self.assert_report("2026-10-08"), expected)
            self.sent.clear()
            await self.run_function("trigger_member_nags")
        self.assertEqual(len(self.sent), 2)
        for message, first in zip(self.sent, ("Sam", "Tess"), strict=True):
            self.assert_message(
                message, f"{first}, please mark your Cantori attendance",
                [f"{first.lower()}@example.com"], list(self.staff),
            )

    async def test_invalid_concert_cannot_select_later_cycle_recipients(self):
        with patch.multiple(
            __name__,
            CYCLES=["Oct 30-32, 2026", "Dec 20, 2026"],
            ROSTER=[("May Be", "Soprano 1", "Maybe", "Yes", "Yes")],
            PROJECTED="Forecast\r,Rehearsal\r,10-15-2026\rMay Be,\r",
        ):
            for name in ("trigger_attendance_report", "trigger_member_nags"):
                with self.subTest(name=name):
                    with self.assertRaises(ValueError):
                        await self.run_function(name)
                    self.assertEqual(self.calls_to(CHOIRGENIUS), [])
                    self.assertEqual(self.sent, [])

    def full_board(self):
        extras = [(f"Extra {i}", "Bass 2", "No", "No", "No", "") for i in range(500 - len(ROSTER))]
        with patch(__name__ + ".ROSTER", ROSTER + extras):
            board = _roster_board()
        board["items_page"]["cursor"] = None
        return board

    async def test_confirmed_full_page_is_complete(self):
        board = self.full_board()
        self.assertEqual(board["items_count"], 500)
        with patch(__name__ + "._roster_board", return_value=board):
            await self.run_function("trigger_attendance_report")
        self.assert_report("2026-10-08")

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
        truncated = self.full_board()
        del truncated["items_page"]["cursor"]
        full_unconfirmed = self.full_board()
        del full_unconfirmed["items_count"]
        partial_unconfirmed = _roster_board()
        del partial_unconfirmed["items_count"]
        del partial_unconfirmed["items_page"]["items"][2:]
        for problem, status, board in (
            ("HTTP partial", 206, _roster_board()),
            ("GraphQL errors", 200, _roster_board()),
            ("cursor", 200, paged),
            ("page limit", 200, truncated),
            ("full page without count", 200, full_unconfirmed),
            ("short page without count", 200, partial_unconfirmed),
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
