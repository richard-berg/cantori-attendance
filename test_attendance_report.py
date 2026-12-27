from datetime import date, datetime, timedelta
from unittest import TestCase
from unittest.mock import patch

import pandas
from bs4 import BeautifulSoup

import monday
from attendance_report import generate_attendance_report
from choirgenius import EVENT_WEIGHTS, RETREAT_WEIGHT, ChoirGenius
from consistency_report import generate_consistency_report
from member_nags import generate_member_nags
from projected_report import generate_projected_attendance_report
from report_utils import (
    _wrap_body,
    format_absence_totals,
    format_mismatch_table,
    format_singers_indented,
    format_subtotals_table,
)

SPECIAL_COLOR = """blue" data-extra="test"><i>'red' & green &amp;</i>"""


class SingerNameTests(TestCase):
    name = """Alex & "Sam" <i>O'Neil</i> &amp; Co"""
    address = '"alto &amp; one"@example.com'

    def setUp(self):
        self.singers = pandas.DataFrame([{"Name": self.name, "Email": self.address, "color": "blue"}])

    def assert_singer_link(self, container):
        self.assertEqual([tag.name for tag in container.find_all(True)], ["a"])
        link = container.a
        self.assertEqual(link.get_text(strip=True), self.name)
        self.assertEqual(set(link.attrs), {"href", "style"})
        self.assertEqual(link["href"], f"mailto:{self.address}")
        self.assertIn("color: white;", link["style"])

    def test_indented_list_preserves_literal_name_and_section_style(self):
        soup = BeautifulSoup(format_singers_indented(self.singers), "html.parser")
        self.assert_singer_link(soup.p)
        self.assertIn("background-color: blue;", soup.a["style"])
        self.assertIn("display: inline-block;", soup.a["style"])

    def test_absence_table_preserves_literal_name_and_emphasis(self):
        singers = self.singers.assign(sort_key=1, Absences_total=4, Absences_actual=3, Partials=1)
        soup = BeautifulSoup(format_absence_totals(singers), "html.parser")
        name, projected, actual, late = soup.select("tbody td")
        self.assert_singer_link(name)
        self.assertIn("background-color: blue;", name["style"])
        self.assertIn("font-weight: normal;", name["style"])
        self.assertEqual(len(soup.select("thead br")), 2)
        self.assertEqual(projected.b.get_text(), "4")
        self.assertIn("background-color: #FDFD96;", projected.b["style"])
        self.assertEqual([cell.get_text(strip=True) for cell in (actual, late)], ["3", "1"])

    def test_absence_table_keeps_section_color_inside_style(self):
        singers = self.singers.assign(
            color=SPECIAL_COLOR, sort_key=1, Absences_total=4, Absences_actual=3, Partials=1
        )
        soup = BeautifulSoup(format_absence_totals(singers), "html.parser")
        name, projected, actual, late = soup.select("tbody td")
        self.assertEqual(set(name.attrs), {"style"})
        self.assertIn(f"background-color: {SPECIAL_COLOR};", name["style"])
        self.assert_singer_link(name)
        self.assertEqual(projected.b.get_text(), "4")
        self.assertIn("background-color: #FDFD96;", projected.b["style"])
        self.assertEqual([cell.get_text(strip=True) for cell in (actual, late)], ["3", "1"])

    def test_email_mismatch_keeps_name_literal_without_a_link(self):
        singers = self.singers.assign(cg="both", primary_email="other@example.com")
        soup = BeautifulSoup(format_mismatch_table(singers, "Email", "primary_email"), "html.parser")
        name = soup.select_one("tbody td")
        self.assertIsNone(name.find(True))
        self.assertEqual(name.get_text(strip=True), self.name)


class ReportTableTests(TestCase):
    voice_part = "Alto <i>1</i> & 2 &amp; 3"

    def assert_literal_cell(self, cell, expected):
        self.assertIsNone(cell.find(True))
        self.assertEqual(cell.get_text(), expected)

    def test_email_mismatch_displays_both_addresses_literally(self):
        monday_email = '"<b>one</b> & &amp;"@example.com'
        cg_email = '"<i>two</i> & &#38;"@example.com'
        singers = pandas.DataFrame(
            [{"Name": "Alex", "cg": "both", "Email": monday_email, "primary_email": cg_email}]
        )

        soup = BeautifulSoup(format_mismatch_table(singers, "Email", "primary_email"), "html.parser")
        name, monday_cell, cg_cell = soup.select("tbody td")
        self.assert_literal_cell(name, "Alex")
        self.assert_literal_cell(monday_cell, monday_email)
        self.assert_literal_cell(cg_cell, cg_email)

    def test_voice_mismatch_keeps_one_linked_row_for_repeated_literal_differences(self):
        other_part = "Alto <i>1</i> & 2 & 3"
        singers = pandas.DataFrame(
            {
                "Name": "Alex",
                "Email": "alex@example.com",
                "cg": "both",
                "Voice Part": self.voice_part,
                "voice_part": [other_part, other_part, self.voice_part],
            }
        )

        soup = BeautifulSoup(format_mismatch_table(singers, "Voice Part", "voice_part"), "html.parser")
        name, monday_cell, cg_cell = soup.select("tbody td")
        self.assertEqual(name.a["href"], "mailto:alex@example.com")
        self.assertEqual(name.a.get_text(), "Alex")
        self.assert_literal_cell(monday_cell, self.voice_part)
        self.assert_literal_cell(cg_cell, other_part)

    def test_subtotal_preserves_literal_voice_label_color_and_counts(self):
        singers = pandas.DataFrame({"Voice Part": [self.voice_part] * 2, "sort_key": 1, "color": "blue"})
        indicators = {"At<br>Risk": pandas.Series([True, False])}

        soup = BeautifulSoup(format_subtotals_table(singers, indicators), "html.parser")
        label, count = soup.select("tbody td")
        self.assert_literal_cell(label, self.voice_part)
        self.assertIn("background-color: blue;", label["style"])
        self.assertIn("text-align: center;", count["style"])
        self.assertEqual(count.get_text(), "1")
        self.assertEqual(soup.select_one("tfoot td").get_text(), "1")
        self.assertEqual(len(soup.select("thead th br")), 1)

    def test_subtotal_keeps_section_color_inside_style(self):
        singers = pandas.DataFrame(
            {"Voice Part": [self.voice_part] * 2, "sort_key": 1, "color": SPECIAL_COLOR}
        )
        indicators = {"Present": pandas.Series([True, True])}

        soup = BeautifulSoup(format_subtotals_table(singers, indicators), "html.parser")
        label, count = soup.select("tbody td")
        self.assertEqual(set(label.attrs), {"style"})
        self.assertIn(f"background-color: {SPECIAL_COLOR};", label["style"])
        self.assert_literal_cell(label, self.voice_part)
        self.assertEqual(count.get_text(), "2")
        self.assertEqual(soup.select_one("tfoot td").get_text(), "2")


class ReportFooterTests(TestCase):
    def test_data_source_links_follow_roster_board(self):
        for board_id in (monday.ROSTER_BOARD_ID, "123456789"):
            with self.subTest(board_id=board_id), patch.object(monday, "ROSTER_BOARD_ID", board_id):
                soup = BeautifulSoup(_wrap_body("<p>Test report</p>"), "html.parser")
                urls = [
                    "https://cantori.choirgenius.com/accounts/manage",
                    "https://cantori.choirgenius.com/report/attendance_grid_report",
                    "https://cantori.choirgenius.com/report/attendance_grid_forecast_report",
                    f"https://cantorinewyork.monday.com/boards/{board_id}",
                    "https://cantorinewyork.monday.com/boards/3767283316/views/111015403",
                ]
                self.assertCountEqual(
                    [(link["href"], link.get_text(strip=True)) for link in soup.select("li a")],
                    [(url, url) for url in urls],
                )


class ConcertDayRehearsalTests(TestCase):
    def setUp(self):
        self.recipients = ("attendance@example.com", "director@example.com", "leaders@example.com")
        self.enterContext(patch("attendance_report.ATTENDANCE_EMAILS", self.recipients))
        self.enterContext(patch("projected_report.ATTENDANCE_EMAILS", self.recipients))

        self.previous = date(2026, 10, 24)
        self.concert = date(2026, 10, 31)  # Saturday, so the Thursday schedule doesn't apply
        names = ["Alex", "Blair", "Casey", "Drew", "Ellis"]
        self.roster = pandas.DataFrame(
            {
                "Name": names,
                # Alex is partial for the concert, Casey for the rehearsal.
                self.concert: ["Partial", "Yes", "Yes", "Yes", "No"],
                "Voice Part": ["Soprano", "Soprano", "Alto", "Alto", "Alto"],
                "sort_key": [1, 1, 2, 2, 2],
                "color": ["red", "red", "blue", "blue", "blue"],
                "Email": [f"{name}@example.com" for name in names],
                "Chorus Emails": ["Yes", "Yes", "Yes", "Yes", "No"],
            }
        )
        self.projected = pandas.DataFrame(
            {
                "Name": names,
                self.previous: [1, 0, 1, 1, 1],
                self.concert: pandas.array([1, 0, 0.5, None, 1], dtype="Float64"),
            }
        )
        # Alex confirmed but missed rehearsal. Drew attended without marking plans.
        self.actual = pandas.DataFrame(
            {"Name": names, self.previous: [1, 0, 1, 1, 1], self.concert: [0, 0, 0.5, 1, 1]}
        )
        self.actual.attrs[EVENT_WEIGHTS] = {self.previous: RETREAT_WEIGHT}

    def test_projected_rehearsal_on_concert_day(self):
        args = (self.projected, self.roster, self.concert, self.concert)
        email, due = generate_projected_attendance_report(*args)
        self.assertTrue(due)
        self.assertEqual(generate_projected_attendance_report(*args), (email, due))
        self.assertEqual((email.to, email.cc), (self.recipients, ()))
        soup = BeautifulSoup(email.body, "html.parser")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in soup.select("tbody tr, tfoot tr")],
            ["Soprano 1 1 0", "Alto 1 0 1", "2 1 1"],
        )
        self.assertEqual(
            {h.get_text(): h.find_next("p").get_text(strip=True) for h in soup.find_all("h2")},
            {
                "Singers who are marked absent:": "Blair",
                "Singers who are marked partial:": "Casey",
                "Singers who haven't marked their plans in ChoirGenius:": "Drew",
            },
        )
        self.assertNotIn("Ellis", email.body)

    def test_missing_forecast_row_is_not_an_unmarked_plan(self):
        self.roster.loc[len(self.roster)] = {
            "Name": "Missing Tenor",
            self.concert: "Yes",
            "Voice Part": "Tenor",
            "sort_key": 3,
            "color": "green",
            "Email": "tenor@example.com",
            "Chorus Emails": "Yes",
        }
        rehearsal = self.concert - timedelta(days=2)
        self.projected[rehearsal] = pandas.array([None, 0.5, 0, 1, None], dtype="Float64")

        for today in (rehearsal - timedelta(days=1), rehearsal):
            with self.subTest(today=today):
                args = (self.projected, self.roster, today, self.concert)
                email, due = generate_projected_attendance_report(*args)
                self.assertEqual(generate_projected_attendance_report(*args), (email, due))
                self.assertEqual(due, today == rehearsal)
                self.assertEqual(email.subject, f"Projected attendance for {rehearsal}")
                self.assertEqual((email.to, email.cc), (self.recipients, ()))
                soup = BeautifulSoup(email.body, "html.parser")
                self.assertEqual(
                    [row.get_text(" ", strip=True) for row in soup.select("tbody tr, tfoot tr")],
                    ["Soprano 1 0 1", "Alto 1 1 0", "Tenor 0 0 0", "2 1 1"],
                )
                self.assertEqual(
                    {h.get_text(): h.find_next("p").get_text(strip=True) for h in soup.find_all("h2")},
                    {
                        "Singers who are marked absent:": "Casey",
                        "Singers who are marked partial:": "Blair",
                        "Singers who haven't marked their plans in ChoirGenius:": "Alex",
                    },
                )

    def test_actual_rehearsal_on_concert_day(self):
        args = (self.actual, self.projected, self.roster, self.concert, self.previous, self.concert)
        email, due = generate_attendance_report(*args)
        self.assertTrue(due)
        self.assertEqual(generate_attendance_report(*args), (email, due))
        self.assertEqual((email.to, email.cc), (self.recipients, ()))
        soup = BeautifulSoup(email.body, "html.parser")
        weekly = soup.find("h1", string=f"This Week ({self.concert})").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in weekly.select("tbody tr, tfoot tr")],
            ["Soprano 0 2 0", "Alto 2 0 1", "2 2 1"],
        )
        details = soup.find("h2", string="Absence details:").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in details.select("tbody tr")],
            ["Alex AWOL?", "Blair Marked 3rd"],
        )
        late = soup.find("h2", string="Singers who were late:")
        self.assertEqual(late.find_next("p").get_text(strip=True), "Casey")
        cycle = soup.find("h1", string=f"This Cycle ({self.previous} to {self.concert})").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in cycle.select("tbody tr, tfoot tr")],
            ["Soprano 2 1", "Alto 2 0", "4 1"],
        )

    def test_concert_day_rehearsal_still_upcoming(self):
        today = date(2026, 10, 30)
        forecast_args = (self.projected, self.roster, today, self.concert)
        forecast, forecast_due = generate_projected_attendance_report(*forecast_args)
        self.assertFalse(forecast_due)
        self.assertEqual(generate_projected_attendance_report(*forecast_args), (forecast, forecast_due))
        self.assertEqual((forecast.to, forecast.cc), (self.recipients, ()))
        self.assertEqual(forecast.subject, f"Projected attendance for {self.concert}")

        actual = self.actual.drop(columns=[self.concert])
        args = (actual, self.projected, self.roster, today, self.previous, self.concert)
        email, due = generate_attendance_report(*args)
        self.assertFalse(due)
        self.assertEqual(generate_attendance_report(*args), (email, due))
        self.assertEqual((email.to, email.cc), (self.recipients, ()))
        self.assertEqual(email.subject, f"Attendance Report for {self.previous}")
        soup = BeautifulSoup(email.body, "html.parser")
        risk = soup.find("h2", string="At risk (3+ projected absences):").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in risk.select("tbody tr")], ["Blair 3 2 0"]
        )


class AbsenceChecklistTests(TestCase):
    def _report(self, records):
        """Each singer has six completed rehearsals followed by one future rehearsal."""
        cycle_to = date(2026, 10, 31)
        past = [date(2026, 9, 3) + timedelta(weeks=i) for i in range(6)]
        future = date(2026, 10, 15)
        projected = pandas.DataFrame(records, columns=["Name", *past, future])
        actual = projected.drop(columns=[future])
        roster = pandas.DataFrame(
            {
                "Name": actual["Name"],
                cycle_to: "Yes",
                "Voice Part": "Soprano",
                "sort_key": 1,
                "color": "red",
                "Email": [f"{name}@example.com" for name in actual["Name"]],
                "Chorus Emails": "Yes",
            }
        )

        recipients = ("attendance@example.com",)
        args = (actual, projected, roster, past[-1], past[0], cycle_to)
        with patch("attendance_report.ATTENDANCE_EMAILS", recipients):
            email, due = generate_attendance_report(*args)
            self.assertTrue(due)
            self.assertEqual((email.to, email.cc), (recipients, ()))
            self.assertEqual(generate_attendance_report(*args), (email, due))

        soup = BeautifulSoup(email.body, "html.parser")
        details = soup.find("h2", string="Absence details:").find_next("table")
        rows = [row.get_text(" ", strip=True) for row in details.select("tbody tr")]
        checklist = [li.get_text(" ", strip=True) for li in details.find_next("ul").find_all("li")]
        actions = [item for item in checklist if " absence :" in item]
        return soup, rows, actions

    def test_fifth_and_sixth_absences_share_one_checklist_action(self):
        fifth = ("Fifth", 1, 0, 0, 0, 0, 0, 1)
        sixth = ("Sixth", 0, 0, 0, 0, 0, 0, 1)
        for records, expected in (
            ([fifth, sixth], ["Fifth Marked 5th", "Sixth Marked 6th"]),
            ([fifth], ["Fifth Marked 5th"]),
            ([sixth], ["Sixth Marked 6th"]),
        ):
            with self.subTest(details=expected):
                _, rows, actions = self._report(records)
                self.assertEqual(rows, expected)
                self.assertEqual(
                    actions, ["5th+ absence : Janara removes them from this cycle (no exceptions)."]
                )

    def test_projected_fifth_absence_keeps_fourth_absence_action(self):
        soup, rows, actions = self._report([("Projected", 1, 1, 0, 0, 0, 0, 0)])
        risk = soup.find("h2", string="At risk (3+ projected absences):").find_next("table")
        self.assertEqual(risk.select_one("tbody tr").get_text(" ", strip=True), "Projected 5 4 0")
        self.assertEqual(rows, ["Projected Marked 4th"])
        self.assertEqual(
            actions, ["4th absence : Mark checks their preparedness; they may be asked to withdraw."]
        )


class PartialAttendanceTests(TestCase):
    def test_csv_parses_partial_and_missing_attendance(self):
        rehearsal = date(2026, 9, 24)
        csv = "heading\rheading\r,09-24-2026\rPartial Singer,0.5\rFull Singer,1\rUnmarked Singer,\r"

        attendance = ChoirGenius._parse_csv_export(None, csv)

        self.assertEqual(attendance.loc[0, rehearsal], 0.5)
        self.assertEqual(attendance.loc[1, rehearsal], 1)
        self.assertTrue(pandas.isna(attendance.loc[2, rehearsal]))

    def test_actual_partial_counts_as_present_but_not_absent(self):
        cycle_to = date(2026, 10, 31)
        past = [date(2026, 9, 3), date(2026, 9, 17), date(2026, 9, 24)]
        future_partial = date(2026, 9, 30)
        future_absent = date(2026, 10, 7)
        roster = pandas.DataFrame(
            {
                "Name": ["Partial Singer", "Full Singer"],
                cycle_to: ["Yes", "Yes"],
                "Voice Part": ["Soprano", "Alto"],
                "sort_key": [1, 2],
                "color": ["red", "blue"],
                "Email": ["partial@example.com", "full@example.com"],
                "Chorus Emails": ["Yes", "Yes"],
            }
        )
        actual = pandas.DataFrame(
            {
                "Name": ["Partial Singer", "Full Singer"],
                past[0]: [0, 1],
                past[1]: [0, 1],
                past[2]: [0.5, 1],
            }
        )
        projected = pandas.DataFrame(
            {
                "Name": ["Partial Singer", "Full Singer"],
                past[0]: [0, 1],
                past[1]: [0, 1],
                past[2]: [0.5, 1],
                future_partial: [0.5, 1],
                future_absent: [0, 1],
            }
        )

        email, _ = generate_attendance_report(actual, projected, roster, past[-1], past[0], cycle_to)
        soup = BeautifulSoup(email.body, "html.parser")
        this_week = soup.find("h1", string=lambda text: text and text.startswith("This Week"))
        weekly_rows = [
            row.get_text(" ", strip=True) for row in this_week.find_next("table").select("tbody tr")
        ]
        absence_totals = soup.find("h2", string="At risk (3+ projected absences):").find_next("table")

        self.assertEqual(actual.loc[0, "Attended"], 1)
        self.assertEqual(actual.loc[0, "Absences"], 2)
        self.assertEqual(actual.loc[0, "Partials"], 1)
        self.assertEqual(
            [th.get_text(strip=True) for th in this_week.find_next("table").select("thead th")],
            ["", "Present", "Absent", "Late"],
        )
        self.assertIn("Soprano 1 0 1", weekly_rows)
        self.assertIn("Alto 1 0 0", weekly_rows)
        self.assertIn("Late", absence_totals.get_text(" ", strip=True))
        self.assertEqual(
            [th.get_text(" ", strip=True) for th in absence_totals.select("thead th")],
            ["", "Projected Total", "So Far", "Late"],
        )
        self.assertEqual(
            absence_totals.select_one("tbody tr").get_text(" ", strip=True),
            "Partial Singer 3 2 1",
        )
        this_cycle_heading = next(h for h in soup.find_all("h2") if "said they'll participate" in h.get_text())
        self.assertEqual(
            [th.get_text(" ", strip=True) for th in this_cycle_heading.find_next("table").select("thead th")],
            ["", "October Roster", "At Risk"],
        )
        this_cycle_rows = [
            row.get_text(" ", strip=True) for row in this_cycle_heading.find_next("table").select("tbody tr")
        ]
        self.assertEqual(this_cycle_rows, ["Soprano 1 1", "Alto 1 0"])
        self.assertNotIn("Full Singer", absence_totals.get_text(" ", strip=True))
        self.assertNotIn(
            "Partial Singer", soup.find("h2", string="Absence details:").find_next("table").get_text()
        )
        partial_details = soup.find("h2", string="Singers who were late:")
        self.assertIsNotNone(partial_details)
        self.assertEqual(partial_details.find_next("p").get_text(" ", strip=True), "Partial Singer")
        self.assertNotIn("Full Singer", partial_details.find_next("p").get_text())
        self.assertTrue(partial_details.find_next("h1").get_text(" ", strip=True).startswith("This Cycle"))
        self.assertNotIn("Next Rehearsal", email.body)
        self.assertNotIn('still listed as "maybe"', email.body)
        self.assertNotIn("please confirm their intentions", email.body)
        self.assertNotIn("Looking Ahead", email.body)

        roster_with_maybe = roster.copy()
        roster_with_maybe.loc[1, cycle_to] = "Maybe"
        maybe_email, _ = generate_attendance_report(
            actual.copy(), projected.copy(), roster_with_maybe, past[-1], past[0], cycle_to
        )
        maybe_soup = BeautifulSoup(maybe_email.body, "html.parser")
        maybe_heading = next(
            (
                heading
                for heading in maybe_soup.find_all("h2")
                if 'still listed as "maybe"' in heading.get_text()
            ),
            None,
        )
        self.assertIsNotNone(maybe_heading)
        self.assertIn("Full Singer", maybe_heading.find_next("p").get_text())
        self.assertIn("please confirm their intentions", maybe_email.body)

    def test_at_risk_threshold_and_section_sort(self):
        cycle_to = date(2026, 10, 31)
        past = [date(2026, 9, 3), date(2026, 9, 10), date(2026, 9, 17), date(2026, 9, 24)]
        future = [date(2026, 10, 1), date(2026, 10, 8)]
        names = ["Zed Alto", "Amy Soprano", "Bob Soprano", "Future Risk", "Future Only"]
        roster = pandas.DataFrame(
            {
                "Name": names,
                cycle_to: ["Yes"] * 5,
                "Voice Part": ["Alto", "Soprano", "Soprano", "Alto", "Alto"],
                "sort_key": [2, 1, 1, 2, 2],
                "color": ["blue", "red", "red", "blue", "blue"],
                "Email": [f"{n}@example.com" for n in range(5)],
                "Chorus Emails": ["Yes"] * 5,
            }
        )
        actual = pandas.DataFrame(
            {
                "Name": names,
                past[0]: [0, 0, 0, 0, 1],
                past[1]: [0, 0, 0, 1, 1],
                past[2]: [0, 1, 0, 1, 1],
                past[3]: [0, 1, 1, 1, 1],
            }
        )
        projected = actual.copy()
        projected[future[0]] = [1, 1, 1, 0, 0]
        projected[future[1]] = [1, 1, 1, 0, 0]

        email, _ = generate_attendance_report(actual, projected, roster, past[-1], past[0], cycle_to)
        soup = BeautifulSoup(email.body, "html.parser")
        rows = [
            row.get_text(" ", strip=True)
            for row in soup.find("h2", string="At risk (3+ projected absences):")
            .find_next("table")
            .select("tbody tr")
        ]
        this_cycle_heading = next(h for h in soup.find_all("h2") if "said they'll participate" in h.get_text())
        this_cycle_rows = [
            row.get_text(" ", strip=True) for row in this_cycle_heading.find_next("table").select("tbody tr")
        ]

        # projected_total >= 3 only; "Amy Soprano" (2 so far) and "Future Only" (2 projected) are omitted
        self.assertEqual(rows, ["Bob Soprano 3 3 0", "Future Risk 3 1 0", "Zed Alto 4 4 0"])
        at_risk_rows = soup.find("h2", string="At risk (3+ projected absences):").find_next("table").select("tbody tr")
        projected_cells = [row.find_all("td")[1] for row in at_risk_rows]
        self.assertEqual(projected_cells[0].b.get_text(), "3")
        self.assertNotIn("#FDFD96", str(projected_cells[0]))
        self.assertIn("#FDFD96", str(projected_cells[2].b))
        self.assertIsNone(at_risk_rows[0].find_all("td")[2].b)
        self.assertEqual(this_cycle_rows, ["Soprano 2 1", "Alto 3 2"])
        self.assertIsNone(next((h for h in soup.find_all("h2") if "Thresholds" in h.get_text()), None))

        absence_details = soup.find("h2", string="Absence details:").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in absence_details.select("tbody tr")],
            ["Zed Alto Marked 4th"],
        )
        self.assertIn("background-color: blue", str(absence_details.find("td")))
        self.assertIn("#FDFD96", str(absence_details.find("b", string="4th")))
        checklist = [li.get_text(" ", strip=True) for li in absence_details.find_next("ul").find_all("li")]
        self.assertEqual(len(checklist), 3)
        self.assertTrue(checklist[0].startswith("Stephen/Attendance : confirm"))
        self.assertEqual(checklist[1], "Janara : then fix tonight's attendance in ChoirGenius.")
        self.assertTrue(checklist[2].startswith("4th absence : Mark checks their preparedness"))

    def test_absence_details_numbers_absences_and_explains_thresholds(self):
        cycle_to = date(2026, 10, 31)
        past = [date(2026, 9, 3), date(2026, 9, 12)]
        names = ["Jumper", "Steady", "Second"]
        roster = pandas.DataFrame(
            {
                "Name": names,
                cycle_to: ["Yes"] * 3,
                "Voice Part": ["Soprano"] * 3,
                "sort_key": [1] * 3,
                "color": ["red"] * 3,
                "Email": [f"{n}@example.com" for n in range(3)],
                "Chorus Emails": ["Yes"] * 3,
            }
        )
        actual = pandas.DataFrame({"Name": names, past[0]: [0, 0, 1], past[1]: [0, 1, 0]})
        actual.attrs[EVENT_WEIGHTS] = {past[1]: RETREAT_WEIGHT}
        projected = actual.copy()
        projected.loc[2, past[1]] = float("nan")

        email, _ = generate_attendance_report(
            actual.copy(), projected.copy(), roster, past[-1], past[0], cycle_to
        )
        soup = BeautifulSoup(email.body, "html.parser")
        absence_details = soup.find("h2", string="Absence details:").find_next("table")
        checklist = absence_details.find_next("ul").get_text(" ", strip=True)

        # Jumper goes 1 -> 3 at the retreat; Second goes 0 -> 2 without telling us; Steady attended
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in absence_details.select("tbody tr")],
            ["Jumper Marked 3rd", "Second AWOL? 2nd"],
        )
        self.assertIsNotNone(absence_details.find("b", string="3rd"))
        self.assertIsNone(absence_details.find("b", string="2nd"))
        self.assertIn("Follow up with AWOL singers.", checklist)
        self.assertIn("2nd absence : Section Leaders check in verbally", checklist)
        self.assertIn("3rd absence : Section Leaders email", checklist)
        self.assertNotIn("Mark", checklist)

        quiet_email, _ = generate_attendance_report(
            actual[["Name", past[0]]].copy(), projected[["Name", past[0]]].copy(), roster, past[0], past[0], cycle_to
        )
        quiet_soup = BeautifulSoup(quiet_email.body, "html.parser")
        quiet_details = quiet_soup.find("h2", string="Absence details:").find_next("table")
        self.assertEqual(
            [row.get_text(" ", strip=True) for row in quiet_details.select("tbody tr")],
            ["Jumper Marked", "Steady Marked"],
        )
        self.assertNotIn("check in verbally", quiet_email.body)
        self.assertNotIn("Follow up with AWOL", quiet_email.body)

    def test_projected_partial_is_confirmed(self):
        rehearsal = date(2026, 9, 25)
        cycle_to = date(2026, 10, 31)
        roster = pandas.DataFrame(
            {
                "Name": ["Partial Singer"],
                cycle_to: ["Yes"],
                "Voice Part": ["Soprano"],
                "sort_key": [1],
                "color": ["red"],
                "Email": ["partial@example.com"],
            }
        )
        projected = pandas.DataFrame({"Name": ["Partial Singer"], rehearsal: [0.5]})

        email, _ = generate_projected_attendance_report(projected, roster, rehearsal, cycle_to)
        soup = BeautifulSoup(email.body, "html.parser")
        row = soup.select_one("tbody tr")

        self.assertEqual(row.get_text(" ", strip=True), "Soprano 1 0 0")
        self.assertIn(
            "Partial Singer",
            soup.find("h2", string="Singers who are marked partial:").find_next("p").get_text(),
        )

    def test_csv_parses_retreat_weights(self):
        csv = (
            "\nwhole_name,429,402\r"
            ',Thursday Rehearsal,"Fall Retreat, Day 1"\r'
            ",10-15-2026,10-17-2026\r"
            "Some Singer,1,0\r"
        )

        attendance = ChoirGenius._parse_csv_export(None, csv)

        self.assertEqual(
            attendance.attrs[EVENT_WEIGHTS], {date(2026, 10, 15): 1, date(2026, 10, 17): RETREAT_WEIGHT}
        )

    def test_retreat_counts_as_two_absences_and_partial_as_one(self):
        cycle_to = date(2026, 10, 31)
        rehearsal, retreat, future_retreat = date(2026, 10, 15), date(2026, 10, 17), date(2026, 10, 24)
        names = ["Absent Singer", "Partial Singer", "Full Singer"]
        weights = {rehearsal: 1, retreat: RETREAT_WEIGHT, future_retreat: RETREAT_WEIGHT}
        roster = pandas.DataFrame(
            {
                "Name": names,
                cycle_to: ["Yes"] * 3,
                "Voice Part": ["Soprano", "Alto", "Tenor"],
                "sort_key": [1, 2, 3],
                "color": ["red", "blue", "green"],
                "Email": ["a@example.com", "p@example.com", "f@example.com"],
                "Chorus Emails": ["Yes"] * 3,
            }
        )
        actual = pandas.DataFrame({"Name": names, rehearsal: [1, 0.5, 1], retreat: [0, 0.5, 1]})
        actual.attrs[EVENT_WEIGHTS] = weights
        projected = pandas.DataFrame(
            {"Name": names, rehearsal: [1, 1, 1], retreat: [0, 0.5, 1], future_retreat: [0.5, 0, 1]}
        )
        projected.attrs[EVENT_WEIGHTS] = weights

        generate_attendance_report(actual, projected, roster, retreat, date(2026, 9, 1), cycle_to)

        self.assertEqual(actual.Absences.to_list(), [2, 1, 0])
        self.assertEqual(actual.Partials.to_list(), [0, 2, 0])
        self.assertEqual(projected.Absences.to_list(), [1, 2, 0])

    def test_projected_partial_concert_counts_as_singing(self):
        concert = date(2026, 10, 31)
        roster = pandas.DataFrame(
            {
                "Name": ["Partial Singer"],
                concert: ["Maybe"],
                "Voice Part": ["Soprano"],
                "sort_key": [1],
                "color": ["red"],
                "Email": ["partial@example.com"],
                "EMAIL": ["partial@example.com"],
            }
        )
        candidates = pandas.DataFrame(
            {"Name": ["Partial Singer"], "Group": ["2026-27"], "RESULT": ["Accepted"]}
        )
        active = pandas.DataFrame(
            {
                "whole_name": ["Partial Singer"],
                "primary_email": ["partial@example.com"],
                "voice_part": ["Soprano"],
            }
        )
        projected = pandas.DataFrame({"Name": ["Partial Singer"], concert: [0.5]})

        email, worth_sending = generate_consistency_report(
            roster, candidates, active, projected, "2026-27", concert, datetime(2026, 9, 24)
        )

        self.assertEqual(projected.loc[0, "Concerts_Marked_Singing"], 1)
        self.assertTrue(worth_sending)
        self.assertIn("Partial Singer", email.body)


class ConcertConsistencyTests(TestCase):
    def setUp(self):
        self.recipients = ("attendance@example.com", "director@example.com")
        self.enterContext(patch("consistency_report.CONSISTENCY_EMAILS", self.recipients))

        cycle_to = date(2026, 10, 31)
        names = ["Alex", "Blair", "Casey", "Drew"]
        emails = [f"{name}@example.com" for name in names]
        roster = pandas.DataFrame(
            {
                "Name": names,
                cycle_to: ["Yes", "Partial", "Maybe", "No"],
                "Voice Part": "Soprano",
                "sort_key": 1,
                "color": "red",
                "Email": emails,
            }
        )
        candidates = pandas.DataFrame(
            {"Name": names, "EMAIL": emails, "Group": "2026-27", "RESULT": "Accepted"}
        )
        self.active = pandas.DataFrame(
            {"whole_name": names, "primary_email": emails, "voice_part": "Soprano"}
        )
        self.projected = pandas.DataFrame({"Name": names})
        self.args = (roster, candidates, self.active, self.projected, "2026-27", cycle_to, datetime(2026, 9, 24))

    def assert_no_concert_issues(self, soup):
        section = soup.find("h1", string="Concert Attendance Issues").parent
        self.assertEqual([p.get_text(strip=True) for p in section.select("h2 + p")], ["None"] * 4)

    def test_no_concert_dates_on_repeated_reports(self):
        for invocation in range(2):
            with self.subTest(invocation=invocation):
                email, worth_sending = generate_consistency_report(*self.args)

                self.assertFalse(worth_sending)
                self.assert_no_concert_issues(BeautifulSoup(email.body, "html.parser"))

    def test_partial_roster_warning_requires_all_present_or_all_absent(self):
        for first, second, expect_warning in (
            (1, None, False),
            (0.5, None, False),
            (0, None, False),
            (None, None, False),
            (1, 0, False),
            (1, 1, True),
            (1, 0.5, True),
            (0, 0, True),
        ):
            self.projected[date(2026, 10, 30)] = pandas.array([1, first, None, 0], dtype="Float64")
            self.projected[date(2026, 10, 31)] = pandas.array([1, second, None, 0], dtype="Float64")
            for invocation in range(2):
                with self.subTest(marks=(first, second), invocation=invocation):
                    email, worth_sending = generate_consistency_report(*self.args)

                    soup = BeautifulSoup(email.body, "html.parser")
                    heading = soup.find(
                        "h2", string="Roster status is 'Partial', but marked something else for October concerts"
                    )
                    self.assertEqual(
                        heading.find_next_sibling("p").get_text(strip=True),
                        "Blair" if expect_warning else "None",
                    )
                    self.assertEqual(worth_sending, expect_warning)
                    self.assertEqual(email.to, self.recipients)
                    self.assertEqual(email.cc, ())

    def test_voice_mismatch_without_concert_dates(self):
        self.active.loc[0, "voice_part"] = "Alto"

        email, worth_sending = generate_consistency_report(*self.args)

        self.assertTrue(worth_sending)
        self.assertEqual(email.to, self.recipients)
        self.assertEqual(email.cc, ())
        soup = BeautifulSoup(email.body, "html.parser")
        self.assert_no_concert_issues(soup)
        table = soup.find("h2", string="Voice part mismatch").find_next("table")
        self.assertEqual(table.find("tbody").get_text(" ", strip=True), "Alex Soprano Alto")

    def test_same_name_keeps_distinct_mismatch_values_and_contact_links(self):
        roster, candidates, active, *rest = self.args
        roster = pandas.concat([roster, roster.iloc[:1].assign(Email="other@example.com")])
        candidates = pandas.concat([candidates, candidates.iloc[:1].assign(Group="2025-26")])
        active.loc[0, "voice_part"] = "Alto"
        active = pandas.concat([active, active.iloc[:1].assign(voice_part="Tenor")])

        email, worth_sending = generate_consistency_report(roster, candidates, active, *rest)

        self.assertTrue(worth_sending)
        self.assertEqual(email.to, self.recipients)
        self.assertEqual(email.cc, ())
        soup = BeautifulSoup(email.body, "html.parser")
        addresses = soup.find("h2", string="Email address mismatch").find_next("tbody")
        self.assertEqual(addresses.get_text(" ", strip=True), "Alex other@example.com Alex@example.com")
        voices = soup.find("h2", string="Voice part mismatch").find_next("tbody")
        self.assertCountEqual(
            [(row.a["href"], row.get_text(" ", strip=True)) for row in voices.find_all("tr")],
            [
                (f"mailto:{address}", f"Alex Soprano {part}")
                for address in ("Alex@example.com", "other@example.com")
                for part in ("Alto", "Tenor")
            ],
        )

    def test_only_current_acceptance_flags_an_auditionee_missing_from_roster(self):
        roster, _, *rest = self.args
        for result in ("Declined", "Accepted"):
            candidates = pandas.DataFrame(
                {
                    "Name": "New Singer",
                    "EMAIL": "new@example.com",
                    "Group": ["2025-26", "2026-27"],
                    "RESULT": ["Accepted", result],
                }
            )
            for order in (candidates, candidates.iloc[::-1]):
                with self.subTest(result=result, first_season=order.iloc[0].Group):
                    email, worth_sending = generate_consistency_report(roster, order, *rest)

                    self.assertEqual(worth_sending, result == "Accepted")
                    self.assertEqual(email.to, self.recipients)
                    self.assertEqual(email.cc, ())
                    soup = BeautifulSoup(email.body, "html.parser")
                    heading = soup.find("h2", string="Audition status 'Accepted', but not in Roster")
                    self.assertEqual(
                        heading.find_next_sibling("p").get_text(strip=True),
                        "New Singer" if result == "Accepted" else "None",
                    )


class AttendanceEvidenceTests(TestCase):
    first = date(2026, 10, 1)
    today = date(2026, 10, 8)
    future = date(2026, 10, 15)
    end = date(2026, 10, 31)

    def setUp(self):
        self.cc = ("attendance@example.com", "maintainer@example.com")
        self.enterContext(patch("member_nags.MEMBER_NAG_CC", self.cc))
        self.enterContext(patch("attendance_report.ATTENDANCE_EMAILS", self.cc))
        self.roster = pandas.DataFrame({
            "Name": ["Test Singer", "Other Singer"],
            self.end: ["Yes", "Partial"],
            "Chorus Emails": ["Yes", "Yes"],
            "Voice Part": ["Alto", "Tenor"],
            "sort_key": [1, 2],
            "color": ["red", "blue"],
            "Email": ["test@example.com", "other@example.com"],
        })
        self.actual = pandas.DataFrame({
            "Name": self.roster.Name, self.first: [0, 1], self.today: [0, 1],
        })
        self.plans = self.actual.copy()
        self.plans[self.future] = [0, 1]

    def report(self):
        return generate_attendance_report(
            self.actual, self.plans, self.roster, self.today, self.first, self.end
        )

    def reminders(self):
        return list(generate_member_nags(self.plans, self.roster, self.end))

    def assert_no_warning(self):
        email, eligible = self.report()
        if email is None:
            self.assertFalse(eligible)
            return
        text = BeautifulSoup(email.body, "html.parser").get_text(" ", strip=True)
        for warning in ("AWOL", "Marked", "confirm who was truly absent", "2nd absence", "Test Singer"):
            self.assertNotIn(warning, text)

    def test_unmatched_rows_do_not_prove_absence(self):
        for key in ("actual", "plans"):
            original = getattr(self, key)
            with self.subTest(key=key):
                setattr(self, key, original.iloc[1:].copy())
                self.assert_no_warning()
                self.assertEqual(self.reminders(), [])
            setattr(self, key, original)

    def test_missing_grid_or_missing_historical_date(self):
        for key in ("actual", "plans"):
            original = getattr(self, key)
            for frame in (pandas.DataFrame(), original.iloc[:0], original[["Name"]], original.drop(columns=self.first)):
                with self.subTest(key=key, columns=list(frame.columns)):
                    setattr(self, key, frame)
                    self.assert_no_warning()
            setattr(self, key, original)
        self.plans = self.plans.drop(columns=self.today)
        self.assert_no_warning()

    def test_missing_roster_or_forecast_cannot_generate_reminders(self):
        self.plans[self.future] = [None, 1]
        for key in ("roster", "plans"):
            original = getattr(self, key)
            for frame in (pandas.DataFrame(), original[["Name"]], original.iloc[:0], original.assign(Name="")):
                with self.subTest(key=key, columns=list(frame.columns)):
                    setattr(self, key, frame)
                    self.assertEqual(self.reminders(), [])
                    self.assert_no_warning()
            setattr(self, key, original)

    def test_duplicate_and_blank_names_are_not_join_keys(self):
        self.plans[self.future] = [None, 1]
        for key in ("actual", "roster", "plans"):
            original = getattr(self, key)
            with self.subTest(key=key):
                setattr(self, key, pandas.concat([original, original.iloc[:1]], ignore_index=True))
                self.assert_no_warning()
                if key != "actual":
                    self.assertEqual(self.reminders(), [])
            setattr(self, key, original)
        for source in (self.plans, self.actual, self.roster):
            source.loc[0, "Name"] = "  "
        self.assert_no_warning()
        self.assertEqual(self.reminders(), [])

    def test_invalid_mark_or_date_is_not_a_blank(self):
        self.plans[self.future] = [None, 1]
        for value in (False, -1, 2, "N/A", 0.3):
            with self.subTest(value=value):
                self.plans[self.today] = [value, 1]
                self.assert_no_warning()
                self.assertEqual(self.reminders(), [])
        self.plans[self.today] = [0, 1]
        self.actual[self.first] = [-1, 1]
        self.assert_no_warning()
        self.plans[datetime(2026, 10, 9)] = None
        self.assertEqual(self.reminders(), [])

    def test_invalid_or_inconsistent_retreat_weights_cannot_escalate(self):
        self.plans.attrs[EVENT_WEIGHTS] = {self.first: 1}
        for weight in (True, 0, 5, RETREAT_WEIGHT):
            with self.subTest(weight=weight):
                self.actual.attrs[EVENT_WEIGHTS] = {self.first: weight}
                self.assert_no_warning()
        self.actual.attrs[EVENT_WEIGHTS] = {self.first: 1}
        self.plans.attrs[EVENT_WEIGHTS] = {self.first: RETREAT_WEIGHT}
        self.assert_no_warning()

    def test_complete_grid_and_legitimate_blank_on_repeated_reports(self):
        email, eligible = self.report()
        self.assertTrue(eligible)
        text = BeautifulSoup(email.body, "html.parser").get_text(" ", strip=True)
        self.assertIn("Test Singer Marked 2nd", text)
        self.assertIn("Test Singer 3 2 0", text)
        self.assertNotIn("AWOL", text)
        self.assertEqual(self.reminders(), [])

        self.actual = ChoirGenius._parse_csv_export(
            None, "Attendance\r,Retreat,Rehearsal\r,10-01-2026,10-08-2026\rTest Singer,0,\rOther Singer,1,1\r"
        )
        self.plans.attrs[EVENT_WEIGHTS] = {self.first: RETREAT_WEIGHT}
        self.plans[self.today] = [None, 1]
        for _ in range(2):
            email, eligible = self.report()
            self.assertTrue(eligible)
            self.assertEqual(self.actual.Absences.tolist(), [3, 0])
            text = BeautifulSoup(email.body, "html.parser").get_text(" ", strip=True)
            self.assertIn("Test Singer AWOL? 3rd", text)
            self.assertIn("3rd absence", text)
            self.assertIn("Test Singer 4 3 0", text)

    def test_expired_plans_are_not_actual_absences(self):
        email, eligible = generate_attendance_report(
            self.actual, self.plans, self.roster, date(2026, 10, 16), self.first, self.end
        )
        self.assertFalse(eligible)
        self.assertEqual(email.subject, "Attendance Report for 2026-10-08")
        self.assertEqual(self.plans.Absences.tolist(), [0, 0])
        self.assertNotIn("Test Singer 3 2 0", BeautifulSoup(email.body, "html.parser").get_text(" ", strip=True))

    def test_blank_roster_dates_do_not_trigger_or_appear_in_reminders(self):
        self.roster[date(2026, 9, 25)] = None
        self.roster[date(2026, 12, 20)] = None
        self.roster["Unrelated"] = None
        self.plans[self.today] = [0.5, 1]
        self.assertEqual(self.reminders(), [])
        self.plans[self.future] = [None, 1]
        messages = self.reminders()
        self.assertEqual([m.to for m in messages], [("test@example.com",)])
        bullets = BeautifulSoup(messages[0].body, "html.parser").select_one("ul").select("li")
        self.assertEqual([li.get_text() for li in bullets], [str(self.future)])

    def test_reminder_requires_one_valid_address(self):
        self.plans[self.future] = [None, 1]
        for address in (
            None, "", " ", "missing", "a@b@c.com", "a@example..com", "a@-example.com",
            ".a@example.com", "a..b@example.com", "a@example.com,b@example.com", "a@\nexample.com",
        ):
            with self.subTest(address=address):
                self.roster.loc[0, "Email"] = address
                self.assertEqual(self.reminders(), [])
        for address in ("zoë+test@sub.example.com", "tést@example.com", "te\u0301st@example.com"):
            with self.subTest(address=address):
                self.roster.loc[0, "Email"] = address
                self.assertEqual([(m.to, m.cc) for m in self.reminders()], [((address,), self.cc)])

    def test_truncated_or_malformed_csv_is_not_a_blank_mark(self):
        header = "Attendance\r,Rehearsal,Rehearsal\r,10-01-2026,10-08-2026\r"
        for row in (
            "Test Singer,0", "Test Singer,0,N/A", "Test Singer,0,-1", "Test Singer,0,0,1",
            "Test Singer,0,-1e-400", "Test Singer,0,1e-400", "Test Singer,0,0.50000000000000001",
        ):
            with self.subTest(row=row), self.assertRaises(ValueError):
                ChoirGenius._parse_csv_export(None, header + row + "\r")

    def test_duplicate_dates_and_partial_headers_are_incomplete(self):
        for titles, dates in (
            (",Rehearsal,Rehearsal", ",10-08-2026,10-08-2026"),
            (",Rehearsal", ",10-01-2026,10-08-2026"),
            (",Rehearsal,Rehearsal", ",10-01-2026,"),
            (",Rehearsal,", ",10-01-2026,10-08-2026"),
        ):
            with self.subTest(titles=titles, dates=dates), self.assertRaises(ValueError):
                ChoirGenius._parse_csv_export(None, f"Attendance\r{titles}\r{dates}\rTest Singer,0,\r")
