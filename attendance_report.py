from datetime import date
from typing import Tuple
import pandas
from choirgenius import EVENT_WEIGHTS, has_rows, rehearsal_dates, unique_names, valid_attendance_rows
from report_utils import (
    ATTENDANCE_EMAILS,
    MAYBE_STATES,
    SINGING_STATES,
    Email,
    _action_item,
    _fill_and_sort,
    _table,
    _wrap_body,
    emphasize_absences,
    format_absence_totals,
    format_singers_indented,
    format_subtotals_table,
    weighted_absences,
)


def _owner(name: str) -> str:
    return f'<b style="background-color: #FDFD96; padding: 0 0.2rem;">{name}</b>'


# Singer's Handbook attendance thresholds -> follow-up action
ABSENCE_THRESHOLDS = {
    2: f"{_owner('Section Leaders')} check in verbally; seat them next to you.",
    3: f"{_owner('Section Leaders')} email about their attendance &amp; how we can support them.",
    4: f"{_owner('Mark')} checks their preparedness; they may be asked to withdraw.",
    5: f"{_owner('Janara')} removes them from this cycle (no exceptions).",
}
ORDINALS = {2: "2nd", 3: "3rd", 4: "4th", 5: "5th+"}


def _ordinal(n: int) -> str:
    suffix = "th" if 11 <= n % 100 <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return f"{n}{suffix}"


def _format_absence_number(absences: float) -> str:
    """Which absence this was for the singer; 1st is left blank."""
    if pandas.isna(absences) or absences < 2:
        return ""
    return emphasize_absences(int(absences), _ordinal(int(absences)))


def _format_absence_checklist(absent: pandas.DataFrame) -> str:
    if absent.empty:
        return ""

    awol = " Follow up with AWOL singers." if (absent.Excused == "AWOL?").any() else ""
    lines = [
        f"{_owner('Stephen/Attendance')}: confirm who was truly absent, and who told us in advance.",
        f"{_owner('Janara')}: then fix tonight's attendance in ChoirGenius.{awol}",
    ]
    tiers = set(absent.Absences_actual.dropna().clip(upper=5).astype(int))
    lines += [
        f"<b>{ORDINALS[n]} absence</b>: {action}" for n, action in ABSENCE_THRESHOLDS.items() if n in tiers
    ]

    items = "\n".join(f'<li style="margin-bottom: 0.5rem">{line}</li>' for line in lines)
    return f"<ul>{items}</ul>"


def _incomplete_report() -> Tuple[Email, bool]:
    return Email(
        subject="Attendance Report unavailable",
        body=_wrap_body("<p>Attendance data is incomplete.</p>"),
        to=ATTENDANCE_EMAILS,
    ), False


def generate_attendance_report(
    actual_attendance: pandas.DataFrame,
    projected_attendance: pandas.DataFrame,
    roster: pandas.DataFrame,
    current_nyc_date: date,
    cycle_from: date,
    cycle_to: date,
) -> Tuple[Email, bool]:
    """Returns: Email, worth_sending"""

    roster_columns: list[str | date] = [
        "Name", cycle_to, "Voice Part", "sort_key", "color", "Email", "Chorus Emails"
    ]
    past_rehearsals = rehearsal_dates(actual_attendance, min(current_nyc_date, cycle_to), since=cycle_from)
    projected_dates = rehearsal_dates(projected_attendance, cycle_to, since=cycle_from)
    if not past_rehearsals or not projected_dates or not has_rows(roster, *roster_columns):
        return _incomplete_report()

    first_rehearsal = min(past_rehearsals)
    most_recent_rehearsal = max(past_rehearsals)
    # Both sources must cover the same rehearsals through the last actual record.
    if set(past_rehearsals) != {d for d in projected_dates if d <= most_recent_rehearsal}:
        return _incomplete_report()

    actual_rows = valid_attendance_rows(actual_attendance, past_rehearsals)
    projected_rows = valid_attendance_rows(projected_attendance, projected_dates)
    singers = roster.loc[unique_names(roster), roster_columns]
    if singers.empty or not actual_rows.any() or not projected_rows.any():
        return _incomplete_report()

    today_is_thursday = current_nyc_date.weekday == 3
    worth_sending = today_is_thursday or most_recent_rehearsal == current_nyc_date

    # An expired plan without an actual record cannot count as an absence.
    future_rehearsals = [d for d in projected_dates if d > most_recent_rehearsal and d >= current_nyc_date]

    # Only fill explicit blanks in existing actual records, before joining the roster.
    actual = actual_attendance.loc[actual_rows, past_rehearsals].astype("Float64")
    actual_attendance["Attended"] = (actual > 0).sum(axis=1)
    actual_attendance["Absences"] = weighted_absences(
        actual.fillna(0), actual_attendance.attrs.get(EVENT_WEIGHTS, {})
    )
    actual_attendance["Partials"] = (actual == 0.5).sum(axis=1)

    projected = projected_attendance.loc[projected_rows, projected_dates].astype("Float64")
    projected_attendance["Absences"] = weighted_absences(
        projected[future_rehearsals], projected_attendance.attrs.get(EVENT_WEIGHTS, {})
    )

    # Keep rehearsal marks separate from date-labelled concert columns on the roster.
    plans = projected_attendance.loc[projected_rows, ["Name", "Absences"]].assign(
        Planned=projected[most_recent_rehearsal]
    )
    results = actual_attendance.loc[actual_rows, ["Name", "Attended", "Absences", "Partials"]].assign(
        Tonight=actual[most_recent_rehearsal]
    )
    join = singers.merge(plans, on="Name", how="left", indicator="projected")
    join = join.merge(results, on="Name", how="outer", indicator="actual", suffixes=("_projected", "_actual"))
    join = _fill_and_sort(join)

    join["Absences_total"] = join.Absences_actual + join.Absences_projected

    singing_this_cycle = join[cycle_to].isin(SINGING_STATES)
    maybe_this_cycle = join[cycle_to].isin(MAYBE_STATES)

    attended_at_least_one = join.Attended > 0

    active_emails = join["Chorus Emails"] == "Yes"

    matched = singing_this_cycle & (join.projected == "both") & (join.actual == "both")
    at_risk = matched & (join.Absences_total >= 3)

    present_tonight = (join.Tonight > 0).fillna(False)
    partial_tonight = (join.Tonight == 0.5).fillna(False)
    absent_tonight = matched & ~present_tonight
    marked_absent = join.Planned == 0

    join["Excused"] = marked_absent.fillna(False).map(lambda x: "Marked" if x else "AWOL?")
    join["Absence_number"] = join.Absences_actual.map(_format_absence_number)

    subtotals = {
        "Present": present_tonight,
        "Absent": absent_tonight,
        "Late": partial_tonight,
    }

    maybe_section = ""
    if maybe_this_cycle.any():
        maybe_section = f"""
    <h2>Plus, <b>{maybe_this_cycle.sum()}</b> others are still listed as "maybe":</h2>
    {format_singers_indented(join[maybe_this_cycle])}
    <p>"Maybes" do not count toward the Roster stats above, nor to the At Risk stats below.</p>
    <p>
    {_action_item('<b>Janara</b>: please confirm their intentions, and move them to "Yes" or "No" ASAP.')}
    </p>
    """

    body = f"""
    <h1>This Week ({most_recent_rehearsal})</h1>
    {format_subtotals_table(join[singing_this_cycle], subtotals)}

    <h2>Absence details:</h2>
    {_table(join[absent_tonight], columns=["Name", "Excused", "Absence_number"], color_names=True)}
    {_format_absence_checklist(join[absent_tonight])}

    <h2>Singers who were late:</h2>
    {format_singers_indented(join[singing_this_cycle & partial_tonight])}

    <br><hr>

    <h1>This Cycle ({first_rehearsal} to {cycle_to})</h1>

    <h2><b>{singing_this_cycle.sum()}</b> singers have said they'll participate:</h2>
    {format_subtotals_table(
        join[singing_this_cycle],
        {f"{cycle_to.strftime(r'%B')}<br>Roster": singing_this_cycle, "At<br>Risk": at_risk},
    )}

    {maybe_section}

    <h2>At risk (3+ projected absences):</h2>
    {format_absence_totals(join[at_risk])}

    <br><hr>

    <h1>Consistency Checks</h1>

    <p>{_action_item("<b>Janara/Attendance</b>: please double-check that these make sense")}
    (i.e. aren't the result of inconsistent data entry in ChoirGenius vs Monday.com)</p>

    <ul>

    <li>
    <p>Currently getting chorus emails, yet aren't on the concert roster for this cycle:</p>
    {format_singers_indented(join[active_emails & ~singing_this_cycle])}
    </li>

    <li>
    <p>On the current concert roster, yet aren't getting emails:</p>
    {format_singers_indented(join[singing_this_cycle & ~active_emails])}
    </li>

    <li>
    <p>Have attended rehearsal(s) this cycle, yet aren't on the current concert roster:</p>
    {format_singers_indented(join[attended_at_least_one & ~singing_this_cycle])}
    </li>

    </ul>
    """

    email = Email(
        subject=f"Attendance Report for {most_recent_rehearsal}",
        body=_wrap_body(body),
        to=ATTENDANCE_EMAILS,
    )
    return email, worth_sending
