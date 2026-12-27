from datetime import date
from typing import Tuple
import pandas
from choirgenius import (
    CANCELLED_DATES,
    EVENT_WEIGHTS,
    has_rows,
    rehearsal_dates,
    unique_names,
    valid_attendance_rows,
)
from report_utils import (
    ATTENDANCE_EMAILS,
    MAYBE_STATES,
    SINGING_STATES,
    Email,
    _action_item,
    _fill_and_sort,
    _merge_roster_and_projections,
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


def _format_absence_checklist(
    absent: pandas.DataFrame, rehearsal_date: date, current_nyc_date: date
) -> str:
    if absent.empty:
        return ""

    attendance = (
        "tonight's attendance" if rehearsal_date == current_nyc_date else f"attendance for {rehearsal_date}"
    )
    awol = " Follow up with AWOL singers." if (absent.Excused == "AWOL?").any() else ""
    lines = [
        f"{_owner('Stephen/Attendance')}: confirm who was truly absent, and who told us in advance.",
        f"{_owner('Janara')}: then fix {attendance} in ChoirGenius.{awol}",
    ]
    tiers = set(absent.Absences_actual.dropna().clip(upper=5).astype(int))
    lines += [
        f"<b>{ORDINALS[n]} absence</b>: {action}" for n, action in ABSENCE_THRESHOLDS.items() if n in tiers
    ]

    items = "\n".join(f'<li style="margin-bottom: 0.5rem">{line}</li>' for line in lines)
    return f"<ul>{items}</ul>"


def generate_attendance_report(
    actual_attendance: pandas.DataFrame,
    projected_attendance: pandas.DataFrame,
    roster: pandas.DataFrame,
    current_nyc_date: date,
    cycle_from: date,
    cycle_to: date,
) -> Tuple[Email | None, bool]:
    """Return a preview and timer eligibility, or no report for insufficient evidence."""
    roster_columns: list[str | date] = [
        "Name", cycle_to, "Voice Part", "sort_key", "color", "Email", "Chorus Emails"
    ]
    past_rehearsals = rehearsal_dates(actual_attendance, cycle_from, min(current_nyc_date, cycle_to))
    projected_dates = rehearsal_dates(projected_attendance, cycle_from, cycle_to)
    # Either export can explicitly cancel an event. Discard only those dates,
    # before deciding which rehearsal is the latest one with evidence.
    cancelled = actual_attendance.attrs.get(CANCELLED_DATES, set()) | projected_attendance.attrs.get(
        CANCELLED_DATES, set()
    )
    past_rehearsals = [d for d in past_rehearsals if d not in cancelled]
    projected_dates = [d for d in projected_dates if d not in cancelled]
    if not past_rehearsals or not projected_dates or not has_rows(roster, *roster_columns):
        return None, False

    first_rehearsal = min(past_rehearsals)
    most_recent_rehearsal = max(past_rehearsals)
    actual_weights = actual_attendance.attrs.get(EVENT_WEIGHTS, {})
    projected_weights = projected_attendance.attrs.get(EVENT_WEIGHTS, {})
    if set(past_rehearsals) != {d for d in projected_dates if d <= most_recent_rehearsal}:
        return None, False
    # Older in-memory forecasts omit weights. When supplied, they must agree
    # with the actual grid's historical rehearsal and retreat classifications.
    if EVENT_WEIGHTS in projected_attendance.attrs and any(
        actual_weights.get(d, 1) != projected_weights.get(d, 1) for d in past_rehearsals
    ):
        return None, False

    actual_rows = valid_attendance_rows(actual_attendance, past_rehearsals)
    projected_rows = valid_attendance_rows(projected_attendance, projected_dates)
    singers = roster.loc[unique_names(roster), roster_columns]
    actual = actual_attendance.loc[actual_rows, past_rehearsals].astype("Float64")
    projected = projected_attendance.loc[projected_rows, projected_dates].astype("Float64")

    # An individual blank counts as absent only inside an otherwise recorded rehearsal.
    matched_names = (
        set(singers.loc[singers[cycle_to].isin(SINGING_STATES), "Name"])
        & set(projected_attendance.loc[projected_rows, "Name"])
        & set(actual_attendance.loc[actual_rows, "Name"])
    )
    matched_actual = actual_attendance.loc[actual_rows, "Name"].isin(matched_names)
    if not matched_names or actual.loc[matched_actual].isna().all().any():
        return None, False

    # A short export may stop at a complete row. Only fall back to an older
    # rehearsal when both grids cover the current singing roster.
    same_day = most_recent_rehearsal == current_nyc_date
    if not same_day and len(matched_names) != roster[cycle_to].isin(SINGING_STATES).sum():
        return None, False

    worth_sending = current_nyc_date.weekday() == 3 or same_day
    actual_attendance["Attended"] = (actual > 0).sum(axis=1)
    actual_attendance["Absences"] = weighted_absences(actual.fillna(0), actual_weights)
    actual_attendance["Partials"] = (actual == 0.5).sum(axis=1)

    # A plan must not revive an expired date or a date already accounted for.
    future_rehearsals = [
        d for d in projected_dates if d >= current_nyc_date and d not in actual_attendance.columns
    ]
    projected_attendance["Absences"] = weighted_absences(projected[future_rehearsals], projected_weights)

    # Join just the calculated statistics and latest marks. A concert column on
    # the roster can have the same date as a rehearsal.
    plans = projected_attendance.loc[projected_rows, ["Name", "Absences"]].assign(
        Planned=projected[most_recent_rehearsal]
    )
    results = actual_attendance.loc[actual_rows, ["Name", "Attended", "Absences", "Partials"]].assign(
        Tonight=actual[most_recent_rehearsal]
    )
    join = _merge_roster_and_projections(singers, plans)
    join = join.merge(
        results, on="Name", how="outer", suffixes=("_projected", "_actual")
    )
    join = _fill_and_sort(join)

    join["Absences_total"] = join.Absences_actual + join.Absences_projected

    singing_this_cycle = join[f"{cycle_to}_roster"].isin(SINGING_STATES)
    maybe_this_cycle = join[f"{cycle_to}_roster"].isin(MAYBE_STATES)

    ambiguous = roster.loc[roster["Name"].duplicated(keep=False), "Name"]
    attended_at_least_one = (join.Attended > 0) & ~join.Name.isin(ambiguous)

    active_emails = join["Chorus Emails"] == "Yes"

    matched = join.Name.isin(matched_names)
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
    {_format_absence_checklist(join[absent_tonight], most_recent_rehearsal, current_nyc_date)}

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
