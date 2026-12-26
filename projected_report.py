from datetime import date
from typing import Optional, Tuple
import pandas
from report_utils import (
    ATTENDANCE_EMAILS,
    SINGING_STATES,
    Email,
    _fill_and_sort,
    _merge_roster_and_projections,
    _projected_absence_details,
    _wrap_body,
    format_subtotals_table,
)


def generate_projected_attendance_report(
    projected_attendance: pandas.DataFrame,
    roster: pandas.DataFrame,
    today: date,
    cycle_to: date,
) -> Tuple[Optional[Email], bool]:
    """Return the next rehearsal email and whether it is due today, or (None, False) if none remain."""

    next_rehearsal = min(
        (c for c in projected_attendance.columns if isinstance(c, date) and c >= today),
        default=None,
    )
    if next_rehearsal is None:
        return None, False

    worth_sending = next_rehearsal == today
    join = _merge_roster_and_projections(roster, projected_attendance)
    join = _fill_and_sort(join)

    singing_this_cycle = join[f"{cycle_to}_roster"].isin(SINGING_STATES)

    has_forecast = join["projected"] == "both"
    confirmed = join[next_rehearsal] > 0
    marked_absent = join[next_rehearsal] == 0
    not_marked = has_forecast & join[next_rehearsal].isna()

    subtotals = {
        "Confirmed": confirmed,
        "Marked Absent": marked_absent,
        "Not Marked": not_marked,
    }

    body = f"""
    <h1>Rehearsal Roster for {next_rehearsal}</h1>
    {format_subtotals_table(join[singing_this_cycle], subtotals)}

    <h1>Absence Details</h1>
    {_projected_absence_details(join[singing_this_cycle & has_forecast], next_rehearsal)}
    """  # noqa: F821

    email = Email(
        subject=f"Projected attendance for {next_rehearsal}", body=_wrap_body(body), to=ATTENDANCE_EMAILS
    )
    return email, worth_sending
