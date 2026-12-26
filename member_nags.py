from datetime import date
from typing import Iterable, List
import pandas

from choirgenius import has_rows, rehearsal_dates, unique_names, valid_attendance_rows
from report_utils import SINGING_STATES, Email, _wrap_body


def generate_member_nags(
    projected_attendance: pandas.DataFrame,
    roster: pandas.DataFrame,
    cycle_to: date,
) -> Iterable[Email]:

    # Roster dates are concert participation fields, not rehearsal plans.
    date_cols = rehearsal_dates(projected_attendance, cycle_to)
    if not date_cols or not has_rows(roster, "Name", "Email", "sort_key", cycle_to):
        return

    singing = roster[cycle_to].isin(SINGING_STATES) & unique_names(roster)
    has_email = roster["Email"].astype("string").str.fullmatch(r"[^@\s,;]+@[^@\s,;]+", na=False)
    singers = roster.loc[singing & has_email, ["Name", "Email", "sort_key"]]
    valid = valid_attendance_rows(projected_attendance, date_cols)
    unmarked = projected_attendance[date_cols].isna().any(axis=1)
    plans = projected_attendance.loc[valid & unmarked, ["Name", *date_cols]]
    join = singers.merge(plans, on="Name", how="inner").sort_values(["sort_key", "Name"])

    # Python doesn't have a day-of-month formatter w/o leading zero
    cycle_to_str = cycle_to.strftime("%B") + f" {cycle_to.day}"

    for _, row in join.iterrows():
        first_name = row["Name"].split()[0]
        subject = f"{first_name}, please mark your Cantori attendance"
        body = f"""
        <h2>Dear {first_name},</h2>

        <p>
        Please <a href="https://cantori.choirgenius.com/calendar/events">mark your attendance plans</a> for the current Cantori cycle (through {cycle_to_str}).
        </p>

        <p>
        These dates are still unconfirmed:
        {format_unmarked_dates(row, date_cols)}
        </p>

        <p>
        Having everyone's plans up-to-date <a href="https://cantori.choirgenius.com/calendar/events">in ChoirGenius</a> is super helpful for rehearsal strategy.  Thank you!
        </p>
        """
        email = Email(
            subject=subject,
            body=_wrap_body(body),
            to=(row["Email"],),
            cc=("attendance@cantorinewyork.com", "richard.berg@cantorinewyork.com"),
        )
        yield email


def format_unmarked_dates(row: pandas.Series, date_cols: List[date]) -> str:
    unmarked_dates = sorted(d for d in date_cols if pandas.isna(row[d]))
    bullets = "\n".join(f"<li>{d}</li>" for d in unmarked_dates)
    return f"<ul>{bullets}</ul>"
