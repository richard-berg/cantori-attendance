import re
import unicodedata
from datetime import date
from html import escape
from typing import Iterable, List
import pandas

from choirgenius import has_rows, rehearsal_dates, unique_names, valid_attendance_rows
from report_utils import SINGING_STATES, Email, _wrap_body

MEMBER_NAG_CC = ("attendance@cantorinewyork.com", "richard.berg@cantorinewyork.com")


def _valid_recipient(address: object) -> bool:
    """Require one mailbox, retaining international names and plus addressing."""
    if not isinstance(address, str) or address.count("@") != 1 or not address.isprintable():
        return False
    local, domain = address.split("@")
    if not local or local.startswith(".") or local.endswith(".") or ".." in local:
        return False
    if any(
        not (char.isalnum() or char in ".!#$%&'*+/=?^_`{|}~-" or unicodedata.category(char).startswith("M"))
        for char in local
    ):
        return False
    try:
        domain = domain.encode("idna").decode("ascii")
    except UnicodeError:
        return False
    local_bytes = len(local.encode("utf-8"))
    labels = domain.split(".")
    return (
        local_bytes <= 64
        and local_bytes + 1 + len(domain) <= 254
        and len(labels) >= 2
        and all(re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", label) for label in labels)
    )


def generate_member_nags(
    projected_attendance: pandas.DataFrame,
    roster: pandas.DataFrame,
    cycle_to: date,
    *,
    since: date = date.min,
) -> Iterable[Email]:
    date_cols = rehearsal_dates(projected_attendance, since, cycle_to)
    if not date_cols or not has_rows(roster, "Name", "Email", "sort_key", cycle_to):
        return

    singing = roster[cycle_to].isin(SINGING_STATES) & unique_names(roster)
    singers = roster.loc[singing & roster.Email.map(_valid_recipient), ["Name", "Email", "sort_key"]]
    valid = valid_attendance_rows(projected_attendance, date_cols)
    unmarked = projected_attendance[date_cols].isna().any(axis=1)
    plans = projected_attendance.loc[valid & unmarked, ["Name", *date_cols]]
    # Join only actual forecast records. An outer join fabricates blanks for missing members.
    reminders = singers.merge(plans, on="Name", how="inner").sort_values(["sort_key", "Name"])

    # Python doesn't have a day-of-month formatter w/o leading zero
    cycle_to_str = cycle_to.strftime("%B") + f" {cycle_to.day}"

    for _, row in reminders.iterrows():
        first_name = row["Name"].split()[0]
        subject = f"{first_name}, please mark your Cantori attendance"
        body = f"""
        <h2>Dear {escape(first_name)},</h2>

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
            cc=MEMBER_NAG_CC,
        )
        yield email


def format_unmarked_dates(row: pandas.Series, date_cols: List[date]) -> str:
    unmarked_dates = sorted(d for d in date_cols if pandas.isna(row[d]))
    bullets = "\n".join(f"<li>{d}</li>" for d in unmarked_dates)
    return f"<ul>{bullets}</ul>"
