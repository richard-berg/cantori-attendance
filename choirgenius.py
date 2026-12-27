import re
from csv import Error as CSVError, reader as csv_reader
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from enum import Enum
from io import StringIO
from numbers import Real
from types import TracebackType
from typing import Optional, Type

import httpx
import json
import pandas
import yarl
from bs4 import BeautifulSoup
from typing_extensions import Self


class MissingAttendanceRows(ValueError):
    """An event grid without singers cannot establish anyone's attendance."""


class EventType(Enum):
    REHEARSAL = "49"
    CONCERT = "50"


DATE_FORMAT = r"%m-%d-%Y"

# DataFrame.attrs key: {event date -> number of rehearsals the event counts as}
EVENT_WEIGHTS = "event_weights"
RETREAT_WEIGHT = 2
REHEARSAL_DATES = "rehearsal_dates"
CANCELLED_DATES = "cancelled_dates"
ATTENDANCE_MARKS = (0, 0.5, 1)


def has_rows(frame: pandas.DataFrame, *columns: str | date) -> bool:
    return (
        isinstance(frame, pandas.DataFrame)
        and not frame.empty
        and frame.columns.is_unique
        and set(columns).issubset(frame.columns)
    )


def unique_names(frame: pandas.DataFrame) -> pandas.Series:
    """Only unambiguous names can link a roster row to a grid row."""
    names = frame["Name"]
    return names.map(lambda name: isinstance(name, str) and bool(name.strip())) & ~names.duplicated(keep=False)


def rehearsal_dates(frame: pandas.DataFrame, since: date, through: date) -> list[date]:
    """Select in-range rehearsals from an attendance grid, never from the roster."""
    if not has_rows(frame, "Name") or any(isinstance(c, datetime) for c in frame.columns):
        return []
    dates = [c for c in frame.columns if isinstance(c, date) and since <= c <= through]
    if REHEARSAL_DATES in frame.attrs:
        rehearsals = frame.attrs[REHEARSAL_DATES]
        if not isinstance(rehearsals, set):
            return []
        dates = [d for d in dates if d in rehearsals]
    weights = frame.attrs.get(EVENT_WEIGHTS, {})
    if not isinstance(weights, dict):
        return []
    for day in dates:
        weight = weights.get(day, 1)
        if isinstance(weight, bool) or not isinstance(weight, Real) or weight not in (1, RETREAT_WEIGHT):
            return []
    return dates


def valid_attendance_rows(frame: pandas.DataFrame, dates: list[date]) -> pandas.Series:
    def valid_mark(value) -> bool:
        if value is None or value is pandas.NA:
            return True
        return (
            isinstance(value, Real)
            and not isinstance(value, bool)
            and (pandas.isna(value) or value in ATTENDANCE_MARKS)
        )

    return unique_names(frame) & frame[dates].map(valid_mark).all(axis=1)


def _check_report_response(response: httpx.Response) -> None:
    response.raise_for_status()
    if response.status_code == httpx.codes.PARTIAL_CONTENT:
        raise ValueError("Incomplete ChoirGenius report")


def _parse_mark(token: str) -> float | None:
    if not token:
        return None
    # Validate before float conversion can round an invalid mark to zero or a half.
    value = Decimal(token)
    if "_" in token or not value.is_finite() or value not in ATTENDANCE_MARKS:
        raise ValueError
    return float(value)


def _is_cancelled(title: str) -> bool:
    marker = r"cancel(?:led|ed|lation)?\b"
    # Preserve any separate positive cancellation elsewhere in the same title.
    remaining = re.sub(r"\b(?:not|never|no)\s+" + marker, "", title, flags=re.I)
    # Recognize event qualifiers, not prose such as "No changes to Thursday Rehearsal".
    qualifier = (
        r"mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?"
        r"|fall|autumn|winter|spring|summer|morning|afternoon|evening|choir|full|dress|sectional"
        r"|\d{1,2}(?::\d{2})?(?:\s*[ap]\.?m\.?)?"
    )
    no_event = rf"\bno\s+(?:(?:{qualifier})\s+)*(?:rehearsal|retreat)s?\b"
    return re.search(r"\b" + marker + "|" + no_event, remaining, re.I) is not None


class ChoirGenius:
    def __init__(self, base_url: yarl.URL, username: str, password: str):
        self.base_url = base_url
        self.username = username
        self.password = password
        self.client = httpx.AsyncClient()

    async def login(self) -> None:
        if self.client.cookies:
            return

        login_url = self.base_url / "user/login"
        data = {
            "name": self.username,
            "pass": self.password,
            "form_id": "user_login",
        }
        response = await self.client.post(str(login_url), data=data)
        self.client.cookies = response.cookies

    async def __aenter__(self) -> Self:
        await self.login()
        return self

    async def __aexit__(
        self,
        _exc_type: Optional[Type[BaseException]] = None,
        _exc_value: Optional[BaseException] = None,
        _traceback: Optional[TracebackType] = None,
    ) -> None:
        await self.client.__aexit__()

    async def get_active(self) -> pandas.DataFrame:
        ajax_url = str(self.base_url / "g4datatables_ajax_data_router")
        data = {
            "draw": "4",
            "columns[0][data]": "formatted_name",
            "columns[0][name]": "name",
            "start": "0",
            "length": "500",
            "search[value]": 'status="active" AND role="member" AND label="Active"',
            "search[regex]": "false",
            "class": "AccountAccessTable",
        }
        response = await self.client.post(ajax_url, data=data)
        js = json.loads(response.text)
        df = pandas.DataFrame.from_records(js["data"], columns=["whole_name", "primary_email", "voice_part"])
        return df

    async def get_rehearsal_attendance(self, date_from: date, date_to: date) -> pandas.DataFrame:
        response = await self._fetch_csv_report(
            "attendance_grid_report", date_from, date_to, EventType.REHEARSAL
        )
        _check_report_response(response)
        df = self._parse_csv_export(response.text)
        return _events_in_range(df, date_from, date_to)

    async def get_projected_attendance(
        self, date_from: date, date_to: date, event_type: EventType
    ) -> pandas.DataFrame:
        response = await self._fetch_csv_report(
            "attendance_grid_forecast_report", date_from, date_to, event_type
        )
        _check_report_response(response)
        df = self._parse_csv_export(response.text)
        return _events_in_range(df, date_from, date_to)

    async def _fetch_csv_report(
        self, report: str, date_from: date, date_to: date, event_type: EventType
    ) -> httpx.Response:
        report_url = str(self.base_url / "report" / report)
        html_report = await self.client.get(report_url)
        _check_report_response(html_report)

        soup = BeautifulSoup(html_report.text, features="html.parser")
        css_id = f'g4event-{report.replace("_", "-")}-filter'
        hidden_inputs = soup.select(f'#{css_id} input[type="hidden"]')
        hidden_fields = {str(i.attrs["name"]): str(i.attrs["value"]) for i in hidden_inputs}

        # CG has flip-flopped between closed and half-open date ranges, so always
        # over-fetch by a day; callers drop anything after date_to.
        range_end = date_to + timedelta(days=1)

        data = {
            "sets[]": "g4account::role::member",
            "show_all_events": "1",
            "event_type[]": event_type.value,
            "range_start[date]": date_from.strftime(DATE_FORMAT),
            "range_end[date]": range_end.strftime(DATE_FORMAT),
            "export": "Export",
        }
        data.update(hidden_fields)
        return await self.client.post(report_url, data=data)

    def _parse_csv_export(self, csv: str) -> pandas.DataFrame:
        # Drupal supplies a heading, event titles and dates before the member rows.
        # Reject short records before pandas can pad them with apparent blanks.
        try:
            rows = csv_reader(StringIO(csv.lstrip("\r\n"), newline=""), strict=True)
            heading, titles, header = next(rows), next(rows), next(rows)
            records = [row for row in rows if row]
            dates = [datetime.strptime(field, DATE_FORMAT).date() for field in header[1:]]
            if (header and header[0]) or len(set(dates)) != len(dates):
                raise ValueError
            if len(heading) not in (1, len(header)) or len(titles) not in (1, len(header)):
                raise ValueError
            if any(not title.strip() for title in titles[1:]):
                raise ValueError
            if any(len(row) != len(dates) + 1 or not row[0].strip() for row in records):
                raise ValueError
            marks = [[_parse_mark(token) for token in row[1:]] for row in records]
        except (CSVError, ValueError, InvalidOperation, StopIteration):
            raise ValueError("Malformed ChoirGenius attendance export") from None

        if dates and not records:
            raise MissingAttendanceRows("Missing ChoirGenius attendance rows")
        df = pandas.DataFrame(marks, columns=dates, dtype="Float64")
        df.insert(0, "Name", pandas.Series([row[0] for row in records], dtype="str"))
        # Keep the full grid for concert exports. An explicit cancellation also
        # explains why a forecast date is missing from the rehearsal history.
        cancelled = set()
        weights = {}
        for day, title in zip(dates, titles[1:]):
            if _is_cancelled(title):
                cancelled.add(day)
            elif re.search(r"\bretreats?\b", title, re.I):
                weights[day] = RETREAT_WEIGHT
            elif re.search(r"\brehearsals?\b", title, re.I):
                weights[day] = 1
        df.attrs[EVENT_WEIGHTS] = weights
        df.attrs[REHEARSAL_DATES] = set(weights)
        df.attrs[CANCELLED_DATES] = cancelled
        return df


def _events_in_range(df: pandas.DataFrame, date_from: date, date_to: date) -> pandas.DataFrame:
    outside = [d for d in df.columns[1:] if not date_from <= d <= date_to]
    df = df.drop(columns=outside)
    df.attrs[EVENT_WEIGHTS] = {d: w for d, w in df.attrs[EVENT_WEIGHTS].items() if d in df.columns}
    for key in (REHEARSAL_DATES, CANCELLED_DATES):
        df.attrs[key] = df.attrs[key].difference(outside)
    return df
