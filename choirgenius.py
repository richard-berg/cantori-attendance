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


class EventType(Enum):
    REHEARSAL = "49"
    CONCERT = "50"


DATE_FORMAT = r"%m-%d-%Y"

# DataFrame.attrs key: {event date -> number of rehearsals the event counts as}
EVENT_WEIGHTS = "event_weights"
RETREAT_WEIGHT = 2
REHEARSAL_DATES = "rehearsal_dates"
ATTENDANCE_MARKS = (0, 0.5, 1)


def has_rows(frame: pandas.DataFrame, *columns: str | date) -> bool:
    return (
        isinstance(frame, pandas.DataFrame)
        and not frame.empty
        and frame.columns.is_unique
        and set(columns).issubset(frame.columns)
    )


def rehearsal_dates(frame: pandas.DataFrame, through: date, *, since: date = date.min) -> list[date]:
    """Use only dates from the attendance grid, with valid rehearsal or retreat weights."""
    if not has_rows(frame, "Name") or any(isinstance(c, datetime) for c in frame.columns):
        return []
    dates = [c for c in frame.columns if isinstance(c, date) and since <= c <= through]
    if REHEARSAL_DATES in frame.attrs:
        dates = [d for d in dates if d in frame.attrs[REHEARSAL_DATES]]
    weights = frame.attrs.get(EVENT_WEIGHTS, {})
    if not isinstance(weights, dict):
        return []
    for day in dates:
        weight = weights.get(day, 1)
        if not isinstance(weight, Real) or isinstance(weight, bool) or weight not in (1, RETREAT_WEIGHT):
            return []
    return dates


def unique_names(frame: pandas.DataFrame) -> pandas.Series:
    """Names are the only join key shared by the roster and attendance grids."""
    names = frame["Name"]
    return names.map(lambda name: isinstance(name, str) and bool(name.strip())) & ~names.duplicated(keep=False)


def valid_attendance_rows(frame: pandas.DataFrame, dates: list[date]) -> pandas.Series:
    def valid_mark(mark) -> bool:
        if mark is None or mark is pandas.NA:
            return True
        # False and True compare equal to numeric attendance marks.
        return (
            isinstance(mark, Real)
            and not isinstance(mark, bool)
            and (pandas.isna(mark) or mark in ATTENDANCE_MARKS)
        )

    return unique_names(frame) & frame[dates].map(valid_mark).all(axis=1)


def _check_report_response(response: httpx.Response) -> None:
    response.raise_for_status()
    if response.status_code == httpx.codes.PARTIAL_CONTENT:
        raise ValueError("Incomplete ChoirGenius report")


def _parse_mark(token: str) -> float | None:
    if token == "":
        return None
    # Check the exact value before float conversion can round a bad mark to 0, 0.5 or 1.
    mark = Decimal(token)
    if "_" in token or not mark.is_finite() or mark not in ATTENDANCE_MARKS:
        raise ValueError
    return float(mark)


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
        return _events_in_range(self._parse_csv_export(response.text), date_from, date_to)

    async def get_projected_attendance(
        self, date_from: date, date_to: date, event_type: EventType
    ) -> pandas.DataFrame:
        response = await self._fetch_csv_report(
            "attendance_grid_forecast_report", date_from, date_to, event_type
        )
        _check_report_response(response)
        return _events_in_range(self._parse_csv_export(response.text), date_from, date_to)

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
        # Check field counts before pandas can pad a truncated record or
        # interpret a malformed mark such as "N/A" as a genuine empty cell.
        try:
            rows = csv_reader(StringIO(csv, newline=""), strict=True)
            _, titles, header, *records = (row for row in rows if row)
            dates = [datetime.strptime(field, DATE_FORMAT).date() for field in header[1:]]
            if header[0] or len(set(dates)) != len(dates) or len(titles) not in (1, len(header)):
                raise ValueError
            if any(len(row) != len(header) or not row[0].strip() for row in records):
                raise ValueError
            marks = [[_parse_mark(value) for value in row[1:]] for row in records]
        except (CSVError, InvalidOperation, ValueError):
            raise ValueError("Malformed ChoirGenius attendance export") from None

        df = pandas.DataFrame(marks, columns=dates, dtype="Float64")
        df.insert(0, "Name", pandas.Series([row[0] for row in records], dtype="str"))
        df.attrs[EVENT_WEIGHTS] = {
            day: RETREAT_WEIGHT if "retreat" in title.lower() else 1
            for day, title in zip(dates, titles[1:])
        }
        # A forecast can include concerts even when the request specified rehearsals.
        df.attrs[REHEARSAL_DATES] = {
            day for day, title in zip(dates, titles[1:]) if re.search(r"\b(rehearsal|retreat)s?\b", title, re.I)
        }
        return df


def _events_in_range(df: pandas.DataFrame, date_from: date, date_to: date) -> pandas.DataFrame:
    outside = [c for c in df.columns if isinstance(c, date) and not date_from <= c <= date_to]
    df = df.drop(columns=outside)
    df.attrs[EVENT_WEIGHTS] = {d: w for d, w in df.attrs[EVENT_WEIGHTS].items() if d in df.columns}
    df.attrs[REHEARSAL_DATES] = df.attrs[REHEARSAL_DATES].difference(outside)
    # With zero events the consistency report would count zero absent marks as "absent for all".
    if not any(isinstance(c, date) for c in df.columns):
        return df.iloc[:0]
    return df
