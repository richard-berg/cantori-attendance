import json
import re
from collections import defaultdict
from datetime import date, datetime
from typing import Any

import httpx
import pandas

API_URL = "https://api.monday.com/v2"
API_VERSION = "2025-07"
ROSTER_BOARD_ID = "18414062540"
AUDITION_BOARD_ID = "3767283316"


def _roster_column_key(title: str) -> str | date:
    """Parse concert dates and same-month ranges without losing a malformed cycle."""
    header = title.strip()
    match = re.fullmatch(r"([A-Za-z]+)\s+(\d{1,2})(?:\s*-\s*(\d{1,2}))?,\s+(\d{4})", header)
    if not match:
        if re.match(r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d", header, re.I):
            raise ValueError("Malformed concert date")
        return title

    month, first, last, year = match.groups()
    start = datetime.strptime(f"{month} {first}, {year}", "%b %d, %Y").date()
    if last is None:
        return start
    end = start.replace(day=int(last))
    if end < start:
        raise ValueError("Reversed concert dates")
    return end


def _parse_roster_item(
    board_item: dict[str, Any], voice_part_metadata: dict[str, dict[str, str]]
) -> dict[str | date, str | None]:
    # report_utils imports monday for the roster board link.
    from report_utils import MondayConcertState

    name = board_item["name"]
    if not isinstance(name, str) or not name.strip():
        raise RuntimeError("Monday.com roster item has invalid name")
    ret: dict[str | date, str | None] = {"Name": name}
    for column_value in board_item["column_values"]:
        field = _roster_column_key(column_value["column"]["title"])
        text = column_value["text"]
        if text is not None and not isinstance(text, str):
            raise RuntimeError("Monday.com roster item has invalid column text")
        if isinstance(field, date) and text and text not in MondayConcertState:
            raise RuntimeError("Monday.com roster item has invalid concert text")
        # Different date labels can resolve to the same last day of a concert.
        if field in ret and ret[field] != text and (isinstance(field, date) or field in ("Name", "Email", "Voice Part")):
            raise RuntimeError("Monday.com roster item has conflicting column values")
        ret[field] = text

    if "Email" not in ret:
        raise RuntimeError("Monday.com roster item is missing an Email column")
    voice_part = ret["Voice Part"]
    if voice_part is not None:
        ret.update(voice_part_metadata[voice_part])
    return ret


def _board_items(payload: dict[str, Any]) -> list[dict[str, Any]]:
    errors = payload.get("errors", [])
    if not isinstance(errors, list) or errors:
        raise RuntimeError("Monday.com query returned GraphQL errors")

    boards = payload["data"]["boards"]
    if not isinstance(boards, list) or len(boards) != 1:
        raise RuntimeError("Monday.com query must return exactly one board")

    items = boards[0]["items_page"]["items"]
    if not isinstance(items, list):
        raise RuntimeError("Monday.com board items must be a list")
    return items


def _parse_roster_query(json_response) -> pandas.DataFrame:
    items = _board_items(json_response)
    columns = json_response["data"]["boards"][0]["columns"]
    voice_part_metadata = _parse_voice_part_column(columns)
    roster = [_parse_roster_item(item, voice_part_metadata) for item in items]

    # Check keys before pandas fills omitted entries with NaN. An explicit blank is valid.
    concerts = {key for row in roster for key in row if isinstance(key, date)}
    for column in columns:
        key = _roster_column_key(column["title"])
        if isinstance(key, date):
            concerts.add(key)
    if any(not concerts.issubset(row) for row in roster):
        raise RuntimeError("Monday.com roster item is missing a concert column")

    return pandas.DataFrame.from_records(roster)


def _parse_voice_part_column(columns: list[dict[str, Any]]) -> dict[str, dict[str, str]]:
    """Returns map from voice_part -> {sort_key: X, color: Y, border: Z}"""
    voice_col = next(c for c in columns if c["title"] == "Voice Part")
    voice_meta = json.loads(voice_col["settings_str"])
    ret: dict[str, dict[str, str]] = defaultdict(dict)
    for id, sort_key in voice_meta["labels_positions_v2"].items():
        if id in voice_meta["labels"]:
            ret[voice_meta["labels"][id]]["sort_key"] = sort_key
    for id, color_info in voice_meta["labels_colors"].items():
        if id in voice_meta["labels"]:
            ret[voice_meta["labels"][id]]["color"] = color_info["color"]
            ret[voice_meta["labels"][id]]["border"] = color_info["border"]
    return ret


def parse_audition_query(json_response) -> pandas.DataFrame:
    items = _board_items(json_response)
    if not items:
        return pandas.DataFrame(columns=["Name", "Group", "EMAIL", "RESULT"])

    records = []
    for item in items:
        records.append(_parse_audition_item(item))
    return pandas.DataFrame.from_records(records)


def _parse_audition_item(candidate: dict[str, Any]) -> dict:
    ret = {"Name": candidate["name"], "Group": candidate["group"]["title"]}
    for column_value in candidate["column_values"]:
        field = column_value["column"]["title"]
        ret[field] = column_value["text"]

    return ret


async def get_monday_roster(api_key: str) -> pandas.DataFrame:
    query = """
    query RosterDump($boardId: ID!) {
        boards(ids: [$boardId]) {
            columns {
              title
              settings_str
            }
            items_count
            items_page(limit:500) {
                cursor
                items {
                    name
                    column_values {
                        column {
                            title
                        }
                        text
                    }
                }
            }
        }
    }
    """
    results = await _query_monday(api_key, ROSTER_BOARD_ID, query)
    try:
        items = _board_items(results)
        board = results["data"]["boards"][0]
        page = board["items_page"]
        count = board["items_count"]
        if not items or type(count) is not int or count != len(items) or count > 500:
            raise ValueError
        if page.get("cursor") is not None or (count == 500 and "cursor" not in page):
            raise ValueError

        # Compare source fields before optional voice metadata is added.
        fields = [
            {_roster_column_key(value["column"]["title"]) for value in item["column_values"]}
            for item in items
        ]
        if not {"Email", "Voice Part", "Chorus Emails"}.issubset(fields[0]):
            raise ValueError
        if not any(isinstance(field, date) for field in fields[0]) or any(row != fields[0] for row in fields):
            raise ValueError
        return _parse_roster_query(results)
    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError, StopIteration):
        raise ValueError("Incomplete Monday roster") from None


async def get_monday_auditions(api_key: str) -> pandas.DataFrame:
    query = """
    query Auditions($boardId: ID!) {
        boards(ids: [$boardId]) {
            items_page(limit:500) {
                items {
                    name
                    group {
                       title
                    }
                    column_values(ids: ["email", "audition_result"]) {
                        column {
                            title
                        }
                        text
                    }
                }
            }
        }
    }
    """
    results = await _query_monday(api_key, AUDITION_BOARD_ID, query)
    return parse_audition_query(results)


async def _query_monday(api_key: str, board_id: str, graphql_query: str) -> Any:
    headers = {"Authorization": api_key, "API-Version": API_VERSION}
    vars = {"boardId": board_id}
    outer_json = {"query": graphql_query, "variables": vars}
    async with httpx.AsyncClient() as client:
        response = await client.post(url=API_URL, json=outer_json, headers=headers)
    response.raise_for_status()
    if response.status_code != httpx.codes.OK:
        raise ValueError("Incomplete Monday response")
    payload = json.loads(response.text)
    if not isinstance(payload, dict) or payload.get("errors") or not payload.get("data"):
        raise ValueError("Incomplete Monday query")
    return payload
