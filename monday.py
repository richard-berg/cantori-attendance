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


def _roster_key(title: str) -> str | date:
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


def _parse_roster_item(board_item: dict[str, Any]) -> dict[str | date, str]:
    ret: dict[str | date, str] = {"Name": board_item["name"]}
    for column_value in board_item["column_values"]:
        key = _roster_key(column_value["column"]["title"])
        if key in ret:
            raise ValueError("Ambiguous Monday roster column")
        ret[key] = column_value["text"]
    return ret


def _roster_records(json_response) -> list[dict[str | date, str]]:
    try:
        (board,) = json_response["data"]["boards"]
        page = board["items_page"]
        items = page["items"]
        count = board["items_count"]
        if not isinstance(items, list) or not items or type(count) is not int or count != len(items):
            raise ValueError
        if page.get("cursor") is not None or count > 500 or (count == 500 and "cursor" not in page):
            raise ValueError

        roster = [_parse_roster_item(item) for item in items]
        columns = roster[0].keys()
        required = {"Name", "Voice Part", "Email", "Chorus Emails"}
        if not required.issubset(columns) or not any(isinstance(c, date) for c in columns):
            raise ValueError
        if any(row.keys() != columns for row in roster):
            raise ValueError
        # A truncated response can omit a whole concert from every row.
        declared = {_roster_key(column["title"]) for column in board["columns"]}
        if any(isinstance(key, date) and key not in columns for key in declared):
            raise ValueError

        # A blank voice part has no derived sort order or colors. Check the
        # source columns above before adding optional presentation metadata.
        metadata = _parse_voice_part_column(json_response)
        for row in roster:
            row.update(metadata.get(row["Voice Part"], {}).items())
        return roster
    except (AttributeError, KeyError, TypeError, ValueError, StopIteration):
        raise ValueError("Incomplete Monday roster") from None


def _parse_roster_query(json_response) -> pandas.DataFrame:
    return pandas.DataFrame.from_records(_roster_records(json_response))


def _parse_voice_part_column(json_response) -> dict[str, dict[str, str]]:
    """Returns map from voice_part -> {sort_key: X, color: Y, border: Z}"""
    columns = json_response["data"]["boards"][0]["columns"]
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
    items = json_response["data"]["boards"][0]["items_page"]["items"]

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
    return _parse_roster_query(results)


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
    if response.status_code == httpx.codes.PARTIAL_CONTENT:
        raise ValueError("Incomplete Monday response")
    payload = json.loads(response.text)
    if not isinstance(payload, dict) or payload.get("errors") or not payload.get("data"):
        raise ValueError("Incomplete Monday query")
    return payload
