import json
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
    """Concert columns may name a range such as Oct 30-31, 2026."""
    try:
        if "-" in title:
            first_date = title[title.index(" ") + 1 : title.index("-") + 1]
            end = title.replace(first_date, "")
        else:
            end = title
        return datetime.strptime(end, r"%b %d, %Y").date()
    except ValueError:
        return title


def _parse_roster_item(
    board_item: dict[str, Any], voice_part_metadata: dict[str, dict[str, str]]
) -> dict[str | date, str]:
    ret: dict[str | date, str] = {"Name": board_item["name"]}
    for column_value in board_item["column_values"]:
        key = _roster_key(column_value["column"]["title"])
        if key in ret:
            raise ValueError("Ambiguous Monday roster column")
        ret[key] = column_value["text"]

    voice_part = ret["Voice Part"]
    ret.update(voice_part_metadata[voice_part])  # type: ignore
    return ret


def _parse_roster_query(json_response) -> pandas.DataFrame:
    # A partial board can otherwise look like a complete, smaller roster.
    try:
        boards = json_response["data"]["boards"]
        if len(boards) != 1:
            raise ValueError
        board = boards[0]
        page = board["items_page"]
        items = page["items"]
        if not isinstance(items, list) or not items or page.get("cursor") is not None:
            raise ValueError
        if len(items) >= 500 and "cursor" not in page:
            raise ValueError
        count = board.get("items_count", len(items))
        if type(count) is not int or count != len(items):
            raise ValueError

        voice_part_metadata = _parse_voice_part_column(json_response)
        roster = [_parse_roster_item(item, voice_part_metadata) for item in items]
        required = {"Name", "Voice Part", "Email", "Chorus Emails", "sort_key", "color"}
        columns = roster[0].keys()
        if not required.issubset(columns) or not any(isinstance(c, date) for c in columns):
            raise ValueError
        # A truncated response can omit the same concert from every item.
        declared = {_roster_key(column["title"]) for column in board["columns"]}
        if any(isinstance(key, date) and key not in columns for key in declared):
            raise ValueError
        if any(row.keys() != columns for row in roster):
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, StopIteration):
        raise ValueError("Incomplete Monday roster") from None
    return pandas.DataFrame.from_records(roster)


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
    result = json.loads(response.text)
    if not isinstance(result, dict) or result.get("errors") or not result.get("data"):
        raise ValueError("Incomplete Monday query")
    return result
