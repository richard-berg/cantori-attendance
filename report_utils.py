from dataclasses import dataclass
from datetime import date
from enum import Enum
from html import escape
from typing import Iterable, List, Tuple

import numpy as np
import pandas

import monday


class MondayConcertState(Enum):
    YES = "Yes"
    PARTIAL = "Partial"
    MAYBE = "Maybe"
    NO = "No"


@dataclass(frozen=True)
class Email:
    subject: str
    body: str
    to: Tuple[str, ...]
    cc: Tuple[str, ...] = tuple()


SINGING_STATES = [MondayConcertState.YES.value, MondayConcertState.PARTIAL.value]
PARTIAL_STATES = [MondayConcertState.PARTIAL.value]
MAYBE_STATES = [MondayConcertState.MAYBE.value]
NO_STATES = [MondayConcertState.NO.value]


ATTENDANCE_EMAILS = (
    "attendance@cantorinewyork.com",
    "richard.berg@cantorinewyork.com",
    "sectionleaders@cantorinewyork.com",
)


def _action_item(msg: str) -> str:
    style = """
        font-size: 1.15rem;
        font-style: italic;
        background-color: #FDFD96;
    """
    return f'<span style="{style}">{msg}</span>'


def _projected_absence_details(
    df: pandas.DataFrame,
    rehearsal_col: str | date,
) -> str:
    return f"""
    <h2>Singers who are marked absent:</h2>
    {format_singers_indented(df[df[rehearsal_col] == 0])}

    <h2>Singers who are marked partial:</h2>
    {format_singers_indented(df[df[rehearsal_col] == 0.5])}

    <h2>Singers who haven't marked their plans in ChoirGenius:</h2>
    {format_singers_indented(df[df[rehearsal_col].isna()])}
    """


def weighted_absences(attendance: pandas.DataFrame, weights: dict[date, int]) -> pandas.Series:
    # floor: a partial is free at a normal rehearsal, but costs one absence at a retreat
    w = pandas.Series(
        [weights.get(c, 1) for c in attendance.columns], index=attendance.columns, dtype="Float64"
    )
    return ((1 - attendance) * w // 1).sum(axis=1).astype(int)


def format_mismatch_table(singers: pandas.DataFrame, monday_col: str, choirgenius_col: str) -> str:
    mismatch = (singers.cg == "both") & (singers[monday_col] != singers[choirgenius_col])

    df = singers[mismatch]
    if df.empty:
        return "None"

    df = df.rename(columns={monday_col: "Monday", choirgenius_col: "ChoirGenius"})
    columns = ["Name", "Monday", "ChoirGenius"]
    # Multiple auditions can repeat a mismatch. Keep distinct mailto links on singer names.
    row_key = [*columns, "Email"] if "Email" in df.columns else columns
    return _table(df.drop_duplicates(subset=row_key), columns=columns, headers=True)


def _singer_link(name: object, email: object, style: str) -> str:
    return f'<a href="mailto:{escape(str(email))}" style="{escape(style)}">{escape(str(name))}</a>'


def format_singers_oneline(singers: pandas.DataFrame) -> str:
    if singers.empty:
        return "None"

    def link_email_and_highlight_section(row: pandas.Series):
        style = f"""
            display: inline-block;
            text-decoration: none;
            color: white;
            background-color: {row["color"]};
            border: 1px;
            padding: 0.5rem 1rem;
        """
        return _singer_link(row["Name"], row["Email"], style)

    htmls = singers.apply(link_email_and_highlight_section, axis=1)
    return "\n".join(htmls.to_list())


def format_singers_indented(singers: pandas.DataFrame) -> str:
    line = format_singers_oneline(singers)
    return f'<p style="margin-left: 1.5rem">{line}</p>'


def emphasize_absences(n: int, text: str | None = None) -> str:
    """Progressively louder: plain through 2, bold at 3, bold & highlighted at 4+."""
    text = str(n) if text is None else text
    if n >= 4:
        return f'<b style="background-color: #FDFD96; padding: 0.1rem 0.3rem;">{text}</b>'
    if n == 3:
        return f"<b>{text}</b>"
    return text


def format_absence_totals(singers: pandas.DataFrame) -> str:
    col_names = {
        "Name": "Name",
        "Absences_total": "Projected<br>Total",
        "Absences_actual": "So<br>Far",
        "Partials": "Late",
    }
    df = singers.sort_values(["sort_key", "Name"])[[*col_names, "Email", "color"]].copy()
    count_columns = ["Absences_total", "Absences_actual", "Partials"]
    df[count_columns] = df[count_columns].round().astype(int)
    df["Absences_total"] = df.Absences_total.map(emphasize_absences)
    df = df.rename(columns=col_names)
    return _table(
        df, columns=list(col_names.values()), headers=True, color_names=True, centered=["Projected<br>Total"]
    )


def format_subtotals_table(df: pandas.DataFrame, indicators: dict[str, pandas.Series]) -> str:
    """Indicators: a map from column name -> boolean Series."""
    df = df.assign(**indicators)

    indicator_col_names = list(indicators.keys())
    groupby = ["Voice Part", "sort_key", "color"]
    all_cols = groupby + indicator_col_names
    display_cols = [c for c in all_cols if c not in ["sort_key", "color"]]

    df = df[all_cols].groupby(groupby).sum().reset_index().sort_values("sort_key")
    return _table(df, columns=display_cols, headers=True, totals=True)


def _merge_roster_and_projections(
    roster: pandas.DataFrame, projected_attendance: pandas.DataFrame
) -> pandas.DataFrame:
    # Reserve date keys for rehearsal marks, even when a concert falls on the same day.
    concerts = {c: f"{c}_roster" for c in roster.columns if isinstance(c, date)}
    return roster.rename(columns=concerts).merge(
        projected_attendance, on="Name", how="outer", indicator="projected"
    )


def _fill_and_sort(df: pandas.DataFrame) -> pandas.DataFrame:
    """
    Fill: df has been joined against ChoirGenius, which may not be 1:1, so we
    want to fill in NAs where we can.

    Sort: always by SATB, then by Name.
    """
    replacements = {
        "color": df.color.fillna("black"),
        "sort_key": df.sort_key.fillna(float("inf")),
        "Email": df.Email.fillna("email-is-missing"),
    }

    if "whole_name" in df.columns:
        # We've been joined against a ChoirGenius member query (not just an
        # attendance query), so we have more data with which to fill in gaps
        replacements.update(
            {
                "Name": df.Name.fillna(df.whole_name),
                "Email": df.Email.fillna(df.EMAIL),
                "Voice Part": df["Voice Part"].fillna(df.voice_part),
            }
        )

    df = df.assign(**replacements)
    df = df.sort_values(["sort_key", "Name"])
    return df


def _table(
    df: pandas.DataFrame,
    columns: List[str],
    headers: bool = False,
    totals: bool = False,
    color_names: bool = False,
    centered: Iterable[str] = (),
) -> str:
    """
    color_names: highlight the Name cell with the singer's section color.
    centered: columns to center even though their values are formatted HTML rather than ints.
    """
    tbl_style = """
        border-collapse: collapse;
        border: 2px solid #eee;
    """

    col_map = {col: n for n, col in enumerate(df.columns)}

    rows: List[str] = []
    for i, row in enumerate(df.itertuples(index=False)):
        row_bg = "white" if i % 2 == 0 else "#eee"
        row_style = f"""
            background-color: {row_bg};
        """
        cells = ""
        for j, col in enumerate(columns):
            highlight = (col == "Voice Part" or (col == "Name" and color_names)) and "color" in col_map
            # bold looks poor as white-on-color, so section-highlighted cells stay normal weight
            weight = "bold" if j == 0 and not highlight else "normal"

            cell_value = row[col_map[col]]
            if col == "Name" and "Email" in col_map:
                link_color = "color: white;" if highlight else ""
                cell_value = _singer_link(
                    cell_value, row[col_map["Email"]], f"text-decoration:none; {link_color}"
                )
            elif col in ("Name", "Monday", "ChoirGenius", "Voice Part"):
                cell_value = escape(str(cell_value))

            if col == "Name" and highlight:
                cell_style = f"""
                    padding: 0.5rem 1rem;
                    color: white;
                    background-color: {row[col_map["color"]]};
                    text-align: left;
                    font-weight: {weight};
                """
            elif col == "Voice Part" and highlight:
                cell_style = f"""
                    padding: 0.5rem 2rem;
                    color: white;
                    background-color: {row[col_map["color"]]};
                    text-align: center;
                    font-weight: {weight};
                """
            else:
                align = "center" if isinstance(cell_value, (int, np.integer)) or col in centered else "left"
                cell_style = f"""
                    padding: 0.5rem 1rem;
                    color: black;
                    text-align: {align};
                    font-weight: {weight};
                """

            cells += f'\n<td style="{escape(cell_style)}">{cell_value}</td>'

        rows.append(f'<tr style="{row_style}">{cells}</tr>')

    if headers:
        style = """
            font-weight: bold;
            font-size: 1.25rem;
            text-align: center;
            padding: 0.5rem 1rem;
            background-color: rgba(12, 100, 192, 0.125);
        """
        skip_first_header = [""] + columns[1:]
        head_cells = "\n".join(f'<th scope="col" style="{style}">{col}</th>' for col in skip_first_header)
        head = f"<tr>{head_cells}</tr>"
    else:
        head = ""

    if totals:
        style = """
            font-weight: bold;
            font-size: 1.25rem;
            text-align: center;
            padding: 0.5rem 1rem;
            background-color: rgba(12, 100, 192, 0.125);
        """
        sums = df[columns].sum(numeric_only=True)
        total_cells = "\n".join(f'<td style="{style}">{int(s)}</td>' for s in sums)
        footer = f'<tr><th scope="row" style="{style}"></th>{total_cells}</tr>'
    else:
        footer = ""

    body = "\n".join(rows)
    ret = f"""
    <table style="{tbl_style}">
        <thead>
            {head}
        </thead>
        <tbody>
            {body}
        </tbody>
        <tfoot>
            {footer}
        </tfoot>
    </table>
    """
    return ret


def _wrap_body(body: str) -> str:
    return f"""
    <body style="font-size: 100%; margin: 0px;">
        <div style="width: 600px; padding: 1rem 1.5rem;">

            {body}

            <br><hr>

            {_footer()}

        </div>
    </body>
    """


def _footer() -> str:
    roster_url = f"https://cantorinewyork.monday.com/boards/{monday.ROSTER_BOARD_ID}"
    return f"""
    <div style="font-size: 0.75rem">
        <p>
        This report was written by
        <a href="https://github.com/richard-berg/cantori-attendance">a bot</a>...
        don't shoot the messenger!
        </p>
        <p>Data sources:</p>
        <ul>
            <li><a href="https://cantori.choirgenius.com/accounts/manage">https://cantori.choirgenius.com/accounts/manage</a></li>
            <li><a href="https://cantori.choirgenius.com/report/attendance_grid_report">https://cantori.choirgenius.com/report/attendance_grid_report</a></li>
            <li><a href="https://cantori.choirgenius.com/report/attendance_grid_forecast_report">https://cantori.choirgenius.com/report/attendance_grid_forecast_report</a></li>
            <li><a href="{roster_url}">{roster_url}</a></li>
            <li><a href="https://cantorinewyork.monday.com/boards/3767283316/views/111015403">https://cantorinewyork.monday.com/boards/3767283316/views/111015403</a></li>
        </ul>
    </div>
    """
