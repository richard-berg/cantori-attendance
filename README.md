# cantori-attendance
Automate attendance reports

## Preview reports locally

Sign in with an Azure identity that can read the Monday and ChoirGenius secrets
from Key Vault (for example, via `az login`). In VS Code, run one of the
**Preview attendance report**, **Preview projected attendance report**,
**Preview consistency report**, **Preview member nag**,
**Preview looking ahead report**, or **Preview welcome email** launch configurations.
Alternatively, run `.venv/Scripts/python.exe preview_report.py attendance_report`
from the project root (use the Python executable in `.venv/bin` on Unix).

The preview fetches live data and writes the email HTML to `previews/` without
using Microsoft Graph or sending mail. You can preview reports outside their
normal send schedule.

You can preview projected attendance for a future rehearsal before the report
is due. If the current cycle has no rehearsal today or later (New York time),
there is no projected report. The command creates no file and warns that any
previous preview is stale. It leaves that file unchanged.

Member nags and welcome emails preview only the first eligible member. If no
member is eligible, the command writes no new file. The looking ahead report
also writes no file during the last cycle of the season.

Git ignores preview files because they may contain personal data. Open the
generated file in a browser to inspect it.

## Looking ahead report

The timer schedules the Looking Ahead report halfway between the first
rehearsal and the concert, and 14 days before the concert. If those dates
coincide, the timer sends only one staff report. For example, with a first
rehearsal on October 3 and a concert on October 31, both dates fall on
October 17.

The report goes to attendance@, Richard, and Janara. It lists next-cycle
"Maybes", returning members, accepted auditionees who are sitting out the
current cycle, next-cycle singers who aren't active in ChoirGenius, and
likely departures.

The timer sends welcomes 14 days before the current cycle's concert, even
when that date is also the midpoint. Returning members and accepted
auditionees joining the next cycle each receive one welcome email if they
have an email address on file. Nothing is sent during the last cycle of the
season.

## Redirecting all email to one person

Set the `REDIRECT_ALL_EMAIL_TO` app setting to an email address, and every email the app
sends goes only to that address. The intended recipients are shown in the subject. This
applies to both the timers and the `post_*` HTTP functions, so it's a safe way to try out
a deployment. Real recipients get nothing while it's set.

    az functionapp config appsettings set -g cantoriattendance -n <app> --settings REDIRECT_ALL_EMAIL_TO=you@example.com

To go back to normal, delete the setting or make it blank.

## Testing & upgrades

Pull requests to `main` and pushes to `main` run [Python CI](.github/workflows/ci.yml)
on Linux with Python 3.13. The required checks are Ruff correctness and security
rules (`lint`), mypy over all top-level modules (`typecheck`), and dependency
consistency plus the complete unittest suite (`test`). Tests run offline with
the Azure Functions loader installed. A skipped test fails CI.

After installing `requirements-dev.txt`, run the checks from the repository root.

    python -m pip check
    python -m mypy --follow-imports=skip *.py
    python -m pip install ruff==0.17.8
    python -m ruff check --select E9,F63,F7,F82,B023,S102,S307,S506 .

    .venv/Scripts/python.exe -m unittest

Dependencies are deliberately unpinned, so run the tests against the latest versions
before deploying: `pip install --upgrade --upgrade-strategy eager -r requirements-dev.txt`.

`test_end_to_end.py` runs every deployed function using the real libraries, redirecting
their network traffic to a local fake of Monday.com, ChoirGenius, Key Vault, managed
identity, and Microsoft Graph (`fake_cloud.py`). It never touches live services.
