"""Daily entry point: ingest the latest snapshot, push to Google Sheets whenever the sheet is behind the database.

Meant to be invoked by scripts/cron_ingest.sh. Kept separate from ingest.py's run() so this "only export when
something's new" decision is its own testable unit, rather than conditional logic buried in a shell script.

The last price date that reached the sheet is remembered in LAST_EXPORT_PATH, written only after every export
succeeded. A run that failed halfway (Google down, product catalog download error, ...) is therefore picked up by
the next run, even though that one finds no new rows to ingest.
"""

import logging
from datetime import date

from constants import LAST_EXPORT_PATH
from db import get_connection
from export_gdrive import export_spikes_to_gdrive
from export_premodern_bulk import export_premodern_bulk_to_gdrive
from ingest import run as run_ingest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# The export functions report problems as a returned message, not an exception - these are how those messages start.
EXPORT_ERROR_PREFIXES = ("Google Sheets error", "File system error")


def latest_catalog_date() -> date | None:
    """The newest price date in the database, None if it has no prices yet."""

    con = get_connection()
    (latest,) = con.execute("SELECT max(catalog_date) FROM prices").fetchone()
    con.close()
    return latest


def _last_exported() -> str:
    """The price date of the last fully successful export, empty if there is none on record."""

    return LAST_EXPORT_PATH.read_text(encoding="utf-8").strip() if LAST_EXPORT_PATH.exists() else ""


def run() -> None:
    """Ingest the latest snapshot; push to Google Sheets if new rows arrived or the last push did not succeed."""

    new_rows = run_ingest()
    latest = latest_catalog_date()
    if latest is None or (not new_rows and _last_exported() == str(latest)):
        logger.info("No new data this run - skipping Google Sheets export.")
        return

    logger.info("%d new rows, latest prices %s - exporting to Google Sheets.", new_rows, latest)
    results = [export_spikes_to_gdrive(), export_premodern_bulk_to_gdrive()]
    for result in results:
        logger.info(result)

    errors = [result for result in results if result.startswith(EXPORT_ERROR_PREFIXES)]
    if errors:
        raise RuntimeError("; ".join(errors))
    LAST_EXPORT_PATH.write_text(f"{latest}\n", encoding="utf-8")


if __name__ == "__main__":
    run()
