from datetime import date

import pytest

import daily


@pytest.fixture
def job(monkeypatch, tmp_path):
    """daily.py with ingest and both exports faked. Tweak the returned dict to shape a run."""

    state = {"new_rows": 0, "latest": date(2026, 1, 2), "spikes": "Success: ok", "bulk": "Success: ok", "calls": []}

    def fake_export(name):
        def export():
            state["calls"].append(name)
            return state[name]

        return export

    monkeypatch.setattr(daily, "LAST_EXPORT_PATH", tmp_path / "last_export")
    monkeypatch.setattr(daily, "run_ingest", lambda: state["new_rows"])
    monkeypatch.setattr(daily, "latest_catalog_date", lambda: state["latest"])
    monkeypatch.setattr(daily, "export_spikes_to_gdrive", fake_export("spikes"))
    monkeypatch.setattr(daily, "export_premodern_bulk_to_gdrive", fake_export("bulk"))
    return state


def test_run_exports_when_new_rows_arrived(job):
    job["new_rows"] = 5

    daily.run()

    assert job["calls"] == ["spikes", "bulk"]


def test_run_skips_export_when_the_latest_date_was_already_exported(job):
    job["new_rows"] = 5
    daily.run()
    job["calls"].clear()
    job["new_rows"] = 0

    daily.run()

    assert job["calls"] == []


def test_run_skips_export_when_the_database_is_empty(job):
    job["latest"] = None

    daily.run()

    assert job["calls"] == []


@pytest.mark.parametrize("error", ["Google Sheets error: quota", "File system error: timeout"])
def test_failed_export_raises_and_is_retried_on_the_next_run(job, error):
    job["new_rows"] = 5
    job["spikes"] = error

    with pytest.raises(RuntimeError, match=error):
        daily.run()
    assert job["calls"] == ["spikes", "bulk"]  # one failing tab does not stop the other

    job["calls"].clear()
    job["new_rows"] = 0
    job["spikes"] = "Success: ok"
    daily.run()

    assert job["calls"] == ["spikes", "bulk"]


def test_run_exports_rows_left_behind_by_a_run_that_crashed_after_ingesting(job, monkeypatch):
    def crash():
        raise OSError("product catalog download failed")

    with monkeypatch.context() as patch:
        patch.setattr(daily, "run_ingest", crash)
        with pytest.raises(OSError, match="product catalog"):
            daily.run()

    daily.run()

    assert job["calls"] == ["spikes", "bulk"]
