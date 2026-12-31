"""
Tests for the days loaded by curated_softpath_hl7_exome_genome.
"""
import pendulum
import pytest
from airflow import macros

from lib.config import LOCAL_TZ


@pytest.mark.parametrize("start_date, end_date, interval_start, interval_end, expected", [
    # daily run: the day of the triggering run
    (None, None, (2026, 12, 15), (2026, 12, 16), ("2026-12-15", "2026-12-16")),
    # several triggering runs: all their days
    (None, None, (2026, 12, 10), (2026, 12, 16), ("2026-12-10", "2026-12-16")),
    # manual run: the last day is included, over a year change
    ("2017-01-01", "2025-12-31", (2026, 12, 16), (2026, 12, 16), ("2017-01-01", "2026-01-01")),
    # manual run with start_date only: up to the day before the trigger
    ("2026-12-01", None, (2026, 12, 16), (2026, 12, 16), ("2026-12-01", "2026-12-16")),
    # manual run with end_date only: from the day of the trigger
    (None, "2026-12-20", (2026, 12, 16), (2026, 12, 16), ("2026-12-16", "2026-12-21")),
    # manual run without dates: an empty range, refused by the ETL
    (None, None, (2026, 12, 16), (2026, 12, 16), ("2026-12-16", "2026-12-16")),
])
def test_days_loaded(dag_bag, start_date, end_date, interval_start, interval_end, expected):
    task = dag_bag.dags["curated_softpath_hl7_exome_genome"].get_task(
        "curated_softpath_hl7_oru_r01_obx_exome_genome_documents")
    context = {
        "params": {"start_date": start_date, "end_date": end_date},
        "macros": macros,
        "data_interval_start": pendulum.datetime(*interval_start, 1, tz=LOCAL_TZ).in_timezone("UTC"),
        "data_interval_end": pendulum.datetime(*interval_end, 1, tz=LOCAL_TZ).in_timezone("UTC")
    }
    arguments = task.render_template(task.arguments, context)
    assert (arguments[arguments.index("--start-date") + 1], arguments[arguments.index("--end-date") + 1]) == expected
