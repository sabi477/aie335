"""Lab 05, H2 - the better gate: the mean of the last seven published days, without Airflow or S3."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))   # so that quality_tasks is found
from quality_tasks import baseline                  # noqa: E402 - after the path is set


def test_no_history_no_baseline():
    assert baseline([]) is None


def test_baseline_is_the_mean_of_the_last_seven_days():
    history = [{"date": f"2026-11-{d:02d}", "revenue": 100.0 * d} for d in range(1, 11)]   # 10 days
    assert baseline(history) == 700.0              # days 4..10: (400 + ... + 1000) / 7
