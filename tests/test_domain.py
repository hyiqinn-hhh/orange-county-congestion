from datetime import date, datetime, timedelta
import pytest
from oc_congestion.domain import (
    Rules,
    usable,
    reference_episodes,
    transition_day,
    calendar_days,
)


def test_rule_id_ignores_execution_resources_but_not_analysis():
    a = Rules("2025-10-06", "2025-10-17")
    assert (
        a.rule_id == Rules("2025-10-06", "2025-10-17", spark_master="local[8]").rule_id
    )
    assert a.rule_id != Rules("2025-10-06", "2025-10-17", speed_threshold=40).rule_id


@pytest.mark.parametrize(
    "args",
    [
        (100, float("nan"), 10),
        (100, 30, float("inf")),
        (101, 30, 10),
        (100, 101, 10),
        (0, 30, 100),
        (100, 30, -1),
        (None, 30, 10),
    ],
)
def test_unusable_values(args):
    assert not usable(*args)


def test_zero_flow_is_not_missing():
    assert usable(100, 0, 0)


def test_missing_interval_breaks_episode():
    t = datetime(2025, 10, 6, 8)
    rows = [(t + timedelta(minutes=m), True, 30, 10) for m in [0, 5, 15, 20, 25]]
    assert reference_episodes(rows) == [
        {"start": t + timedelta(minutes=15), "duration_min": 15, "flow_sum": 30}
    ]


def test_quality_and_threshold_break_episode():
    t = datetime(2025, 10, 6, 8)
    rows = [
        (t + timedelta(minutes=5 * i), i != 2, 35 if i == 5 else 30, 1)
        for i in range(9)
    ]
    assert reference_episodes(rows) == [
        {"start": t + timedelta(minutes=30), "duration_min": 15, "flow_sum": 3}
    ]


def test_runs_do_not_cross_day_boundary():
    t = datetime(2025, 10, 6, 23, 50)
    assert (
        reference_episodes(
            [(t + timedelta(minutes=5 * i), True, 30, 1) for i in range(4)]
        )
        == []
    )


def test_dst_and_expected_calendar():
    assert transition_day(date(2025, 11, 2)) and transition_day(date(2025, 3, 9))
    assert not transition_day(date(2025, 10, 6))
    assert len(list(calendar_days(Rules("2025-10-06", "2025-10-17")))) == 10
