import pandas as pd
import pytest
from oc_congestion.atlas import checked_query_rankings


def test_database_snapshot_rejects_other_cohorts_and_changed_metrics():
    expected = pd.DataFrame(
        [
            {
                "section_id": "a",
                "Name": "Location",
                "eligible_days": 10,
                "congested_days": 5,
                "recurrence": 0.5,
                "mean_episode_min": 15.0,
            }
        ]
    )
    records = [
        {
            "_id": "a",
            "eligible_days": 10,
            "congested_days": 5,
            "recurrence": 0.5,
            "mean_episode_min": 15.0,
        }
    ]
    checked = checked_query_rankings(expected, records)
    assert checked.Name.tolist() == ["Location"]
    assert checked.recurrence.tolist() == [0.5]
    with pytest.raises(AssertionError, match="cohorts"):
        checked_query_rankings(expected, [{**records[0], "_id": "b"}])
    with pytest.raises(AssertionError, match="mean_episode_min"):
        checked_query_rankings(expected, [{**records[0], "mean_episode_min": 14.0}])
    with pytest.raises(pd.errors.MergeError):
        checked_query_rankings(expected, records + records)
