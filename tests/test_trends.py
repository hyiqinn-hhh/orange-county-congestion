import pandas as pd
import pytest
from oc_congestion.trends import matched_annual


def test_matched_cohort_excludes_incomplete_location():
    days = pd.DataFrame(
        [
            {
                "section_id": section,
                "date": date,
                "eligible": True,
                "episodes": 1,
                "episode_minutes": minutes,
                "congested_flow": 100,
            }
            for section, date, minutes in [
                ("a", "2022-12-30", 15),
                ("a", "2023-01-02", 30),
                ("b", "2023-01-02", 90),
            ]
        ]
    )
    config = {
        "start": "2022-12-30",
        "end": "2023-01-02",
        "weekdays_only": True,
        "period_coverage": 0.8,
    }
    rows, summary = matched_annual(days, config)
    assert set(rows.section_id) == {"a"}
    assert summary.sections.tolist() == [1, 1]
    assert summary.mean_episode_min.tolist() == [15, 30]
    with pytest.raises(ValueError, match="Duplicate"):
        matched_annual(pd.concat([days, days.iloc[:1]]), config)
