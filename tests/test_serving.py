from datetime import date

import pandas as pd
import pytest

from oc_congestion.serving import read_section_days


@pytest.fixture
def calendar_file(tmp_path):
    frame = pd.DataFrame({
        "section_id": ["A", "B", "A", "B", "A"],
        "date": [date(2025, 1, 2), date(2025, 1, 2), date(2025, 1, 3),
                 date(2025, 1, 3), date(2025, 1, 6)],
        "coverage": [1.0, 1.0, 0.4, 1.0, 1.0],
        "eligible": [True, True, False, True, True],
        "episodes": [1, 2, 0, 1, 0],
        "episode_minutes": [15, 35, 0, 20, 0],
        "congested_flow": [1400.0, 2800.0, 0.0, 1900.0, 0.0],
        "unused_source_field": ["not needed for display"] * 5,
    })
    path = tmp_path / "station_day.parquet"
    frame.to_parquet(path, index=False, row_group_size=2)
    return path, frame


def test_section_detail_preserves_calendar_gaps_and_zero_episode_days(calendar_file):
    path, source = calendar_file
    result = read_section_days(path, "section_id", "A")
    expected = source.loc[source.section_id.eq("A"), result.columns].reset_index(drop=True)
    pd.testing.assert_frame_equal(result, expected)
    assert result.eligible.tolist() == [True, False, True]
    assert result.episode_minutes.tolist() == [15, 0, 0]
    assert "unused_source_field" not in result


def test_section_detail_has_no_rows_for_an_unmatched_location(calendar_file):
    path, _ = calendar_file
    result = read_section_days(path, "section_id", "unknown")
    assert result.empty
    assert {"date", "eligible", "episode_minutes"}.issubset(result.columns)
