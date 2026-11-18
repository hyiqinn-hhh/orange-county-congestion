import pandas as pd
import pytest
from oc_congestion.batch import metadata_versions


def test_mainline_version_ends_when_station_changes_type(tmp_path):
    pd.DataFrame([{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "ML"}]).to_csv(
        tmp_path / "meta_2022_01_01.txt", sep="\t", index=False
    )
    pd.DataFrame([{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "HV"}]).to_csv(
        tmp_path / "meta_2023_01_01.txt", sep="\t", index=False
    )
    result = metadata_versions(tmp_path)
    assert len(result) == 1 and result.iloc[0].valid_to == "2023-01-01"


def test_duplicate_station_snapshot_rejected(tmp_path):
    pd.DataFrame([{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "ML"}] * 2).to_csv(
        tmp_path / "meta_2022_01_01.txt", sep="\t", index=False
    )
    with pytest.raises(ValueError, match="Duplicate"):
        metadata_versions(tmp_path)


def test_removed_station_does_not_remain_current(tmp_path):
    pd.DataFrame([{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "ML"}]).to_csv(
        tmp_path / "meta_2022_01_01.txt", sep="\t", index=False
    )
    pd.DataFrame([{"ID": 2, "Fwy": 5, "Dir": "N", "Type": "ML"}]).to_csv(
        tmp_path / "meta_2023_01_01.txt", sep="\t", index=False
    )
    result = metadata_versions(tmp_path).set_index("station_id")
    assert result.loc[1, "valid_to"] == "2023-01-01"
    assert result.loc[2, "valid_from"] == "2023-01-01"


def test_renamed_station_at_same_postmile_is_one_section(tmp_path):
    for day, name in [("2022_01_01", "Old name"), ("2023_01_01", "New name")]:
        pd.DataFrame(
            [
                {
                    "ID": 1,
                    "Fwy": 5,
                    "Dir": "N",
                    "Type": "ML",
                    "Abs_PM": 10.25,
                    "Name": name,
                }
            ]
        ).to_csv(tmp_path / f"meta_{day}.txt", sep="\t", index=False)
    result = metadata_versions(tmp_path)
    assert result.station_version_id.nunique() == 2
    assert result.section_id.nunique() == 1


def test_relocated_station_is_a_new_section(tmp_path):
    for day, pm in [("2022_01_01", 10.25), ("2023_01_01", 11.25)]:
        pd.DataFrame(
            [{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "ML", "Abs_PM": pm}]
        ).to_csv(tmp_path / f"meta_{day}.txt", sep="\t", index=False)
    assert metadata_versions(tmp_path).section_id.nunique() == 2


def test_duplicate_same_snapshot_across_files_rejected(tmp_path):
    for prefix in ["a", "b"]:
        pd.DataFrame([{"ID": 1, "Fwy": 5, "Dir": "N", "Type": "ML"}]).to_csv(
            tmp_path / f"{prefix}_2022_01_01.txt", sep="\t", index=False
        )
    with pytest.raises(ValueError, match="Duplicate"):
        metadata_versions(tmp_path)
