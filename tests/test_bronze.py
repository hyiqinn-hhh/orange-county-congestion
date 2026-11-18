import csv
import gzip
import duckdb
import pytest
from oc_congestion.bronze import ingest_file


def source(tmp_path, rows):
    p = tmp_path / "d12_text_station_5min_2023_02_01.txt.gz"
    with gzip.open(p, "wt") as f:
        csv.writer(f).writerows(rows)
    return p


def row(timestamp, district="12"):
    return [
        timestamp,
        "1200001",
        district,
        "5",
        "N",
        "ML",
        "0.5",
        "15",
        "100",
        "5",
        "0.1",
        "30",
    ]


def test_appended_next_day_is_preserved_separately(tmp_path):
    p = source(tmp_path, [row("02/01/2023 23:55:00"), row("02/02/2023 00:00:00")])
    root = tmp_path / "landed"
    r = ingest_file(p, root)
    assert r["source_rows"] == 2 and r["mainline_rows"] == 1
    assert r["quarantined_out_of_date_rows"] == 1
    c = duckdb.connect()
    assert (
        c.execute(
            "SELECT c0 FROM read_parquet(?)", [str(root / "traffic/2023-02-01.parquet")]
        ).fetchone()[0]
        == "02/01/2023 23:55:00"
    )
    assert (
        c.execute(
            "SELECT actual_date FROM read_parquet(?)",
            [str(root / "quarantine/2023-02-01.parquet")],
        ).fetchone()[0]
        == "2023-02-02"
    )


@pytest.mark.parametrize("record", [row("invalid"), row("02/01/2023 00:00:00", "11")])
def test_malformed_or_wrong_district_fails_closed(tmp_path, record):
    p = source(tmp_path, [record])
    root = tmp_path / "landed"
    with pytest.raises(ValueError, match="malformed or wrong-district"):
        ingest_file(p, root)
    assert not (root / "audit/2023-02-01.json").exists()
