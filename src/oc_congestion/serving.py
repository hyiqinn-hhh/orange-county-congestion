"""Bounded reads for the dashboard's selected historical section."""

from pathlib import Path

import pyarrow.dataset as ds


def read_section_days(path, identity, section_id):
    """Read the selected section and displayed columns without a full pandas table.

    All calendar days remain in the result, including ineligible days and eligible
    days without episodes. Arrow applies the section predicate while scanning the
    Parquet file, before converting the bounded result to pandas.
    """
    if identity not in {"section_id", "station_version_id"}:
        raise ValueError("Daily detail requires a physical-section or station-version key")
    columns = [
        identity, "date", "coverage", "eligible", "episodes",
        "episode_minutes", "congested_flow",
    ]
    source = ds.dataset(str(Path(path)), format="parquet")
    return source.scanner(
        columns=columns,
        filter=ds.field(identity) == section_id,
        batch_size=16_384,
        batch_readahead=1,
        fragment_readahead=1,
        use_threads=False,
    ).to_table().to_pandas()
