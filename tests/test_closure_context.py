import pandas as pd
import pytest
from oc_congestion.closure_context import join_context


def closure(**changes):
    row = dict(closure_key="c",revision="a",source_epoch=100.,fetched_epoch=110.,
               freeway=55,direction="N",begin_name="MacArthur",end_name="Dyer",
               status="upcoming",work="Bridge work",start_epoch=200.,end_epoch=300.,
               facility="Mainline",coordinates_valid=True,latitude=33.7,longitude=-117.86)
    return row | changes


def sections():
    return pd.DataFrame([dict(section_id="s",station_id=1,Name="MacArthur",Fwy=55,Dir="N",
                             Latitude=33.7,Longitude=-117.86,eligible_days=900,congested_days=800,
                             recurrence=800/900,mean_episode_min=120.)])


def test_revision_deduplication_and_spatial_identity():
    rows = [closure(),closure(revision="b",source_epoch=105.,fetched_epoch=120.),
            closure(closure_key="opposite",direction="S"),
            closure(closure_key="other_route",freeway=5),
            closure(closure_key="distant",latitude=34.),
            closure(closure_key="ramp",facility="On Ramp"),
            closure(closure_key="cancelled",status="cancelled")]
    got = join_context(rows, sections())
    assert len(got) == 1
    assert got.iloc[0].fetched_epoch == 120.
    assert got.iloc[0].distance_miles == pytest.approx(0.)


def test_revised_closure_moves_out_of_radius_and_invalid_radius():
    assert join_context([closure(),closure(revision="b",source_epoch=120.,latitude=34.)], sections()).empty
    with pytest.raises(ValueError):
        join_context([closure()], sections(), radius_miles=0)
