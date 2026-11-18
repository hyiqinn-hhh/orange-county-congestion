import json
import sqlite3
from oc_congestion.live import normalize, consume_batch, current_snapshot


def closure():
    return {
        "lcs": {
            "index": "x",
            "recordTimestamp": {"recordEpoch": "1000"},
            "location": {
                "travelFlowDirection": "North",
                "begin": {
                    "beginDistrict": "12",
                    "beginRoute": "I-5",
                    "beginLocationName": "A",
                    "beginLatitude": "33.7",
                    "beginLongitude": "-117.8",
                    "beginPostmile": "5",
                },
                "end": {"endLocationName": "B", "endPostmile": "6"},
            },
            "closure": {
                "closureID": "C1",
                "logNumber": "1",
                "closureTimestamp": {
                    "closureStartEpoch": "900",
                    "closureEndEpoch": "2000",
                },
                "code1097": {"isCode1097": "false"},
                "code1022": {"isCode1022": "false"},
            },
        }
    }


def test_planned_window_is_not_confirmed_active():
    x = normalize(closure(), 1100)
    assert x["status"] == "scheduled_window"
    c = closure()
    c["lcs"]["closure"]["code1097"]["isCode1097"] = "true"
    assert normalize(c, 1100)["status"] == "active_reported"


def test_invalid_coordinates_are_not_mapped():
    c = closure()
    c["lcs"]["location"]["begin"]["beginLatitude"] = "0.000001"
    x = normalize(c, 1100)
    assert x["latitude"] is None and not x["coordinates_valid"]


def test_retries_duplicates_and_older_updates(tmp_path):
    p = tmp_path / "state.sqlite"
    original = normalize(closure(), 1100)
    consume_batch([original, original], 0, p)
    consume_batch([original], 0, p)
    newer = dict(
        original, revision="new", source_epoch=1200, fetched_epoch=1201, status="ended"
    )
    consume_batch([newer], 1, p)
    consume_batch([original], 2, p)
    db = sqlite3.connect(p)
    assert db.execute("SELECT count(*) FROM revisions").fetchone()[0] == 2
    assert db.execute("SELECT count(*) FROM batches").fetchone()[0] == 3
    assert (
        json.loads(db.execute("SELECT payload FROM latest").fetchone()[0])["status"]
        == "ended"
    )


def test_full_snapshot_retracts_absent_closures_and_ignores_old_polls(tmp_path):
    p = tmp_path / "state.sqlite"
    a = normalize(closure(), 1100)
    other = closure()
    other["lcs"]["closure"]["closureID"] = "C2"
    b = normalize(other, 1100)
    consume_batch([a, b], 0, p)
    ended = dict(
        a, revision="ended", source_epoch=1200, fetched_epoch=1201, status="ended"
    )
    consume_batch([ended], 1, p)
    assert [r["closure_key"] for r in current_snapshot(p)] == [a["closure_key"]]
    consume_batch([dict(b, fetched_epoch=1150)], 2, p)
    assert [r["closure_key"] for r in current_snapshot(p)] == [a["closure_key"]]
    consume_batch(
        [dict(a, revision="stale", source_epoch=900, fetched_epoch=1300)], 3, p
    )
    result = current_snapshot(p)
    assert (
        result[0]["status"] == "ended" and result[0]["seen_in_snapshot_epoch"] == 1300
    )


def test_collector_retains_snapshot_and_continues_after_failure(tmp_path, monkeypatch):
    from oc_congestion import live
    import subprocess

    attempts = iter([subprocess.CalledProcessError(22, ["curl"]), {"rows": 2}])

    def fake_fetch(root):
        value = next(attempts)
        if isinstance(value, Exception):
            raise value
        return value

    waits = []
    monkeypatch.setattr(live, "fetch_once", fake_fetch)
    monkeypatch.setattr(live.time, "sleep", waits.append)
    live.collect(tmp_path, polls=2, interval=300)
    import json

    failure = json.loads((tmp_path / "poll_failures.jsonl").read_text())
    assert failure["last_successful_snapshot_retained"] is True
    assert waits == [300]
    assert next(attempts, None) is None
