"""Pure domain rules shared by tests, ingestion and reports."""

from dataclasses import dataclass, asdict
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo
import hashlib
import json
import math

PACIFIC = ZoneInfo("America/Los_Angeles")


@dataclass(frozen=True)
class Rules:
    start: str
    end: str
    observed_threshold: float = 80
    speed_threshold: float = 35
    minimum_episode_minutes: int = 15
    daily_coverage: float = 0.9
    period_coverage: float = 0.8
    weekdays_only: bool = True
    dst_policy: str = "exclude_transition_days"
    spark_master: str = "local[2]"
    shuffle_partitions: int = 8
    model_version: str = "stable_sections_v2"

    def __post_init__(self):
        if date.fromisoformat(self.start) > date.fromisoformat(self.end):
            raise ValueError("start must not follow end")
        if (
            not 0 <= self.observed_threshold <= 100
            or not 0 < self.speed_threshold <= 100
        ):
            raise ValueError("invalid observation or speed threshold")
        if self.minimum_episode_minutes < 5 or self.minimum_episode_minutes % 5:
            raise ValueError("episode duration must be a positive multiple of five")
        if not 0 < self.daily_coverage <= 1 or not 0 < self.period_coverage <= 1:
            raise ValueError("coverage fractions must be in (0,1]")
        if self.dst_policy != "exclude_transition_days":
            raise ValueError(
                "Only the conservative DST exclusion policy is implemented"
            )

    @property
    def rule_id(self):
        values = {
            k: v
            for k, v in asdict(self).items()
            if k not in {"spark_master", "shuffle_partitions"}
        }
        return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()[
            :16
        ]


def calendar_days(rules):
    d = date.fromisoformat(rules.start)
    end = date.fromisoformat(rules.end)
    while d <= end:
        if not rules.weekdays_only or d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def transition_day(d):
    """Unzoned PeMS timestamps cannot safely distinguish the repeated fall hour."""
    a = datetime.combine(d, time.min, tzinfo=PACIFIC)
    b = datetime.combine(d + timedelta(days=1), time.min, tzinfo=PACIFIC)
    return a.utcoffset() != b.utcoffset()


def usable(observed, speed, flow, threshold=80):
    try:
        return (
            all(math.isfinite(float(v)) for v in [observed, speed, flow])
            and threshold <= observed <= 100
            and 0 <= speed <= 100
            and flow >= 0
        )
    except (TypeError, ValueError):
        return False


def reference_episodes(rows, threshold=35, minimum_intervals=3):
    """Independent small-data reference. Rows: (datetime, usable, speed, flow)."""
    result = []
    run = []

    def flush():
        if len(run) >= minimum_intervals:
            result.append(
                {
                    "start": run[0][0],
                    "duration_min": 5 * len(run),
                    "flow_sum": sum(r[3] for r in run),
                }
            )

    for r in sorted(rows, key=lambda x: x[0]):
        if not r[1] or not math.isfinite(r[2]) or r[2] >= threshold:
            flush()
            run = []
            continue
        if run and (
            r[0] - run[-1][0] != timedelta(minutes=5)
            or r[0].date() != run[-1][0].date()
        ):
            flush()
            run = []
        run.append(r)
    flush()
    return result
