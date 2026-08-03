"""Local-hour <-> UTC-hour conversion for per-user delivery scheduling.

The scheduler (newsagg/scheduler/main.py -> brief_engine.run_hour) only
ever compares against User.delivery_hour_utc — it has no timezone
awareness and stays that way. This module is the one place that converts
a user's stated local hour + IANA timezone into the UTC hour stored on
that column, so every other part of the pipeline is untouched.

Anchored to "today" rather than a fixed reference date so DST is handled
correctly for the current date; a stored delivery_hour_utc can drift by an
hour across a DST transition until the user next touches /schedule or
/timezone (same "v1 stores, doesn't continuously reconvert" trade-off the
schema comment already called out — this just makes the initial
conversion correct instead of assuming UTC).
"""
import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def local_hour_to_utc(local_hour: int, tz_name: str) -> int:
    """Converts `local_hour` (0-23) in `tz_name` to the equivalent UTC hour.

    Falls back to treating `local_hour` as already UTC if `tz_name` is
    unknown/invalid, rather than raising — scheduling must never break
    because of a bad timezone string.
    """
    try:
        tz = ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        return local_hour

    local_dt = datetime.datetime.now(tz).replace(
        hour=local_hour, minute=0, second=0, microsecond=0
    )
    return local_dt.astimezone(datetime.timezone.utc).hour
