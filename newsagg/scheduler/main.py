"""Asyncio scheduler service (ADR-6 — one long-running, dependency-free
1-minute-tick loop instead of a workflow-orchestrator framework; hour-gated
brief delivery + daily 03:00 UTC retention cleanup).
"""
import asyncio
import datetime
import logging

from newsagg.processor.brief_engine import run_hour

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

TICK_SECONDS = 60


def _next_hour_boundary(now: datetime.datetime) -> datetime.datetime:
    return (now.replace(minute=0, second=0, microsecond=0) + datetime.timedelta(hours=1))


def _log_next_run(now: datetime.datetime) -> None:
    next_run = _next_hour_boundary(now)
    # now/next_run are UTC (the scheduler's actual clock — matches
    # delivery_hour_utc); .astimezone() with no args converts to this
    # machine's local zone purely for display, so the message reads on the
    # same clock as logging's %(asctime)s prefix.
    next_run_local = next_run.astimezone()
    logger.info(
        "Next hourly check at %02d:%02d (in %s).",
        next_run_local.hour, next_run_local.minute, next_run - now,
    )


async def run():
    """One iteration per minute, forever. Every branch is individually
    guarded so a failure in one (e.g. run_hour blowing up because Chroma or
    the LLM gateway is down) never takes out the other or kills the loop.
    """
    logger.info("Scheduler started.")
    _log_next_run(datetime.datetime.now(datetime.timezone.utc))
    while True:
        try:
            now = datetime.datetime.now(datetime.timezone.utc)

            if now.minute == 0:
                try:
                    await run_hour(now)
                except Exception as e:  # noqa: BLE001 — scheduler must never die
                    logger.error("run_hour failed for %s: %s", now.isoformat(), e)

                if now.hour == 3:
                    try:
                        from newsagg.storage.cleanup import prune_expired
                        prune_expired()
                    except Exception as e:  # noqa: BLE001 — scheduler must never die
                        logger.error("prune_expired failed: %s", e)

                _log_next_run(now)
        except Exception as e:  # noqa: BLE001 — belt-and-suspenders around the tick itself
            logger.error("Scheduler tick failed: %s", e)

        await asyncio.sleep(TICK_SECONDS)


def main():
    """Entry point for the `newsagg-scheduler` console script."""
    asyncio.run(run())


if __name__ == "__main__":
    main()
