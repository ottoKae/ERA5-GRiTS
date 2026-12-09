"""Low-frequency NCSS operation using the existing resumable processor."""

from datetime import datetime
import json
import math
import time

from .pipeline import process


def download(config, *, success_interval_seconds=60, rate_limit_cooldown_seconds=7200,
             max_rate_limit_pauses=3):
    if config.download_route != "ncss" or config.workers != 1:
        raise ValueError("download requires the NCSS route and workers=1")
    if any(not math.isfinite(value) or value <= 0 for value in
           (success_interval_seconds, rate_limit_cooldown_seconds)):
        raise ValueError("download intervals must be positive finite seconds")
    if not isinstance(max_rate_limit_pauses, int) or max_rate_limit_pauses < 0:
        raise ValueError("max_rate_limit_pauses must be a nonnegative integer")

    cooldown_path = config.output_root / "metadata" / "ncar" / "ncss-cooldown.json"
    pauses = 0
    while True:
        announced = False
        # Wait outside process(): source cooldown is not a stalled transfer.
        while cooldown_path.exists():
            state = json.loads(cooldown_path.read_text(encoding="utf-8"))
            remaining = datetime.fromisoformat(state["not_before_utc"]).timestamp() - time.time()
            if remaining <= 0:
                break
            if not announced:
                print(f"NCSS waiting until {state['not_before_utc']}; no requests during cooldown",
                      flush=True)
                announced = True
            time.sleep(min(remaining, 60))

        result = process(
            config, max_attempts=1, stop_on_rate_limit=True, stop_on_failure=True,
            success_interval_seconds=success_interval_seconds,
            rate_limit_cooldown_seconds=rate_limit_cooldown_seconds * 2**min(pauses, 3),
        )
        if result.get("status") != "paused":
            return result
        reason = result.get("pause_reason")
        if reason == "shared_cooldown_active":
            continue
        if reason != "http_rate_limited" or pauses >= max_rate_limit_pauses:
            return result
        pauses += 1
        print(f"NCSS rate limited; automatic pause {pauses}/{max_rate_limit_pauses}. "
              "Completed products and cached sources will be reused.", flush=True)
