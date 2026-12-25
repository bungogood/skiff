#!/usr/bin/env python3
"""Bracket durable capacity using a fixed-rate Skiff benchmark runner."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import time


def measure(directory, rate, seconds):
    summary_path = directory / "summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_text())
        target = rate * seconds
        if (summary["rate"] != rate or summary["seconds"] != seconds
                or summary["target"] != target
                or set(summary["apply_targets"]) != {str(voter) for voter in summary["voters"]}):
            raise ValueError(f"missing or mismatched offer in {directory}")
        finish = summary["finish_s"]
        command_bytes = summary["command_bytes"]
        return {
            "artifact": str(directory),
            "rate": rate,
            "offered_user_mb_s": rate * command_bytes / 1e6,
            "finish_s": finish,
            "verified_user_mb_s": target * command_bytes / (finish * 1e6) if finish else None,
            "applied_fraction": summary["applied_at_end"] / target,
            "tail_apply_fraction": summary["final_third_fraction"],
        }
    run = json.loads((directory / "run.json").read_text())
    metrics = json.loads((directory / "metrics.json").read_text())
    marker = re.search(r"bench_offer_start_unix_ns=(\d+)", (directory / "1.log").read_text())
    target = rate * seconds
    if marker is None or run["count"] != target or run["offer_seconds"] != seconds:
        raise ValueError(f"missing or mismatched offer in {directory}")
    start = int(marker[1]) / 1e9

    def voter_series(voter):
        return next(
            [(t - start, float(value)) for t, value in row["values"]]
            for row in metrics["skiff_log_apply_index"]
            if row["metric"]["instance"] == str(voter)
        )

    def applied_at(series, age):
        return int(max((value for t, value in series if t <= age), default=0))

    applied = [voter_series(voter) for voter in run["voters"]]
    finishes = [next((t for t, value in series if value >= target), None) for series in applied]
    finish = max(finishes) if None not in finishes else None
    at_end = min(applied_at(series, seconds) for series in applied)
    tail = seconds // 3
    late = at_end - min(applied_at(series, seconds - tail) for series in applied)
    return {
        "artifact": str(directory),
        "rate": rate,
        "offered_user_mb_s": rate * run["command_bytes"] / 1e6,
        "finish_s": finish,
        "verified_user_mb_s": target * run["command_bytes"] / (finish * 1e6) if finish else None,
        "applied_fraction": at_end / target,
        "tail_apply_fraction": late / (rate * tail),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True, help="directory where the runner creates runs")
    parser.add_argument("--start", type=int, required=True, help="initial offer in commands/s")
    parser.add_argument("--min", type=int, required=True, dest="minimum")
    parser.add_argument("--max", type=int, required=True, dest="maximum")
    parser.add_argument("--step", type=int, default=25_000, help="search resolution in commands/s")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--confirm-seconds", type=int,
                        help="duration of a repeat at the best passing rate (defaults to --seconds)")
    parser.add_argument("--trials", type=int, default=9, help="maximum trials, including confirmation")
    parser.add_argument("runner", nargs=argparse.REMAINDER,
                        help="command after --; include {label}, {rate}, and {seconds} placeholders")
    args = parser.parse_args()
    confirm_seconds = args.seconds if args.confirm_seconds is None else args.confirm_seconds
    runner = args.runner[1:] if args.runner[:1] == ["--"] else args.runner
    if not all(any(marker in arg for arg in runner) for marker in ("{label}", "{rate}", "{seconds}")):
        parser.error("runner must include {label}, {rate}, and {seconds}")
    if (args.step <= 0 or args.minimum <= 0 or args.maximum < args.minimum
            or not args.minimum <= args.start <= args.maximum
            or any(rate % args.step for rate in (args.minimum, args.start, args.maximum))
            or args.seconds < 15 or args.trials < 2):
        parser.error("use positive step-aligned bounds, at least 15 seconds, and at least two trials")
    if confirm_seconds < args.seconds:
        parser.error("--confirm-seconds must be at least --seconds")

    tag = f"capacity-{time.time_ns()}"
    archive = args.artifacts / f"{tag}.jsonl"
    print(f"Capacity results: {archive}", flush=True)
    healthy = None
    overloaded = None
    confirmed = None
    confirmed_goodput = None
    rate = args.start
    observations = {}
    for trial in range(args.trials):
        confirming = rate == healthy
        seconds = confirm_seconds if confirming else args.seconds
        label = f"{tag}-{trial + 1}"
        command = [arg.replace("{label}", label).replace("{rate}", str(rate))
                   .replace("{seconds}", str(seconds)) for arg in runner]
        result = subprocess.run(command, check=False)
        directories = list(args.artifacts.glob(f"*-{label}-{rate}ps-*-drain"))
        if len(directories) != 1:
            raise SystemExit(f"expected one artifact directory for {label}, found {len(directories)}")
        directory = directories[0]
        sample = measure(directory, rate, seconds)
        finish = sample["finish_s"]
        complete = result.returncode == 0 and finish is not None and finish > 0
        keeps_up = (complete
                    and sample["applied_fraction"] >= 0.98
                    and sample["tail_apply_fraction"] >= 0.98
                    and finish <= seconds + 2)
        sample["phase"] = "confirmation" if confirming else "probe"
        sample["offer_seconds"] = seconds
        sample["verified_commands_per_s"] = rate * seconds / finish if complete else None
        sample["tail_applied_commands_per_s"] = rate * sample["tail_apply_fraction"]
        sample["complete"] = complete
        sample["keeps_up"] = keeps_up
        print(json.dumps(sample), flush=True)
        with archive.open("a") as out:
            out.write(json.dumps(sample) + "\n")
        if not complete:
            raise SystemExit(f"trial incomplete; inspect {directory} before continuing")

        observations.setdefault(rate, []).append(keeps_up)
        healthy = max((r for r, results in observations.items() if all(results)), default=None)
        overloaded = min((r for r, results in observations.items() if not all(results)), default=None)
        if confirming and keeps_up:
            confirmed = rate
            confirmed_goodput = sample["verified_commands_per_s"]
            break

        if healthy is not None and (
            trial == args.trials - 2
            or healthy == args.maximum
            or (overloaded is not None and overloaded - healthy <= args.step)
        ):
            rate = healthy
        elif healthy is not None and overloaded is not None:
            rate = (healthy + overloaded) // (2 * args.step) * args.step
        elif healthy is not None:
            rate = min(args.maximum, max(healthy + args.step, (healthy * 5 // 4) // args.step * args.step))
        elif rate > args.minimum:
            rate = max(args.minimum, min(rate - args.step, (rate * 4 // 5) // args.step * args.step))
        else:
            break

    print(json.dumps({
        "confirmed_commands_per_s": confirmed,
        "confirmed_applied_commands_per_s": confirmed_goodput,
        "highest_clean_commands_per_s": healthy,
        "lowest_overloaded_commands_per_s": overloaded,
        "mixed_rates_commands_per_s": [r for r, results in observations.items() if any(results) and not all(results)],
    }), flush=True)


if __name__ == "__main__":
    main()
