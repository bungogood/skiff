#!/usr/bin/env python3
"""Run three disk voters over loopback TCP with saturation or a fixed byte offer."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import time


VOTERS = (1, 2, 3)


def summarize(directory, command_bytes):
    records = {}
    for voter in VOTERS:
        rows = {}
        for line in (directory / f"{voter}.log").read_text().splitlines():
            tag, _, fields = line.partition(" ")
            if tag.startswith(("bench_", "node_id=")):
                rows.setdefault(tag, []).append(dict(field.split("=", 1) for field in fields.split()))
        records[voter] = rows

    [start] = records[1]["bench_offer_start"]
    [end] = records[1]["bench_offer_end"]
    started, stopped = int(start["unix_ns"]), int(end["unix_ns"])
    closed = int(end["closed_unix_ns"])
    target = int(end["target_user_bytes"])
    if target <= 0 or target % command_bytes or stopped <= started:
        raise ValueError("invalid offer window or byte target")
    tail_start = stopped - (stopped - started) // 3
    voters = {}
    for voter, rows in records.items():
        [final] = rows[f"node_id={voter}"]
        if (final["complete"] != "true" or final["storage"] != "disk"
                or int(final["applied_command_bytes"]) != target
                or int(final["applied_commands"]) * command_bytes != target):
            raise ValueError(f"voter {voter} did not finish the full durable workload")
        samples = [(int(row["unix_ns"]), int(row["user_bytes"])) for row in rows["bench_apply"]]
        window = [(at, size) for at, size in samples if tail_start <= at <= stopped]
        if len(window) < 2 or window[-1][0] <= window[0][0]:
            raise ValueError(f"voter {voter} has insufficient steady-state samples")
        first, last = window[0], window[-1]
        if last[0] - first[0] < (stopped - tail_start) / 2:
            raise ValueError(f"voter {voter} did not report across the steady-state window")
        finished = next((at for at, size in samples if size == target), None)
        if finished is None:
            raise ValueError(f"voter {voter} never sampled its full apply target")
        voters[voter] = {
            "steady_user_bytes_per_s": (last[1] - first[1]) * 1e9 / (last[0] - first[0]),
            "sample_window_seconds": (last[0] - first[0]) / 1e9,
            "applied_user_bytes": target,
            "observed_full_apply_unix_ns": finished,
        }
    finish = max(v["observed_full_apply_unix_ns"] for v in voters.values())
    return {
        "transport": "tcp",
        "storage": "disk",
        "command_bytes": command_bytes,
        "target_user_bytes": target,
        "offer_seconds": (stopped - started) / 1e9,
        "observed_offer_close_lag_seconds": max(0, closed - stopped) / 1e9,
        "slowest_steady_user_bytes_per_s": min(v["steady_user_bytes_per_s"] for v in voters.values()),
        "all_voter_user_bytes_per_s_including_drain": target * 1e9 / (finish - started),
        "observed_drain_seconds": max(0, finish - stopped) / 1e9,
        "voters": voters,
    }


def run(binary, directory, seconds, command_bytes, base_port, performance, offer_bytes_per_second=None,
        benchmark_corpus=None):
    duration_ms = (seconds + 8) * 1000
    with ExitStack() as files:
        processes = []
        try:
            for voter in (2, 3, 1):
                election_ms = 400 if voter == 1 else 2000
                config = directory / f"{voter}.toml"
                config.write_text(
                    f'node_id = {voter}\nbind = "127.0.0.1:{base_port + voter}"\n'
                    f'data_dir = "data-{voter}"\n'
                    f'run_duration_ms = {duration_ms}\n'
                    '[transport]\nmode = "tcp"\n'
                    f'[timing]\nelection_min_ms = {election_ms}\n'
                    f'election_max_ms = {election_ms + 200}\n'
                    + ''.join(
                        f'[[peers]]\nid = {peer}\naddress = "127.0.0.1:{base_port + peer}"\n'
                        for peer in VOTERS if peer != voter
                    )
                    + f'\n{performance}\n'
                )
                log = files.enter_context((directory / f"{voter}.log").open("w"))
                args = [binary, "--config", config, "--benchmark-progress"]
                if voter == 1:
                    args += ["--saturate-seconds", str(seconds), "--command-bytes", str(command_bytes)]
                    if offer_bytes_per_second is not None:
                        args += ["--offer-bytes-per-second", str(offer_bytes_per_second)]
                    if benchmark_corpus is not None:
                        args += ["--benchmark-corpus", benchmark_corpus]
                processes.append((voter, subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)))
            deadline = time.monotonic() + duration_ms / 1000 + 10
            for voter, process in processes:
                if process.wait(timeout=max(0, deadline - time.monotonic())) != 0:
                    raise ValueError(f"voter {voter} failed; see {directory / f'{voter}.log'}")
        finally:
            for _, process in processes:
                if process.poll() is None:
                    process.kill()
                process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path, help="new directory for WALs, logs and summary")
    parser.add_argument("--command-bytes", type=int, required=True)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--offer-bytes-per-second", type=int, help="fixed raw user-byte rate")
    parser.add_argument("--benchmark-corpus", choices=("pseudorandom", "repeated-half"))
    parser.add_argument("--base-port", type=int, default=19400)
    parser.add_argument("--performance", type=Path, help="TOML fragment containing [performance]")
    args = parser.parse_args()
    if args.command_bytes <= 0 or args.seconds < 3 or not 0 < args.base_port <= 65532:
        parser.error("use a positive command width, at least three seconds and a valid base port")
    rate = args.offer_bytes_per_second
    if rate is not None and (rate <= 0 or rate % args.command_bytes):
        parser.error("offer rate must be a positive multiple of command bytes")
    try:
        performance = args.performance.read_text() if args.performance else ""
        args.output.mkdir()
        run(args.binary.resolve(strict=True), args.output, args.seconds, args.command_bytes,
            args.base_port, performance, rate, args.benchmark_corpus)
        result = summarize(args.output, args.command_bytes)
        if args.benchmark_corpus is not None:
            result["benchmark_corpus"] = args.benchmark_corpus
        if rate is not None:
            if result["target_user_bytes"] != rate * args.seconds:
                raise ValueError("fixed offer did not supply the requested bytes")
            result["offered_user_bytes_per_s"] = rate
        summary = json.dumps(result, indent=2)
        (args.output / "summary.json").write_text(summary + "\n")
        print(summary)
    except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        raise SystemExit(f"incomplete saturation run in {args.output}: {error}") from error


if __name__ == "__main__":
    main()
