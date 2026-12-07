#!/usr/bin/env python3
"""Reproduce the fixed benchmark profiles using a local native executable."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import platform
import subprocess


PROFILES = {
    "noop_1": ("noop", 15000, 1, 32, 8, "wait"),
    "noop_4": ("noop", 15000, 4, 32, 8, "wait"),
    "noop_8": ("noop", 15000, 8, 32, 8, "wait"),
    "cpu_4": ("cpu", 3000, 4, 32, 8, "wait"),
    "io_wait": ("io", 1000, 4, 16, 8, "wait"),
    "mixed_4": ("mixed", 1000, 4, 16, 8, "wait"),
    "io_reject": ("io", 1000, 4, 16, 8, "reject"),
}
SMOKE = {"mixed_smoke": ("mixed", 32, 2, 4, 2, "wait")}


def run(binary, profile):
    workload, jobs, workers, capacity, producers, policy = profile
    arguments = [binary, "bench", "--workload", workload, "--jobs", str(jobs),
                 "--workers", str(workers), "--capacity", str(capacity),
                 "--producers", str(producers), "--admission", policy]
    metrics = json.loads(subprocess.check_output(arguments, timeout=70))
    if metrics["accepted"] + metrics["rejected"] != jobs or metrics["peak_outstanding"] > capacity:
        raise ValueError(f"Unreconciled result for {workload} / {policy}")
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Local Concurrent Task Queue executable")
    parser.add_argument("--smoke", action="store_true", help="Run the bounded mixed smoke once")
    args = parser.parse_args()
    try:
        binary = args.binary.resolve(strict=True)
        profiles, repetitions = (SMOKE, 1) if args.smoke else (PROFILES, 3)
        receipt = {
            "platform": platform.platform(),
            "cpu": platform.processor(),
            "benchmark_executable_sha256": sha256(binary.read_bytes()).hexdigest(),
            "repetitions": repetitions,
            "results": {label: [run(binary, config) for _ in range(repetitions)]
                        for label, config in profiles.items()},
        }
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Benchmark failed: {error}\n")
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
