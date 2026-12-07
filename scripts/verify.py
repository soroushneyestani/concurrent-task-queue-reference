#!/usr/bin/env python3
"""Verify the native checkout or a clean extracted source distribution."""

import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from urllib.parse import unquote, urlsplit


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "bin/verification"
VERSION = "0.1.0"
GO_VERSION = "go1.27.4"
HOSTS = {"linux", "windows"}
COMMAND = "concurrent-task-queue"
MODULE = "github.com/soroushneyestani/concurrent-task-queue-reference"
NOTICES = "THIRD_PARTY_NOTICES.md"
TEST_REPETITIONS = 3
LOCAL_LINK = re.compile(r"!?\[[^\]\n]+\]\(([^\s)]+)\)")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def file_metadata(path):
    with path.open("rb") as stream:
        checksum = sha256()
        size = 0
        while chunk := stream.read(1024 * 1024):
            checksum.update(chunk)
            size += len(chunk)
    return {"bytes": size, "sha256": checksum.hexdigest()}


def store_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8", newline="\n")


def run(args, *, timeout=120, extra_env=None):
    environment = {
        **os.environ,
        "CGO_ENABLED": "0",
        "GOAMD64": "v1",
        "GOENV": "off",
        "GOFLAGS": "",
        "GOPROXY": "off",
        "GOTOOLCHAIN": "local",
        "GOWORK": "off",
        "GOEXPERIMENT": "",
        **(extra_env or {}),
    }
    return subprocess.run(
        [str(arg) for arg in args],
        capture_output=True,
        cwd=ROOT,
        env=environment,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
    )


def checked(args, *, timeout=120, extra_env=None):
    result = run(args, timeout=timeout, extra_env=extra_env)
    if result.returncode:
        raise ValueError(f"{' '.join(map(str, args))} failed:\n{result.stdout}{result.stderr}")
    return result.stdout


def verify_documents():
    required = ("README.md", "CHANGELOG.md", "LICENSE", NOTICES, "docs/README.md")
    for name in required:
        require((ROOT / name).is_file(), f"Required distribution file missing: {name}")
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    require(license_text.startswith("MIT License") and "THE SOFTWARE IS PROVIDED" in license_text,
            "Expected the original-source MIT license")
    notices = (ROOT / NOTICES).read_text(encoding="utf-8")
    go_root = Path(checked(["go", "env", "GOROOT"]).strip())
    go_notice = (go_root / "LICENSE").read_text(encoding="utf-8").strip()
    require(go_notice and go_notice in notices, "Expected the exact Go toolchain BSD notice")
    checked_links = 0
    for path in sorted([*ROOT.glob("*.md"), *(ROOT / "docs").rglob("*.md")]):
        relative = path.relative_to(ROOT).as_posix()
        prose = re.sub(r"^\x60\x60\x60[^\n]*\n.*?^\x60\x60\x60", "",
                       path.read_text(encoding="utf-8"), flags=re.DOTALL | re.MULTILINE)
        for match in LOCAL_LINK.finditer(prose):
            target = urlsplit(match[1].strip("<>"))
            if target.scheme or target.netloc or not target.path:
                continue
            linked = (path.parent / unquote(target.path)).resolve()
            require(linked.is_relative_to(ROOT) and linked.exists(),
                    f"Unresolved distribution link {match[1]!r} in {relative}")
            checked_links += 1
    return checked_links


def verify_format():
    source_files = sorted(file.relative_to(ROOT).as_posix()
                          for folder in ("cmd", "queue", "internal")
                          for file in (ROOT / folder).rglob("*.go"))
    require(source_files and not checked(["gofmt", "-l", *source_files]).strip(),
            "Go sources must pass gofmt")


def verify_tests(*, race=False):
    args = ["go", "test", "-json", "-timeout=90s", f"-count={TEST_REPETITIONS}"]
    environment = None
    if race:
        args.append("-race")
        environment = {"CGO_ENABLED": "1", "CC": "gcc"}
    args.append("./...")
    output = checked(args, timeout=300 if race else 150, extra_env=environment)
    tests = Counter()
    packages = set()
    for line in output.splitlines():
        event = json.loads(line)
        outcome = event.get("Action")
        package = event.get("Package", event.get("ImportPath", ""))
        name = event.get("Test")
        require(outcome not in {"fail", "build-fail"} and not (outcome == "skip" and name),
                f"Go suite failed or skipped {package}/{name or ''}")
        if outcome != "pass":
            continue
        if name:
            tests[package, name] += 1
        else:
            packages.add(package)
    expected_packages = {MODULE + "/queue", MODULE + f"/cmd/{COMMAND}"}
    require(expected_packages <= packages
            and expected_packages <= {package for package, _ in tests}
            and all(count == TEST_REPETITIONS for count in tests.values()),
            "Both suites must pass every uncached repetition")
    return {
        "passed_test_functions": sum("/" not in name for _, name in tests),
        "passed_test_events": len(tests),
        "passed_repeated_test_events": tests.total(),
        "skipped_test_events": 0,
        "passed_packages": sorted(packages),
        "tests": [{"package": package, "name": name, "outcome": "pass"} for package, name in sorted(tests)],
    }


def verify_race(host, tests):
    require(shutil.which("gcc"), "Race verification requires GCC on the current PATH")
    compiler = checked(["gcc", "--version"]).splitlines()[0]
    if host == "windows":
        synchronization_library = Path(checked(["gcc", "--print-file-name=libsynchronization.a"]).strip())
        require(synchronization_library.is_absolute() and synchronization_library.is_file(),
                "Race verification on Windows requires a compatible MinGW-w64 libsynchronization.a")
    detected = verify_tests(race=True)
    require(detected == tests, "Race verification selected different tests than the native suite")
    return {"enabled": True, "status": "pass", "compiler": compiler, "repetitions": TEST_REPETITIONS,
            "passed_test_functions": detected["passed_test_functions"],
            "passed_test_events": detected["passed_test_events"],
            "passed_repeated_test_events": detected["passed_repeated_test_events"]}


def verify_cli(binary):
    require(checked([binary, "--version"], timeout=10).strip() == f"{COMMAND} {VERSION}",
            "Native executable reported an unexpected name or version")
    help_text = checked([binary, "--help"], timeout=10)
    require("demo" in help_text and "bench" in help_text, "CLI help omitted supported subcommands")
    invalid = run([binary, "bench", "--workload", "unknown"], timeout=10)
    require(invalid.returncode == 2, "Native CLI did not reject invalid benchmark arguments")

    demo = json.loads(checked([binary, "demo"], timeout=10))
    expected_demo = {
        "full_queue_rejected": True, "submission_closed": True,
        "accepted": 3, "cancelled": 2, "succeeded": 1, "retry_count": 1,
    }
    require(all(demo.get(key) == value for key, value in expected_demo.items())
            and sorted(job["state"] for job in demo["jobs"]) == ["cancelled", "cancelled", "succeeded"],
            "Native demo did not exercise rejection, cancellation, retry and shutdown")

    smoke_args = [binary, "bench", "--workload", "mixed", "--jobs", "32", "--workers", "2",
                  "--capacity", "4", "--producers", "2"]
    benchmark = json.loads(checked(smoke_args, timeout=30))
    expected_bench = {
        "workload": "mixed", "admission": "wait", "jobs": 32, "workers": 2, "capacity": 4,
        "producers": 2, "accepted": 32, "rejected": 0, "cancelled": 0, "failed": 4,
        "succeeded": 28, "retry_count": 7,
    }
    require(all(benchmark.get(key) == value for key, value in expected_bench.items())
            and benchmark["elapsed_ns"] > 0 and 1 <= benchmark["peak_outstanding"] <= 4
            and 1 <= benchmark["peak_active"] <= 2,
            "Bounded mixed benchmark did not preserve capacity or expected results")
    return {"demo": expected_demo, "mixed_benchmark": expected_bench}


def clean_checkout_commit():
    if not (ROOT / ".git").exists():
        return None
    if checked(["git", "status", "--porcelain"]):
        return None
    return checked(["git", "rev-parse", "--verify", "HEAD^{commit}"]).strip()


def binary_filename(host):
    return f"{COMMAND}-{host}-amd64{'.exe' if host == 'windows' else ''}"


def verify(with_race):
    source = clean_checkout_commit()
    details = checked(["go", "env", "GOVERSION", "GOOS", "GOHOSTOS", "GOARCH", "GOHOSTARCH"])
    version, host, actual_host, arch, actual_arch = details.splitlines()
    require(version == GO_VERSION and host == actual_host and arch == actual_arch == "amd64" and host in HOSTS,
            f"Verification requires native {GO_VERSION} on Linux or Windows amd64")
    docs_checked = verify_documents()
    verify_format()
    modules = checked(["go", "list", "-mod=readonly", "-m", "all"])
    require(modules.splitlines() == [MODULE], "Expected a standard-library-only application module")
    checked(["go", "vet", "./..."])
    tests = verify_tests()
    race = verify_race(host, tests) if with_race else {"enabled": False, "status": "not run"}
    require(OUTPUT.resolve().is_relative_to(ROOT), "Verification directory escapes the project")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    binary = OUTPUT / binary_filename(host)
    checked(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-o", binary, f"./cmd/{COMMAND}"])
    smoke = verify_cli(binary)
    require(clean_checkout_commit() == source, "Git checkout changed during verification")
    receipt = {
        "source_commit": source,
        "go_version": version,
        "os": host,
        "arch": arch,
        "host_release": platform.platform(terse=True),
        "static_analysis": "pass",
        "standard_library_only": True,
        "documentation_links_checked": docs_checked,
        "native_cli_smoke": "pass",
        "native_cli_results": smoke,
        "deterministic_repetitions": TEST_REPETITIONS,
        "race": race,
        "binaries": [{"filename": binary.name, **file_metadata(binary)}],
        **tests,
    }
    store_json(OUTPUT / "verification.json", receipt)
    print(f"{host}/{arch}: {tests['passed_test_functions']} passing test functions, "
          f"{tests['passed_test_events']} passing test results per repetition, "
          f"{TEST_REPETITIONS} uncached repetitions, zero skipped.")
    print(f"Race detector: {race['status']}. Go vet, clean build, CLI demo, and bounded benchmark smoke passed.")
    print(f"Verified {docs_checked} local documentation links.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--race", action="store_true", help="Require repeated Go race tests with native GCC")
    args = parser.parse_args()
    verify(args.race)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        sys.exit(f"Verification failed: {error}")
