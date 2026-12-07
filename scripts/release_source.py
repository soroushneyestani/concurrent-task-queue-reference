#!/usr/bin/env python3
"""Package the exact candidate and verify it by rebuilding the extracted source."""

import argparse
from hashlib import sha256
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZIP_STORED, ZipFile, ZipInfo

from verify import (
    COMMAND, GO_VERSION, HOSTS, NOTICES, OUTPUT, ROOT, TEST_REPETITIONS, VERSION,
    binary_filename, file_metadata, require, store_json,
)


SOURCE = f"{COMMAND}-v{VERSION}-source.zip"
SUMS = "SHA256SUMS.txt"
INVENTORY = "SOURCE_INVENTORY.json"
NATIVE = "verification.json"
EXTRACTED = "EXTRACTED_VERIFICATION.json"
LEGAL = ("LICENSE", NOTICES)
ROOT_FILES = {
    ".gitattributes", ".gitignore", "CHANGELOG.md", "CONTRIBUTING.md", "go.mod", "go.sum",
    "README.md", "SECURITY.md", *LEGAL,
}
SOURCE_DIRS = {"benchmarks", "cmd", "docs", "fixtures", "internal", "licenses", "queue", "scripts", "testdata"}
REQUIRED_SOURCE = {
    "README.md", "CHANGELOG.md", "go.mod", "docs/README.md", ".github/workflows/ci.yml",
    "scripts/verify.py", "scripts/verify.ps1", "scripts/release_source.py",
    f"cmd/{COMMAND}/main.go", *LEGAL,
}
FIXED_TIME = (1980, 1, 1, 0, 0, 0)
SHA = re.compile(r"[0-9a-f]{40}")
PORTABLE_PATH = re.compile(r"[A-Za-z0-9_.\/-]+")
FORBIDDEN_SUFFIXES = {".key", ".pem", ".pfx", ".p12"}
PRIVATE_KEY_HEADER = re.compile(rb"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----")


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, timeout=30)


def selected_tree(commit):
    require(SHA.fullmatch(commit), "Use a full 40-character Git commit SHA")
    head = git("rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
    require(head == commit and not git("status", "--porcelain"),
            "The exact, clean source checkout is required to package or verify")
    entries = {}
    for record in git("ls-tree", "-r", "-z", "--full-tree", commit).split(b"\0"):
        if not record:
            continue
        meta, name = record.split(b"\t", 1)
        path = name.decode("utf-8")
        parts = path.split("/")
        valid = PORTABLE_PATH.fullmatch(path) and all(part not in ("", ".", "..") for part in parts)
        included = path in ROOT_FILES or parts[0] in SOURCE_DIRS or path.startswith(".github/workflows/")
        require(valid and included, f"Unexpected path in the candidate source: {path}")
        require(PurePosixPath(path).suffix.lower() not in FORBIDDEN_SUFFIXES, f"Key file in candidate: {path}")
        mode, kind, object_id = meta.decode("ascii").split()
        require(kind == "blob" and mode in ("100644", "100755"), f"Non-regular source entry: {path}")
        contents = git("cat-file", "blob", object_id)
        require(not PRIVATE_KEY_HEADER.search(contents), f"Private key marker in candidate: {path}")
        entries[path] = (mode, contents)
    require(REQUIRED_SOURCE <= entries.keys() and any(path.startswith("queue/") for path in entries),
            "Candidate lacks required queue source or distribution files")
    require(len({name.casefold() for name in entries}) == len(entries), "Source paths collide by case")
    return dict(sorted(entries.items()))


def create_archive(path, tree):
    with ZipFile(path, "w", compression=ZIP_STORED) as archive:
        for name, (mode, data) in tree.items():
            info = ZipInfo(name, FIXED_TIME)
            info.create_system = 3
            info.external_attr = int(mode, 8) << 16
            archive.writestr(info, data)


def archive_inventory(commit, stage, tree):
    with ZipFile(stage / SOURCE) as archive:
        require(archive.namelist() == list(tree) and archive.testzip() is None,
                "ZIP inventory/order or CRC differs from the selected tree")
        for entry in archive.infolist():
            mode, data = tree[entry.filename]
            require(entry.date_time == FIXED_TIME and entry.create_system == 3
                    and entry.compress_type == ZIP_STORED and entry.external_attr >> 16 == int(mode, 8)
                    and archive.read(entry) == data, f"ZIP content or metadata differs: {entry.filename}")
    return {
        "source_commit": commit,
        "archive": {"filename": SOURCE, **file_metadata(stage / SOURCE)},
        "source_files": len(tree),
        "files": [
            {"path": path, "mode": mode, "bytes": len(data), "sha256": sha256(data).hexdigest()}
            for path, (mode, data) in tree.items()
        ],
    }


def native_receipt(directory, commit):
    receipt = json.loads((directory / NATIVE).read_bytes())
    host = receipt["os"]
    require(receipt["source_commit"] == commit and receipt["go_version"] == GO_VERSION and host in HOSTS
            and receipt["arch"] == "amd64" and receipt["static_analysis"] == "pass"
            and receipt["standard_library_only"] is True and receipt["native_cli_smoke"] == "pass"
            and receipt["deterministic_repetitions"] == TEST_REPETITIONS
            and receipt["passed_test_functions"] > 0 and receipt["skipped_test_events"] == 0,
            "Missing matching successful native verification")
    name = binary_filename(host)
    require(receipt["binaries"] == [{"filename": name, **file_metadata(directory / name)}],
            "Native executable differs from the verifier receipt")
    return receipt


def checksums(stage, native):
    names = {SOURCE, INVENTORY, NATIVE, EXTRACTED, *LEGAL}
    names.update(binary["filename"] for binary in native["binaries"])
    return "".join(f"{file_metadata(stage / name)['sha256']}  {name}\n" for name in sorted(names))


def extracted_receipt(info, native):
    return {
        "source_commit": info["source_commit"],
        "source_sha256": info["archive"]["sha256"],
        "os": native["os"],
        "arch": native["arch"],
        "go_version": native["go_version"],
        "passed_test_events": native["passed_test_events"],
        "passed_test_functions": native["passed_test_functions"],
        "deterministic_repetitions": native["deterministic_repetitions"],
        "static_analysis": "pass",
        "native_cli_smoke": "pass",
        "reproduced_binaries": native["binaries"],
    }


def verify_package(commit, stage, tree):
    info = archive_inventory(commit, stage, tree)
    require(json.loads((stage / INVENTORY).read_bytes()) == info, "Source inventory differs")
    native = native_receipt(stage, commit)
    for name in LEGAL:
        require((stage / name).read_bytes() == tree[name][1], f"Staged notice differs: {name}")
    manifest = checksums(stage, native)
    filenames = {line.split("  ", 1)[1] for line in manifest.splitlines()}
    require({path.name for path in stage.iterdir()} == filenames | {SUMS}, "Unexpected staged artifact")
    require((stage / SUMS).read_bytes().decode("ascii") == manifest,
            "Staged checksums do not cover the expected artifacts")
    require(json.loads((stage / EXTRACTED).read_bytes()) == extracted_receipt(info, native),
            "Extracted verifier receipt differs")
    print(f"{info['archive']['filename']}: {info['source_files']} files, {info['archive']['bytes']} bytes, "
          f"commit={commit}, SHA-256={info['archive']['sha256']}")
    return info, native


def verify_extraction(stage, extracted, native):
    with ZipFile(stage / SOURCE) as archive:
        archive.extractall(extracted)
    subprocess.run([sys.executable, "-B", "scripts/verify.py"], cwd=extracted, check=True, timeout=420)
    rebuilt = native_receipt(extracted / "bin/verification", None)
    for field in ("binaries", "os", "arch", "go_version", "tests", "static_analysis",
                  "native_cli_results", "documentation_links_checked"):
        require(native[field] == rebuilt[field], f"Clean extracted-source verification differs: {field}")


def build(commit, destination, tree):
    native = native_receipt(OUTPUT, commit)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="candidate-", dir=ROOT / "bin") as directory:
        temporary = Path(directory)
        stage = temporary / "stage"
        stage.mkdir()
        for name in (NATIVE, *(binary["filename"] for binary in native["binaries"])):
            shutil.copyfile(OUTPUT / name, stage / name)
        for name in LEGAL:
            (stage / name).write_bytes(tree[name][1])
        create_archive(stage / SOURCE, tree)
        info = archive_inventory(commit, stage, tree)
        store_json(stage / INVENTORY, info)
        verify_extraction(stage, temporary / "extracted", native)
        store_json(stage / EXTRACTED, extracted_receipt(info, native))
        (stage / SUMS).write_text(checksums(stage, native), encoding="ascii", newline="\n")
        verify_package(commit, stage, tree)
        stage.rename(destination)
    print("Clean extracted-source tests, static analysis, and byte-identical native rebuild passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True, help="Exact clean source commit")
    parser.add_argument("--verify-only", action="store_true", help="Check an already built candidate")
    args = parser.parse_args()
    tree = selected_tree(args.commit)
    stage = (ROOT / "bin/release" / f"v{VERSION}" / args.commit).resolve()
    require(stage.is_relative_to(ROOT / "bin"), "Artifacts must stay inside the ignored bin directory")
    if args.verify_only or stage.exists():
        verify_package(args.commit, stage, tree)
    else:
        build(args.commit, stage, tree)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, BadZipFile, subprocess.SubprocessError) as error:
        sys.exit(f"Release source: {error}")
