#!/usr/bin/env python3
"""Build the AstrBot-installable release zip for one memewiki tag.

Run from anywhere with:
    python scripts/build_release.py --tag v2.1.1 --out-dir dist

The GitHub Actions release-package workflow calls this for every published
Release and for manual backfills. This script never changes version numbers:
the zip name, metadata version and tag must already agree.
"""
from __future__ import annotations

import argparse
import hashlib
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path, PurePosixPath

PLUGIN = "astrbot_plugin_memewiki"
ROOT = Path(__file__).resolve().parents[1]
REQUIRED_FILES = ("main.py", "metadata.yaml", "_conf_schema.json", "data/memes.db")


class BuildError(RuntimeError):
    pass


def _git(*args: str) -> bytes:
    proc = subprocess.run(
        ["git", "-C", str(ROOT), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip()
        raise BuildError(f"git {' '.join(args)} failed: {detail}")
    return proc.stdout


def _read_metadata(tag: str) -> tuple[str, str]:
    raw = _git("show", f"{tag}:metadata.yaml").decode("utf-8-sig")
    name_match = re.search(r"^name:\s*(\S+)\s*$", raw, re.MULTILINE)
    version_match = re.search(r"^version:\s*(\S+)\s*$", raw, re.MULTILINE)
    if not name_match or not version_match:
        raise BuildError("metadata.yaml at tag is missing name/version")
    name = name_match.group(1).strip("\"'")
    version = version_match.group(1).strip("\"'")
    return name, version


def _verify_db(db_path: Path) -> tuple[int, int]:
    try:
        con = sqlite3.connect(str(db_path))
        try:
            integrity = con.execute("PRAGMA integrity_check").fetchone()
            if not integrity or integrity[0] != "ok":
                raise BuildError(f"data/memes.db integrity_check failed: {integrity!r}")
            total = int(con.execute("SELECT COUNT(*) FROM memes").fetchone()[0])
            extras = int(con.execute("SELECT COUNT(*) FROM extras").fetchone()[0])
            row = con.execute("SELECT value FROM meta WHERE key = 'count'").fetchone()
        finally:
            con.close()
    except sqlite3.Error as exc:
        raise BuildError(f"cannot read data/memes.db: {exc}") from exc
    if total <= 0:
        raise BuildError("data/memes.db has no memes")
    if row is not None and int(row[0]) != total:
        raise BuildError(f"meta.count={row[0]} does not match memes count={total}")
    return total, extras


def build(tag: str, out_dir: Path) -> None:
    # Fail early with a clear message when the tag does not exist locally.
    _git("rev-parse", "--verify", f"{tag}^{{commit}}")
    name, version = _read_metadata(tag)
    if name != PLUGIN:
        raise BuildError(f"metadata name={name!r}, expected {PLUGIN!r}")
    if tag != f"v{version}":
        raise BuildError(f"tag {tag!r} does not match metadata version {version!r}")

    tracked = [
        p for p in _git("ls-tree", "-r", "--name-only", "-z", tag).decode("utf-8").split("\0")
        if p
    ]
    if not tracked:
        raise BuildError(f"tag {tag!r} contains no tracked files")

    out_dir = out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    zip_path = out_dir / f"{PLUGIN}-{version}.zip"
    zip_path.unlink(missing_ok=True)
    _git(
        "archive",
        "--format=zip",
        f"--prefix={PLUGIN}/",
        f"--output={zip_path}",
        tag,
    )

    expected = {f"{PLUGIN}/{p}" for p in tracked}
    required = {f"{PLUGIN}/{p}" for p in REQUIRED_FILES}
    with zipfile.ZipFile(zip_path) as zf:
        infos = zf.infolist()
        entries = [info.filename for info in infos]
        if len(entries) != len(set(entries)):
            raise BuildError("release zip contains duplicate entries")
        for info in infos:
            pure = PurePosixPath(info.filename)
            if pure.is_absolute() or ".." in pure.parts:
                raise BuildError(f"unsafe zip path: {info.filename!r}")
        files = {info.filename for info in infos if not info.is_dir()}
        missing = sorted(expected - files)
        extra = sorted(files - expected)
        if missing or extra:
            raise BuildError(f"zip/tree mismatch: missing={missing[:5]} extra={extra[:5]}")
        absent_required = sorted(required - files)
        if absent_required:
            raise BuildError(f"release zip lacks required files: {absent_required}")
        bad_member = zf.testzip()
        if bad_member is not None:
            raise BuildError(f"zip CRC check failed for {bad_member}")
        with tempfile.TemporaryDirectory(prefix="memewiki-release-") as td:
            db_path = Path(td) / "memes.db"
            with zf.open(f"{PLUGIN}/data/memes.db") as src, db_path.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            total, extras = _verify_db(db_path)

    digest = hashlib.sha256()
    with zip_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    sha256 = digest.hexdigest()
    with (out_dir / "SHA256SUMS.txt").open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(f"{sha256}  {zip_path.name}\n")

    print(f"built {zip_path}")
    print(f"  tag={tag} files={len(files)} memes={total} extras={extras}")
    print(f"  sha256={sha256}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", required=True, help="git tag to archive, e.g. v2.1.1")
    parser.add_argument("--out-dir", type=Path, default=Path("dist"))
    args = parser.parse_args()
    try:
        build(args.tag, args.out_dir)
    except BuildError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
