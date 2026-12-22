#!/usr/bin/env python3
"""Copy the step scripts of the installed modules into pipeline/bin/.

The scripts live in the modules (aind-ephys-modules, installed under pipeline/modules/aind/ by nf-core), as module
binaries: <module>/resources/usr/bin/. Nextflow puts those on the task PATH only with a local or shared work directory,
or with Wave; on Code Ocean (AWS Batch, S3 work directory) it doesn't. The project's bin/ is staged everywhere, so
pipeline/bin/ holds a copy of every module script: it is generated, don't edit it (change the module, then
`nf-core modules update`).

- a script shipped by several modules (e.g. exit_codes.py) must be the same in all of them
- files in pipeline/bin/ that no module ships are removed

Usage:
    python tests/sync_module_bin.py           # update pipeline/bin/
    python tests/sync_module_bin.py --check   # exit 1 if pipeline/bin/ is out of date (CI)
"""

import argparse
import filecmp
import shutil
import sys
from pathlib import Path

PIPELINE = Path(__file__).resolve().parent.parent / "pipeline"
BIN = PIPELINE / "bin"


def module_scripts():
    """name -> source path of every module binary; error if two modules ship different files under one name"""
    scripts = {}
    for path in sorted(PIPELINE.glob("modules/*/*/*/resources/usr/bin/*")):
        if not path.is_file():
            continue
        other = scripts.setdefault(path.name, path)
        if other != path and not filecmp.cmp(other, path, shallow=False):
            sys.exit(f"{path.name} differs between {other.relative_to(PIPELINE)} and {path.relative_to(PIPELINE)}")
    return scripts


def same(src, dst):
    return dst.is_file() and filecmp.cmp(src, dst, shallow=False) and (src.stat().st_mode & 0o111) == (dst.stat().st_mode & 0o111)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="only report, exit 1 if pipeline/bin/ is out of date")
    args = parser.parse_args()

    scripts = module_scripts()
    stale = [p for p in sorted(BIN.iterdir()) if p.is_file() and p.name not in scripts]
    changed = [name for name, src in scripts.items() if not same(src, BIN / name)]
    if not stale and not changed:
        print(f"pipeline/bin/ is up to date ({len(scripts)} module scripts)")
        return
    for name in changed:
        print(f"{'out of date' if args.check else 'updated'}: pipeline/bin/{name}")
    for path in stale:
        print(f"{'not from a module' if args.check else 'removed'}: pipeline/bin/{path.name}")
    if args.check:
        sys.exit("pipeline/bin/ is out of date: run python tests/sync_module_bin.py")
    BIN.mkdir(exist_ok=True)
    for name in changed:
        shutil.copy2(scripts[name], BIN / name)  # keeps the executable bit
    for path in stale:
        path.unlink()
    sys.exit(1)  # files changed: stop the commit (pre-commit), so they are added


if __name__ == "__main__":
    main()
