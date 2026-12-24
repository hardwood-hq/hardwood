#!/usr/bin/env python3
"""Fields and branch points of classes, before and after a change, as a Markdown table.

Usage: structure.py BEFORE_CLASSES_DIR AFTER_CLASSES_DIR CLASS...

Both directories hold compiled classes (target/classes). CLASS is the simple name of a top-level
class, such as JobScheduler; its nested classes are counted with it.
"""
import re
import subprocess
import sys
from pathlib import Path

# conditional jumps and switches in the output of javap -c
BRANCH = re.compile(r"^ *[0-9]*: (if|tableswitch|lookupswitch)")
MEMBER = re.compile(r"^  [^ ].*;$")


def measure(root, name):
    files = sorted(p for p in root.rglob("*.class") if p.stem.split("$")[0] == name)
    if not files:
        return None
    command = ["javap", "-p", "-c", *map(str, files)]
    lines = subprocess.run(command, check=True, capture_output=True, text=True).stdout.splitlines()
    # a method's line has parentheses, and a static initializer's is "static {};"; a constant is no state
    fields = [line for line in lines
              if MEMBER.match(line) and "(" not in line and "{}" not in line and "static final" not in line]
    branches = [line for line in lines if BRANCH.match(line)]
    return len(fields), len(branches)


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    before, after = Path(sys.argv[1]), Path(sys.argv[2])
    for root in (before, after):
        if not root.is_dir():
            sys.exit(f"Not a directory: {root}")
    rows = []
    for name in sys.argv[3:]:
        old, new = measure(before, name), measure(after, name)
        if old is None and new is None:
            sys.exit(f"No class {name} in either directory")
        rows.append((f"`{name}`", old or (0, 0), new or (0, 0)))
    olds, news = [row[1] for row in rows], [row[2] for row in rows]
    rows.append(("Total", [sum(c) for c in zip(*olds)], [sum(c) for c in zip(*news)]))
    print("| Class | Fields | Branch points |")
    print("|---|---|---|")
    for name, old, new in rows:
        print(f"| {name} | {old[0]} → {new[0]} | {old[1]} → {new[1]} |")


if __name__ == "__main__":
    main()
