#!/usr/bin/env python3
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Hides superseded releases from the version selector of the documentation site.
#
# The selector keeps the newest Final of each minor line, the newest preview of a line without a
# Final, and versions which are not releases (dev). Every other version gets mike's `hidden`
# property in versions.json, which the Material theme filters out; its pages stay published.
#
# Idempotent. Fails on a release version it cannot parse.
#
# Usage: hide-superseded-versions.py
#   Run from the root of a gh-pages checkout.

import json
import pathlib
import re

VERSIONS_FILE = pathlib.Path("versions.json")
RELEASE = re.compile(r"(\d+)\.(\d+)\.(\d+)\.(Alpha|Beta|CR|Final)(\d*)")
QUALIFIERS = ["Alpha", "Beta", "CR", "Final"]


def parse(version):
    """The minor line of a release and its rank within it, a Final above every preview."""
    match = RELEASE.fullmatch(version)
    if match is None:
        raise SystemExit(f"hide-superseded-versions: unexpected version {version!r}")
    major, minor, patch, qualifier, number = match.groups()
    rank = (qualifier == "Final", int(patch), QUALIFIERS.index(qualifier), int(number or 0))
    return (int(major), int(minor)), rank


def main():
    content = VERSIONS_FILE.read_text()
    versions = json.loads(content)
    releases = {v["version"]: parse(v["version"]) for v in versions if v["version"][0].isdigit()}

    newest = {}
    for line, rank in releases.values():
        newest[line] = max(rank, newest.get(line, rank))

    hidden = []
    for entry in versions:
        properties = entry.pop("properties", None) or {}
        properties.pop("hidden", None)
        release = releases.get(entry["version"])
        if release is not None and release[1] != newest[release[0]]:
            properties["hidden"] = True
            hidden.append(entry["version"])
        if properties:
            entry["properties"] = properties

    updated = json.dumps(versions, indent=2)
    if updated != content.rstrip("\n"):
        VERSIONS_FILE.write_text(updated)
    print(f"hide-superseded-versions: {len(hidden)} hidden: {', '.join(hidden)}")


if __name__ == "__main__":
    main()
