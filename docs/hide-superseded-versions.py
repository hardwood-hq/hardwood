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

import site_versions


def main():
    versions = site_versions.load()
    content = site_versions.VERSIONS_FILE.read_text()
    releases = site_versions.releases(versions)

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
        site_versions.VERSIONS_FILE.write_text(updated)
    print(f"hide-superseded-versions: {len(hidden)} hidden: {', '.join(hidden)}")


if __name__ == "__main__":
    main()
