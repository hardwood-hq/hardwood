#!/usr/bin/env python3
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Puts a banner on top of every page of the prose documentation of a release older than the latest
# one, which recommends upgrading and links the same page of the latest version, or its start page
# where the latest version has no such page. dev and previews of a later release get none.
#
# The banner goes into the announcement bar of the Material theme, which every published version
# has. It brings its own styles, since each version keeps the stylesheet it was published with.
#
# Idempotent: a banner added before is replaced, so that it names the current latest version, or
# removed where the release is not outdated.
# Fails on a page without an announcement bar.
#
# Usage: add-outdated-banner.py
#   Run from the root of a gh-pages checkout.

import pathlib
import re

import site_versions

BANNER = re.compile(r"<!-- outdated-banner -->.*?<!-- /outdated-banner -->", re.DOTALL)
ANNOUNCE = re.compile(r'<div data-md-component="announce">')


def latest_version(versions):
    latest = [v["version"] for v in versions if "latest" in v["aliases"]]
    if len(latest) != 1:
        raise SystemExit(f"add-outdated-banner: expected one latest version, found {latest}")
    return latest[0]


def release_order(release):
    """Sorts releases by version. The rank within a line alone puts every Final above every preview."""
    line, rank = release
    return line + rank[1:]


def banner(version, latest, link):
    return (
        "<!-- outdated-banner -->"
        '<aside class="md-banner" style="background-color:#f5c451;color:#142b46">'
        '<div class="md-banner__inner md-grid md-typeset" style="color:inherit;text-align:center">'
        f"This is the documentation of Hardwood {version}, an outdated version. "
        f'We recommend upgrading to <a href="{link}" style="color:inherit;font-weight:700;text-decoration:underline">{latest}</a>.'
        "</div></aside>"
        "<!-- /outdated-banner -->"
    )


def link_to_latest(page):
    if page.name == "404.html" or not (pathlib.Path("latest") / page).is_file():
        return "/latest/"
    return "/latest/" + page.as_posix().removesuffix("index.html")


def main():
    versions = site_versions.load()
    releases = site_versions.releases(versions)
    latest = latest_version(versions)

    changed = 0
    outdated = [version for version, release in releases.items()
                if release_order(release) < release_order(releases[latest])]
    for version in releases:
        for file in pathlib.Path(version).rglob("*.html"):
            content = file.read_text(encoding="utf-8")
            block = ""
            if version in outdated:
                block = banner(version, latest, link_to_latest(file.relative_to(version)))
            updated, count = ANNOUNCE.subn(lambda m: m.group(0) + block, BANNER.sub("", content))
            if count != 1:
                raise SystemExit(f"add-outdated-banner: {count} announcement bars in {file}")
            if updated != content:
                file.write_text(updated, encoding="utf-8")
                changed += 1
    print(f"add-outdated-banner: changed {changed} page(s); outdated: {', '.join(outdated)}")


if __name__ == "__main__":
    main()
