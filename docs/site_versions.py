#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Reads the versions of the documentation site; shared by the scripts that run over a gh-pages
# checkout.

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
        raise SystemExit(f"unexpected documentation version {version!r}")
    major, minor, patch, qualifier, number = match.groups()
    rank = (qualifier == "Final", int(patch), QUALIFIERS.index(qualifier), int(number or 0))
    return (int(major), int(minor)), rank


def releases(versions):
    """The parsed releases among the entries of versions.json by name, without others such as dev."""
    return {v["version"]: parse(v["version"]) for v in versions if v["version"][0].isdigit()}


def load():
    return json.loads(VERSIONS_FILE.read_text())
