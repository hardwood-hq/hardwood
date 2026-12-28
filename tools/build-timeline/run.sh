#!/usr/bin/env bash
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Runs a build and draws its timeline; see README.md.
#
#   tools/build-timeline/run.sh verify [maven args...]
#
# Prints the path of the page, and exits with the status of the build. The recording is named
# after the time, or after BUILD_TIMELINE_NAME if that is set.
set -euo pipefail

if [[ $# -eq 0 ]]; then
    echo "usage: tools/build-timeline/run.sh verify [maven args...]" >&2
    exit 2
fi

tool_dir="$(cd "$(dirname "$0")" && pwd)"
cd "$tool_dir/../.."

echo "== Building the recorder"
./mvnw -q -Pbuild-timeline -pl tools/build-timeline -am package -Dquick
jar="$tool_dir/target/build-timeline.jar"

name="${BUILD_TIMELINE_NAME:-$(date +%Y%m%d-%H%M%S)}"
recording="$tool_dir/target/recordings/$name"
mkdir -p "$(dirname "$recording")"
if ! mkdir "$recording"; then
    echo "Delete the recording of that name or choose another." >&2
    exit 2
fi

echo "== Recording ./mvnw $*"
status=0
BUILD_TIMELINE_DIR="$recording" ./mvnw "$@" \
    -Dmaven.ext.class.path="$jar" -Dmaven.test.additionalClasspath="$jar" || status=$?

if [[ ! -f "$recording/build.tsv" ]]; then
    echo "The build ended before its first module, there is nothing to draw." >&2
    rmdir "$recording"
    exit "$status"
fi
if python3 "$tool_dir/render.py" "$recording.html" "$name=$recording"; then
    echo "Timeline: $recording.html"
else
    echo "The timeline could not be drawn." >&2
fi
exit "$status"
