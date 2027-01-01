#!/usr/bin/env bash
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Run japicmp across the published library modules and concatenate the per-module
# reports into a unified text diff and a unified HTML. A module that only the new
# side has is listed as new, one that neither side has is left out.
#
# Usage: tools/api-report.sh <oldVersion> [<newVersion>]
#   e.g. tools/api-report.sh 1.0.0.CR1               # HEAD (snapshot) vs 1.0.0.CR1
#        tools/api-report.sh 1.0.0.Beta2 1.0.0.CR1   # compare two published versions
#
# When <newVersion> is omitted, the local snapshot is the new side. When it is
# supplied, both sides are resolved from the Maven repository. Either way the
# local modules are installed first — japicmp's shared classpath needs the
# project's own artifact present (see below).
#
# Outputs:
#   target/japicmp/api-report.diff           — concatenated per-module diffs
#   target/japicmp/api-report.html           — single HTML with TOC + module sections
#   target/japicmp/<artifactId>/*.{html,diff,md,xml}  — per-module reports

set -euo pipefail

if [ $# -lt 1 ] || [ $# -gt 2 ]; then
  echo "Usage: $0 <oldVersion> [<newVersion>]" >&2
  echo "Examples:" >&2
  echo "  $0 1.0.0.CR1" >&2
  echo "  $0 1.0.0.Beta2 1.0.0.CR1" >&2
  exit 2
fi

OLD="$1"
NEW="${2:-}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ARTIFACTS=(hardwood-core hardwood-avro hardwood-s3 hardwood-aws-auth hardwood-iceberg-java hardwood-flink)
CENTRAL_URL="https://repo1.maven.org/maven2/dev/hardwood"

# Whether Maven Central has <artifactId> in <version>. Any answer but yes or no ends
# the script: a failed request must not turn a module into a new one.
is_published() { # <artifactId> <version>
  local status
  status="$(curl -sSL --retry 3 -o /dev/null -w '%{http_code}' "$CENTRAL_URL/$1/$2/$1-$2.pom")" || status="no response"
  case "$status" in
    200) return 0 ;;
    404) return 1 ;;
    *) echo "Cannot tell whether $1 $2 is published: $status from $CENTRAL_URL" >&2; exit 1 ;;
  esac
}

for version in "$OLD" ${NEW:+"$NEW"}; do
  if ! is_published hardwood-core "$version"; then
    echo "No published version $version of hardwood-core" >&2
    exit 1
  fi
done

# The modules both sides have are compared. For the others, a note stands in for the report.
MODULES=""
REPORTED=()
ADDED=" "
REMOVED=" "
for artifact in "${ARTIFACTS[@]}"; do
  in_old=true
  in_new=true
  is_published "$artifact" "$OLD" || in_old=false
  [ -z "$NEW" ] || is_published "$artifact" "$NEW" || in_new=false
  if $in_old && $in_new; then
    MODULES="${MODULES:+$MODULES,}:$artifact"
  elif $in_new; then
    ADDED+="$artifact "
  elif $in_old; then
    REMOVED+="$artifact "
  else
    continue
  fi
  REPORTED+=("$artifact")
done

# What stands in for the report of a module only one side has, empty for a compared one.
note_for() { # <artifactId>
  case "$ADDED" in *" $1 "*) echo "New module: not part of $OLD." ;; esac
  case "$REMOVED" in *" $1 "*) echo "Removed module: part of $OLD only." ;; esac
}

REPO_URL="https://github.com/hardwood-hq/hardwood"

# Resolve a git ref to a full commit SHA, or empty if it cannot be resolved
# (e.g. the tag was not fetched). Non-fatal: a missing SHA just drops the link.
commit_sha() { git rev-parse --verify --quiet "$1^{commit}" 2>/dev/null || true; }

# Wrap a caption term in a link to its GitHub commit when the SHA is known,
# otherwise emit it as plain text.
link_commit() { # <label> <sha>
  if [ -n "$2" ]; then
    printf '<a href="%s/commit/%s" target="_blank" rel="noopener">%s</a>' \
      "$REPO_URL" "$2" "$1"
  else
    printf '%s' "$1"
  fi
}

# Each side of the comparison is named by a label (for the plaintext caption) and
# resolved to a commit SHA (for the HTML caption's links). The old side is always
# a release tag; the new side is either a release tag or, for the snapshot run,
# the source commit being published.
OLD_SHA="$(commit_sha "v$OLD")"
if [ -z "$NEW" ]; then
  # Name the new side by its source commit. The site publish workflow runs this
  # from a hardwood checkout but under its own ${GITHUB_SHA} (the *site* repo's
  # commit), so prefer ${SOURCE_REF} — the hardwood commit being published, set
  # by that workflow, just as the docs footer does. Fall back to ${GITHUB_SHA}
  # for the main-repo CI runs, then the local HEAD.
  NEW_REF="${SOURCE_REF:-${GITHUB_SHA:-HEAD}}"
  HEAD_SHA="$(git rev-parse --short "$NEW_REF")"
  NEW_LABEL="HEAD ($HEAD_SHA)"
  NEW_SHA="$(commit_sha "$NEW_REF")"
else
  NEW_LABEL="$NEW"
  NEW_SHA="$(commit_sha "v$NEW")"
fi
CAPTION="$NEW_LABEL vs $OLD"
# HTML variant of the caption, with each version linked to its GitHub commit.
CAPTION_HTML="$(link_commit "$NEW_LABEL" "$NEW_SHA") vs $(link_commit "$OLD" "$OLD_SHA")"

# The local modules are always installed, even when both compared versions are
# published. japicmp resolves with ONE_COMMON_CLASSPATH, which pulls the current
# project's own artifact (the local snapshot) onto the shared classpath; without
# it the goal fails to resolve that snapshot regardless of the compared
# coordinates. The installed snapshot only backs the classpath — the diff is
# still computed strictly between $OLD and the new side.
#
# error-prone-checks is wired as an annotationProcessorPath, not a project
# dependency, so it stays invisible to the reactor and must be installed into
# the local repo first. The compared modules are then installed (not just packaged)
# so japicmp can resolve their snapshot dependencies cross-invocation.
echo "Installing error-prone-checks and module JARs..."
./mvnw -ntp -pl :hardwood-error-prone-checks -Dquick install -q
./mvnw -ntp -pl "$MODULES" -am -Dquick install -q

echo "Running japicmp..."
if [ -z "$NEW" ]; then
  ./mvnw -ntp -pl "$MODULES" japicmp:cmp -Djapicmp.oldVersion="$OLD" -q
else
  ./mvnw -ntp -pl "$MODULES" japicmp:cmp \
    -Djapicmp.oldVersion="$OLD" -Djapicmp.newVersion="$NEW" -q
fi

REPORT_DIR="$ROOT/target/japicmp"
mkdir -p "$REPORT_DIR"
UNIFIED_DIFF="$REPORT_DIR/api-report.diff"
UNIFIED_HTML="$REPORT_DIR/api-report.html"
GENERATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Per-module file paths. The plugin names report files after the execution id
# (default-cli when invoked from the command line). Glob to stay robust if the
# goal ever gets bound to a phase with a different id.
diff_for() { ls "$REPORT_DIR/$1"/*.diff 2>/dev/null | head -1; }
html_for() { ls "$REPORT_DIR/$1"/*.html 2>/dev/null | head -1; }

# --- text diff ----------------------------------------------------------------
{
  echo "Hardwood API report"
  echo "  $CAPTION"
  echo "  generated $GENERATED"
  for artifact in "${REPORTED[@]}"; do
    echo
    echo "=================================================="
    echo " $artifact"
    echo "=================================================="
    note=$(note_for "$artifact")
    if [ -n "$note" ]; then
      echo "$note"
      continue
    fi
    diff_file=$(diff_for "$artifact")
    if [ -n "$diff_file" ] && [ -f "$diff_file" ]; then
      cat "$diff_file"
    else
      echo "(no diff produced — japicmp goal did not run for this module)"
    fi
  done
} > "$UNIFIED_DIFF"

# --- HTML ---------------------------------------------------------------------
# Reuse one per-module HTML's <head> as a style template (japicmp embeds its
# CSS there); add a table of contents under the page heading, then splice each
# module's <body> content under an <h1 id="<artifact>"> banner.
template=$(html_for "${ARTIFACTS[0]}")
if [ -n "$template" ] && [ -f "$template" ]; then
  {
    sed -n '1,/<\/head>/p' "$template" \
      | sed "s|<title>.*</title>|<title>Hardwood API report — $CAPTION</title>|"
    echo "<body>"
    echo "<h1>Hardwood API report</h1>"
    echo "<p>$CAPTION_HTML &mdash; generated $GENERATED</p>"
    echo "<ul>"
    for artifact in "${REPORTED[@]}"; do
      echo "  <li><a href=\"#$artifact\">$artifact</a></li>"
    done
    echo "</ul>"
    for artifact in "${REPORTED[@]}"; do
      echo "<hr>"
      echo "<h1 id=\"$artifact\">$artifact</h1>"
      note=$(note_for "$artifact")
      if [ -n "$note" ]; then
        echo "<p>$note</p>"
        continue
      fi
      html_file=$(html_for "$artifact")
      if [ -n "$html_file" ] && [ -f "$html_file" ]; then
        # Body content, without the wrapping <body>/</body> tags.
        sed -n '/<body>/,/<\/body>/p' "$html_file" | sed '1d;$d'
      else
        echo "<p>(no HTML report produced)</p>"
      fi
    done
    echo "</body>"
    echo "</html>"
  } > "$UNIFIED_HTML"
fi

echo
echo "Wrote unified reports:"
echo "  $UNIFIED_DIFF"
[ -f "$UNIFIED_HTML" ] && echo "  $UNIFIED_HTML"
echo "Per-module reports:   $REPORT_DIR/<artifact>/*.{html,diff,md,xml}"
