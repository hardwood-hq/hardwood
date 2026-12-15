#!/usr/bin/env bash
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

# Usage: tools/release/await.sh <VERSION> --latest true|false
#
# Follows the Release run that the tag v<VERSION> started (tools/release/release.sh prints
# this command) and, once it has passed, prints the next steps: running the smoke test
# locally on what the run resolved, publishing in the Central Portal, releasing the CLI
# and, for the latest release, installing it in the dev container. Needs an authenticated
# `gh`.

usage() {
  echo "Usage: $0 <VERSION> --latest true|false" >&2
  exit 1
}

[[ $# -eq 3 && "$2" == --latest && ( "$3" == true || "$3" == false ) ]] || usage
VERSION="$1"
LATEST="$3"
REPO=hardwood-hq/hardwood

# The run appears shortly after the tag push.
RUN=""
for _ in $(seq 1 24); do
  RUN="$(gh run list -R "${REPO}" --workflow release.yml --event push --branch "v${VERSION}" --limit 1 \
    --json databaseId --jq '.[0].databaseId // empty')"
  [[ -z "${RUN}" ]] || break
  sleep 5
done
if [[ -z "${RUN}" ]]; then
  echo "Error: no Release run for v${VERSION}; check https://github.com/${REPO}/actions/workflows/release.yml" >&2
  exit 1
fi

# Prints "<status> <conclusion>" of the run, retrying failed requests to the API.
run_state() {
  for _ in 1 2 3 4 5; do
    gh run view "${RUN}" -R "${REPO}" --json status,conclusion --jq '"\(.status) \(.conclusion)"' && return 0
    sleep 20
  done
  return 1
}

# gh run watch exits non-zero both when the run fails and when a request to the API fails,
# so its exit status alone does not tell a failed run; the run's own state does.
echo "Following https://github.com/${REPO}/actions/runs/${RUN} ..."
until gh run watch "${RUN}" -R "${REPO}" --exit-status --interval 30 > /dev/null; do
  if ! state="$(run_state)"; then
    echo "Error: cannot get the state of the Release run; see https://github.com/${REPO}/actions/runs/${RUN}" >&2
    echo "The run itself is not affected: once gh works again, follow it again with $0 ${VERSION} --latest ${LATEST}" >&2
    exit 1
  fi
  case "${state}" in
    "completed success")
      break ;;
    completed\ *)
      echo "Error: the Release run failed (${state#completed }); see https://github.com/${REPO}/actions/runs/${RUN}" >&2
      echo "Drop the deployment in the Central Portal if it was uploaded; RELEASING.md describes how to redo the release." >&2
      exit 1 ;;
    *)
      echo "Lost track of the Release run (${state%% *}); following it again ..."
      sleep 10 ;;
  esac
done

cat <<EOF
The Release run passed: v${VERSION} is staged on the Central Portal and smoke-tested.

To run the smoke test locally on what the run resolved:

  gh run download ${RUN} -R ${REPO} -n staged-classpath -D target/staged-classpath
  java --enable-native-access=ALL-UNNAMED -cp 'target/staged-classpath/lib/*' tools/release/smoke-test/SmokeTest.java ${VERSION}

Then publish the deployment (or drop it) at https://central.sonatype.com/publishing/deployments
and release the CLI with:

  gh workflow run release-cli.yml -R ${REPO} --ref v${VERSION} -f latest=${LATEST}
EOF

if [[ "${LATEST}" == true ]]; then
  cat <<EOF

Once that run has passed, install the released CLI in the dev container with:

  tools/release/update-dev-container.sh ${VERSION}
EOF
fi
