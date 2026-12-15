#!/usr/bin/env bash
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

# ----------------------------------------------------------------------------
# tools/release/update-dev-container.sh – install a released CLI in the dev container
#
#   tools/release/update-dev-container.sh <VERSION> [--branch <BRANCH>]
#       For the latest GitHub release v<VERSION>, downloads its Linux CLI archives and checks
#       them against the release's checksums_sha256.txt and their build provenance
#       attestations, which must come from release-cli.yml run on the tag v<VERSION>.
#       Then commits "[release] Install the <VERSION> CLI in the dev container" on top
#       of origin/<BRANCH> (default: release-<VERSION>, the pull request that release.sh
#       opened), which must have an open pull request against main, and pushes it: the
#       commit sets the HARDWOOD_CLI_* build arguments of the Dockerfile to VERSION and
#       the archives' SHA-256 sums.
#
# The working tree is not changed: the commit is made in a temporary worktree.
# Needs push access to origin and an authenticated `gh`.
# ----------------------------------------------------------------------------

VERSION_PATTERN='^[0-9]+\.[0-9]+\.[0-9]+\.((Alpha|Beta|CR)[0-9]+|Final)$'
REPO=hardwood-hq/hardwood
SIGNER_WORKFLOW=hardwood-hq/hardwood/.github/workflows/release-cli.yml

usage() {
  sed -n '/^#   tools\/release\/update-dev-container.sh </,/^# Needs/p' "$0" | sed 's/^# \{0,1\}//'
  exit 1
}

fail() {
  echo "Error: $*" >&2
  exit 1
}

# Applies a sed expression to a file in place; `sed -i` takes different arguments in GNU
# and BSD (macOS) sed.
edit_file() {
  local expression="$1" file="$2"
  sed "${expression}" "${file}" > "${file}.tmp" && mv "${file}.tmp" "${file}"
}

sha256_of() {
  if command -v sha256sum > /dev/null; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

# Prints the SHA-256 of the Linux archive for an architecture, once it matches the sum in
# checksums_sha256.txt and the archive's attestation names release-cli.yml as its signer.
checked_sha256() {
  local arch="$1" archive expected actual
  archive="hardwood-cli-${VERSION}-linux-${arch}.tar.gz"
  [[ -f "${ASSETS}/${archive}" ]] || fail "the release v${VERSION} has no ${archive}"
  expected="$(awk -v name="${archive}" '$2 == name { print $1 }' "${ASSETS}/checksums_sha256.txt")"
  [[ "${expected}" =~ ^[0-9a-f]{64}$ ]] || fail "checksums_sha256.txt of v${VERSION} has no SHA-256 for ${archive}"
  actual="$(sha256_of "${ASSETS}/${archive}")"
  [[ "${actual}" == "${expected}" ]] || fail "${archive} has the SHA-256 ${actual}, checksums_sha256.txt says ${expected}"
  gh attestation verify "${ASSETS}/${archive}" -R "${REPO}" --signer-workflow "${SIGNER_WORKFLOW}" \
      --source-ref "refs/tags/v${VERSION}" > /dev/null \
    || fail "${archive} has no build provenance attestation signed by release-cli.yml on the tag v${VERSION}"
  echo "${actual}"
}

# Sets a build argument of the Dockerfile, which must declare it exactly once.
set_build_arg() {
  local name="$1" value="$2"
  [[ "$(grep -c "^ARG ${name}=" Dockerfile)" -eq 1 ]] || fail "the Dockerfile does not declare ARG ${name} exactly once"
  edit_file "s|^ARG ${name}=.*|ARG ${name}=${value}|" Dockerfile
}

[[ $# -ge 1 ]] || usage
VERSION="$1"
shift
BRANCH="release-${VERSION}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --branch) [[ $# -ge 2 ]] || usage; BRANCH="$2"; shift 2 ;;
    *)        usage ;;
  esac
done

ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "${ROOT}"

# -- pre-flight checks -------------------------------------------------------

[[ "${VERSION}" =~ ${VERSION_PATTERN} ]] || fail "'${VERSION}' is not a release version such as 1.1.0.CR2 or 1.1.0.Final"
draft="$(gh release view "v${VERSION}" -R "${REPO}" --json isDraft --jq .isDraft)" \
  || fail "cannot read the GitHub release v${VERSION} (see the gh error above); if it does not exist, release the CLI first (release-cli.yml)"
[[ "${draft}" == false ]] || fail "the GitHub release v${VERSION} is still a draft; let release-cli.yml finish"
latest="$(gh release view -R "${REPO}" --json tagName --jq .tagName)" \
  || fail "cannot read the latest GitHub release (see the gh error above)"
[[ "${latest}" == "v${VERSION}" ]] \
  || fail "v${VERSION} is not the latest GitHub release (${latest}); the dev container installs the latest release only"
# A commit pushed to the branch of a merged pull request would never reach main.
open_prs="$(gh pr list -R "${REPO}" --head "${BRANCH}" --base main --state open --json number --jq length)"
[[ "${open_prs}" == 1 ]] \
  || fail "${BRANCH} has no open pull request against main; if the release's pull request is merged already, pass a branch that has one with --branch"
git fetch -q origin "refs/heads/${BRANCH}:refs/remotes/origin/${BRANCH}" || fail "cannot fetch ${BRANCH} from origin"

WORK="$(mktemp -d)"
trap 'git -C "${ROOT}" worktree remove --force "${TREE}" 2> /dev/null || true; rm -rf "${WORK}"' EXIT
ASSETS="${WORK}/assets"
TREE="${WORK}/tree"

# -- check the archives ------------------------------------------------------

gh release download "v${VERSION}" -R "${REPO}" -D "${ASSETS}" \
  -p checksums_sha256.txt -p "hardwood-cli-${VERSION}-linux-*.tar.gz"
SHA256_X86_64="$(checked_sha256 x86_64)"
SHA256_AARCH64="$(checked_sha256 aarch64)"

# -- the commit --------------------------------------------------------------

git worktree add -q --detach "${TREE}" "origin/${BRANCH}"
cd "${TREE}"
set_build_arg HARDWOOD_CLI_VERSION "${VERSION}"
set_build_arg HARDWOOD_CLI_SHA256_X86_64 "${SHA256_X86_64}"
set_build_arg HARDWOOD_CLI_SHA256_AARCH64 "${SHA256_AARCH64}"
if git diff --quiet; then
  echo "The Dockerfile on ${BRANCH} already installs the ${VERSION} CLI."
  exit 0
fi
git commit -q -m "[release] Install the ${VERSION} CLI in the dev container" Dockerfile
git --no-pager log --oneline -1
git push -q origin "HEAD:refs/heads/${BRANCH}"
echo "Pushed to ${BRANCH}; rebuild the dev container once it is merged."
