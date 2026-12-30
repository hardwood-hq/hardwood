#!/bin/sh
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Entrypoint of the claude service in docker-compose.yaml: trusts the CA of the github-proxy
# service, which decrypts the container's traffic to GitHub to add the token, brings the Python venv
# in the mounted repository in line with requirements.txt, then runs the given command.

set -eu

: "${HTTPS_PROXY:?HTTPS_PROXY must point to the github-proxy service}"

curl -fsS --retry 30 --retry-all-errors --retry-delay 1 --proxy "$HTTPS_PROXY" \
  -o /etc/pki/ca-trust/source/anchors/github-proxy.pem http://mitm.it/cert/pem
update-ca-trust

# The venv for test data generation (simple-datagen.py) lives in the repository and outlasts the
# container. Without a working pip it is missing, or was made for another Python version than the
# image's; creating it again keeps what else is installed. When all pins are met, pip needs no
# network. A failure must not keep the container from starting.
venv_python=.docker-venv/bin/python
if ! { "$venv_python" -m pip --version >/dev/null 2>&1 || python3 -m venv .docker-venv; } \
  || ! "$venv_python" -m pip install -q --disable-pip-version-check -r requirements.txt; then
  echo "WARNING: .docker-venv does not match requirements.txt; test data must not be generated with it" >&2
fi

exec "$@"
