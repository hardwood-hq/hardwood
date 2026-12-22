#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

FROM quay.io/fedora/fedora-minimal:44

RUN microdnf install -y --nodocs \
      bc \
      curl \
      git \
      gh \
      jq \
      openssl \
      zip \
      unzip \
      tar \
      diffutils \
      ShellCheck \
      binutils \
      gcc \
      glibc-devel \
      zlib-devel \
      libdeflate \
      file \
      poppler-utils \
      vim-common \
      util-linux-script \
      procps-ng \
      time \
      rsync \
      hyperfine \
      fontconfig \
      dejavu-sans-fonts \
      dejavu-sans-mono-fonts \
      google-noto-sans-vf-fonts \
      librsvg2-tools \
      python3 \
      python3-pip \
    && microdnf clean all

# `gh stack`, the official extension, registers existing pull requests as a GitHub stack
# (`gh stack link <pr>...`), which `gh` itself cannot do. It installs under /root/.local/share
# rather than the mounted config volume, so it has to be baked in. Pinned because the extension is
# young enough that its command surface is still moving.
ARG GH_STACK_VERSION=v0.3.0
RUN gh extension install github/gh-stack --pin "$GH_STACK_VERSION"

# actionlint checks the GitHub workflows, running ShellCheck over their `run:` scripts. Fedora
# does not package it, so the release archive is pinned by version and SHA-256.
ARG ACTIONLINT_VERSION=1.7.12
ARG ACTIONLINT_SHA256_X86_64=8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8
ARG ACTIONLINT_SHA256_AARCH64=325e971b6ba9bfa504672e29be93c24981eeb1c07576d730e9f7c8805afff0c6
RUN case "$(uname -m)" in \
      x86_64) arch=amd64 sha256="$ACTIONLINT_SHA256_X86_64" ;; \
      aarch64) arch=arm64 sha256="$ACTIONLINT_SHA256_AARCH64" ;; \
      *) echo "No actionlint build for $(uname -m)" >&2; exit 1 ;; \
    esac \
    && archive="/tmp/actionlint.tar.gz" \
    && curl -fsSL -o "$archive" "https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/actionlint_${ACTIONLINT_VERSION}_linux_${arch}.tar.gz" \
    && echo "$sha256  $archive" | sha256sum -c - \
    && tar -xzf "$archive" -C /usr/local/bin actionlint \
    && rm "$archive" \
    && actionlint -version

# zizmor finds what actionlint does not in the workflows: template injection, cache poisoning,
# persisted credentials, excessive permissions. The release archive is pinned by version and SHA-256.
ARG ZIZMOR_VERSION=1.33.1
ARG ZIZMOR_SHA256_X86_64=3e6a301c7a820a2501915f5a9de8c0486da82bdec7965f068477538a98743d43
ARG ZIZMOR_SHA256_AARCH64=aa487c792a7cbbe86e4f8dccd3b66de33b3b51813c090aaa0842d7ea08a3fc35
RUN case "$(uname -m)" in \
      x86_64) sha256="$ZIZMOR_SHA256_X86_64" ;; \
      aarch64) sha256="$ZIZMOR_SHA256_AARCH64" ;; \
      *) echo "No zizmor build for $(uname -m)" >&2; exit 1 ;; \
    esac \
    && archive="/tmp/zizmor.tar.gz" \
    && curl -fsSL -o "$archive" "https://github.com/zizmorcore/zizmor/releases/download/v${ZIZMOR_VERSION}/zizmor-$(uname -m)-unknown-linux-gnu.tar.gz" \
    && echo "$sha256  $archive" | sha256sum -c - \
    && tar -xzf "$archive" -C /usr/local/bin zizmor \
    && rm "$archive" \
    && zizmor --version

# Install Java 25 (Temurin). The GA build can leave a virtual thread parked forever under timed
# blocking-queue waits (JDK-8369227, fixed in 25.0.3), which hangs readers (#1230).
# SDKMAN does not list Temurin 25.0.5.1 for linuxarm64 yet, so the JDK comes straight from the
# Adoptium release, pinned by version and SHA-256. Switch back to SDKMAN once it does:
# ENV SDKMAN_DIR="/root/.sdkman"
# RUN curl -s "https://get.sdkman.io" | bash \
#     && bash -c "source $SDKMAN_DIR/bin/sdkman-init.sh && sdk install java 25.0.5.1+2-tem"
# ENV JAVA_HOME="$SDKMAN_DIR/candidates/java/current"
ARG TEMURIN_VERSION=25.0.5.1+2
ARG TEMURIN_SHA256_X86_64=760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0
ARG TEMURIN_SHA256_AARCH64=c37879e0d08eeb1baa69fcbb7758cd455b7b1c0ceab1e2a136ccb1713c530984
ENV JAVA_HOME="/opt/java/temurin-25"
RUN case "$(uname -m)" in \
      x86_64) arch=x64 sha256="$TEMURIN_SHA256_X86_64" ;; \
      aarch64) arch=aarch64 sha256="$TEMURIN_SHA256_AARCH64" ;; \
      *) echo "No Temurin build for $(uname -m)" >&2; exit 1 ;; \
    esac \
    && archive="/tmp/temurin.tar.gz" \
    && curl -fsSL -o "$archive" "https://github.com/adoptium/temurin25-binaries/releases/download/jdk-${TEMURIN_VERSION/+/%2B}/OpenJDK25U-jdk_${arch}_linux_hotspot_${TEMURIN_VERSION/+/_}.tar.gz" \
    && echo "$sha256  $archive" | sha256sum -c - \
    && mkdir -p "$JAVA_HOME" \
    && tar -xzf "$archive" -C "$JAVA_HOME" --strip-components=1 \
    && rm "$archive"
# Temurin ships its own cacerts; point it at the system trust store so the JDK
# follows the same distrust decisions as curl, git and Python.
RUN ln -sf /etc/pki/ca-trust/extracted/java/cacerts "$JAVA_HOME/lib/security/cacerts"
ENV PATH="$JAVA_HOME/bin:$PATH"

# Install the Hardwood CLI from a tagged GitHub release. The tarball ships the
# native binary alongside a lib/ of codec .so files it resolves relative to its
# real path, so keep them together under /opt and symlink only the launcher. The archive is pinned
# by version and SHA-256; tools/release/update-dev-container.sh sets both after each latest release.
ARG HARDWOOD_CLI_VERSION=1.1.0.Final
ARG HARDWOOD_CLI_SHA256_X86_64=9eb67935c9c6238c72366140dafbae8e414902973ac6460fdbf005afe06f914c
ARG HARDWOOD_CLI_SHA256_AARCH64=52bd9ea8fb3f894d3770d4cd2391bdb9ddc233a9538df6b672db855f059ea85c
RUN arch="$(uname -m)" \
    && case "$arch" in \
      x86_64) sha256="$HARDWOOD_CLI_SHA256_X86_64" ;; \
      aarch64) sha256="$HARDWOOD_CLI_SHA256_AARCH64" ;; \
      *) echo "No Hardwood CLI build for $arch" >&2; exit 1 ;; \
    esac \
    && archive="/tmp/hardwood-cli.tar.gz" \
    && curl -fsSL -o "$archive" "https://github.com/hardwood-hq/hardwood/releases/download/v${HARDWOOD_CLI_VERSION}/hardwood-cli-${HARDWOOD_CLI_VERSION}-linux-${arch}.tar.gz" \
    && echo "$sha256  $archive" | sha256sum -c - \
    && tar -xzf "$archive" -C /opt \
    && rm "$archive" \
    && ln -s "/opt/hardwood-cli-${HARDWOOD_CLI_VERSION}-linux-${arch}/bin/hardwood" /usr/local/bin/hardwood \
    && hardwood --version

# Remotes are often added by their SSH URL, but the container has no SSH key; over HTTPS the
# github-proxy service of docker-compose.yaml authenticates them.
RUN git config --system url."https://github.com/".insteadOf git@github.com: \
    && git config --system --add url."https://github.com/".insteadOf ssh://git@github.com/

# Install Claude Code (native installer)
RUN curl -fsSL https://claude.ai/install.sh | bash

COPY etc/dev-container/claude-entrypoint.sh /usr/local/bin/claude-entrypoint

ENV PATH="/root/.local/bin:$PATH"

WORKDIR /workspace

# Set up Python venv for test data generation (simple-datagen.py)
COPY requirements.txt .
RUN python3 -m venv .docker-venv \
    && .docker-venv/bin/pip install --no-cache-dir -r requirements.txt

CMD ["claude"]
