<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Verify a Release

A Hardwood release consists of the library artifacts on Maven Central and the CLI archives and Docker image on GitHub. The library artifacts can be rebuilt from the release tag and compared byte for byte; the CLI archives and the image carry checksums and a build provenance attestation instead.

## Maven Central Artifacts

### Check the Signatures

Every file on Maven Central has a PGP signature next to it, in a file of the same name ending in `.asc`. Import the release signing key and check a file against its signature:

```shell
gpg --keyserver keys.openpgp.org --recv-keys 6E3736F3DF39FE291849A49525DBF076B638DF11
gpg --verify hardwood-core-{{hardwood_version}}.jar.asc hardwood-core-{{hardwood_version}}.jar
```

From 1.1.0.CR2 onwards, releases are signed with the key shown above. To verify older releases, import the key `D945F3A1C6A442E5F724445DC1F3DD268067CD55` the same way. It was revoked on 2026-11-25 as superseded by the current key, so `gpg --verify` reports the signatures of those releases as made by a revoked key.

### Rebuild from the Release Tag

The JARs, sources JARs and POMs of a release are reproducible: a build of the release tag produces files identical to those on Maven Central. The javadoc JARs are not, since their class diagrams depend on the fonts of the build host.

The rebuild needs:

- JDK 25. The `Build-Jdk-Spec` attribute in the manifest of each JAR names the JDK version the release was built with.
- Linux or macOS. The JARs record the line separator of the build host.
- A clone of the repository, not a source archive. The manifest of each JAR carries the commit SHA, which a build reads from Git.

Check out the release tag and run the build with `artifact:compare`:

```shell
git clone https://github.com/hardwood-hq/hardwood.git
cd hardwood
git checkout v{{hardwood_version}}
./mvnw -T 1 -Dquick -Pdeployment clean verify artifact:compare
```

`-Pdeployment` builds the sources and javadoc JARs, `-Dquick` skips the tests, and `-T 1` builds one module at a time, which the comparison needs. `artifact:compare` downloads every published file but the javadoc JARs from Maven Central and compares it with the rebuilt one. The build fails if a file differs, and `target/hardwood-parent-<version>.buildcompare` lists the files that match and those that differ.

The comparison takes a file from the local Maven repository (`~/.m2/repository`) when the repository holds it. Run it with a local repository that holds the release as downloaded from Maven Central, or not at all: a release installed into it from a local build is compared with itself.

## CLI Archives and Docker Image

The native CLI binaries are not reproducible: two builds of the same tag produce different bytes.

### Check the Checksums

Each release lists the SHA-256 hash of every archive in `checksums_sha256.txt`. Download it next to the archive and check the archive against it:

```shell
sha256sum --ignore-missing -c checksums_sha256.txt            # Linux
shasum -a 256 --ignore-missing -c checksums_sha256.txt        # macOS
```

On Windows, `Get-FileHash <archive>` in PowerShell prints the hash to compare with the archive's line in the file.

### Check the Build Provenance

The archives and the Docker image carry a build provenance attestation, which names the workflow run that built them and the commit that run was started on. The [GitHub CLI](https://cli.github.com/) checks it, and `--signer-workflow` restricts the check to the release workflow:

```shell
gh attestation verify <archive> -R hardwood-hq/hardwood \
  --signer-workflow hardwood-hq/hardwood/.github/workflows/release-cli.yml
gh attestation verify oci://ghcr.io/hardwood-hq/hardwood:{{cli_docker_tag}} -R hardwood-hq/hardwood \
  --signer-workflow hardwood-hq/hardwood/.github/workflows/release-cli.yml
```

Early-access builds are signed by `.github/workflows/cli-early-access.yml` instead.
