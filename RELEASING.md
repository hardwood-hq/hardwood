# Creating a Release

A release is a tag on a commit that carries the release version. Pushing the tag builds the release, rebuilds it to check that it is reproducible, stages it on the Maven Central portal and smoke-tests it; a maintainer then publishes it in the portal and releases the CLI. [BUILD_INFRASTRUCTURE.md](_designs/BUILD_INFRASTRUCTURE.md#release-jobs) describes the jobs and what each may do.

## One-time setup

**Signing key**: Maven Central checks signatures against the public key servers.

```shell
gpg --quick-generate-key "<Name> (Hardwood release signing) <<email>>" rsa4096 sign 2y
gpg --keyserver keyserver.ubuntu.com --send-keys <FINGERPRINT>
gpg --export <FINGERPRINT> | curl -T - https://keys.openpgp.org
```

**Environment** `release` (Settings → Environments), with the deployment rule "tags matching `v*`", the maintainers who approve releases as required reviewers, **Allow administrators to bypass configured protection rules** off, and the secrets below. Leave **Prevent self-review** off while a single maintainer releases, who could otherwise not approve their own release.

| Secret | Value |
|--------|-------|
| `GPG_PUBLIC_KEY` | `gpg --armor --export <FINGERPRINT>` |
| `GPG_SECRET_KEY` | `gpg --armor --export-secret-keys <FINGERPRINT>` |
| `GPG_PASSPHRASE` | the key's passphrase |
| `CENTRAL_USERNAME`, `CENTRAL_TOKEN` | a Central Portal user token |

**Tag ruleset** for `v*`: restrict creations, updates and deletions, with those who may release as bypass actors. The environment hands the secrets to an approved run on a `v*` tag, so this ruleset and the approval are what keep them from anyone else.

**Tokens** that can push to the repository, such as the dev container's, have no access to **Workflows**, **Deployments** and **Administration**, and read-only access to **Actions**. With more, whoever can use the token could change the release workflow, approve its run or lift the settings above, or start `release-cli.yml` and `cli-early-access.yml`: these publish with the built-in `GITHUB_TOKEN`, so no approval stands before them, and starting them by hand takes its place.

## Preparing the release notes

Land the version's section of `docs/content/release-notes.md` on the branch to release from: `### <VERSION> (unreleased)` under its minor's `## <major>.<minor>` heading, opening with the `[Documentation](/<VERSION>/)` and `[API changes](/api-changes/<VERSION>/)` links, with the milestone link and the contributor line, which `tools/release/contributors.py <since-tag> [<until-tag>]` produces from the commit authors and `Co-authored-by` trailers (it needs an authenticated `gh`).

Versions follow [Break Versioning](docs/content/reference/compatibility.md): a release that changes only the third version number breaks no API outside `@Experimental` API, so the japicmp report of `tools/api-report.sh <previous version>` shows no incompatible change outside it. The release notes of a minor or major release list every breaking change under **Breaking Changes**.

## Running the Release

| Step | Command |
|---|---|
| 1. Tag the release: makes the release commit on top of `origin/<BRANCH>` (default `main`), pushes its tag, which starts the `Release` workflow, and opens a pull request that brings the version into `main` and dates its release notes there (with `--next`, required after a `Final` from `main`: also the next snapshot version) | `tools/release/release.sh <VERSION> [--base <BRANCH>] [--next <NEXT>-SNAPSHOT]` |
| 2. Approve the `stage` and `resolve` jobs on the page of the `Release` run when they ask for it, after checking that the tag and its commit are the ones just pushed; reject a run nobody started | https://github.com/hardwood-hq/hardwood/actions/workflows/release.yml |
| 3. Follow the `Release` run; once it has passed, this prints the commands for the next steps and for running the smoke test locally | `tools/release/await.sh <VERSION> --latest <true\|false>` (`release.sh` prints it) |
| 4. Publish the deployment, or drop it | https://central.sonatype.com/publishing/deployments |
| 5. Release the CLI: GitHub release with the archives and the release notes, the milestone, the image (from the Actions page or with a maintainer's own `gh` login; the dev container's token cannot start it) | `gh workflow run release-cli.yml --ref v<VERSION> -f latest=<true\|false>` |
| 6. Install the released CLI in the dev container: checks the Linux archives against `checksums_sha256.txt` and their attestations, sets the `Dockerfile`'s `HARDWOOD_CLI_*` build args to the version and the archives' SHA-256 sums, and pushes the commit to the pull request (latest release only, since only it opens one) | `tools/release/update-dev-container.sh <VERSION>` |
| 7. Merge the pull request against `main` | |

A failed job can be re-run, except `stage` once it has uploaded: drop that deployment first, since a re-run uploads again. Before the deployment is published nothing is public; to redo a release, drop the deployment, delete the tag (`git push origin :refs/tags/v<VERSION>`), close the pull request and delete its branch `release-<VERSION>`, fix the cause and start again. Once published, the libraries are final; `release-cli.yml` can be re-run, and a GitHub release or image tag it created can be deleted by hand.

To resolve the staged deployment yourself rather than use the run's artifact, set `MAVEN_CENTRAL_BEARER_TOKEN` to `base64("<token username>:<token password>")` and run `tools/release/smoke-test/resolve.sh <VERSION> target/staged-classpath`.

## Releasing a fix from an earlier release

A fix release, such as `1.0.1.Final` after `1.0.0.Final`, ships a fix without the rest of `main`. Land the fix on `main` first, then:

1. Branch from the previous release's tag, named after the release or the line: `git switch -c 1.0.x v1.0.0.Final`. A tag runs the workflows of its own commit, so a line released before 1.1.0.CR2 first needs the release tooling: cherry-pick the commit that introduced it (`git log --format=%h -1 -- tools/release/jreleaser.yml` on `main`).
2. Cherry-pick the fix and give the release its own section in `docs/content/release-notes.md`.
3. Build and test the branch locally, including `./mvnw -Dnative verify` in `cli`: it gets no CI.
4. Push the branch and release as above with `--base <BRANCH>`. A release below the latest one is not marked latest and opens no pull request against `main`.
5. Add the release's section to `docs/content/release-notes.md` on `main`, with the release date in place of `(unreleased)` in its heading, and publish the documentation (below) with **update-latest** unchecked if the release belongs to an older line.

## Publishing the documentation

Versioned documentation is published after the release from a branch of its own, `v<VERSION>-docs`, so that the announcement link and release-notes errata can be added without moving the release tag:

1. Add the blog post link and any errata to `docs/content/release-notes.md` on `main`.
2. On top of the release tag, point the CLI links at the release and take over those release notes, on a new branch `v<VERSION>-docs`:
   ```shell
   git fetch origin main
   git switch --no-track -c v<VERSION>-docs v<VERSION>
   perl -pi -e 's|^  cli_release_tag: .*|  cli_release_tag: v<VERSION>|; s|^  cli_docker_tag: .*|  cli_docker_tag: <VERSION>|' docs/mkdocs.yml
   git checkout origin/main -- docs/content/release-notes.md
   git commit -am "[docs] <VERSION> documentation"
   git push -u origin v<VERSION>-docs
   ```
3. On `v<VERSION>-docs`, update the table under **Bundled components** in `docs/content/reference/cli.md`: the header names `<VERSION>`, and the rows match the release archives. `THIRD-PARTY.txt` in each release archive names the libraries, and `strings bin/hardwood | grep -E 'GraalVM CE|VM.Java.Version='` prints the GraalVM and JDK versions of the binary; check the archives of all platforms, as they can differ. The table on `main` describes the next release: a pull request that changes a bundled library updates it, and after a release from `main` its header moves to the next version.
4. Run the **Publish versioned documentation** workflow with **ref** `v<VERSION>-docs`, **version** `<VERSION>`, and **update-latest** unchecked for a release of an older line.

To update the published documentation later, cherry-pick the change from `main` onto `v<VERSION>-docs`, push the branch and run the workflow again.

The workflow has `hardwood-hq/hardwood-hq.github.io` build the site at that commit, and hides the versions the release supersedes from the version selector; they stay published, and the release notes link them. The `dev` documentation is refreshed after every successful Main Build of `main`.
