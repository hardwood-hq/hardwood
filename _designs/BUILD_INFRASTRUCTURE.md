# Build infrastructure

Covers the quality and packaging infrastructure of Hardwood's Maven build: the `qa` profile and the checks it runs, the project-local Error Prone checks in `error-prone-checks/`, how the CI jobs resolve and cache what they build against, what the build trusts and how each input is pinned, the permissions of the workflow tokens, the release jobs, including the rebuild that checks the reproducibility of the Maven Central artifacts, the integrity data published with each release, the JVM arguments every test runs with, the build metadata stamped into every JAR, and the rule that keeps plugin versions in the parent POM.

Related documents:

- [TESTING.md](../TESTING.md): the test suites and how they are split between Surefire and Failsafe
- [PERFORMANCE.md](../PERFORMANCE.md): the in-tree benchmarks and where benchmark results are published
- [NATIVE_BUILD.md](../NATIVE_BUILD.md): the GraalVM native CLI build
- [DOCUMENTATION.md](DOCUMENTATION.md): the documentation site, the prose check and the API change reports
- [Verify a Release](../docs/content/how-to/verify-a-release.md): how users check the signatures, checksums and attestations of a release and rebuild the Maven Central artifacts

## Module layout

| Location | Role |
|---|---|
| `pom.xml` (parent) | `<pluginManagement>` for every plugin, the `qa` and `quick` profiles, the `capture-git-info` execution, the JAR manifest configuration |
| `error-prone-checks/` (`hardwood-error-prone-checks`) | The project-local Error Prone checks; build-only, never deployed |
| `.mvn/jvm.config` | `jdk.compiler` exports and opens that Error Prone needs inside the Maven JVM |
| `.mvn/maven.config` | Reactor parallelism (`-T`) and strict checksum validation (`--strict-checksums`) |
| `.mvn/wrapper/maven-wrapper.properties` | The Maven distribution the wrapper runs and its SHA-256 |
| `etc/` | License header templates and the Eclipse formatter configuration |
| `.github/workflows/` | CI; `pr-build.yml` gates pull requests, `main-build.yml` builds `main` and seeds the caches the PR build reads |
| `.github/dependabot.yml` | Weekly update proposals for the GitHub Actions, the Maven dependencies, the Python packages and the container base images |

`hardwood-error-prone-checks` is the first module of the reactor. It sets `maven.deploy.skip`, because the checks run only during this repository's compilation and no published artifact depends on them at runtime.

### Reactor ordering of the checks

The checks reach `javac` through the compiler plugin's `annotationProcessorPaths` (see [The `qa` profile](#the-qa-profile)), and the Maven reactor does not read a processor path when it orders modules. In a parallel build nothing would then keep a module from compiling while the checks are still being built, and a build against a local repository without the checks artifact would fail to resolve them.

Every module that compiles Java in the default reactor or under `-DsplitCoreTests` (`core`, `core-tests`, `fuzz`, `s3`, `aws-auth`, `avro`, `cli`, `test-support`, `parquet-java-compat`, `integration-test`, `parquet-testing-runner`) therefore declares `hardwood-error-prone-checks` as a `test`-scoped dependency. No code imports it. The dependency is an edge the reactor orders on, and test scope keeps the build tool off the main compile classpath and out of the flattened POM. The parent POM cannot carry the dependency, because the checks module inherits from it and would then depend on itself. Modules outside the default reactor (`performance-testing/*`, `tools/predicate-audit`) depend on `hardwood-core` and are ordered after the checks through it; `tools/build-timeline` depends on no other Hardwood module and declares the dependency.

A new module that compiles Java and does not depend on another Hardwood module must declare the same dependency. Untested: only a cold local repository exposes a missing edge.

### Splitting off core's tests

Maven starts a module once the modules it depends on have finished, their tests included, so every module built on `core` waits for `core`'s tests. `-DsplitCoreTests` activates the profile `split-core-tests` in two POMs: the parent adds the module `core-tests` to the reactor, and `core` sets `maven.test.skip`. `core-tests` compiles the tests from `core/src/test` and runs them, in `core`'s directory, against `core`'s packaged JAR, next to the other modules. Without the property, `core` runs its tests itself and `core-tests` is not part of the reactor.

`core-tests/pom.xml` repeats `core`'s test dependencies, and its optional compression libraries in test scope. The PR build runs the tests with the property and `main-build.yml` without it, so a dependency missing from either POM fails one of them.

From the JAR the tests run on its Java 22 classes, the Vector API kernels and the libdeflate bindings, which the JVM does not find in `core`'s class directory. A test that measures allocation has to hold before C2 has compiled those kernels, which allocate until then.

With the property, `-pl core` runs no tests, and the `zero-threads` profile, which belongs to `core`, has no effect.

## The `qa` profile

The parent POM's `qa` profile carries every check that verifies the build rather than producing it. It activates on `!quick`: a plain `./mvnw verify` runs it, and `-Dquick` turns it off while also activating the `quick` profile, which sets `skipTests`. `-Dquick` changes what is verified, not what is compiled: the JARs are the same with and without it.

| Plugin | Phase | What it does |
|---|---|---|
| `maven-artifact-plugin` `check-buildplan` | `validate` | Fails when a plugin in the build plan is a version known to produce non-reproducible output |
| `maven-enforcer-plugin` `enforce-plugin-versions` | `validate` | Requires the build JDK to be `java.version.build` (25) or later, Maven 3.5.0 or later, and an explicit, non-`LATEST`/`RELEASE`/`SNAPSHOT` version for every plugin |
| `impsort-maven-plugin` `sort` | `process-sources` | Rewrites imports into the groups `java.`, `javax.`, `org.`, `com.`, then others, statics last, and removes unused ones |
| `maven-compiler-plugin` (Error Prone) | `compile`, `test-compile` | Runs the project-local checks (see below) |
| `license-maven-plugin` (`com.mycila`) `check` | `verify` | Fails on a file whose header does not match its template |

`impsort` rewrites files in place; it does not fail the build on unsorted imports. It skips files whose hash is in `.impsort-cache/<plugin version>/`, which lies outside `target/` so that a clean build does not sort every file again. A new version of the plugin starts with an empty cache. The hashes do not cover the plugin's configuration, so a change of it calls for deleting `.impsort-cache/`. No build step formats code; `etc/eclipse-formatter-config.xml` is for use in an IDE.

The license check runs once for the whole tree (`aggregate`) from the root, with two header sets: `etc/license.txt` (Apache-2.0, `SPDX` form) for code, build files, workflows and tools, and `etc/license-cc-by-sa.txt` for `docs/content/`. Its includes are explicit patterns rather than `**`: `*/src/**` covers any new module, and a new top-level directory needs its own include line. Scratch and vendored directories (`.claude/`, `_tmp/`, `.docker-venv/`, `docs/site/` and similar) are excluded in both sets. `LICENSE.txt` and `NOTICE.txt` ship in core's JAR under `META-INF/` and in the CLI distribution; code derived from another project adds that project's notice to `NOTICE.txt`.

### Where `qa` runs

| Build | `qa` active |
|---|---|
| Local `./mvnw verify` | Yes |
| PR and main CI: the step that builds a job's own modules | Yes |
| PR and main CI: the dependency step of each job | No (`-Dquick`) |
| Release (`build` and `rebuild` jobs of `release.yml`, native CLI packaging of `release-cli.yml`) | No: they build with `-Dquick` |
| Early-access native CLI packaging (`cli-early-access.yml`) | Yes |

Each module is verified under `qa` by exactly one CI job, the one that owns it (see [CI dependency closure](#ci-dependency-closure)). A release builds the tagged commit without `qa`. `tools/release/release.sh` makes that commit on top of the one it releases from and pushes only the tag, so CI has checked its parent, not the commit itself; the branch of a fix release gets no CI, and is built and tested by hand ([RELEASING.md](../RELEASING.md)).

## Error Prone checks

The `qa` profile adds Error Prone to `javac` as a compiler plugin and puts `error_prone_core` and `hardwood-error-prone-checks` on the processor path. It passes `-XepDisableAllChecks` and then enables the project checks one by one at `ERROR`, so Error Prone's built-in bug patterns do not run. A violation is a compile error naming the file, the line, the check and a one-line reason.

| Check | Rule | Rationale |
|---|---|---|
| `NoVar` | No local-variable type inference: a variable declared with `var` (locals, enhanced-`for` variables, try-with-resources resources) is an error | The "Coding" rules in [CLAUDE.md](../CLAUDE.md) require explicit types |
| `NoLegacyJavadoc` | No `/**` in a source file; JavaDoc uses the Markdown `///` form (JEP 467) | The "Documentation" rules in [CLAUDE.md](../CLAUDE.md) require Markdown JavaDoc |

`NoLegacyJavadoc` matches the character sequence `/**` anywhere in the file text, not a parsed comment, and reports the first occurrence per file. A `/**` inside a string literal or a line comment is an error too. Ordinary block comments (`/* */`) are allowed. The remaining Markdown JavaDoc conventions (`[ClassName]` links, fenced code blocks) are not checked by Error Prone; `javadoc:javadoc`, which runs in the `javadoc-and-integration-tests` CI job with doclint set to `all,-missing`, rejects JavaDoc that does not parse.

Both checks apply only to files under a conventional source root, `/src/(main|test)/java<digits>/` (`JavaSourceFiles`). This covers multi-release roots such as `core/src/main/java22/` and skips generated sources under `target/`, which the project does not control. The checks cover main and test sources of every module compiled with `qa` active, except `error-prone-checks` itself.

Adding a check means a new `BugChecker` in `dev.hardwood.build.errorprone`, registered through `@AutoService`, and a `-Xep:<Name>:ERROR` entry in the parent POM's `-Xplugin:ErrorProne` argument. A check that is not named there does not run.

### Wiring

- `error-prone-checks/pom.xml` overrides the inherited `compilerArgs` and `annotationProcessorPaths` (`combine.self="override"`), so the checks module is not compiled with the checks it defines. It clears `maven.compiler.release` and compiles with `source`/`target`, because `javac` rejects `--release` combined with `--add-exports` of system modules.
- Modules that add their own compiler arguments or processors (`core`'s `compile-java22` execution, `performance-testing/micro-benchmarks`) use `combine.children="append"`, so the `qa` arguments are kept.
- Error Prone inspects the `javac` AST through internal `jdk.compiler` packages. The compiler runs inside the Maven JVM, which gets the required `--add-exports`/`--add-opens` from `.mvn/jvm.config`; the checks module's own compilation declares them in its `compilerArgs`, and its tests, which run `javac` in-process through `CompilationTestHelper`, reuse `.mvn/jvm.config` as their Surefire `argLine`.

Tests: `NoVarTest`, `NoLegacyJavadocTest` (error-prone-checks).

## CI dependency closure

`pr-build.yml` and `main-build.yml` share one scheme. No job waits for another or downloads another job's output; each job builds the Hardwood modules it needs itself, so the wall clock of a workflow is its slowest job rather than a chain of jobs.

Each job:

1. Restores `~/.m2/wrapper/dists` (the Maven distribution) and `~/.m2/repository` from the Actions cache.
2. Deletes `~/.m2/repository/dev/hardwood`.
3. Builds its dependency closure with `-Dquick -Dmaven.test.skip=true install -pl <its modules> -am`. `-Dquick` alone skips running the tests but still compiles them. `build-core`, whose modules have no Hardwood dependencies outside its own list, skips this step and names `hardwood-error-prone-checks` in its `-pl` list instead. `javadoc-and-integration-tests` installs every module except `integration-test` (`-pl '!:hardwood-integration-test'`, no `-am`), because `javadoc:javadoc` runs over the whole reactor.
4. Builds and verifies its own modules without `-Dquick`: `clean install -fae`, `clean verify` for the integration tests, and `-Dnative verify -Dgroups=native` in `native-build-check`, which runs only the `native`-tagged ITs against the binary it builds.

The job that owns a module is the one that verifies it under `qa` and runs its tests; every other job only compiles it under `-Dquick`. `build-core` owns `core` and the modules its build needs; `build-modules` owns every other module built on `core`, apart from `integration-test`. `build-core` verifies the root module in a step of its own (`-N verify`): every module is a child of it, so in one reactor a wrong license header would keep all of them from being built.

| Job | Owns |
|---|---|
| `build-core` | `error-prone-checks`, the BOMs, `test-support`, `core`, and in the PR build `core-tests`; the root module, and with it the license check of the whole tree |
| `build-modules` | `fuzz`, `avro`, `parquet-testing-runner`, `s3`, `aws-auth`, `cli`, `parquet-java-compat`, `iceberg-java`, `flink`; compiles `predicate-audit`, `build-timeline` and `performance-testing` (see below) |
| `javadoc-and-integration-tests` | `integration-test`; runs `javadoc:javadoc` over the reactor, builds the Javadoc JAR of `flink` as the release does, and runs the tests of `flink` a second time on Java 21, on which its S3A integration test runs; on `main` once more against the latest Flink release, whose version the workflow names |
| `native-build-check` | The native CLI binary and the `native`-tagged integration tests; in the PR build only when a change can affect them |
| `predicate-audit` (PR only) | The predicate audit, run only when a change can move its findings |

Where a job uses `-am`, it bounds the dependency build to the job's own closure, so the job does not compile or resolve dependencies of modules it does not use. Because every compiling module has a test-scoped dependency on `hardwood-error-prone-checks` (see [Reactor ordering of the checks](#reactor-ordering-of-the-checks)), `-am` puts the checks module into every closure. An imported BOM is not followed by `-am`, and needs no place in the closure: Maven resolves it from the source tree.

The performance-testing modules, `tools/predicate-audit` and `tools/build-timeline` are in the reactor only under their profiles (`-Pperformance-test`, `-Ppredicate-audit`, `-Pbuild-timeline`). `build-modules` compiles them on every change, so a change that breaks them fails the gate; the benchmarks and the audit themselves run elsewhere.

`build-core` and `build-modules` run their build through `tools/build-timeline/run.sh` and upload its timeline, also when the build fails or its step times out ([README](../tools/build-timeline/README.md#in-ci)). The release workflows do not, so that the recorder takes no part in a build that is published.

### Why cached Hardwood artifacts are deleted

The cache restores the local repository of an earlier run, including the `dev.hardwood` artifacts it installed. A module that a job's closure fails to build would otherwise resolve to that stale JAR, and the job would compile against an earlier run's code without error. Deleting `dev/hardwood` after the restore turns a gap in the closure into a resolution failure, and leaves the cache serving third-party dependencies only.

### Cache keys

- The key is `maven-<os>-<job>-<hash of all pom.xml>`, with fallbacks to the same job under any POM hash, then to related jobs, then to any Maven cache.
- `main-build.yml` saves its caches (`actions/cache`). `pr-build.yml` only restores them (`actions/cache/restore`): a pull request can restore caches saved on its own ref or on `main`, and a cache saved by a PR would serve only re-runs of that PR while taking space from `main`'s caches.
- Every PR job therefore has a counterpart in `main-build.yml` under the same job name that resolves at least the same dependencies. The PR-only `predicate-audit` job falls back to the `build-modules` cache, which is why `build-modules` compiles `predicate-audit` on `main` as well. A job added to `pr-build.yml` needs such a counterpart, or every run downloads what the cache lacks.
- The Maven distribution that `./mvnw` unpacks has a cache of its own, keyed `maven-wrapper-<os>-<hash of .mvn/wrapper/maven-wrapper.properties>` and shared by every job, so the distribution is downloaded only when the wrapper properties change. `main-build.yml` restores and saves it, `pr-build.yml` only restores it, and the Graal packaging jobs of `cli-early-access.yml`, whose `setup-graalvm` caches only the repository, restore and save it per OS. `setup-java`'s `cache: maven` caches the distribution too, but under that action's own key, which only the rarely run jobs that use it write and which is therefore usually evicted; the `build` job of `cli-early-access.yml` restores and saves the shared cache as well. No job of `release.yml` or `release-cli.yml` restores a cache (see [Release jobs](#release-jobs)).

The closure is not offline: a cache miss or a changed POM resolves third-party artifacts from Maven Central during the run.

### Other workflows

- `cli-early-access.yml` runs a full `clean install` in one job, uploads `~/.m2/repository/dev/hardwood` as a workflow artifact, and the per-OS native packaging jobs download it. This is the one workflow whose jobs pass Hardwood artifacts between each other.
- `release-cli.yml` builds each native package from the release tag with `-pl :hardwood-error-prone-checks,:hardwood-cli -am`.
- `release.yml` builds, stages and smoke-tests a release when its tag is pushed, and `release-cli.yml`, run by hand on the tag, releases the CLI (see [Release jobs](#release-jobs) and [RELEASING.md](../RELEASING.md)).
- `retag-latest-image.yml`, run by hand, points the CLI image's `latest` tag at the image of an existing release.
- Every job that builds the native binary runs `tools/block-certificates.sh` after setting up GraalVM, and `release-cli.yml` and `cli-early-access.yml` run `NativeBinarySmokeIT.embedsEveryBlockedCertificate` against each platform's binary before uploading it (see [NATIVE_BUILD.md](../NATIVE_BUILD.md#blocked-certificates)). `release-cli.yml` builds with `install`, so that this second Maven invocation resolves the Hardwood modules from the local repository.

Untested: no check enforces that a PR job has a `main` counterpart or that a closure is complete; the `dev/hardwood` deletion makes an incomplete closure fail the job.

## Supply chain

Every input the build downloads is pinned. The JDKs are pinned by major version, so each build gets their latest update; every other input is fixed by a version and, where the format allows, a checksum, except for some Python packages:

| Input | Pinned by | Updated by |
|---|---|---|
| GitHub Actions | Full commit SHA, with the release tag in a trailing comment | Dependabot, one weekly pull request for all actions |
| Runner images | A versioned label (`ubuntu-24.04`, `windows-2025`, `macos-26`); no `-latest` label | Hand |
| Maven | The wrapper's `distributionUrl` and `distributionSha256Sum`; the wrapper refuses to unpack a downloaded distribution with another SHA-256; a distribution restored from the Actions cache is not checked again, and the cache is trusted as `~/.m2/repository` is | Hand, the sum taken from a distribution checked against Apache's published SHA-512 and release signature |
| JReleaser | Version and SHA-256 of `jreleaser-tool-provider` in `release.yml`; the `stage` job refuses a download with another SHA-256 | Hand, the sum taken from a JAR whose release signature was checked |
| Maven artifacts | Their versions in the POMs; `--strict-checksums` fails the build on an artifact whose checksum is missing or wrong | Dependabot, weekly, minor and patch updates grouped |
| UMLDoclet | As the other Maven artifacts; its version is in the `docletArtifact` of `maven-javadoc-plugin` in the parent POM | Hand |
| Python packages | `requirements.txt` (fixture generation) and `docs/requirements.txt` (documentation site); an exact version for PyArrow and thriftpy2, which write the checked-in fixtures, and for the MkDocs packages, a lower bound or none for the others | Dependabot, weekly, all in one pull request; PyArrow and thriftpy2 by hand, together with the regenerated fixtures |
| Container base images | A Fedora release tag (`fedora-minimal:<release>`) rather than a digest, so each build of the CLI image picks up that release's package updates | Dependabot, weekly, for the CLI image and the dev container |
| Build JDKs | Temurin by major version through `actions/setup-java` (`java-version: '25'`, and `'21'` for the Java 21 runs of the integration tests and the Flink tests), resolved to the runner image's preinstalled JDK or, if it has none of that major version, to a download of the latest update; `verify-signature: true` fails the job unless the download carries a valid signature from Adoptium's release key, which setup-java bundles | Floats with the releases |
| Native toolchain | GraalVM CE, the latest JDK 25 Innovation release (`version: '25i-latest'`), whose SHA-256 setup-graalvm checks against the download service's metadata | Floats with the releases |

The oldest glibc the Linux binary runs on, its highest `GLIBC_` symbol version in `objdump -T`, comes from the GraalVM release rather than from the runner image: a build on a glibc 2.43 host requires glibc 2.34, as one on Ubuntu 24.04 does. A GraalVM update can raise it. Untested: no job checks it.

### Token permissions

Every workflow declares `permissions: contents: read`. A job that writes declares its own grant, limited to what it uses: `contents: write` to push or publish a GitHub release, `packages: write` to push the image, `issues: write` to close the release's milestone, and `id-token: write` with `attestations: write` to attest provenance. Every checkout sets `persist-credentials: false`, so the job's token is not left in `.git/config` for the build to read; no job writes to git with it, and the early-access build moves its tag through the GitHub release API.

### Release jobs

A release is a tag on a commit that carries the release version: `tools/release/release.sh` makes that commit on top of the branch to release from and pushes only the tag, so no workflow writes to git and every build of the tag builds exactly what was released.

The project's Maven build loads plugins, annotation processors and test dependencies, any of which can read the job it runs in. The signing key and the Central token outlive a release and would let their holder publish any `dev.hardwood` version, so they are never in a job that runs the build. `release.yml` runs on the push of a `v*` tag (other than `v*-docs`):

| Job | Runs | Holds |
|---|---|---|
| `build` | Checks the tag, the POM version and the release notes; `./mvnw -Dquick -Pdeployment clean deploy` into a staging directory | no secrets |
| `rebuild` | Rebuilds the tag on another runner and compares it with the staged files of `build` (see [Reproducibility](#reproducibility)); runs alongside `stage`, `resolve` and `smoke-test`, and a failure fails the run, which `tools/release/await.sh` reports before the maintainer publishes | no secrets |
| `stage` | `jreleaser deploy` (`tools/release/jreleaser.yml`) from JReleaser's standalone JAR, pinned by SHA-256: signs the staged files and uploads them to the Central Portal for publishing by hand | signing key, Central token |
| `resolve` | `tools/release/smoke-test/resolve.sh`: Maven resolves the staged release from the Portal in a user's project that imports `hardwood-bom` and depends on `hardwood-core`, `hardwood-s3` and `snappy-java`, asking the Portal for `dev.hardwood` only (`repository-filter/`); a job of its own, so that it can be re-run without uploading again | Central token |
| `smoke-test` | `tools/release/smoke-test/SmokeTest.java` on those JARs: checks the version, writes and reads a file, and sets up an S3 file without network access | no secrets |

Next to the secrets run only JReleaser and, in `resolve`, Maven with the dependency plugin, which execute nothing they resolve; JReleaser's POM verification, which would download a further tool, is off. The `release` environment admits only `v*` tags, a tag ruleset limits creating them to maintainers, and each job that uses the environment waits for a maintainer's approval, which administrators cannot bypass. The code that reaches the secrets is therefore that of a maintainer's tag, and a stolen credential that can push such a tag does not reach them without the approval; these are repository settings, described in [RELEASING.md](../RELEASING.md), which no file in the repository enforces. The maintainer publishes or drops the deployment in the Portal, a release decision rather than a security boundary, since a Portal token can always publish.

`release-cli.yml`, run by hand on the tag after publishing and apart from `release.yml`, so that nothing that run uploaded reaches it, builds the native CLI on each platform without write access and runs each archive against `tools/release/smoke-test/smoke.parquet` (`cli-smoke-test.sh`); builds and runs each architecture's image, pushed by digest only; then tags the image, attests archives and image, creates the GitHub release with the version's release notes (`release-notes.sh`, which pins the site links to the version) and closes the milestone.

No job of either workflow restores a cache; the jobs that run Maven retry the wrapper's download of it instead, which checks it against its pinned SHA-256. Not protected: the artifacts themselves against a compromise of what both `build` and `rebuild` run, such as a dependency or a plugin, since `stage` signs what `build` staged; the CLI, whose packaging runs its own Maven build; and `hardwood-avro` and `hardwood-aws-auth`, which the release neither resolves nor runs. Untested: `rebuild`, `stage` and the publishing jobs of `release-cli.yml` run only in a release.

### Release outputs

| Output | Integrity data |
|---|---|
| Maven Central artifacts | PGP signatures, from JReleaser in the `stage` job of `release.yml`; the JARs, sources JARs and POMs reproduce from the release tag (see [Reproducibility](#reproducibility)) |
| CLI archives | `checksums_sha256.txt` on the GitHub release, and a build provenance attestation for every archive it lists |
| CLI image | A build provenance attestation for the multi-arch index digest, so it holds under every tag pointing at that digest |

The attestations are created by `actions/attest-build-provenance`, kept by GitHub, and checked with `gh attestation verify`. The signing identity is the workflow file that runs the attest step: `release-cli.yml` for a release, and `cli-early-access.yml` for an early-access build. The how-to guide [Verify a Release](../docs/content/how-to/verify-a-release.md) tells users to check that identity with `--signer-workflow`, so moving the attest step to another workflow file breaks that command. No SBOM is published.

The dev container carries `actionlint`, which checks the workflows' syntax, expressions and `run:` scripts, and `zizmor`, which checks them for template injection, cache poisoning, persisted credentials, unpinned actions and excessive permissions; CI runs neither. Untested: no check enforces that an action is pinned by SHA, that a runner label is versioned, or that a job's grant is minimal.

## Manifest build metadata

Every JAR the build produces carries in `META-INF/MANIFEST.MF`:

| Attribute | Value | Source |
|---|---|---|
| `Implementation-Title` | `${project.name}` | Maven Archiver `addDefaultImplementationEntries` |
| `Implementation-Version` | `${project.version}` | Maven Archiver `addDefaultImplementationEntries` |
| `Implementation-Build` | Short (7-character) commit SHA of `HEAD`, or `unknown` | `revision` property, an explicit `manifestEntries` entry |

The configuration sits in the parent's `<pluginManagement>` entry for `maven-jar-plugin`, so it applies to every JAR module without per-module setup. Modules add their own entries (`Automatic-Module-Name`, `Multi-Release`) next to it; Maven's default merge of `manifestEntries` keeps the inherited `Implementation-Build`. Maven Archiver also writes `Created-By`, `Build-Jdk-Spec` (the build JDK's specification version) and `Java-Version`.

A JAR found on a classpath, in a bug report or in a dependency tree can be traced to the exact commit it was built from.

### Capturing the revision

Two `maven-antrun-plugin` executions bound to `initialize` run `git` in the repository root, under `-Dquick` too, and export one property each:

| Execution | Runs in | Command | Property | Value |
|---|---|---|---|---|
| `capture-git-info` | Every module (parent's `<build><plugins>`) | `git rev-parse HEAD`, cut to 7 characters | `revision` | The short SHA; `unknown` when `git` is missing, fails, or prints nothing (a build outside a checkout, such as an unpacked source archive) |
| `capture-git-dirty` | `hardwood-core` only | `git status --porcelain` | `revisionDirty` | `true` when `git status --porcelain` lists any tracked or untracked change, otherwise `false` (also `false` when `git` fails) |

Each module that packages a JAR needs `revision` in its own build, since Maven properties do not cross module boundaries. `revisionDirty` has a single consumer, `hardwood-core`'s `build-info.properties`, and `git status` costs far more than `git rev-parse` on a large working tree, so only core runs it; a module that needs the flag adds the same execution. Both invocations are best effort: a missing `git` never fails the build.

### Consumers

The library does not read the manifest. `hardwood-core` gets the same values through resource filtering: `src/main/resources-filtered/dev/hardwood/build-info.properties` carries `project.version`, `project.revision` and `project.revision.dirty`, and is the only filtered resource root, which keeps token substitution away from the native-image configuration under `src/main/resources`. `dev.hardwood.internal.BuildInfo` reads it and maps a missing, blank or unsubstituted (`${...}`) value to `unknown` rather than failing; the identifier is descriptive, so an unidentifiable build shows as `unknown` instead of being mistaken for a known one.

| Consumer | Form |
|---|---|
| `ParquetFileWriter` default `created_by` | `hardwood version <version> (build <sha>[-dirty])` |
| `hardwood --version` (`cli` `Version`) | `<version> (<sha>[-dirty])` |
| JAR manifest `Implementation-Build` | `<sha>`, without the dirty mark |

Tests: `BuildInfoTest`, `WriterFooterMetadataTest`, `HardwoodCommandTest` (cli). The manifest attributes themselves are untested.

### Reproducibility

`project.build.outputTimestamp` in the parent POM fixes the timestamps of JAR entries; `tools/release/release.sh` sets it in each release commit. `check-buildplan` (in `qa`) rejects plugin versions known to break reproducible output. The manifest metadata is compatible with a byte-identical rebuild:

- `Implementation-Title` and `Implementation-Version` derive from the POM.
- The commit SHA is a function of the commit being built: always its first 7 characters. `git rev-parse --short=7` would lengthen the abbreviation while it is ambiguous among the clone's objects, so a full clone could stamp more characters than the release's shallow checkout. No build timestamp or host name is added; `Build-Jdk-Spec` records only the JDK's major version, so a rebuild must use the same major JDK.
- `revisionDirty` is `false` for a clean checkout of a release tag, and the manifest does not carry it.

A rebuild from a source archive without `.git` resolves `revision` to `unknown` and does not reproduce a released JAR; reproduction is from a checkout of the release tag, on a Unix host (each JAR's `pom.properties` records the host's line separator).

The `rebuild` job of `release.yml` checks every release before it is published: it runs `./mvnw -T 1 -Dquick -Pdeployment clean verify artifact:compare` with the staged files of `build` as the reference repository. `artifact:compare` compares every file a module deploys, skips modules that skip deploying, and fails the build on any difference. It runs single-threaded because in a parallel reactor the comparison of the last module can run before other modules are packaged. Users run the same command against Maven Central ([Verify a Release](../docs/content/how-to/verify-a-release.md)).

The javadoc JARs are not reproducible across hosts and are left out of the comparison, the plugin's default. UMLDoclet renders the class diagrams with PlantUML, which lays out text with the build host's font metrics, so the SVGs differ between hosts with different fonts, while the HTML is identical. No `.buildinfo` file is published: `maven-artifact-plugin` deprecates it as an internal format, and `artifact:compare` takes the reference files themselves.

## Test JVMs

A module runs its test classes in one JVM per Surefire or Failsafe execution, several at a time, through the JUnit parameters in the parent POM's `test.junitParameters` ([TESTING.md](../TESTING.md#parallel-test-classes)). A module that has to run them one at a time sets `test.parallel` to `false`, as `performance-testing` does.

Every test JVM runs with the parent POM's `test.argLine` (the Vector API module and native access). A module that needs more appends to the property; one that sets its own `argLine` silently loses both flags. A configured `argLine` also wins over `-DargLine`, so a run that needs other flags, such as the PR build's scalar integration-test run, overrides `-Dtest.argLine`.

## Plugin version management

Every plugin version is declared once, in the parent POM's `<pluginManagement>` (kept in alphabetical order). Module POMs and profiles reference plugins by `groupId` and `artifactId` only. One place per version means an upgrade touches one line and no two modules build with different versions of the same plugin. `requirePluginVersions` in the `qa` enforcer execution guarantees that every plugin has an explicit, non-snapshot version, but not where it is declared; the placement rule is not checked by the build.

The managed version of `impsort-maven-plugin` is a property (`impsort-maven-plugin.version`), since the path of the plugin's cache contains it.

The build loads no Maven extension, except for the timeline recorder that `tools/build-timeline/run.sh` adds to a build it runs, which no release does: there is no `.mvn/extensions.xml`, and no POM declares a build extension or a plugin with `<extensions>true</extensions>`. An extension runs in every build that includes its project, whichever goals are called, where a plugin runs only when one of its goals does. The build does not check this rule.

## Boundaries

- The JARs, sources JARs and POMs on Maven Central are reproducible; the javadoc JARs are not, since their class diagrams depend on the build host's fonts, and neither are the native CLI archives (#320), since `native-image` output differs between two builds of the same sources.
- Only `var` and legacy JavaDoc are checked mechanically. Other rules in [CLAUDE.md](../CLAUDE.md) that a check could enforce (no fully qualified class names in code, GitHub Actions referenced by SHA) rely on review.
