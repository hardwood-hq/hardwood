# General

Avoid "not my department" thinking; if, for instance, there are build failures you consider unrelated to our current changes, still make an effort to fix them.
When a CLI tool is missing from the dev container (e.g. `cmp: command not found`), surface it to the user and propose adding the providing package to the `Dockerfile`'s `microdnf install` list — unless there is an obvious one-line alternative (e.g. `command -v` for `which`) or a Python equivalent that is just as terse. Do not silently work around it.

# Multiple Sessions

Several Claude sessions may be running against this repository at once. Git allows one HEAD per working tree, so two sessions sharing a checkout also share HEAD, the index and the files: a `git checkout` in one silently relocates the other, and work gets committed to the wrong branch.

Before committing to a branch, move into your own worktree. Reading needs no worktree — review a PR or a branch from wherever you already are, with `gh pr diff`, or `git fetch` and then `git log` / `git diff` / `git range-diff` against `FETCH_HEAD`. None of those move HEAD. Treat `/workspace` as a reference checkout that stays on `main`, since it is where every session lands by default — but that is a default for you to hold to, not a rule to hold against the user. Asked for a branch or a PR in the workspace itself, put it there. Name the worktree directory after its branch, so `git worktree list` reads as a registry of what is in flight.

Remove your worktree once its work is pushed. Never leave one behind for a review that is over — a list that keeps merged branches and finished reviews is not a registry of anything.

Stage explicit paths. Never `git add -A` or `git commit -a`: another session's uncommitted files may be sitting in the tree, and a catch-all stage sweeps them into your commit.

Verify before committing, not after. Check that `git rev-parse --abbrev-ref HEAD` is the branch you expect and that `git status` lists only files you touched. A commit on the wrong branch is recoverable through the reflog; one that has been pushed or amended over is not always.

Worktrees live under `.claude/worktrees/`, which `.gitignore` excludes. They must stay inside the repository, because `docker-compose.yaml` bind-mounts the repo root and anything outside it is invisible to an IDE on the host.

# Maven

To run Maven, always run ./mvnw (Maven wrapper).
Run ./mvnw verify to build the project.
While iterating, run `./mvnw verify -DskipITs`. The integration tests are the bulk of the wall clock (~40s of ~130s), they need an s3proxy server (the dev container's `s3proxy` service, or a Docker daemon for Testcontainers), and they say nothing about most changes. Run the full `./mvnw verify` once before pushing, and immediately whenever the change touches what they cover: the S3 read path, the CLI's S3 commands, parquet-java compatibility, or anything that depends on the packaged JAR rather than `target/classes`. A `-DskipITs` run is not evidence that a change is ready to push.
When doing changes in hardwood-core, install that module before running the performance tests or any other module.
When running Maven commands, always apply a timeout of 180 seconds to detect deadlocks early on.
Enable -Pperformance-test to run performance tests.
All plugin versions must be declared in the parent `pom.xml`'s `<pluginManagement>`. Module POMs reference plugins by `groupId`/`artifactId` only, never with a `<version>` of their own.

# Design

`_designs/` holds the design of the system as it is: one document per subsystem, describing its structure, contracts and invariants, and the reasoning a maintainer needs to keep those invariants intact. A design document has no status field; it is current by definition. A PR that changes behaviour a design document describes updates that document in the same PR.
`_plans/` holds implementation plans for changes that span several PRs or alter the system design: stages, sequencing, open work, tracking issues. Write the plan before implementing. In the PR that completes the work, fold its end state into the relevant design documents and delete the plan; git history keeps it.
A new design document gets a node in the map in `ARCHITECTURE.md` and a row in its table.
A design document states what would need a design discussion to change. Tuning constants and class internals stay out; class names appear as pointers to where something lives. Name tests sparingly: a section may end with one line naming the test classes that cover it, and an invariant no test enforces is marked untested.
A design document opens with one or two sentences stating its scope, led by a verb ("Describes how …", "Covers …"), followed by a `Related documents:` list that links each neighbouring document (design documents, repository documents such as `TESTING.md`, and user pages) with what it covers. Cross-references do not go in the opening prose.
Design documents describe the current state. Do not include references to the development process, alternative approaches that were considered and rejected, benchmark results, or commentary on how the design evolved. Write as if the reader has no context on the conversation that produced the document.
When a change adds or removes a capability listed in `docs/content/reference/format-support.md`, update that page in the same PR; when it changes how a `parquet.thrift` field is read or written, update `FORMAT_COVERAGE.md`.

# Public API

Every new or modified public API (factory method, record, enum, configuration option, etc.) must have a corresponding update to the usage documentation under `docs/content/` before the change is considered complete.
A change that breaks code written against the latest `Final` release, as [API Compatibility](docs/content/reference/compatibility.md) defines a breaking change, adds its entry under **Breaking Changes** in the unreleased section of `docs/content/release-notes.md` in the same PR. So does an incompatible change to `@Experimental` API, although the compatibility rules exempt it.
Minimize the surface of the public API, only make user-facing what needs to be user-facing. Keep anything else in an `internal` package.
Similarly, only expose configuration options truly needed in the CLI.
The public / internal split is for external library users; modules within this repository (e.g. `hardwood-cli`, `hardwood-avro`) may depend on `dev.hardwood.internal.*` packages directly. Don't promote internal APIs to public or duplicate them in a sibling module just to avoid the `internal` import.

# Coding

Correctness is a top priority. Adhere to the "fail early" principle: validate inputs, check types, and throw on misuse rather than silently producing wrong results. Silent failures are never an option.
When fixing issues which are bug reports, start with a test case which is failing. Then fix the bug and assert the test passes.
Never do unsafe downcasts with potential value loss. E.g. prefer Math::toIntExact() where applicable.
Keep cyclomatic complexity low.
Avoid fully-qualified class names within the code, always add imports.
Avoid object access and boxing as much as possible. Always prefer primitive access also if it means several similar methods.
Before writing new code, search for existing patterns in the same class/package that accomplish the same thing (e.g., the DRY principle). Extract repeated logic into helper methods within the same class rather than duplicating it. When a pattern appears multiple times, consider consolidating it into a single well-named method with overloads if needed.
Be conservative with base class refactoring. Do not pull implementation details up into abstract base classes unless the logic is truly identical across all subclasses with no foreseeable divergence. Shared helpers are better than shared template methods when subclasses may need different control flow.
Never use `var` syntax. Enforced by the `NoVar` Error Prone check in `error-prone-checks/`.
Never keep state in a `ThreadLocal` in main sources: it stays on whichever thread reaches it, the application's included. A buffer a decode reuses belongs in a `DecodeBuffers` slot, whose sets only the tasks of a `HardwoodContext`'s pool, or on a context of zero threads the thread driving a read, are handed. Enforced by the `NoThreadLocal` Error Prone check.
GitHub Actions should always referenced by SHA.

# Documentation

User-facing docs (`docs/content/*.md` and public-API JavaDoc) describe **what the API does and how to use it**. Do not include rationale for design decisions, comparisons to other internal APIs, or "we chose X to match Y" justifications — users don't need to know why two parts of the project share a convention, only that they do. Design rationale belongs in `_designs/*.md` (audience: maintainers and reviewers); user docs describe the end state directly. The one exception is the `concepts/` directory described below, which is the designated home for reader-facing rationale (the *why* behind the API, not the *why* behind internal design choices).

User-facing docs follow the [Diátaxis](https://diataxis.fr/) model, one directory per kind under `docs/content/`: `tutorial/` (learning-oriented lessons), `how-to/` (goal-oriented guides), `reference/` (look-it-up facts), `concepts/` (understanding and rationale — the Diátaxis *explanation* quadrant). Put a new page in the directory matching its kind and keep the kinds unmixed: tutorials show one working path with no option matrices, how-to guides don't explain rationale, reference doesn't narrate, and concepts pages give no step-by-step instructions. The full structure and rationale live in [_designs/DOCUMENTATION.md](_designs/DOCUMENTATION.md#diátaxis-structure).

Every sentence in the docs states something a reader can check or act on. Delete sentences that praise the API ("convenient", "useful for …"), announce a point instead of making it ("Two consequences are worth knowing."), restate the previous sentence as a slogan, or say what kind of page the reader is on. Open a page with its first fact. Frame a fact as "not X, but Y" only where X is a misreading the reader is likely to make. Ask the reader no questions; the one exception is the established "Try it yourself" callout that links a runnable example. Set asides off as their own sentence, a colon or parentheses rather than a run of em-dashes. Each fact has one home: a how-to links to the reference page for exact formats and lists instead of repeating them. `python3 tools/docs-prose-check.py` checks the mechanical part of this and runs in the PR build.

All JavaDoc comments must use Markdown `///` syntax (JEP 467), not the legacy `/** */` block comment style. Enforced by the `NoLegacyJavadoc` Error Prone check in `error-prone-checks/`.
Key rules for `///` Markdown JavaDoc:
- Use backtick-fenced code blocks (e.g. ` ```java `) instead of `<pre>{@code ...}</pre>`.
- Use `[ClassName]` reference links instead of `{@link ClassName}`.
- Use inline backticks instead of `{@code text}`.
- Use Markdown formatting (`**bold**`, `- list items`, etc.) instead of HTML tags.
- Block tags (`@param`, `@return`, `@throws`) work unchanged.
- `@see` tags still require HTML `<a href="...">` for external links, not Markdown link syntax.
- Escape literal square brackets in prose (e.g. `` `array[i]` ``) so they are not interpreted as reference links.

# Testing

To generate test Parquet files, extend tools/simple-datagen.py and run: `source .docker-venv/bin/activate && python tools/simple-datagen.py`
When running Python, use _.docker-venv_ as the venv directory.
Use Python 3.12–3.15 (the NumPy bound in `requirements.txt` rules out 3.11; the pinned PyArrow 26.0.1 supports up to 3.15). The pinned versions of `pyarrow` and `thriftpy2` are load-bearing: both directly produce bytes that get checked into `core/src/test/resources/`, so any upgrade must be paired with regenerating the affected fixtures.
Assert exception messages in full, with AssertJ's `hasMessage(...)`. Never `hasMessageContaining(...)`: a substring assertion passes on a message whose remainder has gone wrong, and it leaves the text a caller actually reads untested. The same holds for the other partial matchers (`hasMessageStartingWith`, `hasMessageMatching` and friends). A message that is impractical to pin in full — one carrying a path, a byte offset or another value that varies per run — is a message to reshape so that the varying part is the only thing interpolated, not a reason to match a substring of it.

# Contributions

Before starting new work, check whether a corresponding GitHub issue exists, including a closed one whose recently merged work the change follows up on (find it with `git log` on the files being changed). Commits and pull requests reference that issue. If none fits, propose a new issue and agree with the maintainer before creating it. A small fix that changes no behaviour of the published modules needs no issue: a fix to the build, the documentation, or the repository's tooling, CI and skills.
Commit messages must begin with the GitHub issue key (e.g. `#90 Include file name in all exceptions raised during reading`). This applies to every commit, including fixups and amendments. A small fix without an issue begins with its area instead: `[build]` (Maven, the dev container, test setup), `[docs]` (user and design documentation), `[infra]` (CI workflows, repository tooling, skills) or `[release]` (version bumps and other commits of a release).
Focus the body on **why**, not **what** — the diff already shows the what. A short paragraph is usually enough; do not restate the change as a bullet list. See [CONTRIBUTING.md](CONTRIBUTING.md#commit-messages).
A sentence belongs in the message only if it helps a future reader understand the diff. Drop ephemeral minutiae — slips caught and fixed within the same branch, transient process issues, references to interim states that won't survive in the final history, or commentary about how the change was developed rather than what it does.

When filing an issue, apply the relevant labels from the repo's label set. Common ones:
- `bug` — defect / something isn't working as documented or intended.
- `enhancement` — new feature or improvement to existing behavior.
- `documentation` — docs-only change.
- `cli` — anything in the `cli` module (commands, flags, output formatting).
- `dive` — anything in the `hardwood dive` interactive TUI.
- `good first issue` + `help wanted` — well-scoped, self-contained tasks suitable for an external contributor (clear acceptance criteria, no deep architectural decisions, limited blast radius). Apply both together.

Labels are not mutually exclusive — a TUI bug should get `bug` + `cli` + `dive`. Run `gh label list` to see the full current set before inventing one.

# Dive TUI

When changing visual styling in the `hardwood dive` TUI (any code under `cli/src/main/java/dev/hardwood/cli/dive/`), follow the visual-hierarchy decision tree in [_designs/DIVE_UI_RULES.md](_designs/DIVE_UI_RULES.md#visual-hierarchy). Style spans through one of `Theme.primary()` / `Theme.accent()` / `Theme.selection()` / `Theme.dim()` / `Theme.error()`, or leave them at default fg via `Style.EMPTY`. Direct use of `Color.*` constants or literal `Style.EMPTY.bold()` / `Style.EMPTY.fg(...)` outside `Theme.java` is a smell — review against the decision tree before introducing any.

Navigation keys and the `▶` marker follow the two rules in [_designs/DIVE_UI_RULES.md](_designs/DIVE_UI_RULES.md#navigation): every key moves the cursor, stopping on every row, and `▶` marks what `Enter` can act on while colour marks the cursor. Route a pane of uniform rows through `CursorPane`, a pane whose rows are separated by headings and blanks through `Document`, and an overlay through `ScrollPane`, rather than handling the keys in the screen — every pane that deviated from the rules had hand-rolled them.

List-shaped screens must build `Row` objects only for the visible viewport, never for the whole collection. Use `RowWindow.from(scrollTop, selection, total, viewport)` to derive the slice, keep `scrollTop` in the screen state via `RowWindow.adjustTop(...)`, and pass `window.selectionInWindow()` to `TableState.select(...)`. Building rows for the entire list is invisible on small inputs but turns navigation O(N) on dictionaries with hundreds of thousands of entries, page lists with thousands of pages, or wide-schema files. See [_designs/DIVE_UI_RULES.md](_designs/DIVE_UI_RULES.md#viewport-virtualization).

# Code Reviews

When reviewing a pull request, make sure the principles described here are applied.
When asked to review a PR, write the findings to a Markdown file with a `[ ]` checkbox in front of each actionable item. When subsequently asked to address those review remarks, check the items off (`[x]`) as they are resolved.
