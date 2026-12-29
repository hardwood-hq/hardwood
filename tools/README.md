# Tools

Scripts and small programs for building, testing, documenting and releasing Hardwood. Usage is described in the document the table links for a tool, or else in the header of the script.

## Build and Test

| Tool | Purpose |
|------|---------|
| [`build-timeline/`](build-timeline/README.md) | Records a build and draws when its modules, goals and test classes ran |
| [`block-certificates.sh`](block-certificates.sh) | Adds the project's blocked certificates to a JDK, so that a native CLI built with it rejects them |
| [`predicate-audit/`](predicate-audit/README.md) | Checks filter predicates against an oracle, parquet-java and DuckDB |
| [`simple-datagen.py`](simple-datagen.py) | Generates the Parquet files the tests read ([CLAUDE.md](../CLAUDE.md#testing)) |
| [`parquet_annotators.py`](parquet_annotators.py) | Functions for `simple-datagen.py` and other generators that stamp logical types PyArrow cannot write into a file's footer |

## Documentation

| Tool | Purpose |
|------|---------|
| [`docs-prose-check.py`](docs-prose-check.py) | Flags filler phrasing in the user docs |
| [`dive-demo-captions.py`](dive-demo-captions.py) | Adds the captions of the tape to the recording of the `dive` demo |
| [`strip-svg-metadata.sh`](strip-svg-metadata.sh) | Removes PlantUML metadata from the class diagrams of the JavaDoc, so that they do not change with every build |

## Release and Publishing

| Tool | Purpose |
|------|---------|
| [`release/`](release) | The scripts, JReleaser configuration and smoke tests of the release process ([RELEASING.md](../RELEASING.md)) |
| [`api-report.sh`](api-report.sh) | Reports the API changes between two versions of the published modules |
| [`publish-api-report.sh`](publish-api-report.sh) | Generates that report for one version, laid out for the website |
| [`publish-skills.sh`](publish-skills.sh) | Copies the agent skills into a checkout of `hardwood-hq/hardwood-skills` |
| [`stamp-skill-banner.sh`](stamp-skill-banner.sh) | Marks the published skills as generated files; `publish-skills.sh` calls it |

## Repository

| Tool | Purpose |
|------|---------|
| [`project_charts.py`](project_charts.py) | Draws issues logged and closed, or lines of production and test code, over time with the releases marked |
| [`prune-branches.sh`](prune-branches.sh) | Interactively deletes worktrees and branches that are merged into `main`, including your own on `origin` |
