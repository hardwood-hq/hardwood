# Build timeline

Runs a build and draws when each module, goal and test class ran, on one HTML page.

## Running

```
tools/build-timeline/run.sh verify [maven args...]
```

The arguments go to `./mvnw` unchanged. The script prints the path of the page, which needs no server and no network, and exits with the status of the build. A failed or interrupted build is drawn up to where it ended.

Each recording is kept under `tools/build-timeline/target/recordings/`. To compare builds, draw them on one page with a switch between them:

```
python3 tools/build-timeline/render.py comparison.html before=<recording> after=<recording>
```

`BUILD_TIMELINE_NAME` in the environment names the recording, which is otherwise named after the time.

## In CI

The PR and main builds record the jobs `build-core` and `build-modules`. Each run has two artifacts per job: the page, `timeline-<job>.html`, and the recording, `recording-<job>`, for a comparison with `render.py`. A build that fails or exceeds the time limit of its step is drawn too; a test class that hangs is one whose block reaches the end of the page. The runners differ in speed by up to a factor of two, so two runs compare by what ran when, not by their times.

## Reading the page

- **Rows and blocks:** a row is a module, a block a Maven goal. A click on a module opens its test classes, one lane per class running at a time.
- **Black line:** the modules that set the length of the build, each of which started when the one before it ended. Shortening another module does not shorten the build.
- **Colours of test classes:** a violet class is `@Isolated` and runs alone in its JVM, a yellow one holds a `@ResourceLock`. A `@ForkedJvm` class is drawn in the JVM that waits for it.
- **Busy cores:** the load of the whole machine, or of the container the build runs in, other processes included.
- **Tables:** the longest goals along the black line, the slowest test classes, and how many classes each test JVM ran at a time on average.

## How it works

The module builds one JAR with two recorders, which `run.sh` adds to the build on the command line:

| Recorder | Loaded through | Records |
|---|---|---|
| `BuildRecorder`, a Maven event spy | `-Dmaven.ext.class.path` | modules, goals, dependencies between modules, busy cores |
| `TestClassRecorder`, a JUnit listener | `-Dmaven.test.additionalClasspath` | test classes of each Surefire and Failsafe JVM |

Both append tab-separated lines to files in the directory named by the environment variable `BUILD_TIMELINE_DIR`. `render.py` puts them into `template.html`. It needs Python 3.10 or later and no packages.
