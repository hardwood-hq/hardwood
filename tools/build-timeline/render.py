#!/usr/bin/env python3
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# tools/build-timeline/render.py — draw recorded builds as one self-contained HTML page.
#
# Usage:
#   python3 tools/build-timeline/render.py <page.html> <label>=<recording> [<label>=<recording> ...]
#
# A recording is a directory written by run.sh. The page switches between the builds it is given.

import json
import pathlib
import sys

# A module that starts this soon after its last dependency ended was waiting for it.
HANDOVER_MILLIS = 100


def category(goal):
    name = goal.split(" ")[0]
    if name.startswith("compiler:"):
        return "compile"
    if name == "surefire:test":
        return "unit"
    if name == "failsafe:integration-test":
        return "it"
    return "other"


def read_modules(recording):
    """The build without its test classes. What an interrupted build left open ends with the recording."""
    modules, cpu, cores = {}, [], None
    with open(recording / "build.tsv", encoding="utf-8") as lines:
        events = [line.rstrip("\n").split("\t") for line in lines]
    begin, end = int(events[0][0]), int(events[-1][0]) - int(events[0][0])
    for time, event, module, detail, value in events:
        time = int(time) - begin
        if event == "session-start":
            cores = int(value)
        elif event == "cpu":
            cpu.append([time, round(float(value), 2)])
        elif event == "module":
            modules[module] = {"name": module.removeprefix("hardwood-"), "dir": detail, "goals": [], "jvms": [],
                               "deps": [d.removeprefix("hardwood-") for d in value.split(",") if d]}
        elif event == "module-start":
            modules[module].update(start=time, end=end, ok=False)
        elif event == "module-end":
            modules[module].update(end=time, ok=value == "ok")
        elif event == "goal-start":
            modules[module]["goals"].append(
                {"name": detail, "cat": category(detail), "start": time, "end": end, "ok": False})
        elif event == "goal-end":
            goal = next(g for g in reversed(modules[module]["goals"]) if g["name"] == detail)
            goal.update(end=time, ok=value == "ok")
    started = sorted((m for m in modules.values() if "start" in m), key=lambda m: m["start"])
    return {"begin": begin, "end": end, "cores": cores, "cpu": cpu, "modules": started}


def end_of_goal(module, time):
    """The end of the goal of the module that was running at the time."""
    return next(g["end"] for g in module["goals"] if g["start"] <= time <= g["end"])


def read_test_jvm(file, begin, by_directory):
    """The module directory of a test JVM and its classes, each in the first lane that is free. A class
    that never ended, as it hung or its JVM died, ends with the goal that ran it."""
    directory, running, classes = None, {}, []
    with open(file, encoding="utf-8") as lines:
        for line in lines:
            time, event, name, directory, annotations, suite, key = line.rstrip("\n").split("\t")
            time = int(time) - begin
            if event == "class-start":
                mode = ("isolated" if "Isolated" in annotations
                        else "locked" if "ResourceLock" in annotations else "shared")
                running[key] = {"name": name, "start": time, "mode": mode, "suite": suite,
                                "forked": "ForkedJvm" in annotations}
            elif key in running:
                classes.append({**running.pop(key), "end": time})
    classes += [{**c, "end": end_of_goal(by_directory[directory], c["start"])} for c in running.values()]
    lanes = []
    for c in sorted(classes, key=lambda c: (c["start"], c["end"])):
        c["lane"] = next((i for i, busy_until in enumerate(lanes) if busy_until <= c["start"]), len(lanes))
        lanes[c["lane"]:c["lane"] + 1] = [c["end"]]
    return directory, {"lanes": len(lanes), "classes": classes, "start": min(c["start"] for c in classes),
                       "end": max(c["end"] for c in classes)}


def critical_path(modules):
    """The modules that set the length of the build, from the one that ends last back to the first."""
    path, module = [], max(modules, key=lambda m: m["end"], default=None)
    while module:
        path.append(module["name"])
        before = [m for m in modules if m["end"] <= module["start"] and m["name"] not in path]
        # with all threads busy a module also waits for one that it does not depend on
        waited = [m for m in before
                  if m["name"] in module["deps"] and module["start"] - m["end"] <= HANDOVER_MILLIS] or before
        module = max(waited, key=lambda m: m["end"], default=None)
    return path[::-1]


def read(recording):
    build = read_modules(recording)
    by_directory = {m["dir"]: m for m in build["modules"]}
    for file in sorted(recording.glob("tests-*.tsv")):
        directory, jvm = read_test_jvm(file, build["begin"], by_directory)
        by_directory[directory]["jvms"].append(jvm)
    for module in build["modules"]:
        module["jvms"].sort(key=lambda jvm: jvm["start"])
        del module["dir"]
    return {**build, "path": critical_path(build["modules"])}


def main():
    if len(sys.argv) < 3 or not all("=" in arg for arg in sys.argv[2:]):
        sys.exit("usage: render.py <page.html> <label>=<recording> [<label>=<recording> ...]")
    builds = []
    for arg in sys.argv[2:]:
        label, recording = arg.split("=", 1)
        builds.append({"label": label, **read(pathlib.Path(recording))})
    template = pathlib.Path(__file__).with_name("template.html").read_text(encoding="utf-8")
    data = json.dumps(builds, separators=(",", ":")).replace("</", "<\\/")
    pathlib.Path(sys.argv[1]).write_text(template.replace("/*BUILDS*/null", data), encoding="utf-8")


if __name__ == "__main__":
    main()
