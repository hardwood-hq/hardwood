/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tools.buildtimeline;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Collectors;

import javax.inject.Named;
import javax.inject.Singleton;

import org.apache.maven.eventspy.AbstractEventSpy;
import org.apache.maven.execution.ExecutionEvent;
import org.apache.maven.execution.MavenSession;
import org.apache.maven.plugin.MojoExecution;
import org.apache.maven.project.MavenProject;

import com.sun.management.OperatingSystemMXBean;

/// Maven extension that records when each module and each goal of a build starts and ends, which
/// modules a module depends on, and how many cores are busy meanwhile. Writes `build.tsv` into the
/// directory named by [TestClassRecorder#DIRECTORY], and does nothing without it.
@Named("hardwood-build-timeline")
@Singleton
public final class BuildRecorder extends AbstractEventSpy {

    private static final int CPU_SAMPLE_MILLIS = 200;

    private final String directory = System.getenv(TestClassRecorder.DIRECTORY);
    private volatile boolean ended;

    @Override
    public void onEvent(Object event) throws IOException {
        if (directory == null || !(event instanceof ExecutionEvent e)) {
            return;
        }
        switch (e.getType()) {
            case SessionStarted -> sessionStarted(e.getSession());
            case SessionEnded -> {
                ended = true;
                record("session-end", "", "", "");
            }
            case ProjectStarted -> record("module-start", module(e), "", "");
            case ProjectSucceeded -> record("module-end", module(e), "", "ok");
            case ProjectFailed -> record("module-end", module(e), "", "failed");
            case MojoStarted -> record("goal-start", module(e), goal(e.getMojoExecution()), "");
            case MojoSucceeded -> record("goal-end", module(e), goal(e.getMojoExecution()), "ok");
            case MojoFailed -> record("goal-end", module(e), goal(e.getMojoExecution()), "failed");
            default -> {
                // skipped modules and forked executions have no block of their own
            }
        }
    }

    private void sessionStarted(MavenSession session) throws IOException {
        record("session-start", "", "", String.valueOf(Runtime.getRuntime().availableProcessors()));
        for (MavenProject project : session.getProjects()) {
            List<MavenProject> upstream = session.getProjectDependencyGraph().getUpstreamProjects(project, false);
            record("module", project.getArtifactId(), project.getBasedir().toString(),
                    upstream.stream().map(MavenProject::getArtifactId).collect(Collectors.joining(",")));
        }
        Thread.ofPlatform().daemon().name("build-timeline-cpu").start(this::sampleCpu);
    }

    private void sampleCpu() {
        OperatingSystemMXBean system = ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
        int cores = Runtime.getRuntime().availableProcessors();
        try {
            // the load is the one since the call before, so the first call only sets the start
            system.getCpuLoad();
            while (!ended) {
                Thread.sleep(CPU_SAMPLE_MILLIS);
                double load = system.getCpuLoad();
                if (load >= 0) {
                    record("cpu", "", "", String.valueOf(load * cores));
                }
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (IOException e) {
            System.err.println("build-timeline: no longer recording busy cores: " + e);
        }
    }

    private static String module(ExecutionEvent event) {
        return event.getProject().getArtifactId();
    }

    private static String goal(MojoExecution execution) {
        String plugin = execution.getArtifactId().replaceAll("^maven-|-maven-plugin$|-plugin$", "");
        return plugin + ":" + execution.getGoal() + " (" + execution.getExecutionId() + ")";
    }

    private synchronized void record(String event, String module, String detail, String value) throws IOException {
        String line = String.join("\t", String.valueOf(System.currentTimeMillis()), event, module, detail, value);
        Files.writeString(Path.of(directory, "build.tsv"), line + "\n", StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }
}
