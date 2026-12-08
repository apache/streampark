/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.streampark.flink.client.test;

import org.apache.streampark.flink.client.bean.ResolvedSubmitRequest;
import org.apache.streampark.flink.client.impl.AbstractYarnClient;
import org.apache.streampark.flink.client.request.CancelRequest;
import org.apache.streampark.flink.client.request.SavepointRequest;
import org.apache.streampark.flink.client.response.CancelResponse;
import org.apache.streampark.flink.client.response.SavepointResponse;
import org.apache.streampark.flink.client.response.SubmitResponse;

import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.condition.JRE.JAVA_11;

/**
 * Verifies the lifecycle-completing cleanup of deployment failure hooks leaked by failed YARN
 * deployments.
 *
 * <p>The scenarios mirror the requested regression coverage: a failed deployment next to one that
 * is still in progress, concurrent submission vs. session deployment, accumulated failures,
 * residual staging-directory cleanup, and the default-JDK-17 degradation path. All assertions rely
 * only on the real {@code Runtime} shutdown-hook registry plus the override seams, so they run on
 * the CI java-11 matrix; the one test that also exercises the real registry scan runs on runtimes
 * where {@code java.lang.ApplicationShutdownHooks} is reflectively accessible (the JDK 16+ default
 * denies it and the cleanup degrades gracefully instead).
 */
class YarnDeploymentFailureHookCleanupTest {

    private final List<Thread> registeredHooks = new ArrayList<>();

    /** Named after Flink's internal hook so the class-name matching recognizes it. */
    private static final class DeploymentFailureHook extends Thread {

        private DeploymentFailureHook(String name) {
            super(name);
        }
    }

    /** Minimal driver wiring the inherited cleanup into the seam overrides. */
    private static final class CleanupHarness extends AbstractYarnClient {

        final List<Thread> trackedHooks = new ArrayList<>();
        final List<String> deletedStagingDirs = new ArrayList<>();
        /** Marks hooks with an unresolvable application id (kept untouched). */
        final List<Thread> unresolvableHooks = new ArrayList<>();
        private final IdentityHashMap<Thread, HookApplicationState> states = new IdentityHashMap<>();
        private boolean denyRegistryAccess;
        /** Uses the inherited real registry scan instead of the tracked list. */
        private boolean useRealRegistryScan;

        void markTerminated(Thread hook) {
            states.put(hook, HookApplicationState.TERMINATED);
        }

        void markAbsent(Thread hook) {
            states.put(hook, HookApplicationState.ABSENT);
        }

        void markLive(Thread hook) {
            states.put(hook, HookApplicationState.LIVE);
        }

        void markUnknown(Thread hook) {
            states.put(hook, HookApplicationState.UNKNOWN);
        }

        void denyRegistryAccess() {
            this.denyRegistryAccess = true;
        }

        void useRealRegistryScan() {
            this.useRealRegistryScan = true;
        }

        void cleanup() {
            cleanupStaleDeploymentFailureHooks();
        }

        List<Thread> scan() throws ReflectiveOperationException {
            return scanDeploymentFailureHooks();
        }

        @Override
        protected List<Thread> scanDeploymentFailureHooks() throws ReflectiveOperationException {
            if (denyRegistryAccess) {
                throw new ReflectiveOperationException(
                    "java.lang.ApplicationShutdownHooks is not accessible (simulated JDK 16+)");
            }
            if (useRealRegistryScan) {
                return super.scanDeploymentFailureHooks();
            }
            List<Thread> matched = new ArrayList<>();
            for (Thread hook : trackedHooks) {
                if (hook.getClass().getName().contains("DeploymentFailureHook")) {
                    matched.add(hook);
                }
            }
            return matched;
        }

        @Override
        protected String hookApplicationId(Thread hook) {
            if (unresolvableHooks.contains(hook)) {
                return null;
            }
            return "application_1234567890_00" + hook.getName();
        }

        @Override
        protected HookApplicationState hookApplicationState(Thread hook, String applicationId) {
            return states.getOrDefault(hook, HookApplicationState.UNKNOWN);
        }

        @Override
        protected String hookFilesDir(Thread hook) {
            return "/staging/" + hook.getName();
        }

        @Override
        protected void deleteStagingDir(String stagingDir) {
            deletedStagingDirs.add(stagingDir);
        }

        @Override
        protected void setConfig(ResolvedSubmitRequest resolved, Configuration flinkConfig) {
            // no configuration needed to probe the cleanup
        }

        @Override
        protected SubmitResponse doSubmit(
                                          ResolvedSubmitRequest resolved, Configuration flinkConfig) {
            throw new UnsupportedOperationException("not used by the harness");
        }

        @Override
        protected SavepointResponse doTriggerSavepoint(
                                                       SavepointRequest request, Configuration flinkConfig) {
            throw new UnsupportedOperationException("not used by the harness");
        }

        @Override
        protected CancelResponse doCancel(
                                          CancelRequest request, Configuration flinkConfig) {
            throw new UnsupportedOperationException("not used by the harness");
        }

    }

    @AfterEach
    void unregisterLeftoverHooks() {
        for (Thread hook : registeredHooks) {
            try {
                Runtime.getRuntime().removeShutdownHook(hook);
            } catch (RuntimeException e) {
                // already removed by the cleanup or the JVM is shutting down
            }
        }
        registeredHooks.clear();
    }

    private Thread registerShutdownHook(Thread hook) {
        Runtime.getRuntime().addShutdownHook(hook);
        registeredHooks.add(hook);
        return hook;
    }

    @Test
    void removesHookOfTerminatedApplicationAndCleansItsStagingDirectory() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-terminated"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.markTerminated(hook);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook))
            .as("hook of a terminated application should already be unregistered")
            .isFalse();
        assertThat(harness.deletedStagingDirs).containsExactly("/staging/hook-terminated");
    }

    @Test
    void removesHookOfApplicationUnknownToResourceManager() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-absent"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.markAbsent(hook);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook)).isFalse();
        assertThat(harness.deletedStagingDirs).containsExactly("/staging/hook-absent");
    }

    @Test
    void keepsHookOfLiveApplicationPossiblyOwnedByAnOngoingDeployment() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-live"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.markLive(hook);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook))
            .as("hook of a live application (e.g. a concurrent session deployment) must stay")
            .isTrue();
        assertThat(harness.deletedStagingDirs).isEmpty();
    }

    @Test
    void keepsHookWhenApplicationStateCannotBeDetermined() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-unknown"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.markUnknown(hook);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook)).isTrue();
        assertThat(harness.deletedStagingDirs).isEmpty();
    }

    @Test
    void keepsHookWhenApplicationIdentityCannotBeResolved() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-unresolvable"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.unresolvableHooks.add(hook);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook)).isTrue();
        assertThat(harness.deletedStagingDirs).isEmpty();
    }

    @Test
    void neverTouchesUnrelatedShutdownHooks() {
        Thread unrelated = registerShutdownHook(new Thread("streampark-console-unrelated"));
        DeploymentFailureHook stale = new DeploymentFailureHook("hook-stale");
        registerShutdownHook(stale);
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(unrelated);
        harness.trackedHooks.add(stale);
        harness.markTerminated(stale);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(unrelated)).isTrue();
        assertThat(Runtime.getRuntime().removeShutdownHook(stale)).isFalse();
    }

    @Test
    void clearsHooksAccumulatedByRepeatedFailedSubmissions() {
        Thread first = registerShutdownHook(new DeploymentFailureHook("failed-1"));
        Thread second = registerShutdownHook(new DeploymentFailureHook("failed-2"));
        Thread third = registerShutdownHook(new DeploymentFailureHook("failed-3"));
        Thread ongoing = registerShutdownHook(new DeploymentFailureHook("ongoing-session"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(first);
        harness.trackedHooks.add(second);
        harness.trackedHooks.add(third);
        harness.trackedHooks.add(ongoing);
        harness.markTerminated(first);
        harness.markTerminated(second);
        harness.markAbsent(third);
        harness.markLive(ongoing);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(first)).isFalse();
        assertThat(Runtime.getRuntime().removeShutdownHook(second)).isFalse();
        assertThat(Runtime.getRuntime().removeShutdownHook(third)).isFalse();
        assertThat(Runtime.getRuntime().removeShutdownHook(ongoing)).isTrue();
        assertThat(harness.deletedStagingDirs)
            .containsExactlyInAnyOrder(
                "/staging/failed-1", "/staging/failed-2", "/staging/failed-3");
    }

    @Test
    void degradesToNoOpWhenRegistryIsInaccessibleLikeDefaultJdk17() {
        Thread hook = registerShutdownHook(new DeploymentFailureHook("hook-jdk-denied"));
        CleanupHarness harness = new CleanupHarness();
        harness.trackedHooks.add(hook);
        harness.markTerminated(hook);
        harness.denyRegistryAccess();

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(hook))
            .as("on JDK 16+ without --add-opens the cleanup must leave the registry untouched")
            .isTrue();
        assertThat(harness.deletedStagingDirs).isEmpty();
    }

    /** Runs the real registry scan: JDK 17 denies it, hence the java-11 CI matrix. */
    @Test
    @EnabledForJreRange(max = JAVA_11)
    void realRegistryScanCleansOnlyTerminatedHooks() throws ReflectiveOperationException {
        Thread terminated = registerShutdownHook(new DeploymentFailureHook("real-terminated"));
        Thread live = registerShutdownHook(new DeploymentFailureHook("real-live"));
        CleanupHarness harness = new CleanupHarness();
        harness.useRealRegistryScan();
        harness.markTerminated(terminated);
        harness.markLive(live);

        assertThat(harness.scan()).contains(terminated, live);

        harness.cleanup();

        assertThat(Runtime.getRuntime().removeShutdownHook(terminated)).isFalse();
        assertThat(Runtime.getRuntime().removeShutdownHook(live)).isTrue();
        assertThat(harness.deletedStagingDirs).containsExactly("/staging/real-terminated");
    }
}
