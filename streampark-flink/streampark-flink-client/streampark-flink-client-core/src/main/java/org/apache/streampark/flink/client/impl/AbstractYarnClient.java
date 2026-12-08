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

package org.apache.streampark.flink.client.impl;

import org.apache.streampark.common.util.ExceptionUtils;
import org.apache.streampark.common.util.HadoopUtils;
import org.apache.streampark.common.util.Tuple2;
import org.apache.streampark.common.util.Utils;
import org.apache.streampark.flink.client.bean.ResolvedSubmitRequest;
import org.apache.streampark.flink.client.request.AbstractSavepointRequest;
import org.apache.streampark.flink.client.request.CancelRequest;
import org.apache.streampark.flink.client.request.SavepointRequest;
import org.apache.streampark.flink.client.request.SubmitRequest;
import org.apache.streampark.flink.client.response.CancelResponse;
import org.apache.streampark.flink.client.response.SavepointResponse;

import org.apache.flink.api.common.JobID;
import org.apache.flink.client.deployment.ClusterSpecification;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.client.program.ClusterClientProvider;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.util.FlinkException;
import org.apache.flink.yarn.YarnClusterClientFactory;
import org.apache.flink.yarn.YarnClusterDescriptor;
import org.apache.flink.yarn.configuration.YarnConfigOptions;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.yarn.api.records.ApplicationId;

import javax.annotation.Nonnull;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.security.PrivilegedAction;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;

/** Base implementation for YARN deployment clients. */
public abstract class AbstractYarnClient extends AbstractFlinkClient {

    private volatile Method deployInternalMethod;

    /** Adds the job identity shared by all YARN deployment modes. */
    @Override
    protected void setConfig(ResolvedSubmitRequest resolved, Configuration flinkConfig) {
        SubmitRequest submitRequest = resolved.request();
        flinkConfig.set(
            YarnConfigOptions.APPLICATION_NAME,
            resolved.getJobName());

        flinkConfig.set(
            YarnConfigOptions.APPLICATION_TYPE,
            submitRequest.applicationType().getName());

        flinkConfig.set(YarnConfigOptions.APPLICATION_TAGS, "streampark");
    }

    /** Triggers a savepoint through the YARN application identified by the request. */
    @Override
    protected SavepointResponse doTriggerSavepoint(
                                                   SavepointRequest savepointRequest,
                                                   Configuration flinkConf) throws FlinkException {
        return executeClientAction(
            savepointRequest,
            flinkConf,
            (jobId, client) -> toSavepointResponse(savepointRequest, jobId, client));
    }

    /** Cancels a job through the YARN application identified by the request. */
    @Override
    protected CancelResponse doCancel(
                                      CancelRequest cancelRequest,
                                      Configuration flinkConf) throws FlinkException {
        return executeClientAction(
            cancelRequest,
            flinkConf,
            (jobId, client) -> toCancelResponse(cancelRequest, jobId, client));
    }

    /**
     * Invokes Flink's internal per-job deployment entry point.
     *
     * <p>Flink exposes no public API that preserves the required per-job behavior. Reflection is
     * isolated here so concrete clients do not depend on the private method directly.
     */
    @SuppressWarnings("unchecked")
    protected final ClusterClientProvider<ApplicationId> deployInternal(YarnClusterDescriptor clusterDescriptor,
                                                                        ClusterSpecification clusterSpecification,
                                                                        String jobName,
                                                                        String yarnClusterEntrypoint,
                                                                        JobGraph jobGraph,
                                                                        Boolean detached) throws ReflectiveOperationException {
        Method method = getDeployInternalMethod();
        return (ClusterClientProvider<ApplicationId>) method.invoke(
            clusterDescriptor,
            clusterSpecification,
            jobName,
            yarnClusterEntrypoint,
            jobGraph,
            detached);
    }

    /** Creates a descriptor for an existing YARN cluster under the requested Hadoop user. */
    protected final Tuple2<ApplicationId, YarnClusterDescriptor> getYarnClusterDescriptor(
                                                                                          Configuration flinkConfig,
                                                                                          String user) throws FlinkException {
        return accessYarnClusterDescriptor(
            user, () -> createYarnClusterDescriptor(flinkConfig));
    }

    /** Creates a descriptor for an existing YARN cluster under the current Hadoop user. */
    protected final Tuple2<ApplicationId, YarnClusterDescriptor> getYarnClusterDescriptor(
                                                                                          Configuration flinkConfig) throws FlinkException {
        return getYarnClusterDescriptor(flinkConfig, "");
    }

    /** Creates the descriptor and resource specification used for YARN cluster deployment. */
    protected final Tuple2<ClusterSpecification, YarnClusterDescriptor> getYarnClusterDeployDescriptor(
                                                                                                       Configuration flinkConfig,
                                                                                                       String user) throws FlinkException {
        return accessYarnClusterDescriptor(
            user, () -> createYarnClusterDeployDescriptor(flinkConfig));
    }

    /** Creates a YARN deployment descriptor under the current Hadoop user. */
    protected final Tuple2<ClusterSpecification, YarnClusterDescriptor> getYarnClusterDeployDescriptor(
                                                                                                       Configuration flinkConfig) throws FlinkException {
        return getYarnClusterDeployDescriptor(flinkConfig, "");
    }

    /** Logs the resource specification immediately before cluster deployment. */
    protected void logClusterSpecification(ClusterSpecification clusterSpecification) {
        logInfo(
            String.format(
                "%n------------------------<<specification>>-------------------------%n"
                    + "%s%n"
                    + "------------------------------------------------------------------%n",
                clusterSpecification));
    }

    /** Logs the YARN application identity after a successful deployment. */
    protected void logYarnJobStarted(Object applicationId) {
        logInfo(
            String.format(
                "%n-------------------------<<applicationId>>------------------------%n"
                    + "Flink Job Started: applicationId: %s%n"
                    + "__________________________________________________________________%n",
                applicationId));
    }

    /** Resolves the configured application ID and creates its YARN descriptor. */
    private Tuple2<ApplicationId, YarnClusterDescriptor> createYarnClusterDescriptor(
                                                                                     Configuration flinkConfig) throws FlinkException {
        return execute(
            () -> {
                YarnClusterClientFactory clientFactory = new YarnClusterClientFactory();
                ApplicationId yarnClusterId = clientFactory.getClusterId(flinkConfig);
                if (yarnClusterId == null) {
                    throw new FlinkException("Yarn cluster id is null");
                }
                YarnClusterDescriptor clusterDescriptor =
                    clientFactory.createClusterDescriptor(flinkConfig);
                return new Tuple2<>(yarnClusterId, clusterDescriptor);
            });
    }

    /** Creates the resource specification and descriptor for a new YARN cluster. */
    private Tuple2<ClusterSpecification, YarnClusterDescriptor> createYarnClusterDeployDescriptor(
                                                                                                  Configuration flinkConfig) throws FlinkException {
        return execute(
            () -> {
                YarnClusterClientFactory clientFactory = new YarnClusterClientFactory();
                ClusterSpecification clusterSpecification =
                    clientFactory.getClusterSpecification(flinkConfig);
                YarnClusterDescriptor clusterDescriptor =
                    clientFactory.createClusterDescriptor(flinkConfig);
                return new Tuple2<>(clusterSpecification, clusterDescriptor);
            });
    }

    /** Retrieves the target YARN cluster, executes an action, and closes all client resources. */
    private <O> O executeClientAction(
                                      AbstractSavepointRequest request, Configuration flinkConf,
                                      ClientAction<O> action) throws FlinkException {
        return execute(
            () -> {
                JobID jobID = parseJobId(request.jobId());
                flinkConf.set(YarnConfigOptions.APPLICATION_ID, request.clusterId());
                Tuple2<ApplicationId, YarnClusterDescriptor> descriptor =
                    getYarnClusterDescriptor(flinkConf);
                ClusterClient<?> clusterClient = null;
                try {
                    clusterClient =
                        descriptor._2.retrieve(descriptor._1).getClusterClient();
                    return applyClientAction(request, action, jobID, clusterClient);
                } finally {
                    Utils.close(clusterClient, descriptor._2);
                }
            });
    }

    /** Maps action failures to the stable Flink client exception contract. */
    private <O> O applyClientAction(
                                    AbstractSavepointRequest request,
                                    ClientAction<O> action,
                                    JobID jobID,
                                    ClusterClient<?> clusterClient) throws FlinkException {
        return executeAndMapError(
            () -> action.apply(jobID, clusterClient),
            e -> new FlinkException(
                "[StreamPark] Do "
                    + request.getClass().getSimpleName()
                    + " for the job "
                    + request.jobId()
                    + " failed. "
                    + "detail: "
                    + ExceptionUtils.stringifyException(e),
                e));
    }

    /** Executes descriptor creation as the requested Hadoop user and adds operation context. */
    private <T> T accessYarnClusterDescriptor(
                                              String user,
                                              YarnDescriptorSupplier<T> operation) throws FlinkException {
        try {
            return doAsYarnClusterDescriptor(user, operation);
        } catch (FlinkException e) {
            throw new FlinkException("[StreamPark] access ClusterDescriptor error: " + e.getMessage(), e);
        }
    }

    /** Lazily resolves and caches Flink's internal YARN deployment method. */
    private Method getDeployInternalMethod() throws NoSuchMethodException {
        if (deployInternalMethod == null) {
            synchronized (this) {
                if (deployInternalMethod == null) {
                    Method deployInternal = getDeployMethod();
                    deployInternal.setAccessible(true);
                    deployInternalMethod = deployInternal;
                }
            }
        }
        return deployInternalMethod;
    }

    /** Resolves the private method used by Flink to deploy a per-job YARN cluster. */
    @Nonnull
    private static Method getDeployMethod() throws NoSuchMethodException {
        Class<?>[] paramClass =
            new Class<?>[]{
                    ClusterSpecification.class,
                    String.class,
                    String.class,
                    JobGraph.class,
                    boolean.class
            };
        return YarnClusterDescriptor.class.getDeclaredMethod("deployInternal", paramClass);
    }

    /** Runs descriptor access through Hadoop UGI, creating a proxy user only when required. */
    private <T> T doAsYarnClusterDescriptor(
                                            String user,
                                            YarnDescriptorSupplier<T> operation) throws FlinkException {
        UserGroupInformation ugi = HadoopUtils.getUgi();
        UserGroupInformation finalUgi =
            user != null
                && !user.isEmpty()
                && !ugi.getShortUserName().equals(user)
                    ? UserGroupInformation.createProxyUser(user, ugi)
                    : ugi;

        try {
            return finalUgi.doAs(
                (PrivilegedAction<T>) () -> {
                    try {
                        return operation.get();
                    } catch (FlinkException e) {
                        throw new IllegalStateException(e);
                    } catch (Exception e) {
                        throw new IllegalStateException("Yarn cluster descriptor operation failed", e);
                    }
                });
        } catch (IllegalStateException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new FlinkException(
                "[StreamPark] Error executing YarnClusterDescriptor operation as user " + user,
                cause);
        }
    }

    /** Lifecycle of the YARN application that a deployment failure hook is guarding. */
    protected enum HookApplicationState {
        /** Application is still deploying or running; the hook may still be needed. */
        LIVE,
        /** Application ended (FAILED/KILLED/FINISHED); only staging files may remain. */
        TERMINATED,
        /** Application was never registered or expired from the ResourceManager store. */
        ABSENT,
        /** State could not be determined; the hook is kept untouched. */
        UNKNOWN
    }

    /** Whether the registry-unavailable warning has been emitted on this JVM already. */
    private static volatile boolean hookRegistryWarningLogged;

    /**
     * Completes the lifecycle of deployment failure hooks left by ended deployments.
     *
     * <p>Flink's {@code YarnClusterDescriptor} registers a {@code DeploymentFailureHook} as a JVM
     * shutdown hook before every deployment and only removes it again when the deployment reports
     * success. The Flink CLI is a one-shot process, but the StreamPark console is a long-lived
     * JVM that keeps submitting jobs, so failed YARN deployments accumulate hooks in {@code
     * java.lang.ApplicationShutdownHooks} until the console runs out of memory.
     *
     * <p>Instead of unregistering hooks by class name alone, this cleanup first resolves the YARN
     * application each hook is holding. A hook is removed only when its application is already
     * terminal ({@code FAILED}/{@code KILLED}/{@code FINISHED}) or no longer known to the
     * ResourceManager, and the staging directory the hook would have deleted is deleted before
     * unregistering, so no cleanup responsibility is dropped. Hooks whose application is still
     * live or cannot be inspected are kept, which protects failure hooks that still belong to
     * ongoing deployments such as a concurrent session-cluster deployment.
     *
     * <p>Reflective access to the JDK-internal hook registry is denied from JDK 16 on; the
     * cleanup then logs one warning and leaves the hooks untouched, which is no worse than the
     * status quo. The console baselines are Java 8 and 11, which keep the full behavior.
     */
    protected final void cleanupStaleDeploymentFailureHooks() {
        List<Thread> hooks;
        try {
            hooks = scanDeploymentFailureHooks();
        } catch (Exception e) {
            logHookRegistryUnavailableOnce(e);
            return;
        }
        for (Thread hook : hooks) {
            cleanupDeploymentFailureHook(hook);
        }
    }

    /** Inspects one hook and either completes or preserves its lifecycle. */
    private void cleanupDeploymentFailureHook(Thread hook) {
        try {
            String applicationId = hookApplicationId(hook);
            if (applicationId == null) {
                logWarn(
                    "Keeping deployment failure hook "
                        + hook.getName()
                        + ": its application identity could not be resolved");
                return;
            }
            HookApplicationState state = hookApplicationState(hook, applicationId);
            if (state == HookApplicationState.TERMINATED
                || state == HookApplicationState.ABSENT) {
                logInfo(
                    "Deployment failure hook "
                        + hook.getName()
                        + " guards "
                        + applicationId
                        + " (state "
                        + state
                        + "); finishing its cleanup and unregistering");
                String filesDir = hookFilesDir(hook);
                if (filesDir != null) {
                    deleteStagingDir(filesDir);
                }
                unregisterHook(hook, applicationId);
            } else {
                logInfo(
                    "Keeping deployment failure hook "
                        + hook.getName()
                        + " for "
                        + applicationId
                        + " (state "
                        + state
                        + "): application is still live or its state is unknown");
            }
        } catch (Exception e) {
            logWarn(
                "Keeping deployment failure hook "
                    + hook.getName()
                    + " because its inspection failed: "
                    + ExceptionUtils.stringifyException(e));
        }
    }

    /** Unregisters one hook; a hook that started running concurrently is left alone. */
    private void unregisterHook(Thread hook, String applicationId) {
        try {
            if (Runtime.getRuntime().removeShutdownHook(hook)) {
                logInfo("Removed stale deployment failure hook of " + applicationId);
            } else {
                logWarn(
                    "Deployment failure hook of " + applicationId + " disappeared before cleanup");
            }
        } catch (IllegalStateException e) {
            logWarn(
                "Deployment failure hook of "
                    + applicationId
                    + " is already running, keeping it: "
                    + ExceptionUtils.stringifyException(e));
        }
    }

    /**
     * Lists the deployment failure hooks currently registered in the JVM.
     *
     * @throws ReflectiveOperationException when the JDK denies access to {@code
     *     ApplicationShutdownHooks}, which is the default on JDK 16+
     */
    protected List<Thread> scanDeploymentFailureHooks() throws ReflectiveOperationException {
        Class<?> shutdownHooksClass = Class.forName("java.lang.ApplicationShutdownHooks");
        Field hooksField = shutdownHooksClass.getDeclaredField("hooks");
        hooksField.setAccessible(true);
        synchronized (shutdownHooksClass) {
            IdentityHashMap<?, ?> hooks = (IdentityHashMap<?, ?>) hooksField.get(null);
            if (hooks == null) {
                return new ArrayList<>();
            }
            List<Thread> failureHooks = new ArrayList<>();
            for (Object hook : hooks.keySet()) {
                if (hook instanceof Thread
                    && hook.getClass().getName().contains("DeploymentFailureHook")) {
                    failureHooks.add((Thread) hook);
                }
            }
            return failureHooks;
        }
    }

    /**
     * Resolves the YARN application id that the given hook is guarding, or null when the hook
     * internals cannot be read (for example a future Flink version renaming its fields).
     */
    protected String hookApplicationId(Thread hook) {
        try {
            Object yarnApplication = readHookField(hook, "yarnApplication");
            if (yarnApplication == null) {
                return null;
            }
            Object applicationId =
                yarnApplication.getClass().getMethod("getApplicationId").invoke(yarnApplication);
            return applicationId == null ? null : applicationId.toString();
        } catch (Exception e) {
            logWarn(
                "Could not resolve application id of hook "
                    + hook.getName()
                    + ": "
                    + ExceptionUtils.stringifyException(e));
            return null;
        }
    }

    /** Resolves the staging directory the hook would delete, or null when it cannot be read. */
    protected String hookFilesDir(Thread hook) {
        Object dir = readHookField(hook, "yarnFilesDir");
        return dir == null ? null : dir.toString();
    }

    /**
     * Determines the lifecycle state of the hook's application through the YARN client that the
     * hook itself carries, so the check uses exactly the cluster view the hook would use.
     */
    protected HookApplicationState hookApplicationState(Thread hook, String applicationId) {
        Object hookYarnClient = readHookField(hook, "yarnClient");
        if (hookYarnClient == null) {
            return HookApplicationState.UNKNOWN;
        }
        try {
            hookYarnClient.getClass().getMethod("start").invoke(hookYarnClient);
            try {
                Object report =
                    hookYarnClient
                        .getClass()
                        .getMethod("getApplicationReport", ApplicationId.class)
                        .invoke(hookYarnClient, ApplicationId.fromString(applicationId));
                Object yarnState = report.getClass().getMethod("getYarnApplicationState").invoke(report);
                String stateName = String.valueOf(yarnState);
                if ("FAILED".equals(stateName)
                    || "KILLED".equals(stateName)
                    || "FINISHED".equals(stateName)) {
                    return HookApplicationState.TERMINATED;
                }
                return HookApplicationState.LIVE;
            } finally {
                hookYarnClient.getClass().getMethod("stop").invoke(hookYarnClient);
            }
        } catch (Exception e) {
            if (hasCauseNamed(e, "ApplicationNotFoundException")) {
                return HookApplicationState.ABSENT;
            }
            logWarn(
                "Could not resolve state of "
                    + applicationId
                    + ": "
                    + ExceptionUtils.stringifyException(e));
            return HookApplicationState.UNKNOWN;
        }
    }

    /** Deletes the deployment staging directory, the residual duty of the removed hook. */
    protected void deleteStagingDir(String stagingDir) {
        try {
            Path dir = new Path(stagingDir);
            FileSystem fileSystem =
                FileSystem.get(dir.toUri(), new org.apache.hadoop.conf.Configuration());
            try {
                if (!fileSystem.delete(dir, true)) {
                    logWarn("Staging directory " + stagingDir + " was already absent");
                }
            } finally {
                fileSystem.close();
            }
        } catch (Exception e) {
            logWarn(
                "Failed to delete staging directory "
                    + stagingDir
                    + " (best effort; hook is still unregistered): "
                    + ExceptionUtils.stringifyException(e));
        }
    }

    /** Reads a private field of the Flink hook instance; returns null on any failure. */
    private static Object readHookField(Thread hook, String fieldName) {
        try {
            Field field = hook.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            return field.get(hook);
        } catch (Exception e) {
            return null;
        }
    }

    /** Reports whether the exception chain contains a Throwable of the given simple name. */
    private static boolean hasCauseNamed(Throwable throwable, String simpleName) {
        Throwable current = throwable;
        while (current != null) {
            if (current.getClass().getSimpleName().equals(simpleName)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** Emits the JDK 16+ degradation warning exactly once per JVM. */
    private void logHookRegistryUnavailableOnce(Exception e) {
        if (!hookRegistryWarningLogged) {
            synchronized (AbstractYarnClient.class) {
                if (!hookRegistryWarningLogged) {
                    logWarn(
                        "Stale deployment failure hook cleanup is disabled on this JVM: "
                            + "java.lang.ApplicationShutdownHooks is not reflectively accessible ("
                            + ExceptionUtils.stringifyException(e)
                            + "). On JDK 16+ start the console with "
                            + "--add-opens java.base/java.lang=ALL-UNNAMED to enable it; "
                            + "the console baselines Java 8/11 are unaffected.");
                    hookRegistryWarningLogged = true;
                }
            }
        }
    }
    @FunctionalInterface
    private interface ClientAction<O> {

        O apply(JobID jobId, ClusterClient<?> client) throws FlinkException;
    }

    @FunctionalInterface
    private interface YarnDescriptorSupplier<T> {

        T get() throws FlinkException;
    }
}
