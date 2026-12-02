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

package org.apache.streampark.console.core.service.application.impl;

import org.apache.streampark.common.enums.FlinkDeployMode;
import org.apache.streampark.console.base.exception.ApiAlertException;
import org.apache.streampark.console.core.entity.ApplicationBuildPipeline;
import org.apache.streampark.console.core.entity.FlinkApplication;
import org.apache.streampark.console.core.enums.ReleaseStateEnum;
import org.apache.streampark.console.core.service.ResourceService;
import org.apache.streampark.console.core.service.application.FlinkApplicationArtifactService;
import org.apache.streampark.console.core.service.application.FlinkApplicationBuildPipelineService;
import org.apache.streampark.console.core.service.application.FlinkApplicationManageService;
import org.apache.streampark.console.core.util.FlinkApplicationArtifactExporter;
import org.apache.streampark.flink.packer.pipeline.BuildResult;
import org.apache.streampark.flink.packer.pipeline.PipelineStatusEnum;
import org.apache.streampark.flink.packer.pipeline.PipelineTypeEnum;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Objects;

@Service
@RequiredArgsConstructor
public class FlinkApplicationArtifactServiceImpl implements FlinkApplicationArtifactService {

    private static final String FOREIGN_BUILD = "The build artifact does not belong to this job.";

    private final FlinkApplicationManageService applicationManageService;

    private final FlinkApplicationBuildPipelineService appBuildPipeService;

    private final ResourceService resourceService;

    @Override
    public int getBuildStatus(Long appId) {
        return appBuildPipeService.getCurrentBuildPipeline(appId)
            .map(ApplicationBuildPipeline::getPipelineStatus)
            .orElse(PipelineStatusEnum.UNKNOWN)
            .getCode();
    }

    @Override
    public void downloadArtifact(Long appId, HttpServletResponse response) throws IOException {
        FlinkApplication application = applicationManageService.getApp(appId);
        ApiAlertException.throwIfNull(application, "The application does not exist.");
        ApiAlertException.throwIfTrue(
            Integer.valueOf(ReleaseStateEnum.RELEASING.get()).equals(application.getRelease()),
            "The job is being released.");
        ApiAlertException.throwIfTrue(
            Boolean.TRUE.equals(application.getBuild()),
            "The job has changes that require a new build.");
        ApplicationBuildPipeline pipeline = appBuildPipeService.getCurrentBuildPipeline(appId)
            .orElseThrow(() -> new ApiAlertException("No downloadable job artifact is available."));
        ApiAlertException.throwIfFalse(
            appId.equals(pipeline.getAppId()) && appId.equals(application.getId()),
            FOREIGN_BUILD);
        FlinkDeployMode deployMode = application.getDeployModeEnum();
        ApiAlertException.throwIfNull(deployMode, "No downloadable job artifact is available.");
        ApiAlertException.throwIfFalse(
            expectedPipelineType(deployMode) == pipeline.getPipeType(),
            FOREIGN_BUILD);
        PipelineStatusEnum status = pipeline.getPipelineStatus();
        if (status == PipelineStatusEnum.PENDING || status == PipelineStatusEnum.RUNNING) {
            throw new ApiAlertException("The job is still being built.");
        }
        ApiAlertException.throwIfFalse(
            status == PipelineStatusEnum.SUCCESS,
            "No successful job artifact is available.");
        BuildResult result = pipeline.getBuildResult();
        FlinkApplicationArtifactExporter.write(
            application, result, resourceService, response, () -> verifyArtifactBuild(application, pipeline));
    }

    private void verifyArtifactBuild(FlinkApplication application, ApplicationBuildPipeline pipeline) {
        FlinkApplication current = applicationManageService.getApp(application.getId());
        ApplicationBuildPipeline currentPipeline = appBuildPipeService.getCurrentBuildPipeline(application.getId())
            .orElseThrow(() -> new ApiAlertException("The job changed while preparing the download. Please retry."));
        ApiAlertException.throwIfFalse(
            current != null
                && !Boolean.TRUE.equals(current.getBuild())
                && !Integer.valueOf(ReleaseStateEnum.RELEASING.get()).equals(current.getRelease())
                && Objects.equals(application.getTeamId(), current.getTeamId())
                && application.getDeployModeEnum() == current.getDeployModeEnum()
                && Objects.equals(pipeline.getAppId(), currentPipeline.getAppId())
                && currentPipeline.getPipelineStatus() == PipelineStatusEnum.SUCCESS
                && pipeline.getPipeType() == currentPipeline.getPipeType()
                && Objects.equals(pipeline.getModifyTime(), currentPipeline.getModifyTime())
                && Objects.equals(pipeline.getStepStatusTimestampJson(), currentPipeline.getStepStatusTimestampJson())
                && Objects.equals(pipeline.getBuildResultJson(), currentPipeline.getBuildResultJson()),
            "The job changed while preparing the download. Please retry.");
    }

    private static PipelineTypeEnum expectedPipelineType(FlinkDeployMode deployMode) {
        switch (deployMode) {
            case YARN_APPLICATION:
                return PipelineTypeEnum.FLINK_YARN_APPLICATION;
            case YARN_PER_JOB:
            case YARN_SESSION:
            case REMOTE:
                return PipelineTypeEnum.FLINK_STANDALONE;
            case KUBERNETES_NATIVE_SESSION:
                return PipelineTypeEnum.FLINK_NATIVE_K8S_SESSION;
            case KUBERNETES_NATIVE_APPLICATION:
                return PipelineTypeEnum.FLINK_NATIVE_K8S_APPLICATION;
            default:
                throw new ApiAlertException("No downloadable job artifact is available.");
        }
    }
}
