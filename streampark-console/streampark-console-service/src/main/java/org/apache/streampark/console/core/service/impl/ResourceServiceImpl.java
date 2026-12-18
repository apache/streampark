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

package org.apache.streampark.console.core.service.impl;

import org.apache.streampark.common.configuration.Constants;
import org.apache.streampark.common.configuration.Workspace;
import org.apache.streampark.common.fs.FsOperator;
import org.apache.streampark.common.fs.LfsOperator;
import org.apache.streampark.common.util.ExceptionUtils;
import org.apache.streampark.common.util.PathUtils;
import org.apache.streampark.common.util.Utils;
import org.apache.streampark.console.base.domain.RestRequest;
import org.apache.streampark.console.base.exception.ApiAlertException;
import org.apache.streampark.console.base.exception.ApiDetailException;
import org.apache.streampark.console.base.mybatis.pager.MybatisPager;
import org.apache.streampark.console.base.util.JacksonUtils;
import org.apache.streampark.console.base.util.WebUtils;
import org.apache.streampark.console.core.bean.Dependency;
import org.apache.streampark.console.core.bean.FlinkConnector;
import org.apache.streampark.console.core.bean.MavenPom;
import org.apache.streampark.console.core.bean.UploadResponse;
import org.apache.streampark.console.core.entity.FlinkApplication;
import org.apache.streampark.console.core.entity.FlinkSql;
import org.apache.streampark.console.core.entity.Resource;
import org.apache.streampark.console.core.enums.ResourceTypeEnum;
import org.apache.streampark.console.core.mapper.ResourceMapper;
import org.apache.streampark.console.core.service.FlinkSqlService;
import org.apache.streampark.console.core.service.ResourceService;
import org.apache.streampark.console.core.service.application.FlinkApplicationManageService;
import org.apache.streampark.console.core.service.result.ResourceCheckResult;
import org.apache.streampark.console.core.util.ServiceHelper;
import org.apache.streampark.flink.packer.maven.Artifact;
import org.apache.streampark.flink.packer.maven.MavenTool;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.factories.Factory;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Scanner;
import java.util.ServiceLoader;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

@Slf4j
@Service
@Transactional(propagation = Propagation.SUPPORTS, readOnly = true, rollbackFor = Exception.class)
public class ResourceServiceImpl extends ServiceImpl<ResourceMapper, Resource>
    implements
        ResourceService {

    public static final String STATE = "state";
    public static final String EXCEPTION = "exception";

    @Autowired
    private FlinkApplicationManageService applicationManageService;

    @Autowired
    private FlinkSqlService flinkSqlService;

    @Override
    public IPage<Resource> getPage(Resource resource, RestRequest request) {
        if (resource.getTeamId() == null) {
            return null;
        }
        Page<Resource> page = MybatisPager.getPage(request);
        return this.baseMapper.selectPage(page, resource);
    }

    /**
     * check resource exists by user id
     *
     * @param userId user id
     * @return true if exists
     */
    @Override
    public boolean existsByUserId(Long userId) {
        return this.lambdaQuery().eq(Resource::getCreatorId, userId)
            .exists();
    }

    @Override
    public void addResource(Resource resource) throws Exception {
        String resourceStr = resource.getResource();
        ApiAlertException.throwIfNull(resourceStr, "Please add pom or jar resource.");

        // check
        Dependency dependency = Dependency.toDependency(resourceStr);
        List<String> jars = dependency.getJar();
        List<MavenPom> poms = dependency.getPom();
        check(resource, jars, poms);

        if (resource.getResourceType() == ResourceTypeEnum.CONNECTOR) {
            processConnectorResource(resource);
        } else {
            ApiAlertException.throwIfNull(resource.getResourceName(), "The resourceName is required.");
        }

        ApiAlertException.throwIfNotNull(
            this.findByResourceName(resource.getTeamId(), resource.getResourceName()),
            "the resource %s already exists, please check.",
            resource.getResourceName());

        if (!jars.isEmpty()) {
            String resourcePath = jars.get(0);
            String[] resourceEntry = splitResourceEntry(resourcePath);
            String storedPath = transferUploadedResource(resource.getTeamId(), resourceEntry[1]);
            resource.setResourcePath(resourceEntry[0] + ":" + storedPath);
        }

        resource.setCreatorId(ServiceHelper.getUserId());
        this.save(resource);
    }

    private static void processConnectorResource(Resource resource) throws JsonProcessingException {
        String connector = resource.getConnector();
        ApiAlertException.throwIfNull(connector, "the flink connector is null.");
        FlinkConnector connectorResource = JacksonUtils.read(connector, FlinkConnector.class);
        resource.setResourceName(connectorResource.getFactoryIdentifier());
        Optional.ofNullable(connectorResource.getRequiredOptions())
            .ifPresent(
                v -> resource.setConnectorRequiredOptions(
                    ExceptionUtils.wrapRuntimeException(v, JacksonUtils::write)));
        Optional.ofNullable(connectorResource.getOptionalOptions())
            .ifPresent(
                v -> resource.setConnectorOptionalOptions(
                    ExceptionUtils.wrapRuntimeException(v, JacksonUtils::write)));
    }

    private void check(Resource resource, List<String> jars, List<MavenPom> poms) {
        ApiAlertException.throwIfTrue(
            jars.isEmpty() && poms.isEmpty(), "Please add pom or jar resource.");
        ApiAlertException.throwIfTrue(
            resource.getResourceType() == ResourceTypeEnum.APP && jars.isEmpty(),
            "Please upload jar for Flink_App resource");
        ApiAlertException.throwIfTrue(
            jars.size() + poms.size() > 1, "Please do not add multi dependency at one time.");
    }

    @Override
    public Resource findByResourceName(Long teamId, String name) {
        return this.lambdaQuery()
            .eq(Resource::getResourceName, name)
            .eq(Resource::getTeamId, teamId)
            .one();
    }

    @Override
    public void updateResource(Resource resource) {
        Resource findResource = getById(resource.getId());
        checkOrElseAlert(findResource);

        String resourceName = resource.getResourceName();
        if (resourceName != null) {
            ApiAlertException.throwIfFalse(
                resourceName.equals(findResource.getResourceName()),
                "Please make sure the resource name is not changed.");

            Dependency dependency = Dependency.toDependency(resource.getResource());
            if (!dependency.getJar().isEmpty()) {
                String[] resourceEntry = splitResourceEntry(dependency.getJar().get(0));
                String storedPath =
                    transferUploadedResource(findResource.getTeamId(), resourceEntry[1]);
                findResource.setResourcePath(resourceEntry[0] + ":" + storedPath);
            }
        }

        if (resource.getResourceType() == ResourceTypeEnum.APP) {
            findResource.setMainClass(resource.getMainClass());
        }
        findResource.setResourceType(resource.getResourceType());
        findResource.setDescription(resource.getDescription());
        baseMapper.updateById(findResource);
    }

    @Override
    public void remove(Long id) {
        Resource findResource = getById(id);
        checkOrElseAlert(findResource);

        if (StringUtils.isNotBlank(findResource.getFilePath())) {
            String teamUploads = String.format("%s/%d", Workspace.LOCAL.uploads, findResource.getTeamId());
            try {
                Path file =
                    PathUtils.resolveChild(Path.of(teamUploads), findResource.getFilePath());
                FsOperator.lfs().delete(file.toString());
            } catch (NoSuchFileException ignored) {
                // Deletion is idempotent when the managed resource file is already absent.
            } catch (IOException exception) {
                throw new ApiDetailException("Invalid stored resource path", exception);
            }
        }

        this.removeById(id);
    }

    public List<Resource> listByTeamId(Long teamId) {
        return this.lambdaQuery().eq(Resource::getTeamId, teamId).list();
    }

    /**
     * change resource owner
     *
     * @param userId original user id
     * @param targetUserId target user id
     */
    @Override
    public void changeOwnership(Long userId, Long targetUserId) {
        LambdaUpdateWrapper<Resource> updateWrapper = new LambdaUpdateWrapper<Resource>()
            .eq(Resource::getCreatorId, userId)
            .set(Resource::getCreatorId, targetUserId);
        this.baseMapper.update(null, updateWrapper);
    }

    /**
     * Stores an uploaded resource under a server-generated temporary filename.
     *
     * @param file uploaded JAR or Python resource
     * @return detected main class and server-side temporary path
     */
    @Override
    public UploadResponse upload(MultipartFile file) throws IOException {
        String originalName = file.getOriginalFilename();
        ApiAlertException.throwIfTrue(
            StringUtils.isBlank(originalName), "Uploaded resource name must not be blank");
        ApiAlertException.throwIfTrue(file.isEmpty(), "Uploaded resource must not be empty");
        boolean jar = StringUtils.endsWithIgnoreCase(originalName, ".jar");
        boolean python = StringUtils.endsWithIgnoreCase(originalName, ".py");
        ApiAlertException.throwIfTrue(!jar && !python, "Only JAR and Python resources are supported");
        String suffix = python ? ".py" : ".jar";
        Path temp = WebUtils.getAppTempDir().toPath();
        Files.createDirectories(temp);
        Path savePath = Files.createTempFile(temp, "upload-", suffix);
        File saveFile = savePath.toFile();
        try (InputStream input = file.getInputStream()) {
            Files.copy(input, savePath, StandardCopyOption.REPLACE_EXISTING);
        } catch (Exception e) {
            Files.deleteIfExists(savePath);
            throw new ApiDetailException(e);
        }
        String mainClass = null;
        if (jar) {
            try {
                Utils.requireCheckJarFile(saveFile.toURI().toURL());
                mainClass = Utils.getJarManClass(saveFile);
            } catch (Exception exception) {
                Files.deleteIfExists(savePath);
                throw new ApiDetailException("Uploaded JAR is invalid", exception);
            }
        }
        UploadResponse uploadResponse = new UploadResponse();
        uploadResponse.setMainClass(mainClass);
        uploadResponse.setPath(saveFile.getAbsolutePath());
        return uploadResponse;
    }

    @Override
    public ResourceCheckResult checkResource(Resource resourceParam) throws JsonProcessingException {
        ResourceTypeEnum type = resourceParam.getResourceType();
        switch (type) {
            case APP:
                return checkFlinkApp(resourceParam);
            case CONNECTOR:
                return checkConnector(resourceParam);
            default:
                return okCheck(0, null, null);
        }
    }

    @Override
    public List<String> listHistoryUploadJars() {
        return Arrays.stream(LfsOperator.listDir(Workspace.LOCAL.uploads))
            .filter(File::isFile)
            .sorted(Comparator.comparingLong(File::lastModified).reversed())
            .map(File::getName)
            .filter(fn -> fn.endsWith(Constants.JAR_SUFFIX))
            .collect(Collectors.toList());
    }

    private ResourceCheckResult checkConnector(Resource resourceParam) throws JsonProcessingException {
        // 1) get connector jar
        FlinkConnector connectorResource;
        List<File> jars;
        File connector;
        List<String> factories;
        try {
            File file = getResourceJar(resourceParam);
            connector = file;
            jars = Collections.singletonList(file);
        } catch (Exception e) {
            // get jarFile error
            return buildExceptResponse(e, 1);
        }

        // 2) parse connector Factory
        try {
            factories = getConnectorFactory(connector);
        } catch (Exception e) {
            // flink connector invalid
            return buildExceptResponse(e, 2);
        }

        // 3) get connector resource
        connectorResource = getConnectorResource(jars, factories);
        if (connectorResource == null) {
            // connector is null
            return buildExceptResponse(new RuntimeException("connector is null"), 3);
        }

        // 2) check connector exists
        boolean exists = existsFlinkConnector(resourceParam.getId(), connectorResource.getFactoryIdentifier());
        if (exists) {
            return buildExceptResponse(new RuntimeException("connector already exists"), 4);
        }

        if (resourceParam.getId() != null
            && !(getById(resourceParam.getId())
                .getResourceName()
                .equals(connectorResource.getFactoryIdentifier()))) {
            return buildExceptResponse(
                new RuntimeException("resource name different with FactoryIdentifier"), 5);
        }
        return okCheck(0, null, JacksonUtils.write(connectorResource));
    }

    private static ResourceCheckResult buildExceptResponse(Exception e, int code) {
        return okCheck(code, ExceptionUtils.stringifyException(e), null);
    }

    private ResourceCheckResult checkFlinkApp(Resource resourceParam) {
        // check main.
        File jarFile;
        try {
            jarFile = getResourceJar(resourceParam);
        } catch (Exception e) {
            // get jarFile error
            return buildExceptResponse(e, 1);
        }
        ApiAlertException.throwIfTrue(
            jarFile == null || !jarFile.exists(), "flink app jar must exist.");
        return okCheck(0, null, null);
    }

    private static ResourceCheckResult okCheck(
                                               Integer state,
                                               String exception,
                                               String connector) {
        ResourceCheckResult result = new ResourceCheckResult();
        result.setState(state);
        result.setException(exception);
        result.setConnector(connector);
        return result;
    }

    private boolean existsFlinkConnector(Long id, String connectorId) {
        return this.lambdaQuery().eq(Resource::getResourceName, connectorId)
            .ne(id != null, Resource::getId, id)
            .exists();
    }

    private FlinkConnector getConnectorResource(List<File> jars, List<String> factories) {
        Class<Factory> className = Factory.class;
        URL[] array = jars.stream()
            .map(
                file -> ExceptionUtils.wrapRuntimeException(file,
                    handle -> handle.toURI().toURL()))
            .toArray(URL[]::new);

        try (URLClassLoader urlClassLoader = URLClassLoader.newInstance(array)) {
            ServiceLoader<Factory> serviceLoader = ServiceLoader.load(className, urlClassLoader);
            for (Factory factory : serviceLoader) {
                String factoryClassName = factory.getClass().getName();
                if (factories.contains(factoryClassName)) {
                    FlinkConnector connectorResource = new FlinkConnector();
                    try {
                        connectorResource.setClassName(factoryClassName);
                        connectorResource.setFactoryIdentifier(factory.factoryIdentifier());
                    } catch (Exception e) {
                        log.error(
                            "Failed to set class name or factory identifier for connector resource. Class name: {}, Factory identifier: {}",
                            factoryClassName,
                            factory.factoryIdentifier(),
                            e);
                    }

                    try {
                        Map<String, String> requiredOptions = new HashMap<>(0);
                        factory
                            .requiredOptions()
                            .forEach(x -> requiredOptions.put(x.key(), getOptionDefaultValue(x)));
                        connectorResource.setRequiredOptions(requiredOptions);
                    } catch (Exception e) {
                        log.error("Failed to set required options for connector resource.", e);
                    }

                    try {
                        Map<String, String> optionalOptions = new HashMap<>(0);
                        factory
                            .optionalOptions()
                            .forEach(x -> optionalOptions.put(x.key(), getOptionDefaultValue(x)));
                        connectorResource.setOptionalOptions(optionalOptions);
                    } catch (Exception e) {
                        log.error("Fail to set optional options for connector resource.", e);
                    }
                    return connectorResource;
                }
            }
            return null;
        } catch (Exception e) {
            log.error("getConnectorResource failed.", e);
        }
        return null;
    }

    private File getResourceJar(Resource resource) throws Exception {
        Dependency dependency = Dependency.toDependency(resource.getResource());
        if (dependency.isEmpty()) {
            return null;
        }
        if (!dependency.getJar().isEmpty()) {
            String jar = dependency.getJar().get(0).split(":", 2)[1];
            return new File(jar);
        } else {
            Artifact artifact = dependency.toArtifact().get(0);
            List<File> files = MavenTool.resolveArtifacts(artifact);
            if (!files.isEmpty()) {
                String fileName = String.format("%s-%s.jar", artifact.artifactId(), artifact.version());
                Optional<File> jarFile = files.stream().filter(x -> x.getName().equals(fileName)).findFirst();
                jarFile.ifPresent(
                    file -> transferTeamResource(resource.getTeamId(), file.getAbsolutePath()));
                return jarFile.orElse(null);
            }
            return null;
        }
    }

    /** Transfers a client-selected upload only after resolving it below the managed temp root. */
    private String transferUploadedResource(Long teamId, String resourcePath) {
        try {
            Path temp = WebUtils.getAppTempDir().toPath();
            Path upload = PathUtils.resolveChild(temp, resourcePath);
            return transferTeamResource(teamId, upload.toString());
        } catch (IOException exception) {
            throw new ApiDetailException("Invalid uploaded resource path", exception);
        }
    }

    /** Validates the display-name and path pair used by uploaded resource requests. */
    private String[] splitResourceEntry(String resourcePath) {
        String[] entry = resourcePath.split(":", 2);
        ApiAlertException.throwIfTrue(
            entry.length != 2
                || StringUtils.isBlank(entry[0])
                || StringUtils.isBlank(entry[1]),
            "Invalid uploaded resource entry");
        return entry;
    }

    /** Copies a trusted local artifact into durable team storage and returns its final path. */
    private String transferTeamResource(Long teamId, String resourcePath) {
        String teamUploads = String.format("%s/%d", Workspace.LOCAL.uploads, teamId);
        if (!FsOperator.lfs().exists(teamUploads)) {
            FsOperator.lfs().mkdirs(teamUploads);
        }
        File localJar = new File(resourcePath);
        File teamUploadJar = new File(teamUploads, localJar.getName());
        ApiAlertException.throwIfFalse(
            localJar.exists(), "Missing file: " + resourcePath + ", please upload again");
        FsOperator.lfs()
            .upload(localJar.getAbsolutePath(), teamUploadJar.getAbsolutePath(), false, true);
        return teamUploadJar.getAbsolutePath();
    }

    private void checkOrElseAlert(Resource resource) {
        ApiAlertException.throwIfNull(resource, "The resource does not exist.");

        ApiAlertException.throwIfTrue(
            isDependByApplications(resource), "The resource is still in use, cannot be removed.");
    }

    private boolean isDependByApplications(Resource resource) {
        return CollectionUtils.isNotEmpty(getResourceApplicationsById(resource));
    }

    private List<FlinkApplication> getResourceApplicationsById(Resource resource) {
        List<FlinkApplication> dependApplications = new ArrayList<>();
        List<FlinkApplication> applications = applicationManageService.listByTeamId(resource.getTeamId());
        Map<Long, FlinkApplication> applicationMap = applications.stream()
            .collect(Collectors.toMap(FlinkApplication::getId, application -> application));

        // Get the application that depends on this resource
        for (FlinkApplication app : applications) {
            if (resource.getResourceName().equals(app.getJar())
                && !dependApplications.contains(app)) {
                dependApplications.add(app);
            }
        }

        List<FlinkSql> flinkSqls = flinkSqlService.listByTeamId(resource.getTeamId());
        for (FlinkSql flinkSql : flinkSqls) {
            String sqlTeamResource = flinkSql.getTeamResource();
            if (sqlTeamResource != null
                && sqlTeamResource.contains(String.valueOf(resource.getId()))) {
                FlinkApplication app = applicationMap.get(flinkSql.getAppId());
                if (!dependApplications.contains(app)) {
                    dependApplications.add(applicationMap.get(flinkSql.getAppId()));
                }
            }
        }

        return dependApplications;
    }

    private List<String> getConnectorFactory(File connector) throws Exception {
        String configFile = "META-INF/services/org.apache.flink.table.factories.Factory";
        try (JarFile jarFile = new JarFile(connector)) {
            JarEntry entry = jarFile.getJarEntry(configFile);
            if (entry == null) {
                throw new IllegalArgumentException("invalid flink connector");
            }
            List<String> factories = new ArrayList<>(0);
            try (InputStream inputStream = jarFile.getInputStream(entry)) {
                Scanner scanner = new Scanner(new InputStreamReader(inputStream));
                while (scanner.hasNextLine()) {
                    String line = scanner.nextLine().trim();
                    if (line.length() > 0 && !line.startsWith("#")) {
                        factories.add(line);
                    }
                }
                scanner.close();
            }
            return factories;
        }
    }

    private String getOptionDefaultValue(ConfigOption<?> option) {
        if (!option.hasDefaultValue()) {
            return null;
        }
        Object value = option.defaultValue();
        if (value instanceof Duration) {
            return value.toString().replace("PT", "").toLowerCase();
        }
        return value.toString();
    }
}
