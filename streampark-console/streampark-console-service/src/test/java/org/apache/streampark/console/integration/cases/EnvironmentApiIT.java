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

package org.apache.streampark.console.integration.cases;

import org.apache.streampark.common.util.DeflaterUtils;
import org.apache.streampark.console.core.entity.SparkEnv;
import org.apache.streampark.console.core.service.FlinkEnvService;
import org.apache.streampark.console.core.service.SparkEnvService;
import org.apache.streampark.console.integration.base.ApiClient;
import org.apache.streampark.console.integration.base.ApiIntegrationTestBase;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 1 of the E2E-to-API-IT migration (#4477): the full-stack REST contract of
 * {@code /flink/env/*} and {@code /spark/env/*} - the CRUD and default-selection flows
 * the retired Selenium {@code EnvironmentTest} used to drive through the UI.
 *
 * <p>Flink environment creation goes through the real REST path against a mocked
 * installation (distribution jar name parsed by {@code FlinkVersion}, configuration read
 * from {@code conf/config.yaml}). Spark environment creation is CLI-bound
 * ({@code spark-submit --version}) and is seeded through the service layer instead; every
 * later operation stays on REST.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class EnvironmentApiIT extends ApiIntegrationTestBase {

    private static final String NAME_PREFIX = "it-env";

    private static final String FLINK_CONF_YAML =
        "jobmanager:\n  rpc:\n    port: 6123\ntaskmanager:\n  numberOfTaskSlots: 1\n";

    private static final String SPARK_CONF_PLAIN = "spark.master local\n";

    /**
     * check() response codes, mirrored from {@code FlinkEnvCheckEnum}:
     * OK=0, NAME_REPEATED=1, INVALID_PATH=-1, FLINK_DIST_NOT_FOUND=2, FLINK_DIST_REPEATED=3.
     */
    private static final int CHECK_OK = 0;

    private static final int CHECK_NAME_REPEATED = 1;

    private static final int CHECK_INVALID_PATH = -1;

    private static final int CHECK_DIST_NOT_FOUND = 2;

    private static final int CHECK_DIST_REPEATED = 3;

    @TempDir
    Path tmp;

    @Autowired
    private FlinkEnvService flinkEnvService;

    @Autowired
    private SparkEnvService sparkEnvService;

    private Long firstFlinkEnvId;

    private Long secondFlinkEnvId;

    private Long firstSparkEnvId;

    private Long secondSparkEnvId;

    @BeforeAll
    void resetTables() {
        // The ordered flow below asserts isDefault=true for the very first row, so both
        // tables must start empty even when the shared Spring context was used before.
        flinkEnvService.getBaseMapper().delete(null);
        sparkEnvService.getBaseMapper().delete(null);
    }

    @AfterAll
    void clearTables() {
        flinkEnvService.getBaseMapper().delete(null);
        sparkEnvService.getBaseMapper().delete(null);
    }

    // ------------------------------------------------------------------ flink: /flink/env/*

    @Test
    @Order(10)
    void flinkCheckReportContractCoversBadInstallations() throws IOException {
        // A complete mocked install with a fresh name checks to OK.
        assertEquals(
            CHECK_OK,
            ApiClient.ok(api.postForm("/flink/env/check", form()
                .flinkName(uniqueName())
                .flinkHome(mockFlinkHome(uniqueName()).toString())
                .build()))
                .asInt());
        // A home without lib/ is an invalid path.
        assertEquals(
            CHECK_INVALID_PATH,
            ApiClient.ok(api.postForm("/flink/env/check", form()
                .flinkName(uniqueName())
                .flinkHome(Files.createDirectories(tmp.resolve("no-lib")).toString())
                .build()))
                .asInt());
        // lib/ present but no distribution jar.
        Path emptyLibHome = Files.createDirectories(tmp.resolve("empty-lib").resolve("lib"));
        assertEquals(
            CHECK_DIST_NOT_FOUND,
            ApiClient.ok(api.postForm("/flink/env/check", form()
                .flinkName(uniqueName())
                .flinkHome(emptyLibHome.getParent().toString())
                .build()))
                .asInt());
        // Two distribution jars are rejected.
        Path repeatedHome = mockFlinkHome(uniqueName());
        touch(repeatedHome.resolve("lib").resolve("flink-dist_2.12-1.16.0.jar"));
        assertEquals(
            CHECK_DIST_REPEATED,
            ApiClient.ok(api.postForm("/flink/env/check", form()
                .flinkName(uniqueName())
                .flinkHome(repeatedHome.toString())
                .build()))
                .asInt());
    }

    @Test
    @Order(20)
    void flinkCreateViaFormPersistsInstallationMetadata() throws IOException {
        String name = uniqueName();
        // The legacy webapp form-urlencoded path.
        assertTrue(
            ApiClient.ok(api.postForm("/flink/env/create", form()
                .flinkName(name)
                .flinkHome(mockFlinkHome(uniqueName()).toString())
                .description("first environment")
                .build()))
                .asBoolean());

        firstFlinkEnvId = findFlinkEnvIdByName(name);
        assertNotNull(firstFlinkEnvId, "created row must be visible through /flink/env/list");

        JsonNode detail = ApiClient.ok(api.postForm("/flink/env/get", form().id(firstFlinkEnvId).build()));
        assertEquals(name, detail.path("flinkName").asText());
        // Versions come from the distribution jar name; the exact compressed-configuration
        // format prefix is covered by FlinkEnvUtilsTest, here the round trip must be non-empty.
        assertEquals("1.19.1", detail.path("version").asText());
        assertEquals("2.12", detail.path("scalaVersion").asText());
        assertFalse(
            detail.path("flinkConf").asText("").isEmpty(),
            "the stored configuration must be round-tripped to the detail endpoint");
        // The first row in an empty table becomes the default environment.
        assertTrue(detail.path("isDefault").asBoolean());
    }

    @Test
    @Order(21)
    void flinkCreateViaJsonSecondRowIsNotDefault() throws IOException {
        String secondName = uniqueName();
        // The @FormOrJson JSON body path.
        Map<String, Object> body = new HashMap<>();
        body.put("flinkName", secondName);
        body.put("flinkHome", mockFlinkHome(uniqueName()).toString());
        body.put("description", "second environment");
        assertTrue(ApiClient.ok(api.postJson("/flink/env/create", body)).asBoolean());

        secondFlinkEnvId = findFlinkEnvIdByName(secondName);
        JsonNode detail = ApiClient.ok(api.postForm("/flink/env/get", form().id(secondFlinkEnvId).build()));
        assertFalse(detail.path("isDefault").asBoolean(), "only one environment may be default");
    }

    @Test
    @Order(22)
    void flinkSetDefaultMovesTheDefaultFlag() {
        ApiClient.ok(api.postForm("/flink/env/default", form().id(secondFlinkEnvId).build()));
        assertTrue(
            flinkIsDefault(secondFlinkEnvId), "the newly set default must carry the flag");
        assertFalse(flinkIsDefault(firstFlinkEnvId), "the previous default must lose it");
    }

    @Test
    @Order(30)
    void flinkUpdateChangesNameAndDescriptionOnly() throws IOException {
        // update() only re-reads the installation when flinkHome changes; here it stays, so
        // no filesystem probing happens and the stored metadata keeps the original version.
        String renamedTo = uniqueName();
        Map<String, Object> body = new HashMap<>();
        body.put("id", firstFlinkEnvId);
        body.put("flinkName", renamedTo);
        body.put("flinkHome", flinkHomeOf(firstFlinkEnvId));
        body.put("description", "renamed");
        assertTrue(ApiClient.ok(api.postJson("/flink/env/update", body)).asBoolean());

        JsonNode detail = ApiClient.ok(api.postForm("/flink/env/get", form().id(firstFlinkEnvId).build()));
        assertEquals(renamedTo, detail.path("flinkName").asText());
        assertEquals("renamed", detail.path("description").asText());
        assertEquals("1.19.1", detail.path("version").asText());
    }

    @Test
    @Order(40)
    void flinkPageQueryFindsRowsByFuzzyName() {
        JsonNode page = ApiClient.ok(api.postForm("/flink/env/page", form()
            .flinkName(NAME_PREFIX)
            .pageNum(1)
            .pageSize(10)
            .build()));
        assertTrue(page.path("records").size() >= 2, "both rows should match the fuzzy prefix");
        assertTrue(
            recordsContain(page, "flinkName", flinkNameOf(firstFlinkEnvId)),
            "the first row should be returned by the page query");
    }

    @Test
    @Order(45)
    void flinkCheckReportsRepeatedNames() throws IOException {
        assertEquals(
            CHECK_NAME_REPEATED,
            ApiClient.ok(api.postForm("/flink/env/check", form()
                .flinkName(flinkNameOf(firstFlinkEnvId))
                .flinkHome(mockExistingHome())
                .build()))
                .asInt());
    }

    @Test
    @Order(50)
    void flinkValidityOfUnknownEnvFailsWithAlert() {
        ApiClient.apiFailure(
            api.postForm("/flink/env/validity", form().id(999999L).build()),
            500,
            "does not exist");
    }

    @Test
    @Order(60)
    void flinkDeleteDefaultIsRejected() {
        // secondFlinkEnvId is the current default - deleting it must fail.
        ApiClient.apiFailure(
            api.postForm("/flink/env/delete", form().id(secondFlinkEnvId).build()),
            500,
            "set as default");
    }

    @Test
    @Order(61)
    void flinkDeleteNonDefaultSucceeds() {
        String deletedName = flinkNameOf(firstFlinkEnvId);
        ApiClient.ok(api.postForm("/flink/env/delete", form().id(firstFlinkEnvId).build()));
        Long stillThere = findFlinkEnvIdByName(deletedName);
        assertFalse(stillThere != null, "deleted row must disappear from /flink/env/list");
    }

    // ------------------------------------------------------------------ spark: /spark/env/*

    @Test
    @Order(70)
    void sparkSeededRowIsListedByRest() {
        SparkEnv seed = seedSparkRow(uniqueName(), true);
        firstSparkEnvId = seed.getId();

        Long found = findSparkEnvIdByName(seed.getSparkName());
        assertEquals(firstSparkEnvId, found, "seeded row must be visible through /spark/env/list");
        JsonNode detail = ApiClient.ok(api.postForm("/spark/env/get", form().id(firstSparkEnvId).build()));
        assertTrue(detail.path("isDefault").asBoolean(), "the first spark row is the default");
    }

    @Test
    @Order(71)
    void sparkGetReturnsTheUncompressedConf() {
        JsonNode detail = ApiClient.ok(api.postForm("/spark/env/get", form().id(firstSparkEnvId).build()));
        assertEquals(SPARK_CONF_PLAIN, detail.path("sparkConf").asText());
        assertEquals("3.5.1", detail.path("version").asText());
        assertEquals("2.12", detail.path("scalaVersion").asText());
    }

    @Test
    @Order(72)
    void sparkCheckReportContract() throws IOException {
        assertEquals(
            CHECK_NAME_REPEATED,
            ApiClient.ok(api.postForm("/spark/env/check", form()
                .sparkName(sparkNameOf(firstSparkEnvId))
                .sparkHome(mockExistingHome())
                .build()))
                .asInt());
        // jars/ present with a fresh name -> OK; a home without jars/ is invalid.
        assertEquals(
            CHECK_OK,
            ApiClient.ok(api.postForm("/spark/env/check", form()
                .sparkName(uniqueName())
                .sparkHome(mockSparkHome(uniqueName()).toString())
                .build()))
                .asInt());
        assertEquals(
            CHECK_INVALID_PATH,
            ApiClient.ok(api.postForm("/spark/env/check", form()
                .sparkName(uniqueName())
                .sparkHome(Files.createDirectories(tmp.resolve("no-jars")).toString())
                .build()))
                .asInt());
    }

    @Test
    @Order(73)
    void sparkUpdateRenamesWithoutReReadingTheInstallation() {
        // update() only re-reads the installation when sparkHome changes; here it stays, so
        // no CLI probing happens and the stored conf/version remain untouched.
        String renamedTo = uniqueName();
        assertTrue(
            ApiClient.ok(api.postForm("/spark/env/update", form()
                .id(firstSparkEnvId)
                .sparkName(renamedTo)
                .sparkHome(sparkHomeOf(firstSparkEnvId))
                .description("renamed spark")
                .build()))
                .asBoolean());
        JsonNode detail = ApiClient.ok(api.postForm("/spark/env/get", form().id(firstSparkEnvId).build()));
        assertEquals(renamedTo, detail.path("sparkName").asText());
        assertEquals("renamed spark", detail.path("description").asText());
        assertEquals(SPARK_CONF_PLAIN, detail.path("sparkConf").asText());
    }

    @Test
    @Order(74)
    void sparkSetDefaultThenDeleteNonDefault() {
        SparkEnv second = seedSparkRow(uniqueName(), false);
        secondSparkEnvId = second.getId();

        ApiClient.ok(api.postForm("/spark/env/default", form().id(secondSparkEnvId).build()));
        // The previous default is no longer the default and may be deleted.
        ApiClient.ok(api.postForm("/spark/env/delete", form().id(firstSparkEnvId).build()));
        assertEquals(
            secondSparkEnvId,
            findSparkEnvIdByName(second.getSparkName()),
            "remaining row must be the new default");
    }

    // ------------------------------------------------------------------ helpers

    private static final class Form {

        private final Map<String, Object> fields = new HashMap<>();

        private Form() {
        }

        Form id(Long id) {
            fields.put("id", id);
            return this;
        }

        Form flinkName(String name) {
            fields.put("flinkName", name);
            return this;
        }

        Form flinkHome(String home) {
            fields.put("flinkHome", home);
            return this;
        }

        Form sparkName(String name) {
            fields.put("sparkName", name);
            return this;
        }

        Form sparkHome(String home) {
            fields.put("sparkHome", home);
            return this;
        }

        Form description(String description) {
            fields.put("description", description);
            return this;
        }

        Form pageNum(int pageNum) {
            fields.put("pageNum", pageNum);
            return this;
        }

        Form pageSize(int pageSize) {
            fields.put("pageSize", pageSize);
            return this;
        }

        Map<String, Object> build() {
            return fields;
        }
    }

    private static Form form() {
        return new Form();
    }

    private String uniqueName() {
        return NAME_PREFIX + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** A minimal Flink installation: <code>conf/config.yaml</code> + one dist jar in lib/. */
    private Path mockFlinkHome(String dirname) throws IOException {
        Path home = Files.createDirectories(tmp.resolve(dirname));
        Files.createDirectories(home.resolve("conf"));
        Files.write(
            home.resolve("conf/config.yaml"),
            FLINK_CONF_YAML.getBytes(StandardCharsets.UTF_8));
        touch(home.resolve("lib").resolve("flink-dist_2.12-1.19.1.jar"));
        return home;
    }

    /** A minimal Spark installation: <code>jars/</code> (checked by check()) plus a conf file. */
    private Path mockSparkHome(String dirname) throws IOException {
        Path home = Files.createDirectories(tmp.resolve(dirname));
        Files.createDirectories(home.resolve("jars"));
        Files.createDirectories(home.resolve("conf"));
        Files.write(
            home.resolve("conf/spark-defaults.conf"),
            SPARK_CONF_PLAIN.getBytes(StandardCharsets.UTF_8));
        return home;
    }

    /**
     * Any existing directory; used where the value must be a path that exists but whose
     * content is irrelevant for the assertion under test.
     */
    private String mockExistingHome() throws IOException {
        return Files.createDirectories(tmp.resolve(uniqueName())).toString();
    }

    private static void touch(Path file) throws IOException {
        Files.createDirectories(file.getParent());
        Files.write(file, new byte[0]);
    }

    private Long findFlinkEnvIdByName(String name) {
        return findIdByName("/flink/env/list", name, "flinkName");
    }

    private Long findSparkEnvIdByName(String name) {
        return findIdByName("/spark/env/list", name, "sparkName");
    }

    private Long findIdByName(String path, String name, String nameField) {
        JsonNode list = ApiClient.ok(api.postForm(path, Map.of()));
        for (JsonNode row : list) {
            if (name.equals(row.path(nameField).asText())) {
                return row.path("id").asLong();
            }
        }
        return null;
    }

    private boolean flinkIsDefault(Long id) {
        return getFlink(id).path("isDefault").asBoolean();
    }

    private String flinkNameOf(Long id) {
        return getFlink(id).path("flinkName").asText();
    }

    private String flinkHomeOf(Long id) {
        return getFlink(id).path("flinkHome").asText();
    }

    private JsonNode getFlink(Long id) {
        return ApiClient.ok(api.postForm("/flink/env/get", form().id(id).build()));
    }

    private String sparkNameOf(Long id) {
        return ApiClient.ok(api.postForm("/spark/env/get", form().id(id).build()))
            .path("sparkName")
            .asText();
    }

    private String sparkHomeOf(Long id) {
        return ApiClient.ok(api.postForm("/spark/env/get", form().id(id).build()))
            .path("sparkHome")
            .asText();
    }

    private boolean recordsContain(JsonNode page, String nameField, String name) {
        for (JsonNode row : page.path("records")) {
            if (name.equals(row.path(nameField).asText())) {
                return true;
            }
        }
        return false;
    }

    private SparkEnv seedSparkRow(String name, boolean isDefault) {
        SparkEnv entity = new SparkEnv();
        entity.setSparkName(name);
        entity.setSparkHome("classpath-spark-home/" + name);
        entity.setSparkConf(DeflaterUtils.zipString(SPARK_CONF_PLAIN));
        entity.setVersion("3.5.1");
        entity.setScalaVersion("2.12");
        entity.setDescription("seeded spark row");
        entity.setIsDefault(isDefault);
        entity.setCreateTime(new Date());
        // Env creation runs spark-submit --version (CLI) which is out of scope for API tests;
        // the row is therefore seeded through the service layer. Everything after that goes
        // through REST only.
        sparkEnvService.save(entity);
        return entity;
    }
}
