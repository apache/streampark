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

package org.apache.streampark.console.base.config;

import org.apache.streampark.common.configuration.option.CoreOptions;
import org.apache.streampark.console.base.mybatis.interceptor.PostgreSQLPrepareInterceptor;
import org.apache.streampark.console.base.mybatis.interceptor.PostgreSQLQueryInterceptor;

import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.session.SqlSessionFactory;

import com.baomidou.mybatisplus.autoconfigure.MybatisPlusAutoConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.PropertiesPropertySource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Boots a Spring context with the datasource access wiring of {@code StreamParkConsoleBootstrap}
 * &mdash; the console default properties come from {@link SpringProperties#get()} and keep their
 * lowest precedence, so JVM system properties outrank them like on a production start &mdash; and
 * verifies that the {@code @ConditionalOnProperty} PostgreSQL interceptor conditions in
 * {@link MybatisConfig} observe the same effective dialect as the driver selection and the
 * StreamPark configuration.
 */
class MybatisConfigDialectContextTest {

    private static final String APP_HOME_KEY = CoreOptions.APP_HOME.key();

    private static final String DIALECT_KEY = "datasource.dialect";

    @TempDir
    Path appHome;

    private String originalAppHome;

    private String originalDialectProperty;

    @BeforeEach
    void setUp() {
        originalAppHome = System.setProperty(APP_HOME_KEY, appHome.toAbsolutePath().toString());
        originalDialectProperty = System.getProperty(DIALECT_KEY);
    }

    @AfterEach
    void tearDown() {
        if (originalAppHome == null) {
            System.clearProperty(APP_HOME_KEY);
        } else {
            System.setProperty(APP_HOME_KEY, originalAppHome);
        }
        if (originalDialectProperty == null) {
            System.clearProperty(DIALECT_KEY);
        } else {
            System.setProperty(DIALECT_KEY, originalDialectProperty);
        }
    }

    private void writeConfig(String... datasourceEntries) throws IOException {
        Path confDir = Files.createDirectories(appHome.resolve("conf"));
        StringBuilder yaml = new StringBuilder("datasource:\n");
        for (String entry : datasourceEntries) {
            yaml.append("  ").append(entry).append('\n');
        }
        Files.write(confDir.resolve("config.yaml"), yaml.toString().getBytes(StandardCharsets.UTF_8));
    }

    private ApplicationContextRunner datasourceRunner() {
        return new ApplicationContextRunner()
            .withConfiguration(
                AutoConfigurations.of(
                    DataSourceAutoConfiguration.class,
                    MybatisPlusAutoConfiguration.class))
            .withUserConfiguration(MybatisConfig.class)
            .withInitializer(
                context -> {
                    ConfigurableEnvironment environment = context.getEnvironment();
                    environment
                        .getPropertySources()
                        .addLast(
                            new PropertiesPropertySource(
                                "console default properties",
                                SpringProperties.get()));
                });
    }

    @Test
    void legacyPostgresqlAliasRegistersBothPostgreSQLInterceptors() throws IOException {
        // The normalized value must reach the Spring conditions; the raw spelling from
        // config.yaml would leave both interceptor beans unregistered.
        writeConfig("dialect: \"  PostgreSQL  \"");

        datasourceRunner().run(context -> {
            PostgreSQLQueryInterceptor queryInterceptor =
                context.getBean(PostgreSQLQueryInterceptor.class);
            PostgreSQLPrepareInterceptor prepareInterceptor =
                context.getBean(PostgreSQLPrepareInterceptor.class);

            // The auto-configuration must also apply both beans to MyBatis itself, not only
            // register them in the context.
            List<Interceptor> interceptors =
                context.getBean(SqlSessionFactory.class).getConfiguration().getInterceptors();
            assertTrue(interceptors.contains(queryInterceptor));
            assertTrue(interceptors.contains(prepareInterceptor));

            assertEquals(
                "org.postgresql.Driver",
                context.getEnvironment().getProperty("spring.datasource.driver-class-name"));
        });
    }

    @Test
    void conflictingJvmOverrideDisablesBothPostgreSQLInterceptors() throws IOException {
        // config.yaml carries the legacy alias while the operator forces the mysql dialect on
        // the JVM: the override must win for every consumer, so no PostgreSQL interceptor is
        // registered and the driver follows the mysql dialect instead of mixing both.
        writeConfig("dialect: postgresql");
        System.setProperty(DIALECT_KEY, "mysql");

        datasourceRunner().run(context -> {
            assertEquals("mysql", context.getEnvironment().getProperty(DIALECT_KEY));
            assertFalse(context.containsBean("postgreSQLQueryInterceptor"));
            assertFalse(context.containsBean("postgreSQLPrepareInterceptor"));
            assertTrue(
                context.getEnvironment()
                    .getProperty("spring.datasource.driver-class-name")
                    .startsWith("com.mysql."));
        });
    }

    @Test
    void jvmOverrideWithLegacyAliasIsNormalizedForTheInterceptorConditions() throws IOException {
        // The winning JVM value itself carries the legacy alias with whitespace and mixed case:
        // it is normalized before the conditions are evaluated, so the PostgreSQL interceptors
        // are registered and MyBatis applies them.
        writeConfig("dialect: mysql");
        System.setProperty(DIALECT_KEY, "  PostgreSQL ");

        datasourceRunner().run(context -> {
            assertEquals("pgsql", context.getEnvironment().getProperty(DIALECT_KEY));
            assertTrue(context.containsBean("postgreSQLQueryInterceptor"));
            assertTrue(context.containsBean("postgreSQLPrepareInterceptor"));

            List<Interceptor> interceptors =
                context.getBean(SqlSessionFactory.class).getConfiguration().getInterceptors();
            assertTrue(interceptors.contains(context.getBean(PostgreSQLQueryInterceptor.class)));
            assertTrue(interceptors.contains(context.getBean(PostgreSQLPrepareInterceptor.class)));
        });
    }
}
