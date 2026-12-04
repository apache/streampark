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

import org.apache.streampark.common.configuration.ConfigSource;
import org.apache.streampark.common.configuration.Configuration;
import org.apache.streampark.common.configuration.ConfigurationLoader;
import org.apache.streampark.common.configuration.ConfigurationParser;
import org.apache.streampark.common.configuration.GlobalConfiguration;
import org.apache.streampark.common.configuration.option.CoreOptions;
import org.apache.streampark.console.base.util.WebUtils;

import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Loads the console configuration file and derives Spring Boot properties.
 *
 * <p>The method also installs the initial StreamPark configuration snapshot. Apart from the
 * effective {@code datasource.dialect} it does not copy application values into JVM system
 * properties: Spring and StreamPark receive the same source values, while each framework
 * retains its own explicit precedence rules. The dialect is resolved once below and a winning
 * JVM system property is normalized in place, because Spring's {@code @ConditionalOnProperty}
 * interceptor conditions and the configuration loader resolve system properties ahead of the
 * console defaults and must observe the canonical spelling.
 */
public final class SpringProperties {

    private static final String BLOCK_BORDER =
        "********************************************************************";

    /** The canonical key used by Spring conditions and StreamPark configuration consumers. */
    private static final String DIALECT_KEY = "datasource.dialect";

    private static final String DIALECT_PGSQL = "pgsql";

    /**
     * Legacy alias kept for backwards compatibility: released versions 2.1.4 through 2.1.7
     * accept {@code postgresql} in config.yaml, so rejecting it after an upgrade would prevent
     * existing consoles from starting.
     */
    private static final String DIALECT_POSTGRESQL = "postgresql";

    /** Returns Spring Boot defaults combined with the external StreamPark configuration file. */
    public static Properties get() {
        Properties springConfig = getSpringConfig();
        Configuration userConfiguration = getUserConfig();
        Properties userConfig = new Properties();
        userConfig.putAll(userConfiguration.toMap());
        mergeConfig(userConfig, springConfig);
        dataSourceConfig(userConfig, springConfig);

        Map<String, Object> defaults = new LinkedHashMap<>();
        springConfig.forEach((key, value) -> defaults.put(key.toString(), value));
        Configuration configuration = new ConfigurationLoader()
            .add(ConfigSource.DEFAULTS, "console defaults", defaults)
            .add(ConfigSource.FILE, "conf/config.yaml", userConfiguration.toMap())
            .addSystemProperties()
            .load();
        GlobalConfiguration.update(withNormalizedDialect(configuration));
        return springConfig;
    }

    /**
     * Normalizes the effective dialect once so the Spring environment and the StreamPark
     * {@link GlobalConfiguration} cannot disagree about it.
     */
    private static Configuration withNormalizedDialect(Configuration configuration) {
        String configured = configuration.toMap().get(DIALECT_KEY);
        String normalized = normalizeDialect(configured);
        if (configured == null || configured.equals(normalized)) {
            return configuration;
        }
        return Configuration.builder(configuration)
            .add(
                "normalized " + DIALECT_KEY,
                ConfigSource.RUNTIME,
                Collections.singletonMap(DIALECT_KEY, normalized))
            .build();
    }

    private static void dataSourceConfig(Properties userConfig, Properties springConfig) {
        String dialect = resolveEffectiveDialect(userConfig);
        // The driver selection, the Spring @ConditionalOnProperty interceptor conditions in
        // MybatisConfig and GlobalConfiguration must observe the same effective value, whatever
        // the original spelling was, so the normalized value replaces the raw one everywhere.
        springConfig.put(DIALECT_KEY, dialect);
        switch (dialect) {
            case "mysql":
                try {
                    Class.forName("com.mysql.cj.jdbc.Driver");
                    springConfig.put("spring.datasource.driver-class-name", "com.mysql.cj.jdbc.Driver");
                } catch (ClassNotFoundException e) {
                    try {
                        Class.forName("com.mysql.jdbc.Driver");
                        springConfig.put("spring.datasource.driver-class-name", "com.mysql.jdbc.Driver");
                    } catch (ClassNotFoundException e1) {
                        throw failFast(
                            new ExceptionInInitializerError(
                                "datasource.dialect is mysql, \"com.mysql.cj.jdbc.Driver\" and \"com.mysql.jdbc.Driver\" classes not found, Please ensure that the MySQL Connector/J can be found under $streampark/lib,\n"
                                    + "Notice: The MySQL Connector/J is incompatible with the Apache 2.0 license, You need to download and put it into $streampark/lib"));
                    }
                }
                break;
            case DIALECT_PGSQL:
                springConfig.put("spring.datasource.driver-class-name", "org.postgresql.Driver");
                break;
            case "h2":
                String h2DataDir = userConfig.getProperty("datasource.h2-data-dir", null);
                if (StringUtils.isBlank(h2DataDir)) {
                    h2DataDir = System.getProperty("user.home", "~") + "/streampark/h2-data/metadata";
                } else {
                    h2DataDir += h2DataDir.endsWith("/") ? "metadata" : "/metadata";
                }

                springConfig.put(
                    "spring.datasource.url",
                    String.format(
                        "jdbc:h2:file:%s;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=true;INIT=runscript from 'classpath:db/schema-h2.sql'",
                        h2DataDir));

                String userName = userConfig.getProperty("datasource.username", "admin");
                String password = userConfig.getProperty("datasource.password", "streampark");

                springConfig.put("spring.datasource.driver-class-name", "org.h2.Driver");
                springConfig.put("spring.datasource.username", userName);
                springConfig.put("spring.datasource.password", password);
                springConfig.put("spring.sql.init.data-locations", "classpath:db/data-h2.sql");
                springConfig.put("spring.sql.init.continue-on-error", "true");
                springConfig.put("spring.sql.init.username", userName);
                springConfig.put("spring.sql.init.password", password);
                springConfig.put("spring.sql.init.mode", "always");

                // h2
                springConfig.put("spring.h2.console.path", "/h2-console");
                springConfig.put("spring.h2.console.enabled", true);
                springConfig.put("spring.h2.console.settings.web-allow-others", true);
                springConfig.put("spring.h2.console.settings.trace", true);
                break;
        }
    }

    /**
     * Resolves and normalizes the single effective dialect used by every consumer.
     *
     * <p>The dialect can be set by an operator as a JVM system property or in config.yaml. The
     * system property wins when both are present, matching the precedence of the Spring
     * system-property source and of the ConfigurationLoader chain, so the driver selection,
     * the Spring interceptor conditions and GlobalConfiguration observe one value even in a
     * conflicting setup instead of mixing the PostgreSQL driver with the mysql dialect.
     *
     * @return the canonical value: mysql, pgsql or h2
     */
    private static String resolveEffectiveDialect(Properties userConfig) {
        String dialect = System.getProperty(DIALECT_KEY);
        boolean fromSystemProperty = StringUtils.isNotBlank(dialect);
        if (!fromSystemProperty) {
            dialect = userConfig.getProperty(DIALECT_KEY, "");
        }
        String normalized = normalizeDialect(dialect);
        if (StringUtils.isBlank(normalized)) {
            throw failFast(
                new ExceptionInInitializerError(
                    DIALECT_KEY
                        + " is required, please check config.yaml, "
                        + "supported values are: mysql, pgsql, h2"));
        }
        switch (normalized) {
            case "mysql":
            case DIALECT_PGSQL:
            case "h2":
                break;
            default:
                throw failFast(
                    new UnsupportedOperationException(
                        "Unsupported datasource dialect: "
                            + dialect
                            + (fromSystemProperty
                                ? " (set through the -D" + DIALECT_KEY + " system property)"
                                : "")
                            + ", supported values are: mysql, pgsql, h2"));
        }
        if (fromSystemProperty) {
            // Normalize the system property in place: the Spring interceptor conditions resolve
            // system properties ahead of the console default properties, and the
            // ConfigurationLoader reads the system property directly. A raw legacy alias or
            // mixed-case spelling would otherwise disable the PostgreSQL interceptors on a
            // healthy pgsql deployment while everything else runs with the normalized value.
            System.setProperty(DIALECT_KEY, normalized);
        }
        return normalized;
    }

    /**
     * Resolves the configured dialect to the single canonical value used across Spring and
     * StreamPark. {@code postgresql} is a backwards-compatible alias for {@code pgsql}.
     */
    private static String normalizeDialect(String dialect) {
        String normalized = dialect == null ? "" : dialect.trim().toLowerCase();
        return DIALECT_POSTGRESQL.equals(normalized) ? DIALECT_PGSQL : normalized;
    }

    private static void mergeConfig(Properties userConfig, Properties springConfig) {
        Map<String, String> configMapping = new HashMap<>();
        configMapping.put("datasource.username", "spring.datasource.username");
        configMapping.put("datasource.password", "spring.datasource.password");
        configMapping.put("datasource.url", "spring.datasource.url");

        userConfig.forEach(
            (k, v) -> {
                String key = configMapping.get(k);
                if (key != null) {
                    springConfig.put(key, v);
                } else {
                    springConfig.put(k, v);
                }
            });
    }

    private static Configuration getUserConfig() {
        String appHome = WebUtils.getAppHome();
        if (StringUtils.isBlank(appHome)) {
            throw failFast(
                new ExceptionInInitializerError(
                    String.format(
                        "[StreamPark] The system initialization check failed. If started local for development and debugging,"
                            + " please ensure the -D%s parameter is clearly specified,"
                            + " more detail: https://streampark.apache.org/docs/development/development/",
                        CoreOptions.APP_HOME.key())));
        }
        File file = new File(appHome, "conf/config.yaml");
        if (file.exists() && file.isFile()) {
            return ConfigurationParser.parse(Path.of(file.getAbsolutePath()));
        } else {
            throw failFast(
                new ExceptionInInitializerError(
                    file.getAbsolutePath() + " not found, please check."));
        }
    }

    /**
     * Prints a framed error block to stderr for a fatal startup error.
     *
     * <p>Every caller runs inside {@link #get()}, which is invoked from {@code
     * StreamParkConsoleBootstrap#main} before the Spring logging system is initialized:
     * regular loggers cannot be used yet, so an error that is only logged would be silently
     * lost. Throwing alone is not enough either, because the standard startup script starts
     * the console with nohup and redirects both stdout and stderr to logs/streampark.out, so
     * an operator watching the terminal sees nothing when the exception is thrown. The framed
     * block makes the failure and its cause visible wherever stderr lands: on the foreground
     * console, or at the very top of logs/streampark.out ahead of the raw stack trace on a
     * background start.
     */
    private static void printStartupFailure(String message) {
        List<String> lines = new ArrayList<>();
        lines.add(BLOCK_BORDER);
        lines.add("* [StreamPark startup failure]");
        lines.add("*");
        for (String line : message.split("\n")) {
            lines.add("*   " + line);
        }
        lines.add("*");
        lines.add("*   The console cannot start until this problem is fixed.");
        lines.add("*   The full stack trace follows this message.");
        lines.add(BLOCK_BORDER);
        // NOSONAR is required on the next line: no logger exists at this point because the
        // logging system initializes later, inside SpringApplicationBuilder.run(), so stderr
        // is the only channel that reaches the foreground console and logs/streampark.out.
        System.err.println(String.join(System.lineSeparator(), lines)); // NOSONAR
    }

    /**
     * Prints the framed startup failure block for the given error and rethrows it, so every
     * fatal configuration error is visible before the application exits.
     */
    private static Error failFast(Error error) {
        printStartupFailure(String.valueOf(error.getMessage()));
        throw error;
    }

    /**
     * Prints the framed startup failure block for the given error and rethrows it, so every
     * fatal configuration error is visible before the application exits.
     */
    private static RuntimeException failFast(RuntimeException error) {
        printStartupFailure(String.valueOf(error.getMessage()));
        throw error;
    }

    private static Properties getSpringConfig() {
        Properties config = new Properties();
        // basic
        config.put("spring.application.name", "Apache StreamPark");
        config.put("spring.main.banner-mode", "false");
        config.put("spring.devtools.restart.enabled", "false");
        config.put("spring.aop.proxy-target-class", "true");
        config.put("spring.messages.encoding", "utf-8");
        config.put("spring.main.allow-circular-references", "true");
        config.put("spring.mvc.converters.preferred-json-mapper", "jackson");

        // jackson
        config.put("spring.jackson.date-format", "yyyy-MM-dd HH:mm:ss");
        config.put("spring.jackson.time-zone", "GMT+8");
        config.put("spring.jackson.deserialization.fail-on-unknown-properties", "false");

        // multipart
        config.put("spring.servlet.multipart.enabled", "true");
        config.put("spring.servlet.multipart.resolve-lazily", "true");
        config.put("spring.servlet.multipart.max-file-size", "-1");
        config.put("spring.servlet.multipart.max-request-size", "-1");

        // metrics
        config.put("management.health.ldap.enabled", "false");
        return config;
    }

    private SpringProperties() {
    }
}
