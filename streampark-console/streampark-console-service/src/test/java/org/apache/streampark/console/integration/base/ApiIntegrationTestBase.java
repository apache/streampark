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

package org.apache.streampark.console.integration.base;

import org.apache.streampark.console.SpringUnitTestBase;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Base class for full-stack API integration tests: boots the console on a random port
 * against in-memory H2, signs the seeded admin in through the real passport endpoint and
 * reuses the issued session token for protected requests.
 */
public abstract class ApiIntegrationTestBase extends SpringUnitTestBase {

    protected static final String ADMIN_USER = "admin";

    protected static final String ADMIN_PASSWORD = "streampark";

    /** The signtype contract reports "password"; the enum match requires the enum name. */
    protected static final String REQUIRED_LOGIN_TYPE = "PASSWORD";

    private static final String SIGN_IN_PATH = "/passport/signin";

    @Autowired
    private TestRestTemplate restTemplate;

    protected ApiClient api;

    /** Signs the seeded admin in once; the JWT token is reused by every request. */
    @BeforeEach
    void openSession() {
        if (api != null) {
            return;
        }
        api = new ApiClient(restTemplate);
        Map<String, Object> form = new HashMap<>();
        form.put("username", ADMIN_USER);
        form.put("password", ADMIN_PASSWORD);
        form.put("loginType", REQUIRED_LOGIN_TYPE);
        ResponseEntity<org.apache.streampark.console.base.domain.RestResponseBody<JsonNode>> response =
            api.postForm(SIGN_IN_PATH, form);
        JsonNode session = ApiClient.ok(response);
        String token = session.path("token").asText(null);
        assertNotNull(token, "passport/signin must issue a session token");
        api.session(token);
    }
}
