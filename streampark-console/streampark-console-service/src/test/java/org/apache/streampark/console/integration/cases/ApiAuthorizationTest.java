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

import org.apache.streampark.console.integration.base.ApiIntegrationTestBase;

import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Authentication and authorization contract shared by every API integration test: the JWT
 * filter rejects a call without a token, and a session whose role does not hold the required
 * permission is rejected before the controller body runs.
 *
 * <p>{@code /user/post} is used as the protected write endpoint because it carries
 * {@code @RequiresPermissions("user:add")} and the seeded {@code developer} role does not hold
 * that permission, while the seeded admin does.
 */
class ApiAuthorizationTest extends ApiIntegrationTestBase {

    private static final String PROTECTED_WRITE_PATH = "/user/post";

    /** Seeded developer account; its role has no {@code user:add} permission. */
    private static final String DEVELOPER_USER = "test1";

    @Test
    void missingTokenIsRejectedBeforeTheControllerRuns() {
        ResponseEntity<String> response = anonymousClient().postFormRaw(PROTECTED_WRITE_PATH, Map.of());
        assertEquals(
            401,
            response.getStatusCodeValue(),
            () -> "a write without a session token must be rejected with 401, got "
                + response.getStatusCodeValue() + " / " + response.getBody());
    }

    @Test
    void missingPermissionIsRejectedBeforeTheControllerRuns() {
        ResponseEntity<String> response =
            signIn(DEVELOPER_USER, ADMIN_PASSWORD).postFormRaw(PROTECTED_WRITE_PATH, validUserForm());
        // Shiro denies the call before the controller body runs. The denial reaches the shared
        // handler (401 is reserved for "no session"), so it surfaces as 500 carrying the
        // permission text; mapping it to 403 is a separate change, not part of this test move.
        assertEquals(
            500,
            response.getStatusCodeValue(),
            () -> "a caller without user:add must be rejected, got "
                + response.getStatusCodeValue() + " / " + response.getBody());
        assertNotNull(response.getBody());
        assertTrue(
            response.getBody().contains("does not have permission [user:add]"),
            () -> "the rejection must name the missing permission, got " + response.getBody());
    }

    /**
     * A body that passes the {@code @Valid} contract. Argument binding runs before the handler,
     * so an invalid payload would be answered with 400 and never reach the permission check.
     */
    private static Map<String, Object> validUserForm() {
        Map<String, Object> form = new HashMap<>();
        form.put("username", "it-auth-" + UUID.randomUUID().toString().substring(0, 8));
        form.put("password", "Str0ngPassw0rd");
        form.put("nickName", "api authorization probe");
        form.put("status", "1");
        form.put("sex", "1");
        form.put("userType", "USER");
        return form;
    }
}
