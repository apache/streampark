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

import org.apache.streampark.console.base.domain.RestResponse;
import org.apache.streampark.console.base.domain.RestResponseBody;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST helper for API integration tests: form/JSON dual paths plus the shared session token. */
public final class ApiClient {

    private static final ParameterizedTypeReference<RestResponseBody<JsonNode>> ENVELOPE =
        new ParameterizedTypeReference<RestResponseBody<JsonNode>>() {
        };

    private static final String SUCCESS_STATUS = RestResponse.STATUS_SUCCESS;

    private final TestRestTemplate rest;

    private String token;

    public ApiClient(TestRestTemplate rest) {
        this.rest = rest;
    }

    /** Installs the session token issued by {@code POST /passport/signin}. */
    public ApiClient session(String token) {
        this.token = token;
        return this;
    }

    /** Posts the legacy webapp form-urlencoded request. */
    public ResponseEntity<RestResponseBody<JsonNode>> postForm(String path, Map<String, ?> form) {
        MultiValueMap<String, String> body = new LinkedMultiValueMap<>();
        form.forEach((key, value) -> body.add(key, value == null ? "" : String.valueOf(value)));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
        applySession(headers);
        return rest.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), ENVELOPE);
    }

    /** Posts the JSON request consumed by the {@code @FormOrJson} body branch. */
    public ResponseEntity<RestResponseBody<JsonNode>> postJson(String path, Object payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        applySession(headers);
        return rest.exchange(path, HttpMethod.POST, new HttpEntity<>(payload, headers), ENVELOPE);
    }

    /**
     * Posts the legacy form request and returns the raw body. Used by the authentication
     * contract, where a rejected call may be answered by the filter (no envelope) or by the
     * global handler (envelope), and the test wants the status and the raw text either way.
     */
    public ResponseEntity<String> postFormRaw(String path, Map<String, ?> form) {
        MultiValueMap<String, String> body = new LinkedMultiValueMap<>();
        form.forEach((key, value) -> body.add(key, value == null ? "" : String.valueOf(value)));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
        applySession(headers);
        return rest.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    public static JsonNode ok(ResponseEntity<RestResponseBody<JsonNode>> entity) {
        assertEquals(200, entity.getStatusCodeValue(), () -> describe(entity));
        RestResponseBody<JsonNode> body = entity.getBody();
        assertNotNull(body, () -> describe(entity));
        assertEquals(SUCCESS_STATUS, body.getStatus(), () -> describe(entity));
        assertNotNull(body.getData(), () -> describe(entity));
        return body.getData();
    }

    public static void apiFailure(
                                  ResponseEntity<RestResponseBody<JsonNode>> entity,
                                  int expectedStatus,
                                  String messagePart) {
        assertEquals(expectedStatus, entity.getStatusCodeValue(), () -> describe(entity));
        RestResponseBody<JsonNode> body = entity.getBody();
        assertNotNull(body, () -> describe(entity));
        assertFalse(SUCCESS_STATUS.equals(body.getStatus()), () -> describe(entity));
        assertNotNull(body.getMessage(), () -> describe(entity));
        assertTrue(
            body.getMessage().contains(messagePart),
            () -> "expected message to contain [" + messagePart + "] but was: " + describe(entity));
    }

    private void applySession(HttpHeaders headers) {
        if (token != null) {
            headers.set(HttpHeaders.AUTHORIZATION, token);
        }
    }

    private static String describe(ResponseEntity<RestResponseBody<JsonNode>> entity) {
        if (entity == null || entity.getBody() == null) {
            return "empty response";
        }
        return "status="
            + entity.getStatusCodeValue()
            + " envelope(status="
            + entity.getBody().getStatus()
            + ", code="
            + entity.getBody().getCode()
            + ", message="
            + entity.getBody().getMessage()
            + ", data="
            + entity.getBody().getData()
            + ")";
    }
}
