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

package org.apache.streampark.console.core.controller;

import org.apache.streampark.console.system.authentication.ShiroConfig;

import org.apache.shiro.authz.annotation.Logical;
import org.apache.shiro.authz.annotation.RequiresPermissions;
import org.apache.shiro.web.mgt.DefaultWebSecurityManager;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ResourceControllerTest {

    @Test
    void resourceEndpointsRequireAuthentication() {
        Map<String, String> filterChain =
            new ShiroConfig()
                .shiroFilterFactoryBean(new DefaultWebSecurityManager())
                .getFilterChainDefinitionMap();

        assertThat(filterChain).doesNotContainKey("/resource/**/**");
        assertThat(filterChain).containsEntry("/**", "jwt");
    }

    @Test
    void checkAndUploadJarsRequireResourcePermission() throws Exception {
        Method check =
            ResourceController.class.getMethod(
                "checkResource",
                org.apache.streampark.console.core.request.resource.ResourceCreateRequest.class);
        RequiresPermissions checkPermission = check.getAnnotation(RequiresPermissions.class);
        assertThat(checkPermission).isNotNull();
        assertThat(checkPermission.value()).containsExactly("resource:add", "resource:update");
        assertThat(checkPermission.logical()).isEqualTo(Logical.OR);

        Method uploadJars = ResourceController.class.getMethod("listUploadJars");
        RequiresPermissions uploadJarsPermission =
            uploadJars.getAnnotation(RequiresPermissions.class);
        assertThat(uploadJarsPermission).isNotNull();
        assertThat(uploadJarsPermission.value()).containsExactly("resource:add");
    }
}
