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

import org.apache.streampark.console.base.handler.GlobalExceptionHandler;
import org.apache.streampark.console.core.response.flink.SyncHdfsReport;
import org.apache.streampark.console.core.service.FlinkEnvService;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(FlinkEnvController.class)
@AutoConfigureMockMvc(addFilters = false)
@Import(GlobalExceptionHandler.class)
class FlinkEnvControllerMvcTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private FlinkEnvService flinkEnvService;

    @Test
    void deleteShouldRejectMissingId() throws Exception {
        mockMvc.perform(post("/flink/env/delete").contentType(MediaType.APPLICATION_FORM_URLENCODED))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.status").value("error"));
    }

    @Test
    void syncHdfsShouldRejectMissingId() throws Exception {
        mockMvc.perform(post("/flink/env/syncHdfs").contentType(MediaType.APPLICATION_FORM_URLENCODED))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.status").value("error"));
    }

    @Test
    void syncHdfsShouldReturnReport() throws Exception {
        SyncHdfsReport report = new SyncHdfsReport("flink-1.20", "/streampark/flink/flink-1.20", false);
        report.added("lib/flink-dist.jar");
        report.updated("plugins/metric-reporters/flink-metrics.jar");
        report.skipped("lib/flink-table.jar");
        report.failed("lib/broken.jar", "simulated failure");
        Mockito.when(flinkEnvService.syncHdfs(1L, false)).thenReturn(report);

        mockMvc.perform(post("/flink/env/syncHdfs")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"id\":1}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("success"))
            .andExpect(jsonPath("$.data.flinkName").value("flink-1.20"))
            .andExpect(jsonPath("$.data.remotePath").value("/streampark/flink/flink-1.20"))
            .andExpect(jsonPath("$.data.force").value(false))
            .andExpect(jsonPath("$.data.added[0]").value("lib/flink-dist.jar"))
            .andExpect(jsonPath("$.data.updated[0]").value("plugins/metric-reporters/flink-metrics.jar"))
            .andExpect(jsonPath("$.data.skipped[0]").value("lib/flink-table.jar"))
            .andExpect(jsonPath("$.data.failed['lib/broken.jar']").value("simulated failure"));

        Mockito.verify(flinkEnvService).syncHdfs(1L, false);
    }

    @Test
    void syncHdfsShouldPassForceFlag() throws Exception {
        Mockito.when(flinkEnvService.syncHdfs(2L, true))
            .thenReturn(new SyncHdfsReport("flink-1.18", "/streampark/flink/flink-1.18", true));

        mockMvc.perform(post("/flink/env/syncHdfs")
            .contentType(MediaType.APPLICATION_JSON)
            .content("{\"id\":2,\"force\":true}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.data.force").value(true));

        Mockito.verify(flinkEnvService).syncHdfs(2L, true);
    }
}
