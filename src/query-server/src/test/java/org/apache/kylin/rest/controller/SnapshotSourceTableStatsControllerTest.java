/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kylin.rest.controller;

import static org.apache.kylin.common.constant.HttpConstant.HTTP_VND_APACHE_KYLIN_V4_PUBLIC_JSON;
import static org.apache.kylin.common.exception.ServerErrorCode.PERMISSION_DENIED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import org.apache.kylin.common.KylinConfig;
import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.common.persistence.transaction.BroadcastEventReadyNotifier;
import org.apache.kylin.common.util.JsonUtil;
import org.apache.kylin.junit.annotation.MetadataInfo;
import org.apache.kylin.rest.constant.Constant;
import org.apache.kylin.rest.request.SnapshotSourceTableStatsRequest;
import org.apache.kylin.rest.response.SnapshotSourceTableStatsResponse;
import org.apache.kylin.rest.service.SnapshotSourceTableStatsService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import lombok.val;

@MetadataInfo
class SnapshotSourceTableStatsControllerTest {
    private MockMvc mockMvc;
    private AutoCloseable autoCloseable;

    @Mock
    private SnapshotSourceTableStatsService snapshotSourceTableStatsService;

    @InjectMocks
    private SnapshotSourceTableStatsController snapshotSourceTableStatsController = Mockito
            .spy(new SnapshotSourceTableStatsController());

    @BeforeEach
    public void setup() {
        autoCloseable = MockitoAnnotations.openMocks(this);

        mockMvc = MockMvcBuilders.standaloneSetup(snapshotSourceTableStatsController)
                .defaultRequest(MockMvcRequestBuilders.get("/")).build();
    }

    @AfterEach
    public void destroy() throws Exception {
        SecurityContextHolder.clearContext();
        autoCloseable.close();
    }

    private SnapshotSourceTableStatsRequest mockSnapshotSourceTableStatsRequest() {
        val request = new SnapshotSourceTableStatsRequest();
        request.setProject("default");
        request.setTable("table");
        request.setDatabase("database");
        request.setSnapshotPartitionCol("partition");
        return request;
    }

    private MockHttpServletRequestBuilder sourceTableStatsRequest(SnapshotSourceTableStatsRequest request)
            throws Exception {
        return MockMvcRequestBuilders.post("/api/snapshots/source_table_stats")
                .contentType(MediaType.APPLICATION_JSON).content(JsonUtil.writeValueAsString(request))
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V4_PUBLIC_JSON));
    }

    @Test
    void sourceTableStatsAcceptsServiceToken() throws Exception {
        val token = KylinConfig.getInstanceFromEnv().getBroadcastToken();
        assertSourceTableStatsSucceeds(sourceTableStatsRequest(mockSnapshotSourceTableStatsRequest())
                .header(BroadcastEventReadyNotifier.BROADCAST_TOKEN_HEADER, token));
    }

    @Test
    void sourceTableStatsAcceptsGlobalAdmin() throws Exception {
        SecurityContextHolder.getContext()
                .setAuthentication(new TestingAuthenticationToken("admin", null, Constant.ROLE_ADMIN));
        assertSourceTableStatsSucceeds(sourceTableStatsRequest(mockSnapshotSourceTableStatsRequest()));
    }

    private void assertSourceTableStatsSucceeds(MockHttpServletRequestBuilder request) throws Exception {
        when(snapshotSourceTableStatsService.checkSourceTableStats("default", "database", "table", "partition", null))
                .thenReturn(new SnapshotSourceTableStatsResponse(true));
        mockMvc.perform(request).andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.need_refresh").value(true));
    }

    @Test
    void sourceTableStatsRejectsAnonymousRequest() throws Exception {
        assertRequestDenied(sourceTableStatsRequest(mockSnapshotSourceTableStatsRequest()));
    }

    @Test
    void sourceTableStatsRejectsRegularUserWithInvalidToken() throws Exception {
        SecurityContextHolder.getContext()
                .setAuthentication(new TestingAuthenticationToken("user", null, Constant.IDENTITY_USER));
        assertRequestDenied(sourceTableStatsRequest(mockSnapshotSourceTableStatsRequest())
                .header(BroadcastEventReadyNotifier.BROADCAST_TOKEN_HEADER, "invalid-token"));
    }

    private void assertRequestDenied(MockHttpServletRequestBuilder request) throws Exception {
        mockMvc.perform(request).andExpect(result -> {
            assertTrue(result.getResolvedException() instanceof KylinException);
            assertEquals(PERMISSION_DENIED.toErrorCode().getCodeString(),
                    ((KylinException) result.getResolvedException()).getErrorCodeString());
        });
        Mockito.verifyNoInteractions(snapshotSourceTableStatsService);
    }

    @Test
    void viewMappingAcceptsServiceToken() throws Exception {
        val token = KylinConfig.getInstanceFromEnv().getBroadcastToken();
        assertViewMappingSucceeds(viewMappingRequest(mockSnapshotSourceTableStatsRequest())
                .header(BroadcastEventReadyNotifier.BROADCAST_TOKEN_HEADER, token));
    }

    @Test
    void viewMappingAcceptsGlobalAdmin() throws Exception {
        SecurityContextHolder.getContext()
                .setAuthentication(new TestingAuthenticationToken("admin", null, Constant.ROLE_ADMIN));
        assertViewMappingSucceeds(viewMappingRequest(mockSnapshotSourceTableStatsRequest()));
    }

    @Test
    void viewMappingRejectsAnonymousRequest() throws Exception {
        assertRequestDenied(viewMappingRequest(mockSnapshotSourceTableStatsRequest()));
    }

    @Test
    void viewMappingRejectsRegularUserWithInvalidToken() throws Exception {
        SecurityContextHolder.getContext()
                .setAuthentication(new TestingAuthenticationToken("user", null, Constant.IDENTITY_USER));
        assertRequestDenied(viewMappingRequest(mockSnapshotSourceTableStatsRequest())
                .header(BroadcastEventReadyNotifier.BROADCAST_TOKEN_HEADER, "invalid-token"));
    }

    private MockHttpServletRequestBuilder viewMappingRequest(SnapshotSourceTableStatsRequest request) throws Exception {
        return MockMvcRequestBuilders.post("/api/snapshots/view_mapping")
                .contentType(MediaType.APPLICATION_JSON).content(JsonUtil.writeValueAsString(request))
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V4_PUBLIC_JSON));
    }

    private void assertViewMappingSucceeds(MockHttpServletRequestBuilder request) throws Exception {
        when(snapshotSourceTableStatsService.saveSnapshotViewMapping("default")).thenReturn(true);
        mockMvc.perform(request).andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data").value(true));
        Mockito.verify(snapshotSourceTableStatsService).saveSnapshotViewMapping("default");
    }
}
