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

import static org.apache.kylin.common.constant.HttpConstant.HTTP_VND_APACHE_KYLIN_V2_JSON;

import java.util.Collections;

import org.apache.kylin.junit.annotation.MetadataInfo;
import org.apache.kylin.rest.controller.v2.NQueryMetaController;
import org.apache.kylin.rest.request.MetaRequest;
import org.apache.kylin.rest.service.QueryService;
import org.apache.kylin.rest.util.AclEvaluate;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.MediaType;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@MetadataInfo(onlyProps = true)
class NQueryMetaControllerTest {
    private MockMvc mockMvc;

    @InjectMocks
    private NQueryMetaController queryMetaController = Mockito.spy(new NQueryMetaController());
    @Mock
    private QueryService queryService;
    @Mock
    private AclEvaluate aclEvaluate;

    @BeforeEach
    private void setup() {
        MockitoAnnotations.initMocks(this);
        Mockito.doReturn("default").when(queryMetaController).getProjectNameFromEnv("Default");
        mockMvc = MockMvcBuilders.standaloneSetup(queryMetaController).defaultRequest(MockMvcRequestBuilders.get("/"))
                .build();
    }

    @Test
    void testGetMetadata() throws Exception {
        Mockito.when(queryService.getMetadataAddType("default", "test")).thenReturn(Collections.emptyList());

        mockMvc.perform(MockMvcRequestBuilders.get("/api/tables_and_columns").param("project", "Default")
                .param("cube", "test").accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V2_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.content().string("[]"));

        InOrder inOrder = Mockito.inOrder(aclEvaluate, queryService);
        inOrder.verify(aclEvaluate).checkProjectReadPermission("default");
        inOrder.verify(queryService).getMetadataAddType("default", "test");
    }

    @Test
    void testGetMetadataWhenModelIsNull() throws Exception {
        Mockito.when(queryService.getMetadataAddType("default", null)).thenReturn(Collections.emptyList());

        mockMvc.perform(MockMvcRequestBuilders.get("/api/tables_and_columns").param("project", "Default")
                .accept(MediaType.APPLICATION_JSON)).andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.content().string("[]"));

        Mockito.verify(queryService).getMetadataAddType("default", null);
    }

    @Test
    void testGetMetadataRequiresProjectReadBeforeLookup() {
        Mockito.doThrow(new AccessDeniedException("Project read permission required"))
                .when(aclEvaluate).checkProjectReadPermission("default");

        Assertions.assertThrows(AccessDeniedException.class,
                () -> queryMetaController.getMetadataForDriver(new MetaRequest("Default")));
        Mockito.verifyNoInteractions(queryService);
    }
}
