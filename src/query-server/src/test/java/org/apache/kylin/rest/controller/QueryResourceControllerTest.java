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

import static org.apache.kylin.common.constant.HttpConstant.HTTP_VND_APACHE_KYLIN_JSON;

import org.apache.kylin.common.util.JsonUtil;
import org.apache.kylin.rest.service.QueryResourceService;
import org.apache.kylin.rest.util.AclEvaluate;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.MediaType;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

public class QueryResourceControllerTest {

    private MockMvc mockMvc;

    @InjectMocks
    private QueryResourceController queryResourceController = Mockito.spy(new QueryResourceController());
    @Mock
    private QueryResourceService queryResourceService;
    @Mock
    private AclEvaluate aclEvaluate;

    @Before
    public void setup() {
        MockitoAnnotations.initMocks(this);
        mockMvc = MockMvcBuilders.standaloneSetup(queryResourceController)
                .defaultRequest(MockMvcRequestBuilders.get("/")).build();
    }

    @Test
    public void testAdjustQueryResource() throws Exception {
        QueryResourceService.QueryResource queryResource = new QueryResourceService.QueryResource();
        queryResource.setCores(1);
        Mockito.when(queryResourceService.isAvailable()).thenReturn(true);
        Mockito.when(queryResourceService.adjustQueryResource(queryResource)).thenReturn(queryResource);
        mockMvc.perform(MockMvcRequestBuilders.put("/api/resource/query/adjust").contentType(MediaType.APPLICATION_JSON)
                .content(JsonUtil.writeValueAsString(queryResource))
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.cores").value(queryResource.getCores()));

        InOrder inOrder = Mockito.inOrder(aclEvaluate, queryResourceService);
        inOrder.verify(aclEvaluate).checkIsGlobalAdmin();
        inOrder.verify(queryResourceService).isAvailable();
        inOrder.verify(queryResourceService).adjustQueryResource(queryResource);
    }

    @Test
    public void testAdjustQueryResourceRequiresGlobalAdmin() {
        Mockito.doThrow(new AccessDeniedException("System administrator required"))
                .when(aclEvaluate).checkIsGlobalAdmin();

        Assert.assertThrows(AccessDeniedException.class,
                () -> queryResourceController.adjustQueryResource(new QueryResourceService.QueryResource()));
        Mockito.verifyNoInteractions(queryResourceService);
    }

    @Test
    public void testGetQueueNames() throws Exception {
        mockMvc.perform(MockMvcRequestBuilders.get("/api/resource/query/queueNames")
                .contentType(MediaType.APPLICATION_JSON).accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk());
        Mockito.verify(queryResourceController).getQueueNames();
        Mockito.when(queryResourceService.isAvailable()).thenReturn(true);
        Mockito.when(queryResourceService.getQueueName()).thenReturn("test-queue");
        Assert.assertEquals(1, queryResourceController.getQueueNames().size());
    }
}
