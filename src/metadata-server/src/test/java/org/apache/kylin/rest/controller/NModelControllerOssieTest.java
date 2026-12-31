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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import javax.servlet.http.HttpServletResponse;

import org.apache.kylin.common.util.NLocalFileMetadataTestCase;
import org.apache.kylin.rest.service.ModelOssieExportService;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

public class NModelControllerOssieTest extends NLocalFileMetadataTestCase {

    private MockMvc mockMvc;

    @Mock
    private ModelOssieExportService ossieExportService;

    private NModelController controller;

    @Before
    public void setUp() {
        createTestMetadata();
        MockitoAnnotations.openMocks(this);
        controller = Mockito.spy(new NModelController());
        ReflectionTestUtils.setField(controller, "ossieExportService", ossieExportService);
        doReturn("demo").when(controller).checkProjectName("demo");
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @After
    public void tearDown() {
        cleanupTestMetadata();
    }

    @Test
    public void testExportModelOssieEndpoint() throws Exception {
        mockMvc.perform(MockMvcRequestBuilders.get("/api/models/m-123/export_ossie")
                        .param("project", "demo")
                        .param("format", "zip")
                        .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk());

        verify(ossieExportService).exportOssie(eq("demo"), eq("m-123"), eq("zip"), any(HttpServletResponse.class));
    }

    @Test
    public void testValidateOssieEndpoint() throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("valid", true);
        result.put("errors", Collections.emptyList());
        when(ossieExportService.validateOssie("version: 0.3.0.dev0\n")).thenReturn(result);

        mockMvc.perform(MockMvcRequestBuilders.post("/api/models/validate_ossie")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("version: 0.3.0.dev0\n")
                        .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.valid").value(true));
    }

    @Test
    public void testPreviewImportOssieEndpoint() throws Exception {
        Map<String, Object> preview = new LinkedHashMap<>();
        preview.put("exists_in_project", false);
        when(ossieExportService.previewImportOssie("demo", "version: 0.3.0.dev0", null)).thenReturn(preview);

        mockMvc.perform(MockMvcRequestBuilders.post("/api/models/preview_import_ossie")
                        .param("project", "demo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ossie_yaml\":\"version: 0.3.0.dev0\"}")
                        .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.exists_in_project").value(false));
    }
}
