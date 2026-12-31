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

package org.apache.kylin.rest.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import javax.servlet.ServletOutputStream;
import javax.servlet.WriteListener;
import javax.servlet.http.HttpServletResponse;

import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.metadata.model.ColumnDesc;
import org.apache.kylin.metadata.model.FunctionDesc;
import org.apache.kylin.metadata.model.NDataModel;
import org.apache.kylin.metadata.model.NDataModelManager;
import org.apache.kylin.metadata.model.NTableMetadataManager;
import org.apache.kylin.metadata.model.ParameterDesc;
import org.apache.kylin.metadata.model.TableDesc;
import org.apache.kylin.ossie.model.ConversionReport;
import org.apache.kylin.ossie.model.OssieModel;
import org.apache.kylin.rest.util.AclEvaluate;
import org.junit.Before;
import org.junit.Test;
import org.springframework.test.util.ReflectionTestUtils;

public class ModelOssieExportServiceTest {

    private NDataModelManager modelManager;
    private NTableMetadataManager tableManager;
    private AclEvaluate aclEvaluate;
    private ModelOssieExportService service;

    @Before
    public void setUp() {
        modelManager = mock(NDataModelManager.class);
        tableManager = mock(NTableMetadataManager.class);
        aclEvaluate = mock(AclEvaluate.class);
        doNothing().when(aclEvaluate).checkProjectReadPermission("demo");

        service = new ModelOssieExportService() {
            @Override
            @SuppressWarnings("unchecked")
            public <T> T getManager(Class<T> clz, String project) {
                if (clz == NDataModelManager.class) {
                    return (T) modelManager;
                }
                if (clz == NTableMetadataManager.class) {
                    return (T) tableManager;
                }
                throw new IllegalArgumentException("Unexpected manager: " + clz);
            }
        };
        ReflectionTestUtils.setField(service, "aclEvaluate", aclEvaluate);
    }

    @Test
    public void testExportZipAndYamlAndPreviewImport() throws Exception {
        NDataModel model = buildSampleModel();
        when(modelManager.getDataModelDesc("m-uuid")).thenReturn(model);
        when(modelManager.getDataModelDescByAlias("sales_model")).thenReturn(model);

        TableDesc td = new TableDesc();
        td.setDatabase("SALES");
        td.setName("ORDERS");
        ColumnDesc c1 = new ColumnDesc();
        c1.setId("1");
        c1.setName("ORDER_ID");
        c1.setDatatype("bigint");
        ColumnDesc c2 = new ColumnDesc();
        c2.setId("2");
        c2.setName("AMOUNT");
        c2.setDatatype("decimal(18,2)");
        td.setColumns(new ColumnDesc[] { c1, c2 });
        when(tableManager.getTableDesc("SALES.ORDERS")).thenReturn(td);

        // 1. Export ZIP bundle
        ByteArrayOutputStream zipOut = new ByteArrayOutputStream();
        HttpServletResponse zipResp = mockResponse(zipOut);
        service.exportOssie("demo", "m-uuid", "zip", zipResp);
        verify(zipResp).setContentType("application/zip");

        Map<String, String> entries = readZipEntries(zipOut.toByteArray());
        assertTrue(entries.containsKey("sales_model.ossie.yaml"));
        assertTrue(entries.containsKey("sales_model.kylin.yaml"));
        assertTrue(entries.containsKey("sales_model.export-report.json"));

        // 2. Validate exported Ossie YAML
        String ossieYaml = entries.get("sales_model.ossie.yaml");
        String sidecarYaml = entries.get("sales_model.kylin.yaml");
        Map<String, Object> validation = service.validateOssie(ossieYaml);
        assertEquals(Boolean.TRUE, validation.get("valid"));
        assertEquals(OssieModel.SPEC_VERSION, validation.get("spec_version"));
        assertTrue(((List<?>) validation.get("errors")).isEmpty());

        // 3. Export raw YAML format
        ByteArrayOutputStream yamlOut = new ByteArrayOutputStream();
        HttpServletResponse yamlResp = mockResponse(yamlOut);
        service.exportOssie("demo", "m-uuid", "yaml", yamlResp);
        verify(yamlResp).setContentType("application/x-yaml; charset=UTF-8");
        assertTrue(new String(yamlOut.toByteArray(), StandardCharsets.UTF_8).contains("name: sales_model"));

        // 4. Preview import against existing model -> zero diff
        Map<String, Object> preview = service.previewImportOssie("demo", ossieYaml, sidecarYaml);
        assertEquals(Boolean.TRUE, preview.get("exists_in_project"));
        ConversionReport report = (ConversionReport) preview.get("report");
        assertNotNull(report.diff);
        assertTrue(report.diff.addedColumns.isEmpty());
        assertTrue(report.diff.removedColumns.isEmpty());
        assertTrue(report.diff.modifiedMeasures.isEmpty());
    }

    @Test(expected = KylinException.class)
    public void testExportRejectsBrokenModel() throws Exception {
        NDataModel broken = buildSampleModel();
        broken.setBroken(true);
        when(modelManager.getDataModelDesc("m-broken")).thenReturn(broken);

        HttpServletResponse resp = mockResponse(new ByteArrayOutputStream());
        service.exportOssie("demo", "m-broken", "zip", resp);
    }

    @Test
    public void testValidateRejectsInvalidOssie() throws Exception {
        Map<String, Object> res = service.validateOssie("version: '0.1.0'\nname: bad\ndatasets: []\n");
        assertFalse((Boolean) res.get("valid"));
        assertFalse(((List<?>) res.get("errors")).isEmpty());
    }

    private NDataModel buildSampleModel() {
        NDataModel m = new NDataModel();
        m.setUuid("m-uuid");
        m.setAlias("sales_model");
        m.setProject("demo");
        m.setRootFactTableName("SALES.ORDERS");

        NDataModel.NamedColumn col1 = new NDataModel.NamedColumn();
        col1.setId(0);
        col1.setName("ORDER_ID");
        col1.setAliasDotColumn("ORDERS.ORDER_ID");
        col1.setStatus(NDataModel.ColumnStatus.DIMENSION);

        NDataModel.NamedColumn col2 = new NDataModel.NamedColumn();
        col2.setId(1);
        col2.setName("AMOUNT");
        col2.setAliasDotColumn("ORDERS.AMOUNT");
        col2.setStatus(NDataModel.ColumnStatus.DIMENSION);
        m.setAllNamedColumns(java.util.Arrays.asList(col1, col2));

        NDataModel.Measure countAll = new NDataModel.Measure();
        countAll.setId(100000);
        countAll.setName("COUNT_ALL");
        FunctionDesc fn = new FunctionDesc();
        fn.setExpression("COUNT");
        fn.setReturnType("bigint");
        ParameterDesc param = new ParameterDesc();
        param.setType("constant");
        param.setValue("1");
        fn.setParameters(Collections.singletonList(param));
        countAll.setFunction(fn);
        m.setAllMeasures(Collections.singletonList(countAll));
        return m;
    }

    private HttpServletResponse mockResponse(final ByteArrayOutputStream baos) throws IOException {
        HttpServletResponse resp = mock(HttpServletResponse.class);
        when(resp.getOutputStream()).thenReturn(new ServletOutputStream() {
            @Override
            public boolean isReady() {
                return true;
            }

            @Override
            public void setWriteListener(WriteListener writeListener) {
                // no-op
            }

            @Override
            public void write(int b) {
                baos.write(b);
            }
        });
        return resp;
    }

    private Map<String, String> readZipEntries(byte[] bytes) throws IOException {
        Map<String, String> entries = new LinkedHashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(bytes), StandardCharsets.UTF_8)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buf = new byte[1024];
                int len;
                while ((len = zis.read(buf)) > 0) {
                    out.write(buf, 0, len);
                }
                entries.put(entry.getName(), new String(out.toByteArray(), StandardCharsets.UTF_8));
                zis.closeEntry();
            }
        }
        return entries;
    }
}
