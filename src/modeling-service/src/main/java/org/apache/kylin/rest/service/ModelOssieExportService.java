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

import static org.apache.kylin.common.exception.code.ErrorCodeServer.MODEL_ID_NOT_EXIST;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import javax.servlet.http.HttpServletResponse;

import org.apache.commons.lang3.StringUtils;
import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.common.exception.ServerErrorCode;
import org.apache.kylin.common.util.JsonUtil;
import org.apache.kylin.metadata.model.ColumnDesc;
import org.apache.kylin.metadata.model.ComputedColumnDesc;
import org.apache.kylin.metadata.model.JoinTableDesc;
import org.apache.kylin.metadata.model.NDataModel;
import org.apache.kylin.metadata.model.NDataModelManager;
import org.apache.kylin.metadata.model.NTableMetadataManager;
import org.apache.kylin.metadata.model.TableDesc;
import org.apache.kylin.ossie.converter.KylinToOssieExporter;
import org.apache.kylin.ossie.converter.OssieToKylinImporter;
import org.apache.kylin.ossie.io.OssieSchemaValidator;
import org.apache.kylin.ossie.io.OssieYamlCodec;
import org.apache.kylin.ossie.model.KylinModelJson;
import org.apache.kylin.ossie.model.KylinSidecarBinding;
import org.apache.kylin.ossie.model.OssieModel;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Exports a Kylin 5 model as an Apache Ossie (0.3.0.dev0) semantic model
 * along with its Kylin Sidecar Binding YAML and conversion report.
 */
@Slf4j
@Component("modelOssieExportService")
public class ModelOssieExportService extends AbstractModelService {

    public void exportOssie(String project, String modelId, String format, HttpServletResponse response)
            throws IOException {
        aclEvaluate.checkProjectReadPermission(project);
        NDataModelManager modelManager = getManager(NDataModelManager.class, project);
        NDataModel dataModel = modelManager.getDataModelDesc(modelId);
        if (dataModel == null) {
            throw new KylinException(MODEL_ID_NOT_EXIST, modelId);
        }
        if (dataModel.isBroken()) {
            throw new KylinException(ServerErrorCode.FAILED_DOWNLOAD_FILE,
                    String.format(Locale.ROOT, "Broken model cannot be exported as Ossie. Model: [%s].",
                            dataModel.getAlias()));
        }

        KylinToOssieExporter.ExportResult result = convertModel(project, dataModel);
        String safeAlias = sanitizeFileName(
                StringUtils.isNotBlank(dataModel.getAlias()) ? dataModel.getAlias() : dataModel.getUuid());
        String timestamp = new SimpleDateFormat("yyyyMMddHHmmss", Locale.getDefault(Locale.Category.FORMAT))
                .format(new Date());

        if ("yaml".equalsIgnoreCase(format) || "ossie".equalsIgnoreCase(format)) {
            response.setContentType("application/x-yaml; charset=UTF-8");
            response.setHeader("Content-Disposition",
                    String.format(Locale.ROOT, "attachment; filename=\"%s.ossie.yaml\"", safeAlias));
            byte[] yamlBytes = OssieYamlCodec.toOssieYaml(result.ossieModel).getBytes(StandardCharsets.UTF_8);
            response.getOutputStream().write(yamlBytes);
            response.getOutputStream().flush();
            return;
        }

        String zipName = String.format(Locale.ROOT, "%s_%s_%s_ossie.zip",
                sanitizeFileName(project), safeAlias, timestamp);
        response.setContentType("application/zip");
        response.setHeader("Content-Disposition",
                String.format(Locale.ROOT, "attachment; filename=\"%s\"", zipName));

        try (ZipOutputStream zos = new ZipOutputStream(response.getOutputStream(), StandardCharsets.UTF_8)) {
            writeZipEntry(zos, safeAlias + ".ossie.yaml", OssieYamlCodec.toOssieYaml(result.ossieModel));
            writeZipEntry(zos, safeAlias + ".kylin.yaml", OssieYamlCodec.toSidecarYaml(result.sidecar));
            writeZipEntry(zos, safeAlias + ".export-report.json", OssieYamlCodec.toReportJson(result.report));
            zos.finish();
        }
        response.getOutputStream().flush();
    }

    public Map<String, Object> validateOssie(String ossieContent) throws IOException {
        Map<String, Object> parsed = OssieYamlCodec.parseAsMap(ossieContent, false);
        java.util.List<String> errors = OssieSchemaValidator.validateMap(parsed);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("valid", errors.isEmpty());
        result.put("spec_version", OssieModel.SPEC_VERSION);
        result.put("errors", errors);
        return result;
    }

    public Map<String, Object> previewImportOssie(String project, String ossieYaml, String sidecarYaml)
            throws IOException {
        aclEvaluate.checkProjectReadPermission(project);
        OssieModel ossie = OssieYamlCodec.parseOssie(ossieYaml);
        KylinSidecarBinding sidecar = StringUtils.isNotBlank(sidecarYaml)
                ? OssieYamlCodec.parseSidecar(sidecarYaml) : null;

        KylinModelJson existingJson = null;
        if (StringUtils.isNotBlank(ossie.name)) {
            NDataModelManager modelManager = getManager(NDataModelManager.class, project);
            NDataModel existing = modelManager.getDataModelDescByAlias(ossie.name);
            if (existing != null) {
                existingJson = OssieYamlCodec.jsonMapper()
                        .readValue(JsonUtil.writeValueAsString(existing), KylinModelJson.class);
            }
        }

        OssieToKylinImporter.ImportResult imported = new OssieToKylinImporter()
                .importModel(ossie, sidecar, existingJson, project);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("kylin_model", imported.kylinModel);
        response.put("report", imported.report);
        response.put("exists_in_project", existingJson != null);
        return response;
    }

    public KylinToOssieExporter.ExportResult convertModel(String project, NDataModel dataModel) throws IOException {
        String rawJson = JsonUtil.writeValueAsString(dataModel);
        KylinModelJson modelJson = OssieYamlCodec.jsonMapper().readValue(rawJson, KylinModelJson.class);
        if (StringUtils.isBlank(modelJson.project)) {
            modelJson.project = project;
        }

        NTableMetadataManager tableManager = getManager(NTableMetadataManager.class, project);
        Map<String, KylinModelJson.TableInfo> tables = new LinkedHashMap<>();
        addTableInfo(tables, tableManager, dataModel.getRootFactTableName());
        if (dataModel.getJoinTables() != null) {
            for (JoinTableDesc jt : dataModel.getJoinTables()) {
                if (jt != null) {
                    addTableInfo(tables, tableManager, jt.getTable());
                }
            }
        }

        Map<String, KylinModelJson.ComputedColumn> ccs = new HashMap<>();
        if (dataModel.getComputedColumnDescs() != null) {
            for (ComputedColumnDesc ccDesc : dataModel.getComputedColumnDescs()) {
                if (ccDesc == null || StringUtils.isBlank(ccDesc.getColumnName())) {
                    continue;
                }
                KylinModelJson.ComputedColumn cc = new KylinModelJson.ComputedColumn();
                cc.uuid = ccDesc.getUuid();
                cc.project = project;
                cc.tableIdentity = ccDesc.getTableIdentity();
                cc.tableAlias = ccDesc.getTableAlias();
                cc.columnName = ccDesc.getColumnName();
                cc.expression = ccDesc.getExpression();
                cc.innerExpression = ccDesc.getInnerExpression();
                cc.datatype = ccDesc.getDatatype();
                cc.comment = ccDesc.getComment();
                if (StringUtils.isNotBlank(cc.uuid)) {
                    ccs.put(cc.uuid, cc);
                }
                modelJson.computedColumns.add(cc);
            }
        }

        return new KylinToOssieExporter().export(modelJson, tables, ccs);
    }

    private void addTableInfo(Map<String, KylinModelJson.TableInfo> tables,
            NTableMetadataManager tableManager, String identity) {
        if (StringUtils.isBlank(identity)) {
            return;
        }
        TableDesc td = tableManager.getTableDesc(identity);
        if (td == null) {
            return;
        }
        KylinModelJson.TableInfo info = new KylinModelJson.TableInfo();
        info.database = td.getDatabase();
        info.name = td.getName();
        if (td.getColumns() != null) {
            for (ColumnDesc col : td.getColumns()) {
                KylinModelJson.TableColumn tc = new KylinModelJson.TableColumn();
                tc.id = col.getId();
                tc.name = col.getName();
                tc.datatype = col.getDatatype();
                tc.comment = col.getComment();
                tc.caseSensitiveName = col.getCaseSensitiveName();
                info.columns.add(tc);
            }
        }
        tables.put(identity.toUpperCase(Locale.ROOT), info);
        if (StringUtils.isNotBlank(td.getName())) {
            tables.putIfAbsent(td.getName().toUpperCase(Locale.ROOT), info);
        }
    }

    private void writeZipEntry(ZipOutputStream zos, String name, String content) throws IOException {
        ZipEntry entry = new ZipEntry(name);
        zos.putNextEntry(entry);
        zos.write(content.getBytes(StandardCharsets.UTF_8));
        zos.closeEntry();
    }

    private static String sanitizeFileName(String name) {
        return name.replaceAll("[^A-Za-z0-9._-]", "_");
    }
}
