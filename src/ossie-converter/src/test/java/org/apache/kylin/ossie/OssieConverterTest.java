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

package org.apache.kylin.ossie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kylin.ossie.converter.KylinToOssieExporter;
import org.apache.kylin.ossie.converter.OssieToKylinImporter;
import org.apache.kylin.ossie.io.OssieSchemaValidator;
import org.apache.kylin.ossie.io.OssieYamlCodec;
import org.apache.kylin.ossie.model.KylinModelJson;
import org.apache.kylin.ossie.model.KylinSidecarBinding;
import org.apache.kylin.ossie.model.OssieModel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class OssieConverterTest {

    @Test
    void testExportAndRoundTripRichModelWithSpecialMeasuresAndSidecar() {
        KylinModelJson model = buildRichSampleModel();

        Map<String, KylinModelJson.TableInfo> tables = new LinkedHashMap<>();
        KylinModelJson.TableInfo factInfo = new KylinModelJson.TableInfo();
        factInfo.database = "SALES";
        factInfo.name = "ORDERS";
        factInfo.columns = Arrays.asList(
                tableCol("ORDER_ID", "bigint", "Primary order id"),
                tableCol("CAL_DT", "date", "Order date"),
                tableCol("CUST_ID", "integer", "Customer foreign key"),
                tableCol("AMOUNT", "decimal(18,2)", "Gross order amount"),
                tableCol("CHANNEL", "varchar(64)", "Sales channel"));
        tables.put("SALES.ORDERS", factInfo);

        KylinModelJson.TableInfo dimInfo = new KylinModelJson.TableInfo();
        dimInfo.database = "SALES";
        dimInfo.name = "CUSTOMERS";
        dimInfo.columns = Arrays.asList(
                tableCol("CUST_ID", "integer", "Customer id"),
                tableCol("REGION", "varchar(64)", "Region name"));
        tables.put("SALES.CUSTOMERS", dimInfo);

        KylinModelJson.ComputedColumn cc = new KylinModelJson.ComputedColumn();
        cc.uuid = "cc-uuid-1";
        cc.tableIdentity = "SALES.ORDERS";
        cc.tableAlias = "ORDERS";
        cc.columnName = "CHANNEL_REGION";
        cc.datatype = "varchar";
        cc.expression = "CONCAT(ORDERS.CHANNEL, '-', CUSTOMERS.REGION)";
        cc.comment = "Channel combined with customer region";

        Map<String, KylinModelJson.ComputedColumn> ccs = Collections.singletonMap(cc.uuid, cc);

        // Export
        KylinToOssieExporter.ExportResult exported = new KylinToOssieExporter().export(model, tables, ccs);
        assertFalse(exported.report.hasErrors(), () -> "Unexpected errors: " + exported.report.toSummaryText());
        assertEquals(OssieModel.SPEC_VERSION, exported.ossieModel.version);
        assertEquals(2, exported.ossieModel.datasets.size());
        assertEquals(1, exported.ossieModel.relationships.size());
        assertEquals("ManyToOne", exported.ossieModel.relationships.get(0).cardinality);

        // Cross-dataset CC fell back to KYLIN_CC_SQL dialect
        OssieModel.Dataset ordersDs = exported.ossieModel.datasets.get(0);
        OssieModel.Field ccField = findField(ordersDs, "CHANNEL_REGION");
        assertNotNull(ccField);
        assertNull(ccField.expression.sql);
        assertEquals("KYLIN_CC_SQL", ccField.expression.nonportableDialects.get(0).dialect);

        // Partition date column marked is_time=true
        OssieModel.Field calDt = findField(ordersDs, "CAL_DT");
        assertNotNull(calDt);
        assertEquals("Date", calDt.datatype);
        assertNotNull(calDt.dimension);
        assertTrue(Boolean.TRUE.equals(calDt.dimension.isTime));

        // Colliding measure name 'CHANNEL' promoted to model-scoped metrics[]
        // COUNT_DISTINCT (bitmap) exposes logical datatype=Integer rather than Opaque
        assertNotNull(exported.ossieModel.metrics);
        OssieModel.Metric colliding = findMetric(exported.ossieModel.metrics, "CHANNEL");
        assertNotNull(colliding);
        assertEquals("COUNT(DISTINCT ORDERS.CHANNEL)", colliding.expression.sql);
        assertEquals("Integer", colliding.datatype);
        assertNotNull(colliding.expression.nonportableDialects);

        // Non-portable SUM_LC preserved under KYLIN_MEASURE dialect + sidecar
        OssieModel.Metric sumLc = findMetric(ordersDs.metrics, "ENDING_AMOUNT");
        assertNotNull(sumLc);
        assertNull(sumLc.expression.sql);
        assertEquals("KYLIN_MEASURE", sumLc.expression.nonportableDialects.get(0).dialect);

        // Filter condition preserved in sidecar
        assertEquals("ORDERS.AMOUNT > 0", exported.sidecar.model.filterCondition);
        assertNotNull(exported.sidecar.partition);

        // Full schema validation passes cleanly
        List<String> validationErrors = OssieSchemaValidator.validateModel(exported.ossieModel);
        assertTrue(validationErrors.isEmpty(), () -> "Validation errors: " + validationErrors);

        // Round-trip Import with Sidecar
        OssieToKylinImporter.ImportResult imported = new OssieToKylinImporter()
                .importModel(exported.ossieModel, exported.sidecar, null, "sales_prod");
        KylinModelJson roundTripped = imported.kylinModel;
        assertEquals("sales_prod", roundTripped.project);
        assertEquals("SALES.ORDERS", roundTripped.factTable);
        assertEquals("ORDERS.AMOUNT > 0", roundTripped.filterCondition);
        assertEquals(1, roundTripped.joinTables.size());
        assertEquals("LEFT", roundTripped.joinTables.get(0).join.type);
        assertEquals(1, roundTripped.computedColumns.size());
        assertEquals("cc-uuid-1", roundTripped.computedColumns.get(0).uuid);

        // Exact SUM_LC measure restored losslessly from sidecar
        KylinModelJson.Measure restoredSumLc = findKylinMeasure(roundTripped, "ENDING_AMOUNT");
        assertNotNull(restoredSumLc);
        assertEquals("SUM_LC", restoredSumLc.function.expression);
        assertEquals(100003, restoredSumLc.id);
        assertEquals(2, restoredSumLc.function.parameters.size());

        // Colliding measure restored with original Kylin name & id
        KylinModelJson.Measure restoredChannel = findKylinMeasure(roundTripped, "CHANNEL");
        assertNotNull(restoredChannel);
        assertEquals("COUNT_DISTINCT", restoredChannel.function.expression);
        assertEquals("bitmap", restoredChannel.function.returntype);
        assertEquals(100002, restoredChannel.id);
    }

    @Test
    void testSchemaDiffDetectsBreakingColumnRemoval() {
        KylinModelJson existing = buildRichSampleModel();
        KylinToOssieExporter.ExportResult exported = new KylinToOssieExporter().export(existing);

        // Remove AMOUNT field (referenced by SUM_AMOUNT & ENDING_AMOUNT) and CAL_DT (partition column)
        OssieModel updated = exported.ossieModel;
        updated.datasets.get(0).fields.removeIf(f -> "CAL_DT".equals(f.name) || "AMOUNT".equals(f.name));

        OssieToKylinImporter.ImportResult res = new OssieToKylinImporter()
                .importModel(updated, null, existing, null);

        assertNotNull(res.report.diff);
        assertTrue(res.report.diff.removedColumns.contains("ORDERS.CAL_DT"));
        assertTrue(res.report.diff.removedColumns.contains("ORDERS.AMOUNT"));
        assertFalse(res.report.diff.breakingChanges.isEmpty(),
                "Expected breaking change warnings for removed partition & measure columns");
    }

    @Test
    void testValidatorCatchesDuplicateNamespaceAndInvalidCardinality() {
        OssieModel bad = new OssieModel();
        bad.name = "bad_model";
        OssieModel.Dataset ds = new OssieModel.Dataset();
        ds.name = "orders";
        ds.source = "db.orders";
        OssieModel.Field f = new OssieModel.Field();
        f.name = "rev";
        f.expression = new OssieModel.Expression("rev");
        ds.fields = Collections.singletonList(f);

        OssieModel.Metric m = new OssieModel.Metric();
        m.name = "rev"; // collides with field!
        m.expression = new OssieModel.Expression("SUM(rev)");
        ds.metrics = Collections.singletonList(m);
        bad.datasets = Collections.singletonList(ds);

        OssieModel.Relationship rel = new OssieModel.Relationship();
        rel.name = "r1";
        rel.from = "orders";
        rel.to = "missing_ds";
        rel.fromColumns = Collections.singletonList("id");
        rel.toColumns = Collections.singletonList("id");
        rel.cardinality = "MANY_TO_MANY"; // invalid Ossie enum
        bad.relationships = Collections.singletonList(rel);

        List<String> errs = OssieSchemaValidator.validateModel(bad);
        assertTrue(errs.size() >= 3, () -> "Expected >= 3 validation errors, got: " + errs);
        assertThrows(IllegalArgumentException.class, () -> new OssieToKylinImporter().importModel(bad));
    }

    @Test
    void testYamlCodecAndRoundTripAgainstLocalmetaSample(@TempDir Path tempDir) throws Exception {
        Path sampleModel = Paths.get("../examples/test_case_data/localmeta/metadata/MODEL/5e67c064-46d1-7893-7620-95d27f8cacee.json");
        if (!Files.exists(sampleModel)) {
            sampleModel = Paths.get("src/examples/test_case_data/localmeta/metadata/MODEL/5e67c064-46d1-7893-7620-95d27f8cacee.json");
        }
        assertTrue(Files.exists(sampleModel), "Sample model not found: " + sampleModel.toAbsolutePath());

        KylinModelJson original = OssieYamlCodec.readKylinModel(sampleModel);
        KylinToOssieExporter.ExportResult exported = new KylinToOssieExporter().export(original);
        assertFalse(exported.report.hasErrors(), () -> exported.report.toSummaryText());

        Path ossieOut = tempDir.resolve("model1.ossie.yaml");
        Path sidecarOut = tempDir.resolve("model1.kylin.yaml");
        OssieYamlCodec.writeOssie(exported.ossieModel, ossieOut);
        OssieYamlCodec.writeSidecar(exported.sidecar, sidecarOut);

        List<String> validationErrors = OssieSchemaValidator.validateMap(OssieYamlCodec.readAsMap(ossieOut));
        assertTrue(validationErrors.isEmpty(), () -> "Validation errors: " + validationErrors);

        // Verify non-DIMENSION columns are marked extended_metadata.hidden=true,
        // while DIMENSION columns remain visible, and COUNT_DISTINCT bitmap uses Integer datatype
        OssieModel.Dataset lineorder = exported.ossieModel.datasets.get(0);
        OssieModel.Field dimField = findField(lineorder, "LO_ORDERKEY");
        OssieModel.Field hiddenField = findField(lineorder, "LO_PARTKEY");
        assertNotNull(dimField);
        assertNull(dimField.extendedMetadata);
        assertNotNull(hiddenField);
        assertNotNull(hiddenField.extendedMetadata);
        assertTrue(Boolean.TRUE.equals(hiddenField.extendedMetadata.hidden));
        assertEquals("Integer", findMetric(exported.ossieModel.metrics, "LO_SHIPMODE").datatype);

        // Verify Sidecar YAML ordering and compact empty collections
        String sidecarYaml = OssieYamlCodec.toSidecarYaml(exported.sidecar);
        int idxSidecarVersion = sidecarYaml.indexOf("sidecar_version:");
        int idxOssieModel = sidecarYaml.indexOf("ossie_model:");
        int idxProject = sidecarYaml.indexOf("project:");
        assertTrue(idxSidecarVersion >= 0 && idxSidecarVersion < idxOssieModel && idxOssieModel < idxProject,
                () -> "Expected sidecar_version -> ossie_model -> project ordering:\n" + sidecarYaml);
        assertFalse(sidecarYaml.contains("[\n"), () -> "Expected compact empty lists in sidecar YAML:\n" + sidecarYaml);
        assertFalse(sidecarYaml.contains("{\n"), () -> "Expected compact empty maps in sidecar YAML:\n" + sidecarYaml);

        // Verify both file and in-memory YAML string parsing round-trip cleanly
        OssieModel parsedOssie = OssieYamlCodec.parseOssie(OssieYamlCodec.toOssieYaml(exported.ossieModel));
        KylinSidecarBinding parsedSidecar = OssieYamlCodec.parseSidecar(sidecarYaml);
        OssieToKylinImporter.ImportResult imported = new OssieToKylinImporter()
                .importModel(parsedOssie, parsedSidecar, original, null);

        // Also verify importing without sidecar respects hidden -> non-DIMENSION
        OssieToKylinImporter.ImportResult importedNoSidecar = new OssieToKylinImporter()
                .importModel(parsedOssie, null, null, null);
        assertEquals("DIMENSION", importedNoSidecar.kylinModel.allNamedColumns.get(0).status);
        assertNull(importedNoSidecar.kylinModel.allNamedColumns.get(1).status);

        assertEquals("model1", imported.kylinModel.alias);
        assertEquals("SSB.LINEORDER", imported.kylinModel.factTable);
        assertEquals(3, imported.kylinModel.allMeasures.size());
        assertNotNull(imported.report.diff);
        assertTrue(imported.report.diff.addedColumns.isEmpty());
        assertTrue(imported.report.diff.removedColumns.isEmpty());
        assertTrue(imported.report.diff.modifiedMeasures.isEmpty());
    }

    private KylinModelJson buildRichSampleModel() {
        KylinModelJson m = new KylinModelJson();
        m.uuid = "model-uuid-rich";
        m.project = "sales_proj";
        m.alias = "sales_orders_model";
        m.description = "Core sales orders analytics model";
        m.factTable = "SALES.ORDERS";
        m.filterCondition = "ORDERS.AMOUNT > 0";

        Map<String, Object> part = new LinkedHashMap<>();
        part.put("partition_date_column", "ORDERS.CAL_DT");
        part.put("partition_date_format", "yyyy-MM-dd");
        part.put("partition_type", "APPEND");
        m.partitionDesc = part;

        KylinModelJson.JoinTable jt = new KylinModelJson.JoinTable();
        jt.table = "SALES.CUSTOMERS";
        jt.alias = "CUSTOMERS";
        jt.kind = "LOOKUP";
        jt.joinRelationType = "MANY_TO_ONE";
        jt.join = new KylinModelJson.JoinSpec();
        jt.join.type = "LEFT";
        jt.join.foreignKey = Collections.singletonList("ORDERS.CUST_ID");
        jt.join.primaryKey = Collections.singletonList("CUSTOMERS.CUST_ID");
        m.joinTables.add(jt);

        m.allNamedColumns = Arrays.asList(
                namedCol(0, "ORDER_ID", "ORDERS.ORDER_ID"),
                namedCol(1, "CAL_DT", "ORDERS.CAL_DT"),
                namedCol(2, "CUST_ID", "ORDERS.CUST_ID"),
                namedCol(3, "AMOUNT", "ORDERS.AMOUNT"),
                namedCol(4, "CHANNEL", "ORDERS.CHANNEL"),
                namedCol(5, "CHANNEL_REGION", "ORDERS.CHANNEL_REGION"),
                namedCol(6, "CUST_PK", "CUSTOMERS.CUST_ID"),
                namedCol(7, "REGION", "CUSTOMERS.REGION"));

        m.computedColumnUuids.add("cc-uuid-1");

        m.allMeasures = Arrays.asList(
                measure(100000, "COUNT_ALL", "COUNT", "bigint",
                        new KylinModelJson.ParameterSpec("constant", "1")),
                measure(100001, "SUM_AMOUNT", "SUM", "decimal(38,2)",
                        new KylinModelJson.ParameterSpec("column", "ORDERS.AMOUNT")),
                measure(100002, "CHANNEL", "COUNT_DISTINCT", "bitmap",
                        new KylinModelJson.ParameterSpec("column", "ORDERS.CHANNEL")),
                measure(100003, "ENDING_AMOUNT", "SUM_LC", "decimal(38,2)",
                        new KylinModelJson.ParameterSpec("column", "ORDERS.AMOUNT"),
                        new KylinModelJson.ParameterSpec("column", "ORDERS.CAL_DT")));
        return m;
    }

    private static KylinModelJson.TableColumn tableCol(String name, String type, String comment) {
        KylinModelJson.TableColumn c = new KylinModelJson.TableColumn();
        c.name = name;
        c.datatype = type;
        c.comment = comment;
        return c;
    }

    private static KylinModelJson.NamedColumn namedCol(int id, String name, String col) {
        KylinModelJson.NamedColumn nc = new KylinModelJson.NamedColumn();
        nc.id = id;
        nc.name = name;
        nc.column = col;
        nc.status = "DIMENSION";
        return nc;
    }

    private static KylinModelJson.Measure measure(
            int id, String name, String expr, String retType, KylinModelJson.ParameterSpec... params) {
        KylinModelJson.Measure m = new KylinModelJson.Measure();
        m.id = id;
        m.name = name;
        m.type = "NORMAL";
        m.function = new KylinModelJson.FunctionSpec();
        m.function.expression = expr;
        m.function.returntype = retType;
        m.function.parameters = Arrays.asList(params);
        return m;
    }

    private static OssieModel.Field findField(OssieModel.Dataset ds, String name) {
        for (OssieModel.Field f : ds.fields) {
            if (name.equals(f.name)) {
                return f;
            }
        }
        return null;
    }

    private static OssieModel.Metric findMetric(List<OssieModel.Metric> metrics, String name) {
        for (OssieModel.Metric m : metrics) {
            if (name.equals(m.name)) {
                return m;
            }
        }
        return null;
    }

    private static KylinModelJson.Measure findKylinMeasure(KylinModelJson model, String name) {
        for (KylinModelJson.Measure m : model.allMeasures) {
            if (name.equals(m.name)) {
                return m;
            }
        }
        return null;
    }
}
