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

package org.apache.kylin.ossie.converter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.kylin.ossie.io.OssieSchemaValidator;
import org.apache.kylin.ossie.model.ConversionReport;
import org.apache.kylin.ossie.model.KylinModelJson;
import org.apache.kylin.ossie.model.KylinSidecarBinding;
import org.apache.kylin.ossie.model.OssieModel;

/**
 * Exports an Apache Kylin 5 NDataModel JSON (plus optional TABLE_INFO and COMPUTE_COLUMN metadata)
 * into a portable Apache Ossie (0.3.0.dev0) semantic model and a Kylin Sidecar Binding YAML.
 */
public class KylinToOssieExporter {

    private static final Set<String> PORTABLE_AGGS = new HashSet<>(Arrays.asList(
            "COUNT", "SUM", "MIN", "MAX", "AVG"));

    private static final Pattern QUALIFIED_COL_PATTERN = Pattern.compile(
            "\\b([A-Za-z_][A-Za-z0-9_]*)\\.([A-Za-z_][A-Za-z0-9_]*)\\b");

    public static class ExportResult {
        public final OssieModel ossieModel;
        public final KylinSidecarBinding sidecar;
        public final ConversionReport report;

        public ExportResult(OssieModel ossieModel, KylinSidecarBinding sidecar, ConversionReport report) {
            this.ossieModel = ossieModel;
            this.sidecar = sidecar;
            this.report = report;
        }
    }

    public ExportResult export(KylinModelJson kylin) {
        return export(kylin, Collections.<String, KylinModelJson.TableInfo>emptyMap(),
                Collections.<String, KylinModelJson.ComputedColumn>emptyMap());
    }

    public ExportResult export(
            KylinModelJson kylin,
            Map<String, KylinModelJson.TableInfo> tableInfoByFullName,
            Map<String, KylinModelJson.ComputedColumn> computedColumnsByUuid) {

        ConversionReport report = new ConversionReport();
        report.direction = "KYLIN_TO_OSSIE";

        String modelName = nonBlank(kylin.alias) ? kylin.alias : kylin.uuid;
        if (!nonBlank(modelName)) {
            modelName = "unnamed_kylin_model";
            report.warn("MISSING_MODEL_NAME", "$.name", "Model alias and uuid are empty; defaulted to '" + modelName + "'");
        }
        report.modelName = modelName;

        OssieModel ossie = new OssieModel();
        ossie.version = OssieModel.SPEC_VERSION;
        ossie.name = modelName;
        if (nonBlank(kylin.description)) {
            ossie.description = kylin.description;
            OssieModel.AIContext ai = new OssieModel.AIContext();
            ai.instructions = kylin.description;
            ossie.aiContext = ai;
        }

        KylinSidecarBinding sidecar = initSidecar(kylin, modelName);

        if (nonBlank(kylin.filterCondition)) {
            report.warn("MODEL_FILTER_CONDITION", "$.filter_condition",
                    "Model-level filter_condition '" + kylin.filterCondition
                            + "' has no direct equivalent in Ossie core spec; preserved in sidecar binding.");
        }

        // 1. Register datasets (fact + join tables)
        Map<String, OssieModel.Dataset> datasetsByAlias = new LinkedHashMap<>();
        Map<String, String> tableIdentityByAlias = new LinkedHashMap<>();

        String factTable = kylin.factTable;
        String factAlias = nonBlank(kylin.factTableAlias) ? kylin.factTableAlias : lastIdentifier(factTable);
        OssieModel.Dataset factDs = createDataset(factAlias, factTable);
        datasetsByAlias.put(factAlias, factDs);
        tableIdentityByAlias.put(factAlias, factTable);
        sidecar.datasets.add(datasetBinding(factAlias, factTable, "fact"));

        if (kylin.joinTables != null) {
            for (KylinModelJson.JoinTable jt : kylin.joinTables) {
                String jtAlias = nonBlank(jt.alias) ? jt.alias : lastIdentifier(jt.table);
                if (!datasetsByAlias.containsKey(jtAlias)) {
                    datasetsByAlias.put(jtAlias, createDataset(jtAlias, jt.table));
                    tableIdentityByAlias.put(jtAlias, jt.table);
                    sidecar.datasets.add(datasetBinding(jtAlias, jt.table,
                            nonBlank(jt.kind) ? jt.kind.toLowerCase(Locale.ROOT) : "lookup"));
                }
            }
        }

        // Partition date column (to mark dimension.is_time=true even for int/string date keys)
        String partitionDateCol = extractPartitionDateColumn(kylin.partitionDesc);

        // 2. Collect computed columns (both inline and normalized Kylin 5 UUID-referenced)
        Map<String, KylinModelJson.ComputedColumn> ccByQualifiedName = resolveComputedColumns(
                kylin, computedColumnsByUuid, report);

        // Track field names per dataset for namespace collision checks
        Map<String, Set<String>> datasetMemberNames = new HashMap<>();
        for (String alias : datasetsByAlias.keySet()) {
            datasetMemberNames.put(alias, new LinkedHashSet<String>());
        }

        // 3. Populate fields from all_named_columns
        if (kylin.allNamedColumns != null) {
            for (KylinModelJson.NamedColumn nc : kylin.allNamedColumns) {
                if (nc == null || Boolean.TRUE.equals(nc.tomb) || "TOMB".equalsIgnoreCase(nc.status)) {
                    continue;
                }
                if (!nonBlank(nc.column)) {
                    continue;
                }
                String[] parts = splitQualified(nc.column, factAlias);
                String dsAlias = parts[0];
                String rawCol = parts[1];
                OssieModel.Dataset ds = datasetsByAlias.get(dsAlias);
                if (ds == null) {
                    report.warn("UNKNOWN_COLUMN_DATASET", "all_named_columns[" + nc.name + "]",
                            "Dataset alias '" + dsAlias + "' not found; skipping column '" + nc.column + "'");
                    continue;
                }

                String fieldName = nonBlank(nc.name) ? nc.name : rawCol;
                Set<String> members = datasetMemberNames.get(dsAlias);
                if (!members.add(fieldName)) {
                    report.warn("DUPLICATE_FIELD_NAME", dsAlias + "." + fieldName,
                            "Duplicate field name '" + fieldName + "' in dataset '" + dsAlias + "'; skipped.");
                    continue;
                }

                KylinModelJson.ComputedColumn cc = ccByQualifiedName.get(upper(dsAlias + "." + rawCol));
                OssieModel.Field field = new OssieModel.Field();
                field.name = fieldName;

                String physicalType = null;
                if (cc != null) {
                    physicalType = cc.datatype;
                    OssieModel.Expression expr = new OssieModel.Expression();
                    Set<String> refs = extractReferencedDatasets(cc.expression, datasetsByAlias.keySet());
                    if (refs.size() > 1 || (refs.size() == 1 && !refs.contains(dsAlias))) {
                        expr.addDialect(OssieModel.DIALECT_KYLIN_CC, cc.expression);
                        report.dialectFallbackCount++;
                        report.warn("CROSS_DATASET_CC", dsAlias + "." + fieldName,
                                "Computed column references multiple/other datasets " + refs
                                        + "; stored under nonportable_dialects[" + OssieModel.DIALECT_KYLIN_CC + "].");
                    } else {
                        expr.sql = stripDatasetQualifier(cc.expression, dsAlias);
                    }
                    field.expression = expr;
                    if (nonBlank(cc.comment)) {
                        field.description = cc.comment;
                    }
                    report.computedColumnCount++;
                    sidecar.computedColumns.add(toCcBinding(cc, dsAlias, tableIdentityByAlias.get(dsAlias)));
                } else {
                    field.expression = new OssieModel.Expression(rawCol);
                    KylinModelJson.TableColumn tc = findTableColumn(tableInfoByFullName,
                            tableIdentityByAlias.get(dsAlias), rawCol);
                    if (tc != null) {
                        physicalType = tc.datatype;
                        if (nonBlank(tc.comment)) {
                            field.description = tc.comment;
                        }
                    }
                }

                String ossieType = DataTypeMapper.kylinToOssie(physicalType);
                if (ossieType != null) {
                    field.datatype = ossieType;
                }

                if (partitionDateCol != null && partitionDateCol.equalsIgnoreCase(nc.column)) {
                    field.dimension = new OssieModel.Dimension(Boolean.TRUE);
                } else if (DataTypeMapper.isTemporalOssieType(ossieType)) {
                    field.dimension = new OssieModel.Dimension(Boolean.TRUE);
                }

                if (!"DIMENSION".equalsIgnoreCase(nc.status)) {
                    OssieModel.FieldExtendedMetadata extMeta = new OssieModel.FieldExtendedMetadata();
                    extMeta.hidden = Boolean.TRUE;
                    field.extendedMetadata = extMeta;
                }

                if (ds.fields == null) {
                    ds.fields = new ArrayList<>();
                }
                ds.fields.add(field);
                report.fieldCount++;

                KylinSidecarBinding.ColumnBinding cb = new KylinSidecarBinding.ColumnBinding();
                cb.id = nc.id;
                cb.name = nc.name;
                cb.column = nc.column;
                cb.dataset = dsAlias;
                cb.field = fieldName;
                cb.status = nc.status;
                cb.physicalDatatype = physicalType;
                sidecar.columns.add(cb);
            }
        }

        // 4. Relationships from join_tables
        Map<String, Set<String>> pkCandidatesByAlias = new LinkedHashMap<>();
        if (kylin.joinTables != null && !kylin.joinTables.isEmpty()) {
            ossie.relationships = new ArrayList<>();
            int relIdx = 0;
            for (KylinModelJson.JoinTable jt : kylin.joinTables) {
                if (jt == null || jt.join == null) {
                    continue;
                }
                String toAlias = nonBlank(jt.alias) ? jt.alias : lastIdentifier(jt.table);
                List<String> fkCols = jt.join.foreignKey != null ? jt.join.foreignKey : Collections.<String>emptyList();
                List<String> pkCols = jt.join.primaryKey != null ? jt.join.primaryKey : Collections.<String>emptyList();
                if (fkCols.isEmpty() || pkCols.isEmpty()) {
                    report.warn("EMPTY_JOIN_KEYS", toAlias, "Join keys empty for table '" + jt.table + "'; skipped.");
                    continue;
                }
                String fromAlias = splitQualified(fkCols.get(0), factAlias)[0];
                String resolvedToAlias = splitQualified(pkCols.get(0), toAlias)[0];

                OssieModel.Relationship rel = new OssieModel.Relationship();
                rel.name = "rel_" + (++relIdx) + "_" + fromAlias.toLowerCase(Locale.ROOT)
                        + "_to_" + resolvedToAlias.toLowerCase(Locale.ROOT);
                rel.from = fromAlias;
                rel.to = resolvedToAlias;
                for (String fk : fkCols) {
                    rel.fromColumns.add(splitQualified(fk, fromAlias)[1]);
                }
                List<String> unqualifiedPks = new ArrayList<>();
                for (String pk : pkCols) {
                    String col = splitQualified(pk, resolvedToAlias)[1];
                    rel.toColumns.add(col);
                    unqualifiedPks.add(col);
                }

                String ossieCard = DataTypeMapper.ossieCardinalityFromKylin(jt.joinRelationType);
                if (ossieCard != null) {
                    rel.cardinality = ossieCard;
                } else {
                    report.warn("UNSUPPORTED_CARDINALITY", rel.name,
                            "Cardinality '" + jt.joinRelationType + "' is not in Ossie 0.3.0.dev0 enum; "
                                    + "omitted from Ossie YAML and preserved in sidecar binding.");
                    Map<String, Object> extData = new LinkedHashMap<>();
                    extData.put("join_relation_type", jt.joinRelationType);
                    rel.nonportableExtensions = Collections.singletonList(
                            new OssieModel.NonportableExtension(OssieModel.VENDOR_KYLIN, extData));
                }

                if (jt.join.nonEquiJoinCondition != null && !jt.join.nonEquiJoinCondition.isEmpty()) {
                    report.warn("NON_EQUI_JOIN", rel.name,
                            "Non-equi join condition cannot be expressed in Ossie Relationship; preserved in sidecar.");
                }
                if ("INNER".equalsIgnoreCase(jt.join.type) || "RIGHT".equalsIgnoreCase(jt.join.type)
                        || "FULL".equalsIgnoreCase(jt.join.type)) {
                    report.info("JOIN_TYPE_SIDECAR", rel.name,
                            "Join type '" + jt.join.type + "' stored in sidecar binding.");
                }

                ossie.relationships.add(rel);
                report.relationshipCount++;

                // Record lookup PK candidate when join relation is ManyToOne or OneToOne
                if ("ManyToOne".equals(ossieCard) || "OneToOne".equals(ossieCard)) {
                    pkCandidatesByAlias.putIfAbsent(resolvedToAlias, new LinkedHashSet<>(unqualifiedPks));
                }

                KylinSidecarBinding.JoinBinding jb = new KylinSidecarBinding.JoinBinding();
                jb.relationship = rel.name;
                jb.table = jt.table;
                jb.alias = toAlias;
                jb.kind = jt.kind;
                jb.joinType = jt.join.type;
                jb.joinRelationType = jt.joinRelationType;
                jb.flattenable = jt.flattenable;
                jb.primaryTable = jt.join.primaryTable;
                jb.foreignTable = jt.join.foreignTable;
                jb.nonEquiJoinCondition = jt.join.nonEquiJoinCondition;
                sidecar.joins.add(jb);
            }
        }

        // Attach conservative primary_key on lookup datasets when all PK fields exist in dataset fields
        for (Map.Entry<String, Set<String>> e : pkCandidatesByAlias.entrySet()) {
            OssieModel.Dataset ds = datasetsByAlias.get(e.getKey());
            if (ds == null || ds.fields == null || e.getValue().isEmpty()) {
                continue;
            }
            Set<String> declared = new HashSet<>();
            for (OssieModel.Field f : ds.fields) {
                declared.add(f.name);
            }
            if (declared.containsAll(e.getValue())) {
                ds.primaryKey = new ArrayList<>(e.getValue());
            }
        }

        // 5. Metrics from all_measures
        Set<String> modelMetricNames = new LinkedHashSet<>();
        if (kylin.allMeasures != null) {
            for (KylinModelJson.Measure m : kylin.allMeasures) {
                if (m == null || Boolean.TRUE.equals(m.tomb) || !nonBlank(m.name) || m.function == null) {
                    continue;
                }
                convertMeasure(m, factAlias, datasetsByAlias, datasetMemberNames, modelMetricNames,
                        ossie, sidecar, report);
            }
        }

        ossie.datasets = new ArrayList<>(datasetsByAlias.values());
        report.datasetCount = ossie.datasets.size();

        // 6. Validate output strictly against Ossie 0.3.0.dev0 rules
        List<String> validationErrors = OssieSchemaValidator.validateModel(ossie);
        for (String err : validationErrors) {
            report.error("OSSIE_SCHEMA_INVALID", "$", err);
        }

        return new ExportResult(ossie, sidecar, report);
    }

    private static String resolveMetricDatatype(String exprName, String returnType) {
        if ("COUNT".equals(exprName) || "COUNT_DISTINCT".equals(exprName)) {
            return "Integer";
        }
        return DataTypeMapper.kylinToOssie(returnType);
    }

    private void convertMeasure(
            KylinModelJson.Measure m,
            String factAlias,
            Map<String, OssieModel.Dataset> datasetsByAlias,
            Map<String, Set<String>> datasetMemberNames,
            Set<String> modelMetricNames,
            OssieModel ossie,
            KylinSidecarBinding sidecar,
            ConversionReport report) {

        KylinModelJson.FunctionSpec fn = m.function;
        String exprName = fn.expression == null ? "" : fn.expression.trim().toUpperCase(Locale.ROOT);
        List<KylinModelJson.ParameterSpec> params = fn.parameters != null
                ? fn.parameters : Collections.<KylinModelJson.ParameterSpec>emptyList();

        // Collect referenced datasets from column parameters
        Set<String> refDatasets = new LinkedHashSet<>();
        List<String> unqualifiedArgs = new ArrayList<>();
        List<String> qualifiedArgs = new ArrayList<>();
        for (KylinModelJson.ParameterSpec p : params) {
            if ("column".equalsIgnoreCase(p.type) && nonBlank(p.value)) {
                String[] parts = splitQualified(p.value, factAlias);
                refDatasets.add(parts[0]);
                unqualifiedArgs.add(parts[1]);
                qualifiedArgs.add(parts[0] + "." + parts[1]);
            } else if (nonBlank(p.value)) {
                unqualifiedArgs.add(p.value);
                qualifiedArgs.add(p.value);
            }
        }

        boolean singleKnownDataset = refDatasets.isEmpty()
                || (refDatasets.size() == 1 && datasetsByAlias.containsKey(refDatasets.iterator().next()));
        String targetAlias = refDatasets.isEmpty() ? factAlias : refDatasets.iterator().next();

        boolean useModelScope = !singleKnownDataset;
        String ossieMetricName = m.name;

        if (!useModelScope) {
            Set<String> members = datasetMemberNames.get(targetAlias);
            if (members != null && members.contains(ossieMetricName)) {
                useModelScope = true;
                report.warn("METRIC_NAME_COLLISION", targetAlias + "." + m.name,
                        "Measure name '" + m.name + "' collides with field name in dataset '" + targetAlias
                                + "'; promoted to model-scoped metrics[].");
            }
        }

        if (useModelScope && modelMetricNames.contains(ossieMetricName)) {
            int suffix = 2;
            while (modelMetricNames.contains(m.name + "_" + suffix)) {
                suffix++;
            }
            ossieMetricName = m.name + "_" + suffix;
            report.warn("MODEL_METRIC_RENAMED", "$.metrics." + m.name,
                    "Duplicate model-scoped metric name '" + m.name + "'; renamed to '" + ossieMetricName
                            + "' (original preserved in sidecar).");
        }

        OssieModel.Metric metric = new OssieModel.Metric();
        metric.name = ossieMetricName;
        if (nonBlank(m.comment)) {
            metric.description = m.comment;
        }
        String dt = resolveMetricDatatype(exprName, fn.returntype);
        if (dt != null) {
            metric.datatype = dt;
        }

        List<String> args = useModelScope ? qualifiedArgs : unqualifiedArgs;
        OssieModel.Expression expr = buildMeasureExpression(exprName, params, args, fn.returntype, m.name, report);
        metric.expression = expr;

        String ossieScope;
        if (useModelScope) {
            if (ossie.metrics == null) {
                ossie.metrics = new ArrayList<>();
            }
            ossie.metrics.add(metric);
            modelMetricNames.add(ossieMetricName);
            report.modelMetricCount++;
            ossieScope = "model";
        } else {
            OssieModel.Dataset ds = datasetsByAlias.get(targetAlias);
            if (ds.metrics == null) {
                ds.metrics = new ArrayList<>();
            }
            ds.metrics.add(metric);
            datasetMemberNames.get(targetAlias).add(ossieMetricName);
            report.datasetMetricCount++;
            ossieScope = "dataset:" + targetAlias;
        }

        KylinSidecarBinding.MeasureBinding mb = new KylinSidecarBinding.MeasureBinding();
        mb.id = m.id;
        mb.name = m.name;
        mb.ossieScope = ossieScope;
        mb.ossieName = ossieMetricName;
        mb.expression = fn.expression;
        mb.returntype = fn.returntype;
        mb.parameters = fn.parameters;
        mb.configuration = fn.configuration;
        mb.comment = m.comment;
        mb.type = m.type;
        mb.internalIds = m.internalIds;
        sidecar.measures.add(mb);
    }

    private OssieModel.Expression buildMeasureExpression(
            String exprName,
            List<KylinModelJson.ParameterSpec> params,
            List<String> args,
            String returnType,
            String measureName,
            ConversionReport report) {

        OssieModel.Expression expr = new OssieModel.Expression();
        if ("COUNT".equals(exprName) && params.size() == 1
                && "constant".equalsIgnoreCase(params.get(0).type)
                && "1".equals(params.get(0).value)) {
            expr.sql = "COUNT(*)";
            return expr;
        }
        if (PORTABLE_AGGS.contains(exprName) && !args.isEmpty()) {
            expr.sql = exprName + "(" + join(args, ", ") + ")";
            return expr;
        }
        if ("COUNT_DISTINCT".equals(exprName) && !args.isEmpty()) {
            expr.sql = "COUNT(DISTINCT " + join(args, ", ") + ")";
            String rt = nonBlank(returnType) ? returnType : "unknown";
            expr.addDialect(OssieModel.DIALECT_KYLIN_MEASURE,
                    "COUNT_DISTINCT(" + join(args, ", ") + ") /* returntype=" + rt + " */");
            report.dialectFallbackCount++;
            report.info("COUNT_DISTINCT_IMPL", "measure:" + measureName,
                    "Mapped COUNT_DISTINCT (returntype=" + rt + ") to COUNT(DISTINCT ...) with KYLIN_MEASURE dialect hint.");
            return expr;
        }
        // Kylin-specific measures: SUM_LC, PERCENTILE, TOP_N, BITMAP_*, INTERSECT_BITMAP_*, etc.
        String raw = exprName + "(" + join(args, ", ") + ")"
                + (nonBlank(returnType) ? " /* returntype=" + returnType + " */" : "");
        expr.addDialect(OssieModel.DIALECT_KYLIN_MEASURE, raw);
        report.dialectFallbackCount++;
        report.warn("NONPORTABLE_MEASURE", "measure:" + measureName,
                "Measure function '" + exprName + "' has no portable OSSIE_SQL_2026 equivalent; "
                        + "emitted under nonportable_dialects[" + OssieModel.DIALECT_KYLIN_MEASURE + "] "
                        + "and preserved losslessly in sidecar binding.");
        return expr;
    }

    private KylinSidecarBinding initSidecar(KylinModelJson kylin, String modelName) {
        KylinSidecarBinding sidecar = new KylinSidecarBinding();
        sidecar.ossieModel = modelName;
        sidecar.project = kylin.project;
        sidecar.model.uuid = kylin.uuid;
        sidecar.model.owner = kylin.owner;
        sidecar.model.version = kylin.version;
        sidecar.model.managementType = kylin.managementType;
        sidecar.model.modelType = kylin.modelType;
        sidecar.model.storageType = kylin.storageType;
        sidecar.model.capacity = kylin.capacity;
        sidecar.model.semanticVersion = kylin.semanticVersion;
        sidecar.model.filterCondition = nonBlank(kylin.filterCondition) ? kylin.filterCondition : null;
        sidecar.model.factTable = kylin.factTable;
        sidecar.model.factTableAlias = kylin.factTableAlias;
        if (kylin.partitionDesc != null && !kylin.partitionDesc.isEmpty()) {
            sidecar.partition = new LinkedHashMap<>(kylin.partitionDesc);
        }
        if (kylin.multiPartitionDesc != null && !kylin.multiPartitionDesc.isEmpty()) {
            sidecar.multiPartitionDesc = new LinkedHashMap<>(kylin.multiPartitionDesc);
        }
        if (kylin.segmentConfig != null && !kylin.segmentConfig.isEmpty()) {
            sidecar.segmentConfig = new LinkedHashMap<>(kylin.segmentConfig);
        }
        return sidecar;
    }

    private Map<String, KylinModelJson.ComputedColumn> resolveComputedColumns(
            KylinModelJson kylin,
            Map<String, KylinModelJson.ComputedColumn> byUuid,
            ConversionReport report) {
        Map<String, KylinModelJson.ComputedColumn> result = new LinkedHashMap<>();
        if (kylin.computedColumns != null) {
            for (KylinModelJson.ComputedColumn cc : kylin.computedColumns) {
                if (cc != null && nonBlank(cc.columnName)) {
                    String alias = nonBlank(cc.tableAlias) ? cc.tableAlias : lastIdentifier(cc.tableIdentity);
                    result.put(upper(alias + "." + cc.columnName), cc);
                }
            }
        }
        if (kylin.computedColumnUuids != null) {
            for (String uuid : kylin.computedColumnUuids) {
                KylinModelJson.ComputedColumn cc = byUuid.get(uuid);
                if (cc == null) {
                    report.warn("MISSING_COMPUTED_COLUMN", "computed_column_uuids:" + uuid,
                            "Computed column UUID not found in metadata dir; pass --metadata-dir to enrich.");
                    continue;
                }
                String alias = nonBlank(cc.tableAlias) ? cc.tableAlias : lastIdentifier(cc.tableIdentity);
                result.put(upper(alias + "." + cc.columnName), cc);
            }
        }
        return result;
    }

    private static KylinSidecarBinding.DatasetBinding datasetBinding(String alias, String identity, String role) {
        KylinSidecarBinding.DatasetBinding db = new KylinSidecarBinding.DatasetBinding();
        db.alias = alias;
        db.tableIdentity = identity;
        db.role = role;
        return db;
    }

    private static KylinSidecarBinding.ComputedColumnBinding toCcBinding(
            KylinModelJson.ComputedColumn cc, String alias, String tableIdentity) {
        KylinSidecarBinding.ComputedColumnBinding b = new KylinSidecarBinding.ComputedColumnBinding();
        b.name = cc.columnName;
        b.uuid = cc.uuid;
        b.tableIdentity = nonBlank(cc.tableIdentity) ? cc.tableIdentity : tableIdentity;
        b.tableAlias = alias;
        b.datatype = cc.datatype;
        b.expression = cc.expression;
        b.innerExpression = cc.innerExpression;
        b.comment = cc.comment;
        return b;
    }

    private static OssieModel.Dataset createDataset(String alias, String fullTableName) {
        OssieModel.Dataset ds = new OssieModel.Dataset();
        ds.name = alias;
        if (nonBlank(fullTableName) && fullTableName.contains(".")) {
            ds.source = new OssieModel.TableSource(Arrays.asList(fullTableName.split("\\.")));
        } else {
            ds.source = fullTableName;
        }
        return ds;
    }

    private static KylinModelJson.TableColumn findTableColumn(
            Map<String, KylinModelJson.TableInfo> tableInfoByFullName,
            String tableIdentity,
            String colName) {
        if (tableInfoByFullName == null || !nonBlank(tableIdentity) || !nonBlank(colName)) {
            return null;
        }
        KylinModelJson.TableInfo ti = tableInfoByFullName.get(tableIdentity.toUpperCase(Locale.ROOT));
        if (ti == null) {
            ti = tableInfoByFullName.get(lastIdentifier(tableIdentity).toUpperCase(Locale.ROOT));
        }
        if (ti == null) {
            return null;
        }
        return ti.columnMapUpper().get(colName.toUpperCase(Locale.ROOT));
    }

    private static Set<String> extractReferencedDatasets(String expr, Set<String> knownAliases) {
        Set<String> refs = new LinkedHashSet<>();
        if (!nonBlank(expr)) {
            return refs;
        }
        Matcher m = QUALIFIED_COL_PATTERN.matcher(expr);
        while (m.find()) {
            String qualifier = m.group(1);
            for (String alias : knownAliases) {
                if (alias.equalsIgnoreCase(qualifier)) {
                    refs.add(alias);
                }
            }
        }
        return refs;
    }

    private static String stripDatasetQualifier(String expr, String alias) {
        if (!nonBlank(expr) || !nonBlank(alias)) {
            return expr;
        }
        return expr.replaceAll("(?i)\\b" + Pattern.quote(alias) + "\\.", "");
    }

    private static String extractPartitionDateColumn(Map<String, Object> partitionDesc) {
        if (partitionDesc == null) {
            return null;
        }
        Object col = partitionDesc.get("partition_date_column");
        return col instanceof String && nonBlank((String) col) ? (String) col : null;
    }

    static String[] splitQualified(String qualified, String defaultAlias) {
        int dot = qualified.lastIndexOf('.');
        if (dot > 0 && dot < qualified.length() - 1) {
            return new String[] { qualified.substring(0, dot), qualified.substring(dot + 1) };
        }
        return new String[] { defaultAlias, qualified };
    }

    static String lastIdentifier(String tableName) {
        if (!nonBlank(tableName)) {
            return "unknown";
        }
        int dot = tableName.lastIndexOf('.');
        return dot >= 0 && dot < tableName.length() - 1 ? tableName.substring(dot + 1) : tableName;
    }

    private static String upper(String s) {
        return s == null ? "" : s.toUpperCase(Locale.ROOT);
    }

    private static boolean nonBlank(String s) {
        return s != null && !s.trim().isEmpty();
    }

    private static String join(List<String> items, String sep) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) {
                sb.append(sep);
            }
            sb.append(items.get(i));
        }
        return sb.toString();
    }
}
