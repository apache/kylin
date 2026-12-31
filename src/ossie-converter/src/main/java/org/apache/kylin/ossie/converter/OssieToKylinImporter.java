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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.kylin.ossie.io.OssieSchemaValidator;
import org.apache.kylin.ossie.model.ConversionReport;
import org.apache.kylin.ossie.model.KylinModelJson;
import org.apache.kylin.ossie.model.KylinSidecarBinding;
import org.apache.kylin.ossie.model.OssieModel;

/**
 * Imports an Apache Ossie (0.3.0.dev0) semantic model plus optional Kylin Sidecar Binding
 * into a Kylin 5 NDataModel JSON, preserving existing IDs and computing a schema diff
 * when an existing model JSON is supplied.
 */
public class OssieToKylinImporter {

    private static final Pattern SIMPLE_COL_PATTERN = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
    private static final Pattern AGG_CALL_PATTERN = Pattern.compile(
            "^\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*\\((.*)\\)\\s*(?:/\\*.*\\*/)?\\s*$", Pattern.DOTALL);

    public static class ImportResult {
        public final KylinModelJson kylinModel;
        public final ConversionReport report;

        public ImportResult(KylinModelJson kylinModel, ConversionReport report) {
            this.kylinModel = kylinModel;
            this.report = report;
        }
    }

    public ImportResult importModel(OssieModel ossie) {
        return importModel(ossie, null, null, null);
    }

    public ImportResult importModel(
            OssieModel ossie,
            KylinSidecarBinding sidecar,
            KylinModelJson existing,
            String projectOverride) {

        ConversionReport report = new ConversionReport();
        report.direction = "OSSIE_TO_KYLIN";
        report.modelName = ossie != null ? ossie.name : null;

        List<String> errors = OssieSchemaValidator.validateModel(ossie);
        if (!errors.isEmpty()) {
            for (String e : errors) {
                report.error("OSSIE_SCHEMA_INVALID", "$", e);
            }
            throw new IllegalArgumentException("Invalid Apache Ossie model:\n  - "
                    + String.join("\n  - ", errors));
        }

        // Index sidecar helpers
        Map<String, KylinSidecarBinding.DatasetBinding> sidecarDatasets = new LinkedHashMap<>();
        Map<String, KylinSidecarBinding.JoinBinding> sidecarJoinsByRel = new LinkedHashMap<>();
        Map<String, KylinSidecarBinding.JoinBinding> sidecarJoinsByAlias = new LinkedHashMap<>();
        Map<String, KylinSidecarBinding.ComputedColumnBinding> sidecarCcs = new LinkedHashMap<>();
        Map<String, KylinSidecarBinding.ColumnBinding> sidecarCols = new LinkedHashMap<>();
        Map<String, KylinSidecarBinding.MeasureBinding> sidecarMeasuresByScopeName = new LinkedHashMap<>();

        if (sidecar != null) {
            if (sidecar.datasets != null) {
                for (KylinSidecarBinding.DatasetBinding db : sidecar.datasets) {
                    sidecarDatasets.put(db.alias, db);
                }
            }
            if (sidecar.joins != null) {
                for (KylinSidecarBinding.JoinBinding jb : sidecar.joins) {
                    if (jb.relationship != null) {
                        sidecarJoinsByRel.put(jb.relationship, jb);
                    }
                    if (jb.alias != null) {
                        sidecarJoinsByAlias.put(jb.alias, jb);
                    }
                }
            }
            if (sidecar.computedColumns != null) {
                for (KylinSidecarBinding.ComputedColumnBinding cc : sidecar.computedColumns) {
                    sidecarCcs.put(upper(cc.tableAlias + "." + cc.name), cc);
                }
            }
            if (sidecar.columns != null) {
                for (KylinSidecarBinding.ColumnBinding cb : sidecar.columns) {
                    sidecarCols.put(upper(cb.dataset + "." + cb.field), cb);
                }
            }
            if (sidecar.measures != null) {
                for (KylinSidecarBinding.MeasureBinding mb : sidecar.measures) {
                    if (mb.ossieScope != null && mb.ossieName != null) {
                        sidecarMeasuresByScopeName.put(mb.ossieScope + "|" + mb.ossieName, mb);
                    }
                }
            }
        }

        // Index existing model IDs for stable incremental updates
        Map<String, Integer> existingColIds = new HashMap<>();
        Map<String, Integer> existingMeasureIds = new HashMap<>();
        int maxColId = -1;
        int maxMeasureId = 99999;
        if (existing != null) {
            if (existing.allNamedColumns != null) {
                for (KylinModelJson.NamedColumn nc : existing.allNamedColumns) {
                    existingColIds.put(upper(nc.column), nc.id);
                    if (nc.id > maxColId) {
                        maxColId = nc.id;
                    }
                }
            }
            if (existing.allMeasures != null) {
                for (KylinModelJson.Measure m : existing.allMeasures) {
                    existingMeasureIds.put(m.name, m.id);
                    if (m.id > maxMeasureId) {
                        maxMeasureId = m.id;
                    }
                }
            }
        }

        // Build dataset lookup
        Map<String, OssieModel.Dataset> datasetsByName = new LinkedHashMap<>();
        for (OssieModel.Dataset ds : ossie.datasets) {
            datasetsByName.put(ds.name, ds);
        }

        String factAlias = determineFactDatasetAlias(ossie, sidecar, sidecarDatasets);
        OssieModel.Dataset factDs = datasetsByName.get(factAlias);

        KylinModelJson kylin = new KylinModelJson();
        kylin.alias = ossie.name;
        kylin.description = ossie.description != null ? ossie.description : "";
        if (sidecar != null && sidecar.model != null) {
            kylin.uuid = nonBlank(sidecar.model.uuid) ? sidecar.model.uuid : randomOrExistingUuid(existing);
            kylin.owner = nonBlank(sidecar.model.owner) ? sidecar.model.owner : "ADMIN";
            kylin.version = nonBlank(sidecar.model.version) ? sidecar.model.version : "4.0.0.0";
            kylin.managementType = nonBlank(sidecar.model.managementType) ? sidecar.model.managementType : "MODEL_BASED";
            kylin.modelType = nonBlank(sidecar.model.modelType) ? sidecar.model.modelType : "BATCH";
            kylin.storageType = sidecar.model.storageType != null ? sidecar.model.storageType : 3;
            kylin.capacity = nonBlank(sidecar.model.capacity) ? sidecar.model.capacity : "MEDIUM";
            kylin.semanticVersion = sidecar.model.semanticVersion != null ? sidecar.model.semanticVersion : 0;
            kylin.filterCondition = sidecar.model.filterCondition != null ? sidecar.model.filterCondition : "";
            kylin.factTableAlias = sidecar.model.factTableAlias;
            kylin.partitionDesc = sidecar.partition != null ? new LinkedHashMap<>(sidecar.partition) : null;
            kylin.multiPartitionDesc = sidecar.multiPartitionDesc != null
                    ? new LinkedHashMap<>(sidecar.multiPartitionDesc) : null;
            kylin.segmentConfig = sidecar.segmentConfig != null
                    ? new LinkedHashMap<>(sidecar.segmentConfig) : null;
        } else {
            kylin.uuid = randomOrExistingUuid(existing);
            kylin.owner = existing != null && nonBlank(existing.owner) ? existing.owner : "ADMIN";
            kylin.filterCondition = existing != null && existing.filterCondition != null ? existing.filterCondition : "";
        }
        kylin.project = nonBlank(projectOverride)
                ? projectOverride
                : (sidecar != null && nonBlank(sidecar.project)
                        ? sidecar.project
                        : (existing != null ? existing.project : null));

        String factTable = sourceToTableName(factDs.source, sidecarDatasets.get(factAlias));
        kylin.factTable = factTable;

        // 1. Relationships -> join_tables
        Set<String> joinedAliases = new LinkedHashSet<>();
        if (ossie.relationships != null) {
            for (OssieModel.Relationship rel : ossie.relationships) {
                OssieModel.Dataset toDs = datasetsByName.get(rel.to);
                if (toDs == null) {
                    continue;
                }
                KylinSidecarBinding.JoinBinding jb = sidecarJoinsByRel.get(rel.name);
                if (jb == null) {
                    jb = sidecarJoinsByAlias.get(rel.to);
                }

                KylinModelJson.JoinTable jt = new KylinModelJson.JoinTable();
                jt.table = jb != null && nonBlank(jb.table)
                        ? jb.table : sourceToTableName(toDs.source, sidecarDatasets.get(rel.to));
                jt.alias = rel.to;
                jt.kind = jb != null && nonBlank(jb.kind) ? jb.kind : "LOOKUP";
                jt.flattenable = jb != null && nonBlank(jb.flattenable) ? jb.flattenable : "flatten";
                if (jb != null && nonBlank(jb.joinRelationType)) {
                    jt.joinRelationType = jb.joinRelationType;
                } else {
                    String extRelType = extractKylinExtensionString(rel.nonportableExtensions, "join_relation_type");
                    jt.joinRelationType = extRelType != null
                            ? extRelType : DataTypeMapper.kylinCardinalityFromOssie(rel.cardinality);
                }

                KylinModelJson.JoinSpec js = new KylinModelJson.JoinSpec();
                js.type = jb != null && nonBlank(jb.joinType) ? jb.joinType : "LEFT";
                js.primaryTable = jb != null ? jb.primaryTable : null;
                js.foreignTable = jb != null ? jb.foreignTable : null;
                js.nonEquiJoinCondition = jb != null ? jb.nonEquiJoinCondition : null;
                for (String fc : rel.fromColumns) {
                    js.foreignKey.add(rel.from + "." + fc);
                }
                for (String pc : rel.toColumns) {
                    js.primaryKey.add(rel.to + "." + pc);
                }
                jt.join = js;
                kylin.joinTables.add(jt);
                joinedAliases.add(rel.to);
                report.relationshipCount++;
            }
        }
        // Warn if any non-fact dataset has no relationship
        for (OssieModel.Dataset ds : ossie.datasets) {
            if (!ds.name.equals(factAlias) && !joinedAliases.contains(ds.name)) {
                report.warn("ORPHAN_DATASET", "$.datasets." + ds.name,
                        "Dataset '" + ds.name + "' is not connected by any relationship; omitted from join_tables.");
            }
        }

        // 2. Fields -> all_named_columns & computed_columns
        Set<Integer> usedColIds = new HashSet<>();
        int nextColId = maxColId + 1;
        Map<String, String> fieldToColumnRef = new LinkedHashMap<>();

        for (OssieModel.Dataset ds : ossie.datasets) {
            if (ds.fields == null) {
                continue;
            }
            String tableId = sourceToTableName(ds.source, sidecarDatasets.get(ds.name));
            for (OssieModel.Field f : ds.fields) {
                KylinSidecarBinding.ColumnBinding cb = sidecarCols.get(upper(ds.name + "." + f.name));
                KylinSidecarBinding.ComputedColumnBinding ccb = sidecarCcs.get(upper(ds.name + "." + f.name));

                String colRef;
                if (ccb != null) {
                    colRef = ds.name + "." + ccb.name;
                    KylinModelJson.ComputedColumn cc = new KylinModelJson.ComputedColumn();
                    cc.uuid = ccb.uuid;
                    cc.project = kylin.project;
                    cc.tableIdentity = nonBlank(ccb.tableIdentity) ? ccb.tableIdentity : tableId;
                    cc.tableAlias = ds.name;
                    cc.columnName = ccb.name;
                    cc.datatype = ccb.datatype;
                    cc.expression = ccb.expression;
                    cc.innerExpression = ccb.innerExpression;
                    cc.comment = nonBlank(ccb.comment) ? ccb.comment : f.description;
                    kylin.computedColumns.add(cc);
                    if (nonBlank(cc.uuid)) {
                        kylin.computedColumnUuids.add(cc.uuid);
                    }
                    report.computedColumnCount++;
                } else {
                    String dialectCc = findDialectExpression(f.expression, OssieModel.DIALECT_KYLIN_CC);
                    String rawSql = f.expression != null ? f.expression.sql : null;
                    if (dialectCc != null) {
                        colRef = ds.name + "." + f.name;
                        kylin.computedColumns.add(newComputedColumn(ds.name, tableId, f.name, dialectCc, f, kylin.project));
                        report.computedColumnCount++;
                    } else if (rawSql != null && SIMPLE_COL_PATTERN.matcher(rawSql.trim()).matches()) {
                        colRef = ds.name + "." + rawSql.trim();
                    } else if (rawSql != null) {
                        colRef = ds.name + "." + f.name;
                        kylin.computedColumns.add(newComputedColumn(ds.name, tableId, f.name, rawSql, f, kylin.project));
                        report.computedColumnCount++;
                    } else {
                        colRef = ds.name + "." + f.name;
                        report.warn("UNSUPPORTED_FIELD_EXPR", ds.name + "." + f.name,
                                "Field has no OSSIE_SQL_2026 or KYLIN_CC_SQL expression.");
                    }
                }

                if (cb != null && nonBlank(cb.column)) {
                    colRef = cb.column;
                }

                int colId;
                if (cb != null && !usedColIds.contains(cb.id)) {
                    colId = cb.id;
                } else if (existingColIds.containsKey(upper(colRef))
                        && !usedColIds.contains(existingColIds.get(upper(colRef)))) {
                    colId = existingColIds.get(upper(colRef));
                } else {
                    while (usedColIds.contains(nextColId)) {
                        nextColId++;
                    }
                    colId = nextColId++;
                }
                usedColIds.add(colId);

                KylinModelJson.NamedColumn nc = new KylinModelJson.NamedColumn();
                nc.id = colId;
                nc.name = cb != null && nonBlank(cb.name) ? cb.name : f.name;
                nc.column = colRef;
                if (cb != null) {
                    nc.status = cb.status;
                } else if (f.extendedMetadata != null && Boolean.TRUE.equals(f.extendedMetadata.hidden)) {
                    nc.status = null;
                } else {
                    nc.status = "DIMENSION";
                }
                kylin.allNamedColumns.add(nc);
                fieldToColumnRef.put(upper(ds.name + "." + f.name), colRef);
                report.fieldCount++;
            }
        }

        // 3. Metrics (dataset-scoped + model-scoped) -> all_measures
        Set<Integer> usedMeasureIds = new HashSet<>();
        int nextMeasureId = Math.max(100000, maxMeasureId + 1);
        boolean hasCountAll = false;

        for (OssieModel.Dataset ds : ossie.datasets) {
            if (ds.metrics == null) {
                continue;
            }
            for (OssieModel.Metric m : ds.metrics) {
                KylinModelJson.Measure km = convertMetricToMeasure(
                        m, "dataset:" + ds.name, ds.name, factAlias,
                        sidecarMeasuresByScopeName, existingMeasureIds, usedMeasureIds,
                        nextMeasureId, fieldToColumnRef, report);
                if (km.id >= nextMeasureId) {
                    nextMeasureId = km.id + 1;
                }
                usedMeasureIds.add(km.id);
                if ("COUNT_ALL".equalsIgnoreCase(km.name) || isCountAll(km)) {
                    hasCountAll = true;
                }
                kylin.allMeasures.add(km);
                report.datasetMetricCount++;
            }
        }
        if (ossie.metrics != null) {
            for (OssieModel.Metric m : ossie.metrics) {
                KylinModelJson.Measure km = convertMetricToMeasure(
                        m, "model", factAlias, factAlias,
                        sidecarMeasuresByScopeName, existingMeasureIds, usedMeasureIds,
                        nextMeasureId, fieldToColumnRef, report);
                if (km.id >= nextMeasureId) {
                    nextMeasureId = km.id + 1;
                }
                usedMeasureIds.add(km.id);
                if ("COUNT_ALL".equalsIgnoreCase(km.name) || isCountAll(km)) {
                    hasCountAll = true;
                }
                kylin.allMeasures.add(km);
                report.modelMetricCount++;
            }
        }

        if (!hasCountAll) {
            KylinModelJson.Measure countAll = new KylinModelJson.Measure();
            countAll.id = usedMeasureIds.contains(100000) ? nextMeasureId : 100000;
            countAll.name = "COUNT_ALL";
            countAll.type = "NORMAL";
            countAll.function = new KylinModelJson.FunctionSpec();
            countAll.function.expression = "COUNT";
            countAll.function.returntype = "bigint";
            countAll.function.parameters = Collections.singletonList(
                    new KylinModelJson.ParameterSpec("constant", "1"));
            kylin.allMeasures.add(0, countAll);
            report.info("ADDED_COUNT_ALL", "$.all_measures",
                    "Added default Kylin COUNT_ALL measure (id=" + countAll.id + ").");
        }

        report.datasetCount = ossie.datasets.size();

        // 4. Compute schema diff against existing model if provided
        if (existing != null) {
            report.diff = computeDiff(existing, kylin);
            for (String bc : report.diff.breakingChanges) {
                report.warn("BREAKING_SCHEMA_CHANGE", "diff", bc);
            }
        }

        return new ImportResult(kylin, report);
    }

    private KylinModelJson.Measure convertMetricToMeasure(
            OssieModel.Metric m,
            String scope,
            String defaultAlias,
            String factAlias,
            Map<String, KylinSidecarBinding.MeasureBinding> sidecarMeasures,
            Map<String, Integer> existingMeasureIds,
            Set<Integer> usedMeasureIds,
            int nextMeasureId,
            Map<String, String> fieldToColumnRef,
            ConversionReport report) {

        KylinSidecarBinding.MeasureBinding mb = sidecarMeasures.get(scope + "|" + m.name);
        KylinModelJson.Measure km = new KylinModelJson.Measure();
        km.name = mb != null && nonBlank(mb.name) ? mb.name : m.name;
        km.comment = mb != null ? mb.comment : m.description;
        km.type = mb != null && nonBlank(mb.type) ? mb.type : "NORMAL";
        km.internalIds = mb != null && mb.internalIds != null ? new ArrayList<>(mb.internalIds) : new ArrayList<Integer>();

        if (mb != null && !usedMeasureIds.contains(mb.id)) {
            km.id = mb.id;
        } else if (existingMeasureIds.containsKey(km.name)
                && !usedMeasureIds.contains(existingMeasureIds.get(km.name))) {
            km.id = existingMeasureIds.get(km.name);
        } else {
            int candidate = nextMeasureId;
            while (usedMeasureIds.contains(candidate)) {
                candidate++;
            }
            km.id = candidate;
        }

        if (mb != null && nonBlank(mb.expression)) {
            KylinModelJson.FunctionSpec fn = new KylinModelJson.FunctionSpec();
            fn.expression = mb.expression;
            fn.returntype = mb.returntype;
            fn.parameters = mb.parameters != null ? new ArrayList<>(mb.parameters) : new ArrayList<KylinModelJson.ParameterSpec>();
            fn.configuration = mb.configuration != null ? new LinkedHashMap<>(mb.configuration) : null;
            km.function = fn;
            return km;
        }

        // Parse portable SQL or KYLIN_MEASURE dialect fallback
        KylinModelJson.FunctionSpec fn = parseMeasureExpression(m, defaultAlias, factAlias, fieldToColumnRef, report);
        km.function = fn;
        return km;
    }

    private KylinModelJson.FunctionSpec parseMeasureExpression(
            OssieModel.Metric m,
            String defaultAlias,
            String factAlias,
            Map<String, String> fieldToColumnRef,
            ConversionReport report) {
        KylinModelJson.FunctionSpec fn = new KylinModelJson.FunctionSpec();
        String dialectExpr = findDialectExpression(m.expression, OssieModel.DIALECT_KYLIN_MEASURE);
        String sql = m.expression != null ? m.expression.sql : null;

        String target = nonBlank(sql) ? sql.trim() : (nonBlank(dialectExpr) ? dialectExpr.trim() : "");
        if (nonBlank(sql) && nonBlank(dialectExpr)) {
            // Prefer portable SQL, but note dialect exists
            report.info("METRIC_DIALECT_AVAILABLE", "metric:" + m.name,
                    "No sidecar binding; parsed portable SQL '" + sql + "' (dialect hint ignored: " + dialectExpr + ").");
        }
        Matcher matcher = AGG_CALL_PATTERN.matcher(target);
        if (matcher.matches()) {
            String func = matcher.group(1).toUpperCase(Locale.ROOT);
            String rawArg = matcher.group(2).trim();
            if ("COUNT".equals(func) && ("*".equals(rawArg) || "1".equals(rawArg))) {
                fn.expression = "COUNT";
                fn.returntype = "bigint";
                fn.parameters = Collections.singletonList(new KylinModelJson.ParameterSpec("constant", "1"));
                return fn;
            }
            if ("COUNT".equals(func) && rawArg.toUpperCase(Locale.ROOT).startsWith("DISTINCT ")) {
                String col = rawArg.substring(9).trim();
                fn.expression = "COUNT_DISTINCT";
                fn.returntype = "bitmap";
                fn.parameters = Collections.singletonList(
                        new KylinModelJson.ParameterSpec("column", qualifyColumn(col, defaultAlias, fieldToColumnRef)));
                return fn;
            }
            fn.expression = func;
            fn.returntype = defaultReturnType(func, m.datatype);
            List<KylinModelJson.ParameterSpec> params = new ArrayList<>();
            for (String arg : rawArg.split(",")) {
                String trimmed = arg.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (trimmed.matches("^-?\\d+(\\.\\d+)?$")) {
                    params.add(new KylinModelJson.ParameterSpec("constant", trimmed));
                } else {
                    params.add(new KylinModelJson.ParameterSpec("column",
                            qualifyColumn(trimmed, defaultAlias, fieldToColumnRef)));
                }
            }
            fn.parameters = params;
            return fn;
        }

        report.warn("UNPARSEABLE_METRIC_EXPR", "metric:" + m.name,
                "Could not parse metric expression '" + target + "'; created placeholder COUNT_DISTINCT/SUM check required.");
        fn.expression = "COUNT";
        fn.returntype = "bigint";
        fn.parameters = Collections.singletonList(new KylinModelJson.ParameterSpec("constant", "1"));
        return fn;
    }

    private ConversionReport.SchemaDiff computeDiff(KylinModelJson existing, KylinModelJson updated) {
        ConversionReport.SchemaDiff diff = new ConversionReport.SchemaDiff();

        Set<String> oldTables = new LinkedHashSet<>();
        Set<String> newTables = new LinkedHashSet<>();
        if (existing.joinTables != null) {
            for (KylinModelJson.JoinTable jt : existing.joinTables) {
                oldTables.add(nonBlank(jt.alias) ? jt.alias : jt.table);
            }
        }
        if (updated.joinTables != null) {
            for (KylinModelJson.JoinTable jt : updated.joinTables) {
                newTables.add(nonBlank(jt.alias) ? jt.alias : jt.table);
            }
        }
        for (String t : newTables) {
            if (!oldTables.contains(t)) {
                diff.addedDatasets.add(t);
            }
        }
        for (String t : oldTables) {
            if (!newTables.contains(t)) {
                diff.removedDatasets.add(t);
            }
        }

        Set<String> oldCols = new LinkedHashSet<>();
        Set<String> newCols = new LinkedHashSet<>();
        if (existing.allNamedColumns != null) {
            for (KylinModelJson.NamedColumn nc : existing.allNamedColumns) {
                if (!Boolean.TRUE.equals(nc.tomb) && !"TOMB".equalsIgnoreCase(nc.status)) {
                    oldCols.add(nc.column);
                }
            }
        }
        if (updated.allNamedColumns != null) {
            for (KylinModelJson.NamedColumn nc : updated.allNamedColumns) {
                newCols.add(nc.column);
            }
        }
        for (String c : newCols) {
            if (!oldCols.contains(c)) {
                diff.addedColumns.add(c);
            }
        }
        for (String c : oldCols) {
            if (!newCols.contains(c)) {
                diff.removedColumns.add(c);
            }
        }

        Map<String, String> oldMeasures = new LinkedHashMap<>();
        Map<String, String> newMeasures = new LinkedHashMap<>();
        if (existing.allMeasures != null) {
            for (KylinModelJson.Measure m : existing.allMeasures) {
                if (!Boolean.TRUE.equals(m.tomb)) {
                    oldMeasures.put(m.name, measureSignature(m));
                }
            }
        }
        if (updated.allMeasures != null) {
            for (KylinModelJson.Measure m : updated.allMeasures) {
                newMeasures.put(m.name, measureSignature(m));
            }
        }
        for (Map.Entry<String, String> e : newMeasures.entrySet()) {
            if (!oldMeasures.containsKey(e.getKey())) {
                diff.addedMeasures.add(e.getKey());
            } else if (!oldMeasures.get(e.getKey()).equals(e.getValue())) {
                diff.modifiedMeasures.add(e.getKey());
            }
        }
        for (String name : oldMeasures.keySet()) {
            if (!newMeasures.containsKey(name)) {
                diff.removedMeasures.add(name);
            }
        }

        // Breaking change checks: removed column used by existing partition or measure
        if (existing.partitionDesc != null && existing.partitionDesc.get("partition_date_column") instanceof String) {
            String partCol = (String) existing.partitionDesc.get("partition_date_column");
            if (nonBlank(partCol) && diff.removedColumns.contains(partCol)) {
                diff.breakingChanges.add("Removed partition column: " + partCol);
            }
        }
        if (existing.allMeasures != null && !diff.removedColumns.isEmpty()) {
            for (KylinModelJson.Measure m : existing.allMeasures) {
                if (m.function == null || m.function.parameters == null) {
                    continue;
                }
                for (KylinModelJson.ParameterSpec p : m.function.parameters) {
                    if ("column".equalsIgnoreCase(p.type) && diff.removedColumns.contains(p.value)) {
                        diff.breakingChanges.add("Removed column '" + p.value + "' referenced by measure '" + m.name + "'");
                    }
                }
            }
        }

        return diff;
    }

    private static String measureSignature(KylinModelJson.Measure m) {
        if (m.function == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        sb.append(m.function.expression).append(':').append(m.function.returntype).append('(');
        if (m.function.parameters != null) {
            for (KylinModelJson.ParameterSpec p : m.function.parameters) {
                sb.append(p.type).append('=').append(p.value).append(',');
            }
        }
        sb.append(')');
        return sb.toString();
    }

    private static String determineFactDatasetAlias(
            OssieModel ossie,
            KylinSidecarBinding sidecar,
            Map<String, KylinSidecarBinding.DatasetBinding> sidecarDatasets) {
        if (sidecar != null && sidecar.model != null && nonBlank(sidecar.model.factTableAlias)) {
            for (OssieModel.Dataset ds : ossie.datasets) {
                if (ds.name.equals(sidecar.model.factTableAlias)) {
                    return ds.name;
                }
            }
        }
        for (OssieModel.Dataset ds : ossie.datasets) {
            KylinSidecarBinding.DatasetBinding db = sidecarDatasets.get(ds.name);
            if (db != null && "fact".equalsIgnoreCase(db.role)) {
                return ds.name;
            }
        }
        if (ossie.relationships != null && !ossie.relationships.isEmpty()) {
            Map<String, Integer> fromCount = new LinkedHashMap<>();
            for (OssieModel.Relationship r : ossie.relationships) {
                fromCount.put(r.from, fromCount.getOrDefault(r.from, 0) + 1);
            }
            String best = null;
            int max = -1;
            for (Map.Entry<String, Integer> e : fromCount.entrySet()) {
                if (e.getValue() > max) {
                    max = e.getValue();
                    best = e.getKey();
                }
            }
            if (best != null) {
                return best;
            }
        }
        return ossie.datasets.get(0).name;
    }

    private static KylinModelJson.ComputedColumn newComputedColumn(
            String dsAlias, String tableId, String name, String expr, OssieModel.Field f, String project) {
        KylinModelJson.ComputedColumn cc = new KylinModelJson.ComputedColumn();
        cc.uuid = UUID.randomUUID().toString();
        cc.project = project;
        cc.tableIdentity = tableId;
        cc.tableAlias = dsAlias;
        cc.columnName = name;
        cc.expression = expr;
        cc.datatype = f.datatype != null ? f.datatype.toLowerCase(Locale.ROOT) : "varchar";
        cc.comment = f.description;
        return cc;
    }

    private static String qualifyColumn(String col, String defaultAlias, Map<String, String> fieldToCol) {
        String key = col.contains(".") ? col : defaultAlias + "." + col;
        String mapped = fieldToCol.get(upper(key));
        return mapped != null ? mapped : key;
    }

    private static String defaultReturnType(String func, String ossieType) {
        if ("COUNT".equals(func)) {
            return "bigint";
        }
        if ("Decimal".equals(ossieType)) {
            return "decimal(38,10)";
        }
        if ("Float".equals(ossieType)) {
            return "double";
        }
        if ("Integer".equals(ossieType)) {
            return "bigint";
        }
        return "double";
    }

    @SuppressWarnings("unchecked")
    private static String sourceToTableName(Object source, KylinSidecarBinding.DatasetBinding binding) {
        if (binding != null && nonBlank(binding.tableIdentity)) {
            return binding.tableIdentity;
        }
        if (source instanceof String) {
            return (String) source;
        }
        if (source instanceof OssieModel.TableSource) {
            return String.join(".", ((OssieModel.TableSource) source).identifier);
        }
        if (source instanceof Map) {
            Object id = ((Map<String, Object>) source).get("identifier");
            if (id instanceof List) {
                List<String> parts = new ArrayList<>();
                for (Object p : (List<?>) id) {
                    parts.add(String.valueOf(p));
                }
                return String.join(".", parts);
            }
        }
        return String.valueOf(source);
    }

    private static String findDialectExpression(OssieModel.Expression expr, String dialect) {
        if (expr == null || expr.nonportableDialects == null) {
            return null;
        }
        for (OssieModel.DialectExpression de : expr.nonportableDialects) {
            if (dialect.equalsIgnoreCase(de.dialect)) {
                return de.expression;
            }
        }
        return null;
    }

    private static String extractKylinExtensionString(
            List<OssieModel.NonportableExtension> exts, String key) {
        if (exts == null) {
            return null;
        }
        for (OssieModel.NonportableExtension ext : exts) {
            if (OssieModel.VENDOR_KYLIN.equals(ext.vendorName) && ext.data != null) {
                Object val = ext.data.get(key);
                if (val instanceof String) {
                    return (String) val;
                }
            }
        }
        return null;
    }

    private static boolean isCountAll(KylinModelJson.Measure m) {
        return m.function != null
                && "COUNT".equalsIgnoreCase(m.function.expression)
                && m.function.parameters != null
                && m.function.parameters.size() == 1
                && "constant".equalsIgnoreCase(m.function.parameters.get(0).type)
                && "1".equals(m.function.parameters.get(0).value);
    }

    private static String randomOrExistingUuid(KylinModelJson existing) {
        return existing != null && nonBlank(existing.uuid) ? existing.uuid : UUID.randomUUID().toString();
    }

    private static String upper(String s) {
        return s == null ? "" : s.toUpperCase(Locale.ROOT);
    }

    private static boolean nonBlank(String s) {
        return s != null && !s.trim().isEmpty();
    }
}
