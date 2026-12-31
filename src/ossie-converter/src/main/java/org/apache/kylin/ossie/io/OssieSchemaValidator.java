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

package org.apache.kylin.ossie.io;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kylin.ossie.model.OssieModel;

/**
 * Built-in validator enforcing Apache Ossie Core Metadata Specification (0.3.0.dev0)
 * JSON Schema rules (required fields, enums, expression anyOf, additionalProperties:false,
 * namespace uniqueness, and relationship integrity).
 */
public final class OssieSchemaValidator {

    private static final Set<String> ROOT_KEYS = setOf(
            "version", "name", "description", "ai_context", "datasets",
            "relationships", "metrics", "nonportable_extensions");

    private static final Set<String> DATASET_KEYS = setOf(
            "name", "source", "primary_key", "unique_keys", "description",
            "ai_context", "fields", "metrics", "nonportable_extensions");

    private static final Set<String> FIELD_KEYS = setOf(
            "name", "expression", "dimension", "label", "display_name", "description",
            "datatype", "ai_context", "extended_metadata", "nonportable_extensions");

    private static final Set<String> METRIC_KEYS = setOf(
            "name", "expression", "display_name", "description", "datatype",
            "ai_context", "extended_metadata", "nonportable_extensions");

    private static final Set<String> RELATIONSHIP_KEYS = setOf(
            "name", "from", "to", "from_columns", "to_columns",
            "cardinality", "ai_context", "nonportable_extensions");

    private static final Set<String> EXPR_KEYS = setOf("sql", "nonportable_dialects");
    private static final Set<String> DIALECT_EXPR_KEYS = setOf("dialect", "expression");
    private static final Set<String> EXT_KEYS = setOf("vendor_name", "data");
    private static final Set<String> TABLE_SOURCE_KEYS = setOf("kind", "identifier");

    private static final Set<String> VALID_DATATYPES = setOf(
            "String", "Integer", "Decimal", "Float", "Boolean",
            "Date", "Time", "DateTime", "DateTimeTz", "Opaque");

    private static final Set<String> VALID_CARDINALITIES = setOf(
            "ManyToOne", "OneToOne", "OneToMany");

    private OssieSchemaValidator() {
    }

    public static List<String> validateMap(Map<String, Object> root) {
        List<String> errors = new ArrayList<>();
        if (root == null) {
            errors.add("$: document must be an object");
            return errors;
        }
        checkAllowedKeys("$", root, ROOT_KEYS, errors);

        Object version = root.get("version");
        if (!(version instanceof String) || !OssieModel.SPEC_VERSION.equals(version)) {
            errors.add("$.version: must equal '" + OssieModel.SPEC_VERSION + "', got " + version);
        }

        if (!isNonEmptyString(root.get("name"))) {
            errors.add("$.name: required non-empty string");
        }

        Object datasetsObj = root.get("datasets");
        if (!(datasetsObj instanceof List) || ((List<?>) datasetsObj).isEmpty()) {
            errors.add("$.datasets: required non-empty array");
            return errors;
        }

        Map<String, Set<String>> datasetFields = new HashMap<>();
        List<?> datasets = (List<?>) datasetsObj;
        for (int i = 0; i < datasets.size(); i++) {
            String path = "$.datasets[" + i + "]";
            Object item = datasets.get(i);
            if (!(item instanceof Map)) {
                errors.add(path + ": must be an object");
                continue;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> ds = (Map<String, Object>) item;
            checkAllowedKeys(path, ds, DATASET_KEYS, errors);
            if (!isNonEmptyString(ds.get("name"))) {
                errors.add(path + ".name: required non-empty string");
                continue;
            }
            String dsName = (String) ds.get("name");
            if (datasetFields.containsKey(dsName)) {
                errors.add(path + ".name: duplicate dataset name '" + dsName + "'");
            }
            validateSource(path + ".source", ds.get("source"), errors);

            Set<String> memberNames = new HashSet<>();
            Set<String> fieldNames = new HashSet<>();
            Object fieldsObj = ds.get("fields");
            if (fieldsObj instanceof List) {
                List<?> fields = (List<?>) fieldsObj;
                for (int j = 0; j < fields.size(); j++) {
                    String fPath = path + ".fields[" + j + "]";
                    if (!(fields.get(j) instanceof Map)) {
                        errors.add(fPath + ": must be an object");
                        continue;
                    }
                    @SuppressWarnings("unchecked")
                    Map<String, Object> f = (Map<String, Object>) fields.get(j);
                    checkAllowedKeys(fPath, f, FIELD_KEYS, errors);
                    if (!isNonEmptyString(f.get("name"))) {
                        errors.add(fPath + ".name: required non-empty string");
                    } else {
                        String fn = (String) f.get("name");
                        if (!memberNames.add(fn)) {
                            errors.add(fPath + ".name: duplicate field/metric name '" + fn + "' in dataset '" + dsName + "'");
                        }
                        fieldNames.add(fn);
                    }
                    validateExpression(fPath + ".expression", f.get("expression"), errors);
                    validateDatatype(fPath + ".datatype", f.get("datatype"), errors);
                    validateExtensions(fPath + ".nonportable_extensions", f.get("nonportable_extensions"), errors);
                }
            }
            datasetFields.put(dsName, fieldNames);

            Object dsMetricsObj = ds.get("metrics");
            if (dsMetricsObj instanceof List) {
                validateMetrics(path + ".metrics", (List<?>) dsMetricsObj, memberNames, dsName, errors);
            }
            validateExtensions(path + ".nonportable_extensions", ds.get("nonportable_extensions"), errors);
        }

        Object relsObj = root.get("relationships");
        if (relsObj instanceof List) {
            Set<String> relNames = new HashSet<>();
            List<?> rels = (List<?>) relsObj;
            for (int i = 0; i < rels.size(); i++) {
                String rPath = "$.relationships[" + i + "]";
                if (!(rels.get(i) instanceof Map)) {
                    errors.add(rPath + ": must be an object");
                    continue;
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> r = (Map<String, Object>) rels.get(i);
                checkAllowedKeys(rPath, r, RELATIONSHIP_KEYS, errors);
                if (!isNonEmptyString(r.get("name"))) {
                    errors.add(rPath + ".name: required non-empty string");
                } else if (!relNames.add((String) r.get("name"))) {
                    errors.add(rPath + ".name: duplicate relationship name '" + r.get("name") + "'");
                }
                String from = asNonEmptyString(r.get("from"));
                String to = asNonEmptyString(r.get("to"));
                if (from == null) {
                    errors.add(rPath + ".from: required non-empty string");
                } else if (!datasetFields.containsKey(from)) {
                    errors.add(rPath + ".from: unknown dataset '" + from + "'");
                }
                if (to == null) {
                    errors.add(rPath + ".to: required non-empty string");
                } else if (!datasetFields.containsKey(to)) {
                    errors.add(rPath + ".to: unknown dataset '" + to + "'");
                }
                validateStringList(rPath + ".from_columns", r.get("from_columns"), true, errors);
                validateStringList(rPath + ".to_columns", r.get("to_columns"), true, errors);
                Object card = r.get("cardinality");
                if (card != null && (!(card instanceof String) || !VALID_CARDINALITIES.contains(card))) {
                    errors.add(rPath + ".cardinality: invalid value '" + card + "', allowed " + VALID_CARDINALITIES);
                }
                validateExtensions(rPath + ".nonportable_extensions", r.get("nonportable_extensions"), errors);
            }
        }

        Object modelMetricsObj = root.get("metrics");
        if (modelMetricsObj instanceof List) {
            validateMetrics("$.metrics", (List<?>) modelMetricsObj, new HashSet<String>(), "<model>", errors);
        }

        validateExtensions("$.nonportable_extensions", root.get("nonportable_extensions"), errors);
        return errors;
    }

    public static List<String> validateModel(OssieModel model) {
        @SuppressWarnings("unchecked")
        Map<String, Object> asMap = OssieYamlCodec.jsonMapper().convertValue(model, Map.class);
        return validateMap(asMap);
    }

    private static void validateMetrics(String path, List<?> metrics, Set<String> namespace, String scope, List<String> errors) {
        for (int i = 0; i < metrics.size(); i++) {
            String mPath = path + "[" + i + "]";
            if (!(metrics.get(i) instanceof Map)) {
                errors.add(mPath + ": must be an object");
                continue;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) metrics.get(i);
            checkAllowedKeys(mPath, m, METRIC_KEYS, errors);
            if (!isNonEmptyString(m.get("name"))) {
                errors.add(mPath + ".name: required non-empty string");
            } else {
                String mn = (String) m.get("name");
                if (!namespace.add(mn)) {
                    errors.add(mPath + ".name: duplicate name '" + mn + "' in scope '" + scope + "'");
                }
            }
            validateExpression(mPath + ".expression", m.get("expression"), errors);
            validateDatatype(mPath + ".datatype", m.get("datatype"), errors);
            validateExtensions(mPath + ".nonportable_extensions", m.get("nonportable_extensions"), errors);
        }
    }

    private static void validateSource(String path, Object source, List<String> errors) {
        if (source == null) {
            errors.add(path + ": required (string or TableSource object)");
            return;
        }
        if (source instanceof String) {
            if (((String) source).isEmpty()) {
                errors.add(path + ": string source must be non-empty");
            }
            return;
        }
        if (source instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) source;
            checkAllowedKeys(path, map, TABLE_SOURCE_KEYS, errors);
            if (!"table".equals(map.get("kind"))) {
                errors.add(path + ".kind: must equal 'table'");
            }
            validateStringList(path + ".identifier", map.get("identifier"), true, errors);
            return;
        }
        errors.add(path + ": must be a string or object with kind='table'");
    }

    private static void validateExpression(String path, Object exprObj, List<String> errors) {
        if (!(exprObj instanceof Map)) {
            errors.add(path + ": required object");
            return;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> expr = (Map<String, Object>) exprObj;
        checkAllowedKeys(path, expr, EXPR_KEYS, errors);
        boolean hasSql = expr.containsKey("sql") && expr.get("sql") != null;
        boolean hasDialects = expr.containsKey("nonportable_dialects") && expr.get("nonportable_dialects") != null;
        if (!hasSql && !hasDialects) {
            errors.add(path + ": must contain at least one of 'sql' or 'nonportable_dialects'");
        }
        if (hasSql && !isNonEmptyString(expr.get("sql"))) {
            errors.add(path + ".sql: must be a non-empty string");
        }
        if (hasDialects) {
            Object dObj = expr.get("nonportable_dialects");
            if (!(dObj instanceof List) || ((List<?>) dObj).isEmpty()) {
                errors.add(path + ".nonportable_dialects: must be a non-empty array");
            } else {
                List<?> list = (List<?>) dObj;
                for (int i = 0; i < list.size(); i++) {
                    String dPath = path + ".nonportable_dialects[" + i + "]";
                    if (!(list.get(i) instanceof Map)) {
                        errors.add(dPath + ": must be an object");
                        continue;
                    }
                    @SuppressWarnings("unchecked")
                    Map<String, Object> de = (Map<String, Object>) list.get(i);
                    checkAllowedKeys(dPath, de, DIALECT_EXPR_KEYS, errors);
                    if (!isNonEmptyString(de.get("dialect"))) {
                        errors.add(dPath + ".dialect: required non-empty string");
                    }
                    if (!isNonEmptyString(de.get("expression"))) {
                        errors.add(dPath + ".expression: required non-empty string");
                    }
                }
            }
        }
    }

    private static void validateDatatype(String path, Object dt, List<String> errors) {
        if (dt != null && (!(dt instanceof String) || !VALID_DATATYPES.contains(dt))) {
            errors.add(path + ": invalid datatype '" + dt + "', allowed " + VALID_DATATYPES);
        }
    }

    private static void validateExtensions(String path, Object extObj, List<String> errors) {
        if (extObj == null) {
            return;
        }
        if (!(extObj instanceof List)) {
            errors.add(path + ": must be an array");
            return;
        }
        List<?> list = (List<?>) extObj;
        for (int i = 0; i < list.size(); i++) {
            String ePath = path + "[" + i + "]";
            if (!(list.get(i) instanceof Map)) {
                errors.add(ePath + ": must be an object");
                continue;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> ext = (Map<String, Object>) list.get(i);
            checkAllowedKeys(ePath, ext, EXT_KEYS, errors);
            if (!isNonEmptyString(ext.get("vendor_name"))) {
                errors.add(ePath + ".vendor_name: required non-empty string");
            }
            if (!(ext.get("data") instanceof Map)) {
                errors.add(ePath + ".data: required object");
            }
        }
    }

    private static void validateStringList(String path, Object val, boolean required, List<String> errors) {
        if (val == null) {
            if (required) {
                errors.add(path + ": required non-empty array of strings");
            }
            return;
        }
        if (!(val instanceof List) || ((List<?>) val).isEmpty()) {
            errors.add(path + ": must be a non-empty array of strings");
            return;
        }
        List<?> list = (List<?>) val;
        for (int i = 0; i < list.size(); i++) {
            if (!isNonEmptyString(list.get(i))) {
                errors.add(path + "[" + i + "]: must be a non-empty string");
            }
        }
    }

    private static void checkAllowedKeys(String path, Map<String, Object> map, Set<String> allowed, List<String> errors) {
        for (String key : map.keySet()) {
            if (!allowed.contains(key)) {
                errors.add(path + "." + key + ": unexpected property (additionalProperties=false)");
            }
        }
    }

    private static boolean isNonEmptyString(Object o) {
        return o instanceof String && !((String) o).isEmpty();
    }

    private static String asNonEmptyString(Object o) {
        return isNonEmptyString(o) ? (String) o : null;
    }

    private static Set<String> setOf(String... items) {
        return Collections.unmodifiableSet(new HashSet<>(Arrays.asList(items)));
    }
}
