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

package org.apache.kylin.ossie.model;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * POJOs representing Apache Ossie Core Metadata Specification (0.3.0.dev0).
 * Field names match https://github.com/apache/ossie/blob/main/core-spec/ossie-schema.json strictly.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({ "version", "name", "description", "ai_context", "datasets",
        "relationships", "metrics", "nonportable_extensions" })
public class OssieModel {

    public static final String SPEC_VERSION = "0.3.0.dev0";
    public static final String VENDOR_KYLIN = "apache-kylin";
    public static final String DIALECT_KYLIN_MEASURE = "KYLIN_MEASURE";
    public static final String DIALECT_KYLIN_CC = "KYLIN_CC_SQL";

    public String version = SPEC_VERSION;
    public String name;
    public String description;

    @JsonProperty("ai_context")
    public AIContext aiContext;

    public List<Dataset> datasets = new ArrayList<>();
    public List<Relationship> relationships;
    public List<Metric> metrics;

    @JsonProperty("nonportable_extensions")
    public List<NonportableExtension> nonportableExtensions;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class AIContext {
        public String instructions;
        public List<String> synonyms;
        public List<String> examples;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class NonportableExtension {
        @JsonProperty("vendor_name")
        public String vendorName;
        public Map<String, Object> data = new LinkedHashMap<>();

        public NonportableExtension() {
        }

        public NonportableExtension(String vendorName, Map<String, Object> data) {
            this.vendorName = vendorName;
            this.data = data;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class DialectExpression {
        public String dialect;
        public String expression;

        public DialectExpression() {
        }

        public DialectExpression(String dialect, String expression) {
            this.dialect = dialect;
            this.expression = expression;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Expression {
        public String sql;

        @JsonProperty("nonportable_dialects")
        public List<DialectExpression> nonportableDialects;

        public Expression() {
        }

        public Expression(String sql) {
            this.sql = sql;
        }

        public void addDialect(String dialect, String expression) {
            if (nonportableDialects == null) {
                nonportableDialects = new ArrayList<>();
            }
            nonportableDialects.add(new DialectExpression(dialect, expression));
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Dimension {
        @JsonProperty("is_time")
        public Boolean isTime;

        public Dimension() {
        }

        public Dimension(Boolean isTime) {
            this.isTime = isTime;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class FieldExtendedMetadata {
        @JsonProperty("default_aggregation")
        public String defaultAggregation;

        @JsonProperty("default_time_granularity")
        public String defaultTimeGranularity;

        public Boolean hidden;

        @JsonProperty("group_labels")
        public List<String> groupLabels;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class MetricExtendedMetadata {
        @JsonProperty("desired_direction")
        public String desiredDirection;

        public Boolean hidden;

        @JsonProperty("group_labels")
        public List<String> groupLabels;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({ "name", "expression", "datatype", "dimension", "label", "display_name",
            "description", "ai_context", "extended_metadata", "nonportable_extensions" })
    public static class Field {
        public String name;
        public Expression expression;
        public Dimension dimension;
        public String label;

        @JsonProperty("display_name")
        public String displayName;

        public String description;
        public String datatype;

        @JsonProperty("ai_context")
        public AIContext aiContext;

        @JsonProperty("extended_metadata")
        public FieldExtendedMetadata extendedMetadata;

        @JsonProperty("nonportable_extensions")
        public List<NonportableExtension> nonportableExtensions;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class TableSource {
        public String kind = "table";
        public List<String> identifier = new ArrayList<>();

        public TableSource() {
        }

        public TableSource(List<String> identifier) {
            this.kind = "table";
            this.identifier = identifier;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({ "name", "source", "primary_key", "unique_keys", "description",
            "ai_context", "fields", "metrics", "nonportable_extensions" })
    public static class Dataset {
        public String name;
        /**
         * Either a String or a {@link TableSource} (serialized as map with kind="table").
         */
        public Object source;

        @JsonProperty("primary_key")
        public List<String> primaryKey;

        @JsonProperty("unique_keys")
        public List<List<String>> uniqueKeys;

        public String description;

        @JsonProperty("ai_context")
        public AIContext aiContext;

        public List<Field> fields;
        public List<Metric> metrics;

        @JsonProperty("nonportable_extensions")
        public List<NonportableExtension> nonportableExtensions;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({ "name", "from", "to", "from_columns", "to_columns", "cardinality",
            "ai_context", "nonportable_extensions" })
    public static class Relationship {
        public String name;
        public String from;
        public String to;

        @JsonProperty("from_columns")
        public List<String> fromColumns = new ArrayList<>();

        @JsonProperty("to_columns")
        public List<String> toColumns = new ArrayList<>();

        /** One of ManyToOne, OneToOne, OneToMany. */
        public String cardinality;

        @JsonProperty("ai_context")
        public AIContext aiContext;

        @JsonProperty("nonportable_extensions")
        public List<NonportableExtension> nonportableExtensions;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({ "name", "expression", "datatype", "display_name", "description",
            "ai_context", "extended_metadata", "nonportable_extensions" })
    public static class Metric {
        public String name;
        public Expression expression;

        @JsonProperty("display_name")
        public String displayName;

        public String description;
        public String datatype;

        @JsonProperty("ai_context")
        public AIContext aiContext;

        @JsonProperty("extended_metadata")
        public MetricExtendedMetadata extendedMetadata;

        @JsonProperty("nonportable_extensions")
        public List<NonportableExtension> nonportableExtensions;
    }
}
