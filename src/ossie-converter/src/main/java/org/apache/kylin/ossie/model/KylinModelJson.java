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
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Lightweight standalone representation of Apache Kylin 5 NDataModel, TABLE_INFO,
 * and COMPUTE_COLUMN JSON metadata. Decoupled from kylin-core-metadata / Hadoop / Spark.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public class KylinModelJson {

    public String uuid;

    @JsonProperty("last_modified")
    public Long lastModified;

    @JsonProperty("create_time")
    public Long createTime;

    public String version = "4.0.0.0";
    public String project;
    public String alias;
    public String owner;
    public String description;

    @JsonProperty("fact_table")
    public String factTable;

    @JsonProperty("fact_table_alias")
    public String factTableAlias;

    @JsonProperty("management_type")
    public String managementType = "MODEL_BASED";

    @JsonProperty("join_tables")
    public List<JoinTable> joinTables = new ArrayList<>();

    @JsonProperty("filter_condition")
    public String filterCondition;

    @JsonProperty("partition_desc")
    public Map<String, Object> partitionDesc;

    public String capacity = "MEDIUM";

    @JsonProperty("segment_config")
    public Map<String, Object> segmentConfig;

    @JsonProperty("data_check_desc")
    public Map<String, Object> dataCheckDesc;

    @JsonProperty("semantic_version")
    public Integer semanticVersion = 0;

    @JsonProperty("storage_type")
    public Integer storageType = 3;

    @JsonProperty("model_type")
    public String modelType = "BATCH";

    @JsonProperty("all_named_columns")
    public List<NamedColumn> allNamedColumns = new ArrayList<>();

    @JsonProperty("all_measures")
    public List<Measure> allMeasures = new ArrayList<>();

    @JsonProperty("computed_columns")
    public List<ComputedColumn> computedColumns = new ArrayList<>();

    @JsonProperty("computed_column_uuids")
    public List<String> computedColumnUuids = new ArrayList<>();

    @JsonProperty("multi_partition_desc")
    public Map<String, Object> multiPartitionDesc;

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class JoinTable {
        public String table;
        public String kind = "LOOKUP";
        public String alias;
        public JoinSpec join;
        public String flattenable = "flatten";

        @JsonProperty("join_relation_type")
        public String joinRelationType = "MANY_TO_ONE";
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class JoinSpec {
        public String type = "LEFT";

        @JsonProperty("primary_key")
        public List<String> primaryKey = new ArrayList<>();

        @JsonProperty("foreign_key")
        public List<String> foreignKey = new ArrayList<>();

        @JsonProperty("non_equi_join_condition")
        public Map<String, Object> nonEquiJoinCondition;

        @JsonProperty("primary_table")
        public String primaryTable;

        @JsonProperty("foreign_table")
        public String foreignTable;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class NamedColumn {
        public int id;
        public String name;
        public String column;
        public String status;
        public Boolean tomb;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Measure {
        public String name;
        public FunctionSpec function;
        public String column;
        public String comment;
        public int id;
        public String type = "NORMAL";
        public Boolean tomb;

        @JsonProperty("internal_ids")
        public List<Integer> internalIds = new ArrayList<>();
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class FunctionSpec {
        public String expression;
        public List<ParameterSpec> parameters = new ArrayList<>();
        public String returntype;
        public Map<String, String> configuration;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class ParameterSpec {
        public String type;
        public String value;

        public ParameterSpec() {
        }

        public ParameterSpec(String type, String value) {
            this.type = type;
            this.value = value;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class ComputedColumn {
        public String uuid;
        public String project;
        public String tableIdentity;
        public String tableAlias;
        public String columnName;
        public String expression;
        public String innerExpression;
        public String datatype;
        public String comment;
    }

    /**
     * Representation of Kylin TABLE_INFO/*.json metadata used to enrich column types & comments.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class TableInfo {
        public String name;
        public String database;
        public List<TableColumn> columns = new ArrayList<>();

        public String fullName() {
            if (database != null && !database.isEmpty()) {
                return database + "." + name;
            }
            return name;
        }

        public Map<String, TableColumn> columnMapUpper() {
            Map<String, TableColumn> map = new LinkedHashMap<>();
            if (columns != null) {
                for (TableColumn c : columns) {
                    if (c.name != null) {
                        map.put(c.name.toUpperCase(Locale.ROOT), c);
                    }
                }
            }
            return map;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class TableColumn {
        public String id;
        public String name;
        public String datatype;
        public String comment;

        @JsonProperty("case_sensitive_name")
        public String caseSensitiveName;
    }
}
