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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * Sidecar binding YAML (*.kylin.yaml) keeping Kylin-specific physical, build,
 * join-type, measure-implementation, and governance metadata separate from the
 * portable Apache Ossie semantic model file.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({ "sidecar_version", "ossie_model", "project", "model", "partition",
        "multi_partition_desc", "segment_config", "datasets", "joins", "computed_columns",
        "columns", "measures", "governance", "acceleration" })
public class KylinSidecarBinding {

    public static final String SIDECAR_VERSION = "1.0";

    @JsonProperty("sidecar_version")
    public String sidecarVersion = SIDECAR_VERSION;

    @JsonProperty("ossie_model")
    public String ossieModel;

    public String project;

    public ModelBinding model = new ModelBinding();
    public Map<String, Object> partition;

    @JsonProperty("multi_partition_desc")
    public Map<String, Object> multiPartitionDesc;

    @JsonProperty("segment_config")
    public Map<String, Object> segmentConfig;

    public List<DatasetBinding> datasets = new ArrayList<>();
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<JoinBinding> joins = new ArrayList<>();

    @JsonProperty("computed_columns")
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<ComputedColumnBinding> computedColumns = new ArrayList<>();

    public List<ColumnBinding> columns = new ArrayList<>();
    public List<MeasureBinding> measures = new ArrayList<>();

    public GovernanceBinding governance = new GovernanceBinding();
    public AccelerationBinding acceleration = new AccelerationBinding();

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class ModelBinding {
        public String uuid;
        public String owner;
        public String version;

        @JsonProperty("management_type")
        public String managementType;

        @JsonProperty("model_type")
        public String modelType;

        @JsonProperty("storage_type")
        public Integer storageType;

        public String capacity;

        @JsonProperty("semantic_version")
        public Integer semanticVersion;

        @JsonProperty("filter_condition")
        public String filterCondition;

        @JsonProperty("fact_table")
        public String factTable;

        @JsonProperty("fact_table_alias")
        public String factTableAlias;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class DatasetBinding {
        public String alias;

        @JsonProperty("table_identity")
        public String tableIdentity;

        public String role;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class JoinBinding {
        public String relationship;
        public String table;
        public String alias;
        public String kind;

        @JsonProperty("join_type")
        public String joinType;

        @JsonProperty("join_relation_type")
        public String joinRelationType;

        public String flattenable;

        @JsonProperty("primary_table")
        public String primaryTable;

        @JsonProperty("foreign_table")
        public String foreignTable;

        @JsonProperty("non_equi_join_condition")
        public Map<String, Object> nonEquiJoinCondition;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class ComputedColumnBinding {
        public String name;
        public String uuid;

        @JsonProperty("table_identity")
        public String tableIdentity;

        @JsonProperty("table_alias")
        public String tableAlias;

        public String datatype;
        public String expression;

        @JsonProperty("inner_expression")
        public String innerExpression;

        public String comment;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class ColumnBinding {
        public int id;
        public String name;
        public String column;
        public String dataset;
        public String field;
        public String status;

        @JsonProperty("physical_datatype")
        public String physicalDatatype;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({ "id", "name", "ossie_scope", "ossie_name", "expression", "returntype",
            "parameters", "configuration", "comment", "type", "internal_ids" })
    public static class MeasureBinding {
        public int id;
        public String name;

        @JsonProperty("ossie_scope")
        public String ossieScope;

        @JsonProperty("ossie_name")
        public String ossieName;

        public String expression;
        public String returntype;
        public List<KylinModelJson.ParameterSpec> parameters;
        public Map<String, String> configuration;
        public String comment;
        public String type;

        @JsonProperty("internal_ids")
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public List<Integer> internalIds;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class GovernanceBinding {
        @JsonProperty("rls_policies")
        public List<Map<String, Object>> rlsPolicies = new ArrayList<>();

        @JsonProperty("cls_masked_columns")
        public List<String> clsMaskedColumns = new ArrayList<>();

        public Map<String, Object> tags = new LinkedHashMap<>();
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class AccelerationBinding {
        @JsonProperty("target_engine")
        public String targetEngine = "kylin";

        @JsonProperty("index_plan_ref")
        public String indexPlanRef;

        @JsonProperty("routing_policy")
        public String routingPolicy = "index_first_then_pushdown";
    }
}
