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
import java.util.List;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Structured report describing conversion fidelity, warnings, dialect fallbacks,
 * and optional schema diff results against an existing Kylin model.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ConversionReport {

    public String direction;
    public String modelName;
    public String ossieSpecVersion = OssieModel.SPEC_VERSION;

    public int datasetCount;
    public int fieldCount;
    public int computedColumnCount;
    public int relationshipCount;
    public int datasetMetricCount;
    public int modelMetricCount;
    public int dialectFallbackCount;

    public List<Issue> issues = new ArrayList<>();
    public SchemaDiff diff;

    public void warn(String code, String path, String message) {
        issues.add(new Issue("WARN", code, path, message));
    }

    public void info(String code, String path, String message) {
        issues.add(new Issue("INFO", code, path, message));
    }

    public void error(String code, String path, String message) {
        issues.add(new Issue("ERROR", code, path, message));
    }

    public boolean hasErrors() {
        for (Issue issue : issues) {
            if ("ERROR".equals(issue.severity)) {
                return true;
            }
        }
        return false;
    }

    public String toSummaryText() {
        StringBuilder sb = new StringBuilder();
        sb.append("Conversion Report (").append(direction).append(") - model=").append(modelName).append('\n');
        sb.append("  datasets=").append(datasetCount)
                .append(", fields=").append(fieldCount)
                .append(", computedColumns=").append(computedColumnCount)
                .append(", relationships=").append(relationshipCount)
                .append(", datasetMetrics=").append(datasetMetricCount)
                .append(", modelMetrics=").append(modelMetricCount)
                .append(", dialectFallbacks=").append(dialectFallbackCount)
                .append('\n');
        if (diff != null) {
            sb.append("  diff: +datasets=").append(diff.addedDatasets.size())
                    .append(" -datasets=").append(diff.removedDatasets.size())
                    .append(" +columns=").append(diff.addedColumns.size())
                    .append(" -columns=").append(diff.removedColumns.size())
                    .append(" +measures=").append(diff.addedMeasures.size())
                    .append(" -measures=").append(diff.removedMeasures.size())
                    .append(" ~measures=").append(diff.modifiedMeasures.size())
                    .append('\n');
        }
        for (Issue issue : issues) {
            sb.append("  [").append(issue.severity).append("] ")
                    .append(issue.code).append(" @ ").append(issue.path)
                    .append(": ").append(issue.message).append('\n');
        }
        return sb.toString();
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Issue {
        public String severity;
        public String code;
        public String path;
        public String message;

        public Issue() {
        }

        public Issue(String severity, String code, String path, String message) {
            this.severity = severity;
            this.code = code;
            this.path = path;
            this.message = message;
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class SchemaDiff {
        public List<String> addedDatasets = new ArrayList<>();
        public List<String> removedDatasets = new ArrayList<>();
        public List<String> addedColumns = new ArrayList<>();
        public List<String> removedColumns = new ArrayList<>();
        public List<String> addedMeasures = new ArrayList<>();
        public List<String> removedMeasures = new ArrayList<>();
        public List<String> modifiedMeasures = new ArrayList<>();
        public List<String> breakingChanges = new ArrayList<>();
    }
}
