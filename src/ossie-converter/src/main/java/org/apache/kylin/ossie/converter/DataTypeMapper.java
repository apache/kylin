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

import java.util.Locale;

/**
 * Bidirectional mapper between Kylin/Hive SQL physical datatypes and
 * Apache Ossie 0.3.0.dev0 logical datatypes.
 */
public final class DataTypeMapper {

    private DataTypeMapper() {
    }

    public static String kylinToOssie(String kylinType) {
        if (kylinType == null || kylinType.trim().isEmpty()) {
            return null;
        }
        String t = kylinType.trim().toLowerCase(Locale.ROOT);
        int paren = t.indexOf('(');
        String base = paren >= 0 ? t.substring(0, paren).trim() : t;

        switch (base) {
            case "varchar":
            case "char":
            case "string":
            case "text":
                return "String";
            case "tinyint":
            case "smallint":
            case "int":
            case "integer":
            case "bigint":
            case "long":
                return "Integer";
            case "decimal":
            case "numeric":
                return "Decimal";
            case "float":
            case "double":
            case "real":
                return "Float";
            case "boolean":
            case "bool":
                return "Boolean";
            case "date":
                return "Date";
            case "time":
                return "Time";
            case "timestamp":
            case "datetime":
                return "DateTime";
            case "timestamptz":
            case "timestamp_tz":
                return "DateTimeTz";
            case "bitmap":
            case "hllc":
            case "percentile":
            case "topn":
            case "array":
            case "map":
            case "struct":
            case "binary":
            case "varbinary":
                return "Opaque";
            default:
                if (base.startsWith("hllc") || base.startsWith("percentile") || base.startsWith("bitmap")
                        || base.startsWith("topn") || base.startsWith("array<") || base.startsWith("map<")) {
                    return "Opaque";
                }
                return "Opaque";
        }
    }

    public static boolean isTemporalOssieType(String ossieType) {
        return "Date".equals(ossieType) || "Time".equals(ossieType)
                || "DateTime".equals(ossieType) || "DateTimeTz".equals(ossieType);
    }

    public static String ossieCardinalityFromKylin(String kylinJoinRelation) {
        if (kylinJoinRelation == null || kylinJoinRelation.trim().isEmpty()) {
            return "ManyToOne";
        }
        switch (kylinJoinRelation.trim().toUpperCase(Locale.ROOT)) {
            case "MANY_TO_ONE":
                return "ManyToOne";
            case "ONE_TO_ONE":
                return "OneToOne";
            case "ONE_TO_MANY":
                return "OneToMany";
            default:
                return null;
        }
    }

    public static String kylinCardinalityFromOssie(String ossieCardinality) {
        if (ossieCardinality == null || ossieCardinality.trim().isEmpty()) {
            return "MANY_TO_ONE";
        }
        switch (ossieCardinality) {
            case "ManyToOne":
                return "MANY_TO_ONE";
            case "OneToOne":
                return "ONE_TO_ONE";
            case "OneToMany":
                return "ONE_TO_MANY";
            default:
                return "MANY_TO_ONE";
        }
    }
}
