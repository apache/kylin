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

package org.apache.kylin.query.blacklist;

import static org.apache.kylin.common.exception.ServerErrorCode.BLACKLIST_QUERY_REJECTED;
import static org.apache.kylin.common.exception.ServerErrorCode.INVALID_PARAMETER;

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.common.util.RandomUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;

@JsonAutoDetect(fieldVisibility = Visibility.NONE, getterVisibility = Visibility.NONE, isGetterVisibility = Visibility.NONE, setterVisibility = Visibility.NONE)
public class SQLBlacklistItem implements java.io.Serializable {

    private static final Logger logger = LoggerFactory.getLogger(SQLBlacklistItem.class);
    static final int MAX_REGEX_CHAR_READS = 65536;

    @JsonProperty("id")
    private String id;

    @JsonProperty("regex")
    private String regex;

    @JsonProperty("sql")
    private String sql;

    @JsonProperty("concurrent_limit")
    private int concurrentLimit;

    private Pattern pattern;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public void updateRandomUuid() {
        setId(RandomUtil.randomUUIDStr());
    }

    public String getRegex() {
        return regex;
    }

    public void setRegex(String regex) {
        Pattern compiled = regex == null ? null : compileRegex(regex);
        this.regex = regex;
        this.pattern = compiled;
    }

    @JsonSetter("regex")
    private void loadRegex(String regex) {
        try {
            setRegex(regex);
        } catch (KylinException e) {
            // Keep legacy rules editable and preserve their exact SQL match.
            this.regex = regex;
            this.pattern = null;
            logger.warn("Ignoring saved SQL blacklist regex: {}", e.getMessage());
        }
    }

    private static Pattern compileRegex(String regex) {
        try {
            return Pattern.compile(regex);
        } catch (PatternSyntaxException e) {
            throw new KylinException(INVALID_PARAMETER, "Invalid SQL blacklist regex: " + e.getDescription());
        } catch (StackOverflowError e) {
            throw new KylinException(INVALID_PARAMETER, "SQL blacklist regex is too deeply nested.");
        }
    }

    public String getSql() {
        return sql;
    }

    public void setSql(String sql) {
        this.sql = sql;
    }

    public boolean match(String sql) {
        if (null != this.sql && this.sql.equals(sql)) {
            return true;
        }
        if (pattern == null || sql == null) {
            return false;
        }
        try {
            return pattern.matcher(new BudgetedSql(sql, 0, sql.length(), new ReadBudget())).matches();
        } catch (ReadLimitExceeded | StackOverflowError e) {
            throw new KylinException(BLACKLIST_QUERY_REJECTED,
                    "SQL blacklist regex evaluation limit exceeded for rule " + id + '.');
        }
    }

    public int getConcurrentLimit() {
        return concurrentLimit;
    }

    public void setConcurrentLimit(int concurrentLimit) {
        this.concurrentLimit = concurrentLimit;
    }

    // Charge reads across all views of this input. This is not a wall-clock timeout.
    private static final class BudgetedSql implements CharSequence {
        private final String sql;
        private final int start;
        private final int end;
        private final ReadBudget budget;

        private BudgetedSql(String sql, int start, int end, ReadBudget budget) {
            this.sql = sql;
            this.start = start;
            this.end = end;
            this.budget = budget;
        }

        @Override
        public int length() {
            return end - start;
        }

        @Override
        public char charAt(int index) {
            if (index < 0 || index >= length()) {
                throw new IndexOutOfBoundsException();
            }
            budget.spend(1);
            return sql.charAt(start + index);
        }

        @Override
        public CharSequence subSequence(int from, int to) {
            if (from < 0 || to > length() || from > to) {
                throw new IndexOutOfBoundsException();
            }
            return new BudgetedSql(sql, start + from, start + to, budget);
        }

        @Override
        public String toString() {
            budget.spend(length());
            return sql.substring(start, end);
        }
    }

    private static final class ReadBudget {
        private int remaining = MAX_REGEX_CHAR_READS;

        private void spend(int count) {
            remaining -= count;
            if (remaining < 0) {
                throw new ReadLimitExceeded();
            }
        }
    }

    private static final class ReadLimitExceeded extends RuntimeException {
        private ReadLimitExceeded() {
            super(null, null, false, false);
        }
    }
}
