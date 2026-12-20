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
import static org.apache.kylin.query.blacklist.SQLBlacklistItem.MAX_REGEX_CHAR_READS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.common.util.JsonUtil;
import org.apache.kylin.guava30.shaded.common.base.Strings;
import org.junit.jupiter.api.Test;

class SQLBlacklistItemTest {

    @Test
    void testFullMatchAndClearingRegex() {
        SQLBlacklistItem item = new SQLBlacklistItem();
        item.setRegex("(?i)select [a-z]{1,16}");
        item.setSql("select *");
        assertTrue(item.match("SELECT name"));
        assertTrue(item.match("select *"));
        assertFalse(item.match("select name from example"));
        assertFalse(item.match(null));

        item.setRegex(null);
        assertFalse(item.match("SELECT name"));
        assertTrue(item.match("select *"));
    }

    @Test
    void testRejectsInvalidRegexAndKeepsPreviousPattern() {
        SQLBlacklistItem item = new SQLBlacklistItem();
        item.setRegex("select (?=name).*");
        assertThrows(KylinException.class, () -> item.setRegex("["));
        assertEquals("select (?=name).*", item.getRegex());
        assertTrue(item.match("select name"));
    }

    @Test
    void testRegexReadBudgetResetsAndDoesNotAffectExactSql() {
        SQLBlacklistItem item = new SQLBlacklistItem();
        item.setRegex("a+");
        String sql = Strings.repeat("a", MAX_REGEX_CHAR_READS + 1);
        KylinException error = assertThrows(KylinException.class, () -> item.match(sql));
        assertEquals(BLACKLIST_QUERY_REJECTED.toErrorCode().getCodeString(), error.getErrorCodeString());
        assertTrue(item.match("aaa"));
        item.setSql(sql);
        assertTrue(item.match(sql));
    }

    @Test
    void testLegacyRegexDoesNotDisableExactSqlOrOtherRules() throws Exception {
        String json = "{\"blacklist_items\":[{\"id\":\"legacy\",\"regex\":\"[\","
                + "\"sql\":\"select *\"},{\"id\":\"supported\",\"regex\":\"select [a-z]+\"}]}";
        SQLBlacklist blacklist = JsonUtil.readValue(json, SQLBlacklist.class);
        assertEquals("[", blacklist.getSqlBlacklistItem("legacy").getRegex());
        assertEquals("legacy", blacklist.match("select *").getId());
        assertEquals("supported", blacklist.match("select name").getId());
    }
}
