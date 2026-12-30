// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import org.apache.doris.regression.action.ProfileAction

// Run serially on an isolated cluster. Repeat with each BE threshold set to
// 8589934592, then with both set. This suite never changes global BE settings.
suite("test_set_operation_large_string", "p2,nonConcurrent") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_set_operation_build_guard = false"
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET batch_size = 128"
    sql "SET disable_nereids_rules = 'INFER_SET_OPERATOR_DISTINCT'"
    sql "DROP TABLE IF EXISTS test_set_op_large_string"
    sql "DROP TABLE IF EXISTS test_set_op_nullable"
    sql """
        CREATE TABLE test_set_op_large_string (
            id INT NOT NULL, v STRING NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE TABLE test_set_op_nullable (
            id INT NOT NULL, v STRING NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    for (int start = 0; start < 4210; start += 500) {
        int rows = Math.min(500, 4210 - start)
        int upper = start + rows
        sql """
            INSERT INTO test_set_op_large_string
            SELECT id, CONCAT(tag, REPEAT('x', 1048564), tag)
            FROM (
                SELECT number + $start AS id,
                       LPAD(CAST(number + $start AS STRING), 6, '0') AS tag
                FROM numbers("number" = "$rows")
            ) s
        """
        sql """
            INSERT INTO test_set_op_nullable
            SELECT id, v FROM test_set_op_large_string WHERE id >= $start AND id < $upper
        """
    }

    // Compare full strings on the BE. Return only tags and lengths to the driver.
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    def profiles = new ProfileAction(context)
    def checkProfile = { String token, String mode, int inputRows, boolean serialized ->
        String profile = ""
        for (int retry = 0; retry < 30; ++retry) {
            def item = profiles.getProfileList().find { it["Sql Statement"].toString().contains(token) }
            if (item != null) {
                profile = profiles.getProfile(item["Profile ID"].toString())
                if (profile.contains("SetBuildMode: ") && profile.contains("WideSerializedKeyRows: ")) {
                    logger.info("Set build query ${item['Profile ID']} token ${token}")
                    break
                }
            }
            sleep(1000)
        }
        // Read each sink separately. Summing fragments could hide a distributed
        // build where no individual string column crossed the 32-bit limit.
        def lines = profile.readLines().collect { it.trim() }
        def sinks = []
        lines.eachWithIndex { String line, int index ->
            if (line.startsWith("- SetBuildMode: ")) {
                assertEquals("- SetBuildMode: " + mode, line)
                def fields = [:]
                for (int i = index + 1; i < lines.size() && lines[i].startsWith("- "); ++i) {
                    def parts = lines[i].substring(2).split(": ", 2)
                    if (parts.size() == 2) {
                        fields[parts[0]] = parts[1]
                    }
                }
                sinks << fields
            }
        }
        def counter = { String value ->
            if (value == null) {
                return -1
            }
            // RuntimeProfile.printCounter prints large UNIT values as e.g. 4.21K (4210).
            def exact = value =~ /\((\d+)\)$/
            return exact.find() ? exact.group(1).toInteger() : value.toInteger()
        }
        assertTrue(sinks.any { fields ->
            fields.SetWideMergeEligible == (mode == "NORMAL").toString() &&
                    counter(fields.InputRows) == inputRows &&
                    counter(fields.WideStringConvertedCols) == (inputRows > 4096 ? 1 : 0) &&
                    counter(fields.WideSerializedKeyRows) == (serialized ? inputRows : 0)
        }, "Missing single-instance evidence for " + token)
    }
    def checkTable = { String table, int rows ->
        def counts = sql """SELECT COUNT(*), COUNT(DISTINCT id), COUNT(v), SUM(LENGTH(v))
                            FROM ${table}"""
        assertEquals([rows as long, rows as long, 4210L, 4414504960L], counts[0].collect { it as long })
    }
    checkTable("test_set_op_large_string", 4210)
    checkTable("test_set_op_nullable", 4210)

    def boundary = [0L, 4095L, 4096L, 4209L]
    def checkDifference = { String table, boolean composite, boolean withNull, boolean excludeNull ->
        String token = UUID.randomUUID().toString()
        String keys = composite ? "id, v" : "v"
        String id = composite ? "id" : "CAST(LEFT(v, 6) AS INT)"
        String tag = composite ? "LPAD(CAST(id AS STRING), 6, '0')" : "LEFT(v, 6)"
        String predicate = excludeNull ? "" : "id < 4210 AND"
        def result = sql """
            SELECT '${token}', ${id} AS row_id, LENGTH(v),
                   IF(v IS NULL, -1, IF(v = CONCAT(${tag}, REPEAT('x', 1048564), ${tag}), 1, 0))
            FROM (
                SELECT ${keys} FROM ${table}
                EXCEPT
                SELECT ${keys} FROM ${table}
                WHERE ${predicate} id NOT IN (0, 4095, 4096, 4209)
            ) r
            ORDER BY v IS NULL, row_id
        """
        def expected = boundary.collect { [it, 1048576L, 1L] }
        if (withNull && !excludeNull) {
            expected += composite ? [[4210L, null, -1L], [4211L, null, -1L]] : [[null, null, -1L]]
        }
        assertEquals(expected, result.collect { row -> row.drop(1).collect { it == null ? null : it as long } })
        checkProfile(token, "NORMAL", withNull ? 4212 : 4210, table == "test_set_op_nullable")
    }
    checkDifference("test_set_op_large_string", false, false, false)
    checkDifference("test_set_op_nullable", false, false, false)
    checkDifference("test_set_op_nullable", true, false, false)

    for (String op : ["INTERSECT", "EXCEPT"]) {
        String token = UUID.randomUUID().toString()
        def result = sql """
            SELECT '${token}', COUNT(*), COUNT(DISTINCT LEFT(v, 6)),
                   SUM(IF(v = CONCAT(LEFT(v, 6), REPEAT('x', 1048564), LEFT(v, 6)), 1, 0))
            FROM (
                SELECT v FROM test_set_op_large_string
                ${op}
                SELECT v FROM test_set_op_large_string
            ) r
        """
        def expected = op == "INTERSECT" ? [4210L, 4210L, 4210L] : [0L, 0L, null]
        assertEquals(expected, result[0].drop(1).collect { it == null ? null : it as long })
        checkProfile(token, "NORMAL", 4210, false)
    }

    sql "INSERT INTO test_set_op_nullable VALUES (4210, NULL), (4211, NULL)"
    checkTable("test_set_op_nullable", 4212)
    checkDifference("test_set_op_nullable", false, true, false)
    checkDifference("test_set_op_nullable", true, true, false)
    checkDifference("test_set_op_nullable", false, true, true)
    def nulls = sql """
        SELECT COUNT(*), COUNT(v) FROM (
            SELECT v FROM test_set_op_nullable
            INTERSECT
            SELECT v FROM test_set_op_nullable WHERE id = 4210
        ) r
    """
    assertEquals([1L, 0L], nulls[0].collect { it as long })

    def small = { String hint, String mode ->
        String token = UUID.randomUUID().toString()
        def rows = sql """
            SELECT ${hint} '${token}', LEFT(v, 6) FROM (
                SELECT v FROM test_set_op_nullable WHERE id < 3
                EXCEPT
                SELECT v FROM test_set_op_nullable WHERE id < 2
            ) r ORDER BY 2
        """
        assertEquals([[token, "000002"]], rows)
        checkProfile(token, mode, 3, false)
    }
    def guarded = """
        SELECT COUNT(*) FROM (
            SELECT v FROM test_set_op_nullable
            EXCEPT
            SELECT v FROM test_set_op_nullable WHERE id NOT IN (0, 4095, 4096, 4209)
        ) r
    """
    small("/*+ SET_VAR(enable_set_operation_build_guard=true) */", "GUARD_SESSION")
    small("", "NORMAL")
    sql "SET enable_set_operation_build_guard = true"
    try {
        test {
            sql guarded
            exception "Set build guard"
        }
        small("", "GUARD_SESSION")
        small("/*+ SET_VAR(enable_set_operation_build_guard=false) */", "NORMAL")
        small("", "GUARD_SESSION")
    } finally {
        sql "SET enable_set_operation_build_guard = false"
    }
    small("", "NORMAL")
}
