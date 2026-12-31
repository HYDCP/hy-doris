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

// Run serially on an isolated single-BE cluster. A hash shuffle across BEs can
// split child 0 so no individual Set build crosses 4 GiB, even with one bucket.
// Repeat with string_overflow_size and pre_serialize_keys_limit_bytes set to
// 8589934592 separately, then together. The suite never changes BE settings.
suite("test_set_operation_large_string", "p2,nonConcurrent") {
    def backends = sql_return_maparray("SHOW BACKENDS")
    assertTrue(backends.any { it.Alive == "true" && it.SystemDecommissioned == "false" },
            "SHOW BACKENDS returned no live, non-decommissioned BE")
    if (backends.size() != 1) {
        logger.info("Skipping test_set_operation_large_string: requires an isolated single BE, " +
                "found ${backends.size()} registered BEs")
        return
    }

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
    // ProfileAction flattens indentation. Start at actual operator headers, including
    // sinks that failed to report SetBuildMode, and stop at the next profile node.
    def readSinks = { String profile ->
        def lines = profile.readLines().collect { it.trim() }
        def sinks = []
        String fragment = null
        String pipeline = null
        String task = null
        lines.eachWithIndex { String line, int index ->
            if (line ==~ /Fragment \d+:.*/) {
                fragment = line.split(":")[0]
                pipeline = null
                task = null
            } else if (line.startsWith("Pipeline :")) {
                pipeline = line
                task = null
            } else if (line.startsWith("PipelineTask (index=")) {
                task = line.split(":")[0]
            } else if (line.startsWith("SET_SINK_OPERATOR (") || line.startsWith("SET_PROBE_SINK_OPERATOR (")) {
                def node = line =~ /\(id=(\d+)/
                def host = (pipeline ?: "") =~ /\(host=(.+)\):/
                assertTrue(fragment != null && task != null && host.find() && node.find(),
                        "Missing Set operator identity: " + [fragment, pipeline, task, line])
                def fields = [:]
                for (int i = index + 1; i < lines.size() && lines[i].startsWith("- "); ++i) {
                    def parts = lines[i].substring(2).split(": ", 2)
                    if (parts.size() == 2) {
                        fields[parts[0]] = parts[1]
                    }
                }
                sinks << [build: line.startsWith("SET_SINK_OPERATOR"), fields: fields,
                          location: [fragment, host.group(1), node.group(1)], task: [pipeline, task]]
            }
        }
        return sinks
    }

    def counter = { String value ->
        // UNIT counters above 1000 are printed as e.g. 4.21K (4210).
        def exact = value =~ /\((\d+)\)$/
        return exact.find() ? exact.group(1).toLong() : value.toLong()
    }
    def checkProfile = { String token, String mode, int inputRows, boolean serialized ->
        def builds = []
        def probes = []
        String queryId = null
        def required = ["SetBuildMode", "InputRows", "WideStringConvertedCols", "WideSerializedKeyRows"]
        for (int retry = 0; retry < 30; ++retry) {
            if (queryId == null) {
                def item = profiles.getProfileList().find { it["Sql Statement"].toString().contains(token) }
                queryId = item?.get("Profile ID")?.toString()
            }
            if (queryId != null) {
                def profile = profiles.getProfile(queryId)
                if (profile.contains("Execution Profile " + queryId)) {
                    def sinks = readSinks(profile)
                    builds = sinks.findAll { it.build }
                    probes = sinks.findAll { !it.build }
                    // Each query below has exactly one binary Set operation.
                    if (builds && builds.countBy { it.location } == probes.countBy { it.location } &&
                            builds.every { it.fields.keySet().containsAll(required) } &&
                            builds.any { counter(it.fields.InputRows) == inputRows }) {
                        break
                    }
                }
            }
            sleep(1000)
        }
        assertTrue(!builds.isEmpty(), "No Set build profile for " + token)
        assertEquals(probes.countBy { it.location }, builds.countBy { it.location })
        assertEquals(builds.size(), builds.collect { [it.location, it.task] }.toSet().size())
        int fullBuilds = 0
        builds.each { sink ->
            def fields = sink.fields
            logger.info("Set build query {} location {} task {} fields {}", queryId, sink.location, sink.task, fields)
            assertTrue(fields.keySet().containsAll(required), "Incomplete Set profile for " + queryId)
            assertEquals(mode, fields.SetBuildMode)
            long rows = counter(fields.InputRows)
            if (rows == 0) {
                assertTrue(!fields.containsKey("SetWideMergeEligible"))
            } else {
                // Never sum several narrow builds to reach the expected child-0 size.
                assertEquals(inputRows as long, rows,
                        "Expected all child-0 rows in one Set build. Check single-BE placement and the plan for " +
                        queryId + " at " + sink.location + " " + sink.task)
                assertEquals((mode == "NORMAL").toString(), fields.SetWideMergeEligible)
                ++fullBuilds
            }
            assertEquals(rows >= 4096 ? 1L : 0L, counter(fields.WideStringConvertedCols))
            assertEquals(serialized ? rows : 0L, counter(fields.WideSerializedKeyRows))
        }
        assertEquals(1, fullBuilds, "Expected exactly one nonempty Set build for " + queryId)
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

    def checkNullableIntersect = { int rows ->
        String token = UUID.randomUUID().toString()
        def result = sql """
            SELECT '${token}', COUNT(*), COUNT(v), COUNT(DISTINCT LEFT(v, 6)),
                   SUM(IF(v = CONCAT(LEFT(v, 6), REPEAT('x', 1048564), LEFT(v, 6)), 1, 0))
            FROM (
                SELECT v FROM test_set_op_nullable
                INTERSECT
                SELECT v FROM test_set_op_nullable
            ) r
        """
        // The two additional NULL inputs collapse to one distinct result.
        assertEquals([rows == 4212 ? 4211L : 4210L, 4210L, 4210L, 4210L],
                result[0].drop(1).collect { it as long })
        checkProfile(token, "NORMAL", rows, true)
    }
    checkNullableIntersect(4210)
    sql "INSERT INTO test_set_op_nullable VALUES (4210, NULL), (4211, NULL)"
    checkTable("test_set_op_nullable", 4212)
    checkNullableIntersect(4212)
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
    def connection = sql "SELECT CONNECTION_ID()"
    def hintError = guarded.replace("SELECT COUNT(*)",
            "SELECT /*+ SET_VAR(enable_set_operation_build_guard=true) */ COUNT(*)")
    test {
        sql hintError
        exception "Set build guard"
    }
    assertEquals(connection, sql("SELECT CONNECTION_ID()"))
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
