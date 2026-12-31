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

suite("datetimev2_rf_pushdown") {
    jdbc_sql "DROP TABLE IF EXISTS a1_fact_key"
    jdbc_sql "DROP TABLE IF EXISTS a1_fact_value"
    jdbc_sql "DROP TABLE IF EXISTS a1_status"
    jdbc_sql """
        CREATE TABLE a1_fact_key (
            row_date DATETIMEV2(0) NOT NULL, id BIGINT NOT NULL
        ) DUPLICATE KEY(row_date, id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    jdbc_sql """
        CREATE TABLE a1_fact_value (
            id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    jdbc_sql """
        CREATE TABLE a1_status (
            batch_id INT NOT NULL, busi_date VARCHAR(32) NULL, flag VARCHAR(1) NOT NULL
        ) DUPLICATE KEY(batch_id)
        DISTRIBUTED BY HASH(batch_id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    jdbc_sql """
        INSERT INTO a1_fact_value VALUES
            (1, '2026-12-14 00:00:00'), (2, '2026-12-15 00:00:00'),
            (2, '2026-12-15 00:00:00'), (3, '2026-12-15 00:00:01'),
            (4, '2026-12-16 00:00:00'), (5, '2026-12-29 15:00:00'),
            (6, '2026-12-29 15:15:00'), (7, '2026-12-29 15:30:00'),
            (7, '2026-12-29 15:30:00'), (8, '2026-12-29 15:45:00'),
            (9, '2026-12-29 23:59:59'), (10, '2026-12-30 00:00:00')
    """
    jdbc_sql "INSERT INTO a1_fact_key SELECT row_date, id FROM a1_fact_value"
    jdbc_sql """
        INSERT INTO a1_status VALUES
            (1, '2026-12-14 00:00:00', '0'), (1, '2026-12-15 00:00:00', '0'),
            (1, '2026-12-16 00:00:00', '1'), (2, '2026-12-15 00:00:00.000001', '0'),
            (3, NULL, '0'), (4, '2026-12-15 00:00:00.000000', '0'),
            (4, '2026-12-15 00:00:00.000001', '0'), (5, '2026-12-29 15:00:00', '0'),
            (5, '2026-12-29 15:15:00', '0'), (5, '2026-12-29 15:30:00', '0'),
            (5, '2026-12-29 15:45:00', '1'), (6, '2026-12-29 23:59:59', '0'),
            (7, '2026-12-29 23:59:59.999999', '0'), (8, '2026-12-30 00:00:00', '0')
    """

    def rf = olapRfChecks()
    def a1 = 'enable_olap_datetimev2_rf_pushdown'
    def counters = ['DateTimeV2RFApplied']
    def readSwitch = { (jdbc_sql "SHOW VARIABLES LIKE '$a1'")[0][1] }
    def hint = "/*+ SET_VAR(enable_olap_datetimev2_rf_pushdown=true) */"
    rf.withVars([(a1): false, disable_join_reorder: true, enable_runtime_filter_prune: false,
                 enable_query_cache: false, enable_sql_cache: false, runtime_filter_mode: 'GLOBAL',
                 runtime_filter_type: 'IN', ignore_runtime_filter_ids: '', fuzzy_disable_runtime_filter_in_be: false]) {
        def disabled = readSwitch()
        ["off", "baseline", "pushdown"].each { mode ->
            jdbc_sql "SET runtime_filter_mode='${mode == 'off' ? 'OFF' : 'GLOBAL'}'"
            def prefix = mode == "pushdown" ? hint : ""
            def filters = ["IN", "MIN_MAX", "IN_OR_BLOOM_FILTER", "MIN_MAX,IN_OR_BLOOM_FILTER"]
            for (filter in (mode == "off" ? ["IN"] : filters)) {
                jdbc_sql "SET runtime_filter_type='${filter}'"
                for (table in ["a1_fact_key", "a1_fact_value"]) {
                    // Midnight, fractional second, all NULL and empty aggregate input.
                    for (batch in [1, 2, 3, 99]) {
                        def from = """
                            FROM ${table} WHERE row_date IN (
                                SELECT MAX(busi_date) FROM a1_status
                                WHERE batch_id = ${batch} AND flag = '0'
                            )
                        """
                        def ids = jdbc_sql "SELECT ${prefix} id ${from} ORDER BY id"
                        assertEquals(batch == 1 ? [[2L], [2L]] : [], ids)
                        def count = jdbc_sql "SELECT ${prefix} COUNT(*) ${from}"
                        assertEquals(batch == 1 ? 2L : 0L, count[0][0])
                    }
                }
            }

            jdbc_sql "SET runtime_filter_type='IN'"
            // Both elements must reach the same IN filter without a MAX aggregate.
            "qt_mixed_${mode}"("""
                SELECT ${prefix} id, row_date FROM a1_fact_value
                WHERE row_date IN (SELECT busi_date FROM a1_status WHERE batch_id = 4 AND flag = '0')
                ORDER BY id, row_date
            """)

            jdbc_sql "SET runtime_filter_type='MIN_MAX,IN_OR_BLOOM_FILTER'"
            "qt_batches_${mode}"("""
                SELECT ${prefix} id, row_date FROM a1_fact_key
                WHERE row_date IN (
                    SELECT MAX(busi_date) FROM a1_status
                    WHERE batch_id BETWEEN 5 AND 8 AND flag = '0' GROUP BY batch_id
                ) ORDER BY id, row_date
            """)
            "qt_left_${mode}"("""
                SELECT ${prefix} l.id, f.row_date FROM (SELECT 7 AS id UNION ALL SELECT 8) l
                LEFT JOIN a1_fact_value f ON l.id = f.id AND f.row_date = (
                    SELECT MAX(busi_date) FROM a1_status WHERE batch_id = 5 AND flag = '0'
                ) ORDER BY l.id, f.row_date
            """)
            assertEquals(disabled, readSwitch())
        }
        test {
            sql "SELECT ${hint} missing_a1_column FROM a1_fact_value"
            exception "Unknown column"
        }
        assertEquals(disabled, readSwitch())
    }

    // Exercise polling and rejection without relying on a late or missing BE report.
    def checkReader = {
        def id = 'a-b'
        def scans = [[id: 5, table: 'fact', tablets: 4]]
        def detail = { host, state, count ->
            """    Fragment 2:
      Pipeline :0  (host=$host):
        PipelineTask (index=0):
          - TaskState: $state
          - WakeUpEarly: false
            OLAP_SCAN_OPERATOR (id=5. table name = fact(fact)):
              - TabletNum: 2
              - DateTimeV2RFApplied: $count
"""
        }
        def reply = { text -> [status: 200, body: groovy.json.JsonOutput.toJson([code: 0, data: text])] }
        def missing = [status: 200, body: '{"code":1,"data":"ID a-b does not exist"}']
        def prefix = "MergedProfile:\n   - TabletNum: 4\nExecution Profile a-b:\n"
        def first = detail("be1", "Finished", "1")
        def second = detail("be2", "Finished", "0")
        def sequence = [missing, reply(prefix + first),
                        reply(prefix + first + second.replace('Finished', 'Runnable')),
                        reply(prefix + first + second.replace('DateTimeV2RFApplied', 'Other')),
                        reply(prefix + first + second + first)]
        def result = rf.awaitSnapshot(id, scans, counters, { sequence.remove(0) }, 3000L, 0L)
        assert sequence.empty && result.rows*.DateTimeV2RFApplied == [1L, 0L]
        def rejects = { response ->
            try {
                rf.snapshot(id, response.status, response.body, scans, counters)
            } catch (AssertionError | IllegalArgumentException | groovy.json.JsonException expected) {
                return
            }
            assert false : "Invalid profile accepted"
        }
        rejects([status: 401, body: ''])
        rejects([status: 200, body: '{bad'])
        rejects([status: 200, body: '{"code":1,"data":"ID c-d does not exist"}'])
        rejects([status: 200, body: '{"code":2,"data":"error"}'])
        rejects(reply(null))
        rejects(reply('This profile is not complete'))
        rejects(reply('Execution Profile c-d:\n'))
        rejects(reply(prefix + first + first.replace('Applied: 1', 'Applied: 0')))
        rejects(reply(prefix + first.replace('TabletNum: 2', 'TabletNum: unknown')))
        rejects(reply(prefix + first.replace('TabletNum: 2', 'TabletNum: 5')))
        for (def incomplete : [missing, reply(prefix + first)]) {
            boolean timedOut = false
            try {
                rf.awaitSnapshot(id, scans, counters, { incomplete }, 40L, 10L)
            } catch (IllegalStateException failure) {
                timedOut = failure.message.contains('timed out')
            }
            assert timedOut
        }
    }
    checkReader()

    def options = [enable_olap_datetimev2_rf_pushdown: false, group_commit: "off_mode"]
    rf.checkRestore([:], options)
    rf.withProfile(options) {
        def status = "SELECT MAX(busi_date) FROM a1_status WHERE batch_id = 5 AND flag = '0'"
        def matches = "row_date IN ($status)"
        def castIn = ~/(?i)RF\d+\[in\]\s*->\s*cast\(row_date(?:\[#\d+\])?\s+as\s+datetimev2\(6\)\)/
        def capture = { table, query, expected ->
            def scan = rf.capture(query, expected, [[table: table, partitions: 1, tablets: 1]],
                    counters + ['DateTimeV2RFCandidates'])[0]
            assert scan.plan =~ castIn : scan.plan
            assert scan.rows.size() == 1
            def row = scan.rows[0]
            assert row.RealRuntimeFilterType == 'in' : row
            return row
        }
        def checkTable = { table, expected, safe ->
            String query = "SELECT id FROM $table WHERE $matches ORDER BY id"
            [false, true].each { enabled ->
                rf.set(a1, enabled)
                def row = capture(table, query, expected)
                assert row.DateTimeV2RFApplied == (enabled && safe ? 1 : 0) : row
                if (enabled) {
                    assert row.DateTimeV2RFCandidates == 1 : row
                    if (!safe) {
                        assert row.DateTimeV2RFSkipReasons == 'UnsafeColumn=1' : row
                    }
                }
            }
        }
        checkTable("a1_fact_key", [[7L], [7L]], true)
        checkTable("a1_fact_value", [[7L], [7L]], true)

        // The MAX returns one NULL row even for empty input. Only the last query builds zero rows.
        def raw = "SELECT busi_date FROM a1_status WHERE batch_id = 99 AND flag = '0'"
        def empty = status.replace("batch_id = 5", "batch_id = 99")
        def nulls = status.replace("batch_id = 5", "batch_id = 3")
        assertEquals([[null]], jdbc_sql(empty))
        assertEquals([[null]], jdbc_sql(nulls))
        assertEquals([], jdbc_sql(raw))
        for (def mode : ['off', 'baseline', 'pushdown']) {
            rf.set('runtime_filter_mode', mode == 'off' ? 'OFF' : 'GLOBAL')
            rf.set(a1, mode == 'pushdown')
            [nulls, empty, raw].each { build ->
                String query = "SELECT id FROM a1_fact_value WHERE row_date IN ($build) ORDER BY id"
                if (build == raw) {
                    rf.capture(query, [], [[table: 'a1_status', partitions: 1, tablets: 1]], ['RowsProduced']) {
                        plan, text ->
                        assert plan.contains('HASH JOIN') && !plan.contains('VEMPTYSET') : plan
                        def execution = text.substring(text.indexOf('Execution Profile '))
                        def inputs = (execution =~ /(?s)HASH_JOIN_SINK_OPERATOR \(id=.*?- InputRows:\s*(\d+)/)
                        assert inputs.count > 0 && inputs.every { it[1] == '0' } : plan
                    }.each { scan -> assert scan.rows.every { it.RowsProduced == 0 } }
                } else {
                    assertEquals([], jdbc_sql(query))
                }
            }
        }
        rf.set('runtime_filter_type', 'IN')
        String time = "2026-12-29 15:30:00"
        jdbc_sql "DROP TABLE IF EXISTS a1_nullable"
        jdbc_sql """CREATE TABLE a1_nullable (id BIGINT, row_date DATETIMEV2(0) NULL)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        jdbc_sql """INSERT INTO a1_nullable VALUES (1, NULL), (2, '$time'), (2, '$time'),
                (3, '2026-12-29 15:45:00')"""
        checkTable("a1_nullable", [[2L], [2L]], true)
        [false, true].each { enabled ->
            rf.set(a1, enabled)
            for (def batch : ['5', '3', '3,5']) {
                def build = "SELECT MAX(busi_date) AS dt FROM a1_status WHERE flag='0' " +
                        "AND batch_id IN ($batch) GROUP BY batch_id"
                def values = batch == '3' ? [] : [[2L], [2L]]
                def join = "SELECT f.id FROM a1_nullable f JOIN ($build) s ON f.row_date "
                assertEquals(values, jdbc_sql(join + "= s.dt ORDER BY f.id"))
                def query = join + "<=> s.dt ORDER BY f.id"
                def expected = (batch == '5' ? [] : [[1L]]) + values
                def scan = rf.capture(query, expected, [[table:'a1_nullable', tablets:1, partitions:1]],
                        counters + ['DateTimeV2RFCandidates'])[0]
                assert scan.rows.every { it.DateTimeV2RFApplied == 0 }
                if (enabled && (scan.plan =~ castIn)) {
                    assert scan.rows.every { it.DateTimeV2RFCandidates == 1 && it.DateTimeV2RFSkipReasons == 'NullAware=1' }
                }
            }
            String sqlPrefix = "SELECT id FROM a1_fact_value WHERE $matches AND row_date >= '2026-12-29 "
            assertEquals([], jdbc_sql(sqlPrefix + "15:45:00' ORDER BY id"))
            def row = capture("a1_fact_value", sqlPrefix + "15:15:00' ORDER BY id", [[7L], [7L]])
            assert row.DateTimeV2RFApplied == (enabled ? 1 : 0)
        }

        // One physical tablet per table. Keep two visible versions of the same logical key.
        def visibleVersions = { tablet ->
            jdbc_sql """SELECT backend_id, rowset_id, start_version, end_version, rowset_num_rows
                        FROM information_schema.rowsets
                        WHERE tablet_id = $tablet AND rowset_num_rows > 0
                        ORDER BY backend_id, start_version, end_version"""
        }
        for (def model : ['mow', 'mor', 'agg']) {
            for (boolean key : [true, false]) {
                String table = "a1_" + model + (key ? "_key" : "_value")
                String engine = model == 'agg' ? 'AGGREGATE' : 'UNIQUE'
                String columns = key ? 'row_date DATETIMEV2(0) NOT NULL, id BIGINT NOT NULL'
                        : 'id BIGINT NOT NULL, row_date DATETIMEV2(0) ' + (model == 'agg' ? 'REPLACE ' : '') + 'NOT NULL'
                if (model == 'agg' && key) {
                    columns += ', amount INT SUM'
                }
                String keys = key ? 'row_date, id' : 'id'
                def properties = ['"replication_num"="1"']
                if (model != 'agg') {
                    properties << ('"enable_unique_key_merge_on_write"="' + (model == 'mow') + '"')
                }
                boolean unsafeValue = !key && model != 'mow'
                if (unsafeValue) {
                    properties << '"disable_auto_compaction"="true"'
                }
                jdbc_sql "DROP TABLE IF EXISTS $table"
                jdbc_sql("""CREATE TABLE $table ($columns) $engine KEY($keys)
                     DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES (""" + properties.join(',') + ')')
                if (key) {
                    def suffix = model == 'agg' ? ', 1' : ''
                    jdbc_sql "INSERT INTO $table VALUES ('$time',1$suffix),('2026-12-29 15:45:00',2$suffix)"
                    checkTable(table, [[1L]], true)
                    continue
                }

                def ddl = jdbc_sql("SHOW CREATE TABLE $table")[0][1]
                if (unsafeValue) {
                    assert ddl =~ /(?i)"disable_auto_compaction"\s*=\s*"true"/
                    if (model == 'mor') {
                        assert ddl =~ /(?i)"enable_unique_key_merge_on_write"\s*=\s*"false"/
                    } else {
                        assert ddl.toUpperCase().contains('REPLACE')
                    }
                }
                def tablet = jdbc_sql("SHOW TABLETS FROM $table")[0][0]
                jdbc_sql "INSERT INTO $table VALUES (1,'$time'),(2,'$time')"
                assertEquals([[1L],[2L]], jdbc_sql("SELECT id FROM $table ORDER BY id"))
                jdbc_sql "INSERT INTO $table VALUES (1,'2026-12-29 15:45:00')"
                assertEquals([[1L,'2026-12-29 15:45:00'],[2L,time]],
                        jdbc_sql("SELECT id, CAST(row_date AS STRING) FROM $table ORDER BY id"))
                def before = []
                if (unsafeValue && !context.config.isCloudMode()) {
                    before = visibleVersions(tablet)
                    assert before.size() == 2 && before[0][0] == before[1][0] : before
                    assert before[0][1] != before[1][1] && before[0][3] < before[1][2] : before
                    assert before*.getAt(4) == [2L,1L] : before
                    logger.info("RF $table tablet $tablet visible versions $before")
                } else if (unsafeValue) {
                    logger.info("RF $table cloud rowset history not verified")
                }
                def expected = [[2L]]
                if (model == 'agg') {
                    // A preaggregated scan can expose older REPLACE values in the original plan.
                    rf.set(a1, false)
                    String query = "SELECT id FROM $table WHERE $matches ORDER BY id"
                    expected = jdbc_sql(query)
                    assert expected in [[[2L]], [[1L], [2L]]]
                    logger.info("AGG REPLACE baseline $expected\n" + rf.explain(query))
                }
                checkTable(table, expected, !unsafeValue)
                if (before) {
                    assertEquals(before, visibleVersions(tablet))
                }
            }
        }

        rf.withVars([enable_count_on_index_pushdown: true, enable_inverted_index_query: true]) {
            jdbc_sql "DROP TABLE IF EXISTS a1_count_index"
            jdbc_sql """CREATE TABLE a1_count_index (
                        id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL, tag VARCHAR(20),
                        INDEX idx_tag(tag) USING INVERTED
                    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
            jdbc_sql """INSERT INTO a1_count_index VALUES (1,'$time','ok'),
                    (2,'2026-12-29 15:45:00','ok'),(3,'$time','other')"""
            String base = "SELECT COUNT(*) FROM a1_count_index WHERE tag = 'ok'"
            def plan = rf.explain(base)
            assert plan.contains('pushAggOp=COUNT_ON_INDEX') : plan
            assertEquals([[2L]], jdbc_sql(base))
            String combined = base + " AND $matches"
            for (boolean enabled : [false, true]) {
                rf.set(a1, enabled)
                def scan = rf.capture(combined, [[1L]], [[table:'a1_count_index', tablets:1, partitions:1]], counters)[0]
                boolean same = scan.plan.contains('pushAggOp=COUNT_ON_INDEX') && (scan.plan =~ castIn).find()
                logger.info("COUNT_ON_INDEX with RF on same scan=$same\n$plan\n" + scan.plan)
                if (same) {
                    assert scan.rows.every { it.DateTimeV2RFApplied == (enabled ? 1 : 0) }
                }
            }
        }
    }
}
