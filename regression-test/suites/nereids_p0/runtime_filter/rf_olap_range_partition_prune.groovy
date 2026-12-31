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


suite("rf_olap_range_partition_prune") {
    jdbc_sql "DROP TABLE IF EXISTS rf208_fact"
    jdbc_sql "DROP TABLE IF EXISTS rf208_keys"
    jdbc_sql """
        CREATE TABLE rf208_fact (id BIGINT NOT NULL, k INT NULL)
        DUPLICATE KEY(id)
        PARTITION BY RANGE(k) (
            PARTITION p0 VALUES LESS THAN ("0"),
            PARTITION p1 VALUES LESS THAN ("10"),
            PARTITION p2 VALUES LESS THAN ("20"),
            PARTITION p3 VALUES LESS THAN (MAXVALUE)
        )
        DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES ("replication_num"="1")
    """
    jdbc_sql """
        CREATE TABLE rf208_keys (k INT NULL, batch INT NOT NULL)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ("replication_num"="1")
    """
    jdbc_sql "INSERT INTO rf208_fact VALUES (1,NULL),(2,-1),(3,0),(4,9),(5,10),(5,10),(6,11),(7,19),(8,20)"
    jdbc_sql "INSERT INTO rf208_keys VALUES (NULL,1),(10,1),(-1,2),(20,2),(100,3),(NULL,4)"
    def query = """
        SELECT id FROM rf208_fact
        WHERE k IN (SELECT k FROM rf208_keys WHERE batch=1)
        ORDER BY id
    """
    def rf = olapRfChecks()
    def p = 'enable_olap_runtime_filter_partition_prune'
    def limit = 'olap_runtime_filter_partition_prune_max_partitions'
    def options = [(p): false, (limit): 4, sort_phase_num: 1, topn_opt_limit_threshold: 0]
    [0, 3, 4096].each { entry -> rf.checkRestore([(limit): entry], options) }
    def counters = ['RangePruningFiltersApplied', 'PartitionsPrunedByRuntimeFilter', 'TabletsPrunedByRuntimeFilter']
    def checkTasks = { rows, spec, removed, enabled, inverted ->
        assert rows.sum { it.TabletNum } == spec.tablets
        long tablets = rows.sum { it.TabletsPrunedByRuntimeFilter }
        long partitions = rows.sum { it.PartitionsPrunedByRuntimeFilter }
        assert tablets == (enabled ? removed : 0) : rows
        if (spec.partitions == spec.tablets) {
            assert partitions == tablets
        } else {
            // Multiple instances can remove different buckets from the same partition.
            assert (tablets ? partitions in 1..tablets : partitions == 0)
        }
        for (def row : rows) {
            assert row.TabletsPrunedByRuntimeFilter in 0..row.TabletNum
            assert row.RangePruningFiltersApplied == (enabled && !inverted ? 1 : 0) : row
            if (enabled && inverted) {
                assert row.RangePruningSkipReason == 'InvertedBounds=1' : row
            } else {
                assert !row.RangePruningSkipReason : row
            }
        }
    }
    def validate = { statement, expected, spec, kind, removed, enabled, inverted = false ->
        // A local sort may wake its finished input before the scan publishes its close profile.
        // Gather before sorting. The limit exceeds all fixture rows and TopN pushdown is disabled.
        def scan = rf.capture(statement + " LIMIT 100", expected, [spec], counters, { plan, text ->
            if (kind in ['min', 'max']) {
                assert plan.contains('NESTED LOOP JOIN') : plan
            }
        })[0]
        assert scan.total == spec.partitions && scan.available == spec.tablets
        assert scan.plan.contains("[$kind] -> k[") : scan.plan
        assert scan.plan.contains('RangePruningFilterIds:') == enabled : scan.plan
        if (enabled) {
            assert scan.plan.contains('SlotRef') && scan.plan.contains("boundaries=$spec.partitions")
        }
        checkTasks(scan.rows, spec, removed, enabled, inverted)
    }

    // Catch partial pruning and duplicate build keys even if the date set is unchanged.
    def mustFail = { Closure check ->
        try {
            check()
        } catch (AssertionError failure) {
            return
        }
        assert false : 'Invalid pruning or result multiplicity accepted'
    }
    def intSpec = [table:'rf208_fact', partitions:4, tablets:8]
    def counts = { t ->
        [[TabletNum:8, RangePruningFiltersApplied:1, TabletsPrunedByRuntimeFilter:t,
          PartitionsPrunedByRuntimeFilter:t.intdiv(2)]]
    }
    checkTasks(counts(6), intSpec, 6, true, false)
    for (int t : [2, 4]) {
        mustFail { checkTasks(counts(t), intSpec, 6, true, false) }
    }
    def daily = [28,29,30].collect { ['2026-12-' + it, 1L] }
    mustFail { rf.checkRows('duplicate-build', daily.collect { [it[0], 2L] }, daily) }

    rf.withProfile(options) {
        for (enabled in [false, true]) {
            rf.set(p, enabled)
            for (filter in ["IN", "MIN_MAX", "IN_OR_BLOOM_FILTER", "MIN_MAX,IN_OR_BLOOM_FILTER"]) {
                rf.set('runtime_filter_type', filter)
                def plan = (jdbc_sql "EXPLAIN ${query}").collect { it[0] }.join("\n")
                assertEquals(enabled, plan.contains("RangePruningFilterIds:"))
                if (enabled) {
                    assertTrue(plan.contains("SlotRef"))
                    assertTrue(plan.contains("boundaries=4"))
                }
                assertEquals([[5L],[5L]], jdbc_sql(query))
                assertEquals([[2L],[8L]], jdbc_sql(query.replace("batch=1","batch=2")))
                for (empty in [3,4,5]) {
                    assertEquals([], jdbc_sql(query.replace("batch=1","batch=${empty}")))
                }
                assertEquals([[1L],[5L],[5L]], jdbc_sql("""
                    SELECT f.id FROM rf208_fact f INNER JOIN rf208_keys k
                    ON f.k <=> k.k AND k.batch=1 ORDER BY f.id
                """))
            }
        }
        rf.set('runtime_filter_mode', 'OFF')
        assertEquals([[5L],[5L]], jdbc_sql(query))
        assertFalse((jdbc_sql "EXPLAIN ${query}").any { it[0].contains("RangePruningFilterIds:") })

        rf.set('runtime_filter_mode', 'GLOBAL')
        for (boolean enabled : [false, true]) {
            rf.set(p, enabled)
            rf.set('runtime_filter_type', 'IN')
            validate(query, [[5L],[5L]], intSpec, 'in', 6, enabled)
            String safe = """SELECT f.id FROM rf208_fact f INNER JOIN rf208_keys d
                        ON f.k <=> d.k AND d.batch=4 ORDER BY f.id"""
            validate(safe, [[1L]], intSpec, 'in', 6, enabled)
            assertEquals([], jdbc_sql(query.replace("batch=1","batch=4")))
            rf.set('runtime_filter_type', 'MIN_MAX')
            validate(safe, [[1L]], intSpec, 'min_max', 0, enabled, true)
            assertEquals([], jdbc_sql(query.replace("batch=1","batch=4")))
        }

        // Exact signed endpoints, including -2^127. Do not pass LARGEINT through a double or a long.
        [TINYINT:8, SMALLINT:16, INT:32, BIGINT:64, LARGEINT:128].each { type, bits ->
            String fact = "rf208_fact_" + type.toLowerCase()
            String keys = "rf208_keys_" + type.toLowerCase()
            jdbc_sql "DROP TABLE IF EXISTS $fact"
            jdbc_sql "DROP TABLE IF EXISTS $keys"
            jdbc_sql """CREATE TABLE $fact (id INT NOT NULL, k $type NOT NULL)
                    DUPLICATE KEY(id) PARTITION BY RANGE(k) (
                        PARTITION p0 VALUES LESS THAN ("0"),
                        PARTITION p1 VALUES LESS THAN ("10"),
                        PARTITION p2 VALUES LESS THAN (MAXVALUE)
                    ) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
            jdbc_sql """CREATE TABLE $keys (batch INT NOT NULL, k $type NOT NULL)
                    DUPLICATE KEY(batch) DISTRIBUTED BY HASH(batch) BUCKETS 1
                    PROPERTIES ("replication_num"="1")"""
            BigInteger sign = BigInteger.ONE.shiftLeft(bits - 1)
            def values = [sign.negate(), -1, 0, 9, 10, sign.subtract(BigInteger.ONE)]
            def tuples = []
            values.eachWithIndex { value, i ->
                tuples << '(' + (i+1) + ", CAST('$value' AS $type))"
            }
            jdbc_sql("INSERT INTO $fact VALUES " + tuples.join(','))
            assertEquals(values.collect { [it.toString()] }, jdbc_sql("SELECT CAST(k AS STRING) FROM $fact ORDER BY id"))
            def batches = [[2], [3], [4], [5], [2,3], [4,5], [1,6]]
            def selects = []
            batches.eachWithIndex { ids, i ->
                selects << "SELECT " + (i+1) + ", k FROM $fact WHERE id IN (" + ids.join(',') + ")"
            }
            jdbc_sql("INSERT INTO $keys " + selects.join(' UNION ALL '))
            def spec = [table:fact, partitions:3, tablets:3]
            for (boolean enabled : [false, true]) {
                rf.set(p, enabled)
                rf.set('runtime_filter_type', 'IN')
                batches.eachWithIndex { ids, i ->
                    String stmt = "SELECT id FROM $fact WHERE k IN (SELECT k FROM $keys WHERE batch=" +
                            (i+1) + ") ORDER BY id"
                    validate(stmt, ids.collect { [it] }, spec, 'in', 3 - ids.size(), enabled)
                    if (i == 6) {
                        rf.set('runtime_filter_type', 'MIN_MAX')
                        validate(stmt, [[1],[6]], spec, 'min_max', 0, enabled)
                    }
                }
            }
        }

        jdbc_sql "DROP TABLE IF EXISTS rf208_date_fact"
        jdbc_sql "DROP TABLE IF EXISTS rf208_date_keys"
        jdbc_sql """CREATE TABLE rf208_date_fact (id INT NOT NULL, k DATEV2 NOT NULL)
                DUPLICATE KEY(id) PARTITION BY RANGE(k) (
                    FROM ("2026-12-27") TO ("2026-12-31") INTERVAL 1 DAY
                ) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        jdbc_sql """CREATE TABLE rf208_date_keys (id INT NOT NULL, batch INT NOT NULL, k DATEV2 NOT NULL)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        jdbc_sql """INSERT INTO rf208_date_fact VALUES (27,'2026-12-27'), (28,'2026-12-28'),
                (29,'2026-12-29'), (30,'2026-12-30')"""
        jdbc_sql """INSERT INTO rf208_date_keys VALUES (28,1,'2026-12-28'), (128,2,'2026-12-28'),
                (130,2,'2026-12-30')"""
        def dateSpec = [table:'rf208_date_fact', partitions:4, tablets:4]
        assertEquals([[28,1,'2026-12-28'],[128,2,'2026-12-28'],[130,2,'2026-12-30']],
                jdbc_sql('SELECT id, batch, CAST(k AS STRING) FROM rf208_date_keys ORDER BY batch, id'))
        assertEquals([['2026-12-28']], jdbc_sql("""SELECT CAST(k AS STRING) FROM rf208_date_keys
                    WHERE batch=1 AND id=28 ORDER BY k"""))
        for (boolean enabled : [false, true]) {
            rf.set(p, enabled)
            rf.set('runtime_filter_type', 'IN')
            def byDate = """SELECT CAST(k AS STRING) FROM rf208_date_fact
                    WHERE k IN (SELECT k FROM rf208_date_keys WHERE batch=1) ORDER BY k"""
            validate(byDate, [['2026-12-28']], dateSpec, 'in', 3, enabled)
            def two = [['2026-12-28'],['2026-12-30']]
            validate(byDate.replace('batch=1','batch=2'), two, dateSpec, 'in', 2, enabled)
            rf.set('runtime_filter_type', 'MIN_MAX')
            validate(byDate.replace('batch=1','batch=2'), two, dateSpec, 'min_max', 1, enabled)
            // N2 has one build row. Two equal keys would also preserve dates and pruning counts.
            for (def entry : [['>=', [28,29,30], 'min', 1], ['>', [29,30], 'min', 1],
                              ['<=', [27,28], 'max', 2], ['<', [27], 'max', 2]]) {
                def (op, days, kind, removed) = entry
                String nlj = """SELECT CAST(f.k AS STRING), COUNT(*) FROM rf208_date_fact f
                        JOIN rf208_date_keys d ON f.k $op d.k WHERE d.batch=1 AND d.id=28
                        GROUP BY f.k ORDER BY f.k"""
                validate(nlj, days.collect { ['2026-12-' + it, 1L] }, dateSpec, kind, removed, enabled)
            }
        }
    }
}
