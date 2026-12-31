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


suite("rf_olap_range_joint") {
    jdbc_sql "DROP TABLE IF EXISTS rf208_batches"
    jdbc_sql "DROP TABLE IF EXISTS rf208_status"
    jdbc_sql """
        CREATE TABLE rf208_batches (id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL)
        DUPLICATE KEY(id)
        PARTITION BY RANGE(row_date) (
            FROM ("2026-12-27") TO ("2026-12-31") INTERVAL 1 DAY
        )
        DISTRIBUTED BY HASH(id) BUCKETS 4 PROPERTIES ("replication_num"="1")
    """
    jdbc_sql """
        CREATE TABLE rf208_status (batch INT NOT NULL, busi_date VARCHAR(32) NULL, flag VARCHAR(1) NOT NULL)
        DUPLICATE KEY(batch)
        DISTRIBUTED BY HASH(batch) BUCKETS 1 PROPERTIES ("replication_num"="1")
    """
    jdbc_sql """
        INSERT INTO rf208_batches VALUES
            (1,'2026-12-27 00:00:00'), (2,'2026-12-28 23:59:59'), (3,'2026-12-29 15:15:00'),
            (4,'2026-12-29 15:30:00'), (4,'2026-12-29 15:30:00'), (5,'2026-12-29 15:45:00'),
            (6,'2026-12-30 00:00:00')
    """
    jdbc_sql """
        INSERT INTO rf208_status VALUES
            (1,'2026-12-29 15:15:00','0'), (1,'2026-12-29 15:30:00','0'),
            (1,'2026-12-29 15:45:00','1'), (2,'2026-12-30 00:00:00','0'),
            (3,'2026-12-29 15:30:00.000001','0'), (4,NULL,'0')
    """
    def rf = olapRfChecks()
    def a = 'enable_olap_datetimev2_rf_pushdown'
    def p = 'enable_olap_runtime_filter_partition_prune'
    def limit = 'olap_runtime_filter_partition_prune_max_partitions'
    def options = [(a): false, (p): false, (limit): 4, sort_phase_num: 1, topn_opt_limit_threshold: 0]
    def counters = ['DateTimeV2RFApplied', 'RangePruningFiltersApplied',
                    'PartitionsPrunedByRuntimeFilter', 'TabletsPrunedByRuntimeFilter']
    [0, 3, 4096].each { entry -> rf.checkRestore([(limit): entry], options) }
    def status = "SELECT MAX(busi_date) FROM rf208_status WHERE batch=1 AND flag='0'"
    def query = "SELECT id FROM rf208_batches WHERE row_date IN ($status) ORDER BY id"

    // The local instance that applied A1 can subsequently lose *all* of its tasks.
    def verifyTasks = { rows, n, push, prune ->
        assert rows.sum { it.TabletNum } == n
        int removed = prune ? n - 1 : 0
        assert rows.sum { it.TabletsPrunedByRuntimeFilter } == removed
        assert rows.sum { it.PartitionsPrunedByRuntimeFilter } == removed
        rows.each { r ->
            assert r.RealRuntimeFilterType == 'in' : r
            assert r.RangePruningFiltersApplied == (prune ? 1 : 0) : r
            assert r.TabletsPrunedByRuntimeFilter in 0..r.TabletNum
            if (!push) {
                assert r.DateTimeV2RFApplied == 0
            } else if (r.TabletNum > r.TabletsPrunedByRuntimeFilter) {
                assert r.DateTimeV2RFApplied > 0 : r
            }
        }
    }
    def checkScan = { scan, push, prune ->
        assert scan.total == 4 && scan.available == scan.partitions
        assert scan.plan =~ /(?i)RF\d+\[in\]\s*->\s*cast\(row_date(?:\[#\d+\])?\s+as\s+datetimev2\(6\)\)/ : scan.plan
        assert scan.plan.contains('RangePruningFilterIds:') == prune : scan.plan
        if (prune) {
            assert scan.plan.contains('DATETIMEV2(0->6)') && scan.plan.contains("boundaries=$scan.partitions")
        }
        verifyTasks(scan.rows, scan.partitions, push, prune)
    }
    def expectFailure = { Closure check ->
        try {
            check()
        } catch (AssertionError expected) {
            return
        }
        assert false : "A broken scan passed validation"
    }
    def detail = { t, applied ->
        [TabletNum: 2, RangePruningFiltersApplied: 1, PartitionsPrunedByRuntimeFilter: t,
         TabletsPrunedByRuntimeFilter: t, DateTimeV2RFApplied: applied, RealRuntimeFilterType: 'in']
    }
    verifyTasks([detail(2, 0), detail(1, 1)], 4, true, true)
    expectFailure { verifyTasks([detail(2, 1), detail(1, 0)], 4, true, true) }
    expectFailure { verifyTasks([detail(0, 1), detail(1, 1)], 4, true, true) }

    def table = 'rf208_batches_one_bucket'
    def specs = [2, 4].collect { [table: table, partitions: it, tablets: it] }
    // Never pool the two Scan IDs or use another response to fill a missing task.
    def fake = [[id: 7] + specs[0], [id: 8] + specs[1]]
    def sample = { one, two ->
        def text = "Execution Profile a-b:\n    Fragment 1:\n"
        [7: one, 8: two].each { id, count ->
            text += """      Pipeline :$id  (host=be):
        PipelineTask (index=0):
          - TaskState: Finished
          - WakeUpEarly: false
          OLAP_SCAN_OPERATOR (id=$id. table name = $table):
            - TabletNum: $count
"""
        }
        rf.snapshot('a-b', 200, groovy.json.JsonOutput.toJson([code: 0, data: text]), fake, [])
    }
    assert sample(2, 2).waiting
    assert sample(2, 4).rows*.TabletNum == [2, 4]
    expectFailure { sample(3, 3) }

    rf.withProfile(options) {
        for (push in [false,true]) {
            for (prune in [false,true]) {
                rf.set(a, push)
                rf.set(p, prune)
                for (filter in ["IN","MIN_MAX","MIN_MAX,IN_OR_BLOOM_FILTER"]) {
                    rf.set('runtime_filter_type', filter)
                    def plan = (jdbc_sql "EXPLAIN ${query}").collect { it[0] }.join("\n")
                    assertEquals(prune, plan.contains("RangePruningFilterIds:"))
                    if (prune) {
                        assertTrue(plan.contains("DATETIMEV2(0->6)"))
                        assertTrue(plan.contains("boundaries=4"))
                    }
                    assertEquals([[4L],[4L]],jdbc_sql(query))
                    assertEquals([[6L]],jdbc_sql(query.replace("batch=1","batch=2")))
                    for (batch in [3,4,99]) {
                        assertEquals([],jdbc_sql(query.replace("batch=1","batch=${batch}")))
                    }
                    def left = """
                        SELECT l.id, f.id FROM (SELECT 3 AS id UNION ALL SELECT 4 UNION ALL SELECT 7) l
                        LEFT JOIN rf208_batches f ON l.id=f.id AND f.row_date=(${status})
                        ORDER BY l.id, f.id
                    """
                    assertEquals([[3,null],[4,4L],[4,4L],[7,null]],jdbc_sql(left))
                    assertEquals([[3,null],[4,null],[7,null]],jdbc_sql(left.replace("batch=1","batch=4")))
                }
            }
        }

        jdbc_sql "DROP TABLE IF EXISTS rf208_batches_one_bucket"
        jdbc_sql """CREATE TABLE rf208_batches_one_bucket (id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL)
                DUPLICATE KEY(id)
                PARTITION BY RANGE(row_date) (
                    FROM ("2026-12-27") TO ("2026-12-31") INTERVAL 1 DAY
                )
                DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        jdbc_sql "INSERT INTO rf208_batches_one_bucket SELECT id, row_date FROM rf208_batches"
        rf.set('runtime_filter_type', 'IN')
        // Keep the sort off the scan pipeline, as in the direct-column profile checks.
        String one = query.replace('rf208_batches', table) + " LIMIT 100"
        for (def flags : [[false,false,4], [true,false,4], [false,true,4], [true,true,4],
                          [true,true,3], [false,true,3], [true,true,0]]) {
            def (push, prune, max) = flags
            rf.withVars([(a):push, (p):prune, (limit):max]) {
                def scan = rf.capture(one, [[4L],[4L]], [specs[1]], counters)[0]
                checkScan(scan, push, prune && max >= 4)
            }
        }

        // Sort both branches together, regardless of which scan finishes first.
        String both = """
            SELECT branch_no, id FROM (
                SELECT 1 AS branch_no, f.id FROM rf208_batches_one_bucket f
                WHERE f.row_date >= '2026-12-29 00:00:00' AND f.row_date IN ($status)
                UNION ALL
                SELECT 2 AS branch_no, g.id FROM rf208_batches_one_bucket g
                WHERE g.row_date IN ($status)
            ) AS joined_batches
            ORDER BY branch_no, id
        """
        for (def flags : [[true,2], [true,4], [false,2]]) {
            def (push, max) = flags
            rf.withVars([(a):push, (p):true, (limit):max]) {
                def scans = rf.capture(both, [[1,4L],[1,4L],[2,4L],[2,4L]], specs, counters)
                checkScan(scans[0], push, true)
                checkScan(scans[1], push, max == 4)
            }
        }
        rf.set(p, true)
        rf.set(a, true)
        rf.set(limit, 4096)
        // The hint suppresses only this scan's snapshot, not its ordinary RF or A1.
        def hinted = one.replace('SELECT id', "SELECT /*+ SET_VAR(" + limit + "=3) */ id")
        checkScan(rf.capture(hinted, [[4L],[4L]], [specs[1]], counters)[0], true, false)
        assert jdbc_sql("SELECT @@session.$limit")[0][0].toString() == '4096'
        checkScan(rf.capture(one, [[4L],[4L]], [specs[1]], counters)[0], true, true)
    }
}
