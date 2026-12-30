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
    sql "DROP TABLE IF EXISTS a1_fact_key"
    sql "DROP TABLE IF EXISTS a1_fact_value"
    sql "DROP TABLE IF EXISTS a1_status"
    sql """
        CREATE TABLE a1_fact_key (
            row_date DATETIMEV2(0) NOT NULL, id BIGINT NOT NULL
        ) DUPLICATE KEY(row_date, id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE TABLE a1_fact_value (
            id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE TABLE a1_status (
            batch_id INT NOT NULL, busi_date VARCHAR(32) NULL, flag VARCHAR(1) NOT NULL
        ) DUPLICATE KEY(batch_id)
        DISTRIBUTED BY HASH(batch_id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO a1_fact_value VALUES
            (1, '2026-12-14 00:00:00'), (2, '2026-12-15 00:00:00'),
            (2, '2026-12-15 00:00:00'), (3, '2026-12-15 00:00:01'),
            (4, '2026-12-16 00:00:00'), (5, '2026-12-29 15:00:00'),
            (6, '2026-12-29 15:15:00'), (7, '2026-12-29 15:30:00'),
            (7, '2026-12-29 15:30:00'), (8, '2026-12-29 15:45:00'),
            (9, '2026-12-29 23:59:59'), (10, '2026-12-30 00:00:00')
    """
    sql "INSERT INTO a1_fact_key SELECT row_date, id FROM a1_fact_value"
    sql """
        INSERT INTO a1_status VALUES
            (1, '2026-12-14 00:00:00', '0'), (1, '2026-12-15 00:00:00', '0'),
            (1, '2026-12-16 00:00:00', '1'), (2, '2026-12-15 00:00:00.000001', '0'),
            (3, NULL, '0'), (4, '2026-12-15 00:00:00.000000', '0'),
            (4, '2026-12-15 00:00:00.000001', '0'), (5, '2026-12-29 15:00:00', '0'),
            (5, '2026-12-29 15:15:00', '0'), (5, '2026-12-29 15:30:00', '0'),
            (5, '2026-12-29 15:45:00', '1'), (6, '2026-12-29 23:59:59', '0'),
            (7, '2026-12-29 23:59:59.999999', '0'), (8, '2026-12-30 00:00:00', '0')
    """

    def readSwitch = { (sql "SHOW VARIABLES LIKE 'enable_olap_datetimev2_rf_pushdown'")[0][1] }
    def saved = readSwitch()
    def hint = "/*+ SET_VAR(enable_olap_datetimev2_rf_pushdown=true) */"
    sql "SET enable_olap_datetimev2_rf_pushdown=false"
    sql "SET disable_join_reorder=true"
    sql "SET enable_runtime_filter_prune=false"
    sql "SET enable_query_cache=false"
    try {
        def disabled = readSwitch()
        ["off", "baseline", "pushdown"].each { mode ->
            sql "SET runtime_filter_mode='${mode == 'off' ? 'OFF' : 'GLOBAL'}'"
            def prefix = mode == "pushdown" ? hint : ""
            def filters = ["IN", "MIN_MAX", "IN_OR_BLOOM_FILTER", "MIN_MAX,IN_OR_BLOOM_FILTER"]
            for (filter in (mode == "off" ? ["IN"] : filters)) {
                sql "SET runtime_filter_type='${filter}'"
                for (table in ["a1_fact_key", "a1_fact_value"]) {
                    // Midnight, fractional second, NULL-only and empty build side.
                    for (batch in [1, 2, 3, 99]) {
                        def from = """
                            FROM ${table} WHERE row_date IN (
                                SELECT MAX(busi_date) FROM a1_status
                                WHERE batch_id = ${batch} AND flag = '0'
                            )
                        """
                        def ids = sql "SELECT ${prefix} id ${from} ORDER BY id"
                        assertEquals(batch == 1 ? [[2L], [2L]] : [], ids)
                        def count = sql "SELECT ${prefix} COUNT(*) ${from}"
                        assertEquals(batch == 1 ? 2L : 0L, count[0][0])
                    }
                }
            }

            sql "SET runtime_filter_type='IN'"
            // Both elements must reach the same IN filter without a MAX aggregate.
            "qt_mixed_${mode}"("""
                SELECT ${prefix} id, row_date FROM a1_fact_value
                WHERE row_date IN (SELECT busi_date FROM a1_status WHERE batch_id = 4 AND flag = '0')
                ORDER BY id, row_date
            """)

            sql "SET runtime_filter_type='MIN_MAX,IN_OR_BLOOM_FILTER'"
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
    } finally {
        sql "SET enable_olap_datetimev2_rf_pushdown=${saved}"
    }
}
