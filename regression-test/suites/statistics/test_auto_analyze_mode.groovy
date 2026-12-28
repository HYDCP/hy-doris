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

import org.awaitility.Awaitility
import static java.util.concurrent.TimeUnit.SECONDS

suite("test_auto_analyze_mode", "nonConcurrent") {
    def globalSettings = [
            enable_auto_analyze: "false",
            enable_partition_analyze: "true",
            force_sample_analyze: "false",
            huge_partition_lower_bound_rows: "5",
            huge_table_default_sample_rows: "4"
    ]
    def originalSettings = [:]
    def waitForRows = { String table, String count ->
        Awaitility.await().atMost(180, SECONDS).pollInterval(2, SECONDS).until {
            sql("SHOW DATA FROM ${table}")[0][4] == count
        }
    }

    try {
        globalSettings.each { name, value ->
            originalSettings[name] = sql("SHOW GLOBAL VARIABLES LIKE '${name}'")[0][1]
            sql "SET GLOBAL ${name} = ${value}"
        }
        assertTrue(sql("SHOW GLOBAL VARIABLES LIKE 'enable_auto_analyze_sample_repair'").isEmpty())
        sql "DROP TABLE IF EXISTS auto_analyze_mode_like"
        sql "DROP TABLE IF EXISTS auto_analyze_mode_test"
        sql """
            CREATE TABLE auto_analyze_mode_test (day_id INT NOT NULL, belong_rk INT NULL)
            DUPLICATE KEY(day_id)
            PARTITION BY RANGE(day_id) (
                PARTITION p0 VALUES LESS THAN ("100"),
                PARTITION p1 VALUES LESS THAN ("200")
            )
            DISTRIBUTED BY HASH(day_id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "auto_analyze_mode" = "SAMPLE")
        """
        assertTrue(sql('SHOW CREATE TABLE auto_analyze_mode_test')[0][1].contains('"auto_analyze_mode" = "sample"'))
        sql "CREATE TABLE auto_analyze_mode_like LIKE auto_analyze_mode_test"
        assertTrue(sql('SHOW CREATE TABLE auto_analyze_mode_like')[0][1].contains('"auto_analyze_mode" = "sample"'))
        sql "DROP TEMPORARY TABLE IF EXISTS auto_analyze_mode_temp_from_sample"
        sql "CREATE TEMPORARY TABLE auto_analyze_mode_temp_from_sample LIKE auto_analyze_mode_test"
        def tempFromSample = sql("SHOW CREATE TABLE auto_analyze_mode_temp_from_sample")[0][1]
        assertTrue(tempFromSample.contains("CREATE TEMPORARY TABLE"))
        assertFalse(tempFromSample.contains('"auto_analyze_mode"'))

        test {
            sql """
                CREATE TEMPORARY TABLE auto_analyze_mode_temp_explicit (id INT)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "auto_analyze_mode" = "sample")
            """
            exception "auto_analyze_mode is only supported on permanent internal OLAP tables"
        }

        test {
            sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_mode" = "invalid")"""
            exception "auto_analyze_mode must be default, sample or full"
        }
        test {
            sql """
                CREATE TABLE auto_analyze_mode_invalid (id INT)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "auto_analyze_mode" = "invalid")
            """
            exception "auto_analyze_mode must be default, sample or full"
        }

        // The first partition alone satisfies the sample size for the non-partition column.
        sql """
            INSERT INTO auto_analyze_mode_test VALUES
                (1, NULL), (2, NULL), (3, NULL), (4, NULL),
                (5, NULL), (6, NULL), (7, NULL), (8, NULL), (101, 10), (102, 20)
        """
        sql "INSERT INTO auto_analyze_mode_like SELECT * FROM auto_analyze_mode_test"
        waitForRows("auto_analyze_mode_test", "10")
        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_policy" = "disable")"""
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        assertTrue(sql('SHOW AUTO ANALYZE auto_analyze_mode_test').isEmpty())
        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_policy" = "enable")"""

        sql "SET GLOBAL huge_table_default_sample_rows = 0"
        test {
            sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
            exception "huge_table_default_sample_rows must be positive"
        }
        sql "SET GLOBAL huge_table_default_sample_rows = 4"
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        def sample = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk)')[0]
        assertEquals("SAMPLE", sample[9])
        assertEquals("SYSTEM", sample[11])
        assertEquals(0.0d, sample[3].toDouble())
        assertEquals(sample[2].toDouble(), sample[4].toDouble())
        assertEquals("10", sample[7])
        assertEquals("20", sample[8])
        assertTrue(sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk) PARTITION(*)').isEmpty())
        def sampledJobs = sql('SHOW AUTO ANALYZE auto_analyze_mode_test')
        assertEquals(1, sampledJobs.size())
        assertEquals("FINISHED", sampledJobs[0][9])
        assertEquals("false", sampledJobs[0][15])
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        assertEquals(1, sql('SHOW AUTO ANALYZE auto_analyze_mode_test').size())

        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_mode" = "full")"""
        sql "DROP TEMPORARY TABLE IF EXISTS auto_analyze_mode_temp_from_full"
        sql "CREATE TEMPORARY TABLE auto_analyze_mode_temp_from_full LIKE auto_analyze_mode_test"
        def tempFromFull = sql("SHOW CREATE TABLE auto_analyze_mode_temp_from_full")[0][1]
        assertTrue(tempFromFull.contains("CREATE TEMPORARY TABLE"))
        assertFalse(tempFromFull.contains('"auto_analyze_mode"'))
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        def full = sql('SHOW COLUMN CACHED STATS auto_analyze_mode_test (belong_rk)')[0]
        assertEquals("FULL", full[9])
        assertEquals("SYSTEM", full[11])
        assertEquals(10.0d, full[2].toDouble())
        assertTrue(full[3].toDouble() > 0)
        assertEquals(8.0d, full[4].toDouble())
        assertEquals("10", full[7])
        assertEquals("20", full[8])
        def partitions = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk) PARTITION(*)')
        assertEquals(["p0": 8.0d, "p1": 2.0d], partitions.collectEntries { [(it[1]): it[3].toDouble()] })
        assertEquals(2, sql('SHOW AUTO ANALYZE auto_analyze_mode_test').size())

        // Replace one partition without changing the partition count. Sampling consumes the
        // partitionChanged flag, so the first FULL must check the actual partition IDs.
        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_mode" = "sample")"""
        sql "ALTER TABLE auto_analyze_mode_test DROP PARTITION p1 FORCE"
        sql """ALTER TABLE auto_analyze_mode_test ADD PARTITION p2 VALUES LESS THAN ("300")"""
        sql "INSERT INTO auto_analyze_mode_test VALUES (201, 30), (202, 40), (203, 50)"
        waitForRows("auto_analyze_mode_test", "11")
        sql """ANALYZE TABLE auto_analyze_mode_test PROPERTIES ("use.auto.analyzer" = "true")"""
        assertEquals("SAMPLE", sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk)')[0][9])
        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_mode" = "full")"""
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        def replaced = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk)')[0]
        assertEquals("FULL", replaced[9])
        assertEquals(11.0d, replaced[2].toDouble())
        assertEquals("30", replaced[7])
        assertEquals("50", replaced[8])

        // This load advances only the table counter. Reusing both partitions would still return 11.
        sql "SET GLOBAL enable_partition_analyze = false"
        sql """
            INSERT INTO auto_analyze_mode_test VALUES
                (204, 60), (205, 60), (206, 60), (207, 60), (208, 60), (209, 60),
                (210, 60), (211, 60), (212, 60), (213, 60), (214, 60), (215, 70)
        """
        waitForRows("auto_analyze_mode_test", "23")
        sql "SET GLOBAL enable_partition_analyze = true"
        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        def refreshed = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk)')[0]
        assertEquals("FULL", refreshed[9])
        assertEquals(23.0d, refreshed[2].toDouble())
        assertEquals("70", refreshed[8])
        partitions = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk) PARTITION(*)')
        assertEquals(["p0": 8.0d, "p2": 15.0d], partitions.collectEntries { [(it[1]): it[3].toDouble()] })

        sql """ANALYZE TABLE auto_analyze_mode_test (belong_rk) WITH SAMPLE ROWS 4 WITH SYNC"""
        def manual = sql('SHOW COLUMN STATS auto_analyze_mode_test (belong_rk)')[0]
        assertEquals("SAMPLE", manual[9])
        assertEquals("MANUAL", manual[11])

        sql """ALTER TABLE auto_analyze_mode_test SET ("auto_analyze_mode" = "DeFaUlT")"""
        assertFalse(sql('SHOW CREATE TABLE auto_analyze_mode_test')[0][1].contains('"auto_analyze_mode"'))

        // With default mode the same large partition still falls back to sampling.
        sql """ALTER TABLE auto_analyze_mode_like SET ("auto_analyze_mode" = "default")"""
        waitForRows("auto_analyze_mode_like", "10")
        sql """ANALYZE TABLE auto_analyze_mode_like (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        def fallback = sql('SHOW COLUMN STATS auto_analyze_mode_like (belong_rk)')[0]
        assertEquals("SAMPLE", fallback[9])
        assertEquals(0.0d, fallback[3].toDouble())
        assertEquals(fallback[2].toDouble(), fallback[4].toDouble())
        assertEquals("10", fallback[7])
        assertEquals("20", fallback[8])
        // An unchanged sparse sample does not schedule an extra FULL job.
        sql """ANALYZE TABLE auto_analyze_mode_like (belong_rk) PROPERTIES ("use.auto.analyzer" = "true")"""
        assertEquals(1, sql('SHOW AUTO ANALYZE auto_analyze_mode_like').size())
        assertEquals("SAMPLE", sql('SHOW COLUMN STATS auto_analyze_mode_like (belong_rk)')[0][9])
        partitions = sql('SHOW COLUMN STATS auto_analyze_mode_like (belong_rk) PARTITION(*)')
        assertEquals(["p1"], partitions.collect { it[1] })
    } finally {
        originalSettings.each { name, value -> sql "SET GLOBAL ${name} = '${value}'" }
    }
}
