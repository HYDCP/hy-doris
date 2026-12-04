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

suite("test_auto_analyze_sample_repair", "nonConcurrent") {
    def globalSettings = [
            enable_auto_analyze: "false",
            enable_auto_analyze_sample_repair: "false",
            enable_partition_analyze: "false",
            huge_table_lower_bound_size_in_bytes: "0",
            huge_table_default_sample_rows: "4",
            auto_analyze_start_time: "'00:00:00'",
            auto_analyze_end_time: "'23:59:59'"
    ]
    def originalSettings = [:]

    try {
        globalSettings.each { name, value ->
            originalSettings[name] = sql("SHOW GLOBAL VARIABLES LIKE '${name}'")[0][1]
            sql "SET GLOBAL ${name} = ${value}"
        }
        sql "DROP TABLE IF EXISTS auto_sample_repair_default"
        sql "DROP TABLE IF EXISTS auto_sample_repair_sample"
        sql """
            CREATE TABLE auto_sample_repair_default (
                day_id INT NOT NULL, sparse_key INT NULL, regular_key INT NOT NULL, all_null_key INT NULL
            )
            DUPLICATE KEY(day_id)
            PARTITION BY RANGE(day_id) (
                PARTITION p0 VALUES LESS THAN ("100"),
                PARTITION p1 VALUES LESS THAN ("200")
            )
            DISTRIBUTED BY HASH(day_id) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        sql "CREATE TABLE auto_sample_repair_sample LIKE auto_sample_repair_default"
        sql """ALTER TABLE auto_sample_repair_sample SET ("auto_analyze_mode" = "sample")"""
        sql """
            INSERT INTO auto_sample_repair_default VALUES
                (1, NULL, 1, NULL), (2, NULL, 2, NULL), (3, NULL, 3, NULL), (4, NULL, 4, NULL),
                (5, NULL, 5, NULL), (6, NULL, 6, NULL), (7, NULL, 7, NULL), (8, NULL, 8, NULL),
                (101, 0, 9, NULL), (102, 0, 10, NULL)
        """
        sql "INSERT INTO auto_sample_repair_sample SELECT * FROM auto_sample_repair_default"
        Awaitility.await().atMost(180, SECONDS).pollInterval(2, SECONDS).until {
            sql("SHOW DATA FROM auto_sample_repair_default")[0][4] == "10"
                    && sql("SHOW DATA FROM auto_sample_repair_sample")[0][4] == "10"
        }
        sql """
            ANALYZE TABLE auto_sample_repair_default (sparse_key)
            PROPERTIES ("use.auto.analyzer" = "true")
        """
        def sample = sql("SHOW COLUMN STATS auto_sample_repair_default (sparse_key)")[0]
        assertEquals("SAMPLE", sample[9])
        assertEquals(0.0d, sample[3].toDouble())
        assertEquals("0", sample[7])
        assertEquals("0", sample[8])

        sql "DROP STATS auto_sample_repair_default"
        sql "SET GLOBAL enable_auto_analyze_sample_repair = true"
        sql """
            ANALYZE TABLE auto_sample_repair_default (sparse_key, regular_key, all_null_key)
            PROPERTIES ("use.auto.analyzer" = "true")
        """
        sql """
            ANALYZE TABLE auto_sample_repair_sample (sparse_key)
            PROPERTIES ("use.auto.analyzer" = "true")
        """
        assertEquals("SAMPLE", sql("SHOW COLUMN STATS auto_sample_repair_default (sparse_key)")[0][9])
        sql "SET GLOBAL enable_auto_analyze = true"

        Awaitility.await().atMost(240, SECONDS).pollInterval(2, SECONDS).until {
            def stats = sql("SHOW COLUMN STATS auto_sample_repair_default (sparse_key)")
            !stats.isEmpty() && stats[0][9] == "FULL"
        }
        def fixed = sql("SHOW COLUMN CACHED STATS auto_sample_repair_default (sparse_key)")[0]
        assertEquals("FULL", fixed[9])
        assertEquals("SYSTEM", fixed[11])
        assertEquals(1.0d, fixed[3].toDouble())
        assertEquals(8.0d, fixed[4].toDouble())
        assertEquals("0", fixed[7])
        assertEquals("0", fixed[8])
        assertEquals("SAMPLE", sql("SHOW COLUMN STATS auto_sample_repair_default (regular_key)")[0][9])
        def allNull = sql("SHOW COLUMN STATS auto_sample_repair_default (all_null_key)")[0]
        assertEquals("SAMPLE", allNull[9])
        assertEquals(0.0d, allNull[3].toDouble())
        assertEquals("SAMPLE", sql("SHOW COLUMN STATS auto_sample_repair_sample (sparse_key)")[0][9])
    } finally {
        originalSettings.each { name, value -> sql "SET GLOBAL ${name} = '${value}'" }
    }
}
