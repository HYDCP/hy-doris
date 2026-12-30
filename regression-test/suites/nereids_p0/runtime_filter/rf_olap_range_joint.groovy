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
    sql "DROP TABLE IF EXISTS rf208_batches"
    sql "DROP TABLE IF EXISTS rf208_status"
    sql """
        CREATE TABLE rf208_batches (id BIGINT NOT NULL, row_date DATETIMEV2(0) NOT NULL)
        DUPLICATE KEY(id)
        PARTITION BY RANGE(row_date) (
            FROM ("2026-12-27") TO ("2026-12-31") INTERVAL 1 DAY
        )
        DISTRIBUTED BY HASH(id) BUCKETS 4 PROPERTIES ("replication_num"="1")
    """
    sql """
        CREATE TABLE rf208_status (batch INT NOT NULL, busi_date VARCHAR(32) NULL, flag VARCHAR(1) NOT NULL)
        DUPLICATE KEY(batch)
        DISTRIBUTED BY HASH(batch) BUCKETS 1 PROPERTIES ("replication_num"="1")
    """
    sql """
        INSERT INTO rf208_batches VALUES
            (1,'2026-12-27 00:00:00'), (2,'2026-12-28 23:59:59'), (3,'2026-12-29 15:15:00'),
            (4,'2026-12-29 15:30:00'), (4,'2026-12-29 15:30:00'), (5,'2026-12-29 15:45:00'),
            (6,'2026-12-30 00:00:00')
    """
    sql """
        INSERT INTO rf208_status VALUES
            (1,'2026-12-29 15:15:00','0'), (1,'2026-12-29 15:30:00','0'),
            (1,'2026-12-29 15:45:00','1'), (2,'2026-12-30 00:00:00','0'),
            (3,'2026-12-29 15:30:00.000001','0'), (4,NULL,'0')
    """
    sql "SET enable_runtime_filter_prune=false"
    sql "SET enable_query_cache=false"
    sql "SET runtime_filter_mode='GLOBAL'"
    def status = "SELECT MAX(busi_date) FROM rf208_status WHERE batch=1 AND flag='0'"
    def query = "SELECT id FROM rf208_batches WHERE row_date IN (${status}) ORDER BY id"
    def session = { name -> (sql "SHOW VARIABLES LIKE '${name}'")[0][1] }
    def a = "enable_olap_datetimev2_rf_pushdown"
    def p = "enable_olap_runtime_filter_partition_prune"
    def saved = [(a):session(a), (p):session(p)]
    try {
        for (push in [false,true]) {
            for (prune in [false,true]) {
                sql "SET ${a}=${push}"
                sql "SET ${p}=${prune}"
                for (filter in ["IN","MIN_MAX","MIN_MAX,IN_OR_BLOOM_FILTER"]) {
                    sql "SET runtime_filter_type='${filter}'"
                    def plan = (sql "EXPLAIN ${query}").collect { it[0] }.join("\n")
                    assertEquals(prune, plan.contains("RangePruningFilterIds:"))
                    if (prune) {
                        assertTrue(plan.contains("DATETIMEV2(0->6)"))
                        assertTrue(plan.contains("boundaries=4"))
                    }
                    assertEquals([[4L],[4L]],sql(query))
                    assertEquals([[6L]],sql(query.replace("batch=1","batch=2")))
                    for (batch in [3,4,99]) {
                        assertEquals([],sql(query.replace("batch=1","batch=${batch}")))
                    }
                    def left = """
                        SELECT l.id, f.id FROM (SELECT 3 AS id UNION ALL SELECT 4 UNION ALL SELECT 7) l
                        LEFT JOIN rf208_batches f ON l.id=f.id AND f.row_date=(${status})
                        ORDER BY l.id, f.id
                    """
                    assertEquals([[3,null],[4,4L],[4,4L],[7,null]],sql(left))
                    assertEquals([[3,null],[4,null],[7,null]],sql(left.replace("batch=1","batch=4")))
                }
            }
        }
    } finally {
        saved.each { k,v -> sql "SET ${k}=${v}" }
    }
}
