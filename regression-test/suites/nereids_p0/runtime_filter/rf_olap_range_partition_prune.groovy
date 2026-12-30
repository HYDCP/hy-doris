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
    sql "DROP TABLE IF EXISTS rf208_fact"
    sql "DROP TABLE IF EXISTS rf208_keys"
    sql """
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
    sql """
        CREATE TABLE rf208_keys (k INT NULL, batch INT NOT NULL)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ("replication_num"="1")
    """
    sql "INSERT INTO rf208_fact VALUES (1,NULL),(2,-1),(3,0),(4,9),(5,10),(5,10),(6,11),(7,19),(8,20)"
    sql "INSERT INTO rf208_keys VALUES (NULL,1),(10,1),(-1,2),(20,2),(100,3),(NULL,4)"
    def readSwitch = { (sql "SHOW VARIABLES LIKE 'enable_olap_runtime_filter_partition_prune'")[0][1] }
    def saved = readSwitch()
    sql "SET enable_runtime_filter_prune=false"
    sql "SET enable_query_cache=false"
    sql "SET runtime_filter_mode='GLOBAL'"
    def query = """
        SELECT id FROM rf208_fact
        WHERE k IN (SELECT k FROM rf208_keys WHERE batch=1)
        ORDER BY id
    """
    try {
        for (enabled in [false, true]) {
            sql "SET enable_olap_runtime_filter_partition_prune=${enabled}"
            for (filter in ["IN", "MIN_MAX", "IN_OR_BLOOM_FILTER", "MIN_MAX,IN_OR_BLOOM_FILTER"]) {
                sql "SET runtime_filter_type='${filter}'"
                def plan = (sql "EXPLAIN ${query}").collect { it[0] }.join("\n")
                assertEquals(enabled, plan.contains("RangePruningFilterIds:"))
                if (enabled) {
                    assertTrue(plan.contains("SlotRef"))
                    assertTrue(plan.contains("boundaries=4"))
                }
                assertEquals([[5L],[5L]], sql(query))
                assertEquals([[2L],[8L]], sql(query.replace("batch=1","batch=2")))
                for (empty in [3,4,5]) {
                    assertEquals([], sql(query.replace("batch=1","batch=${empty}")))
                }
                assertEquals([[1L],[5L],[5L]], sql("""
                    SELECT f.id FROM rf208_fact f INNER JOIN rf208_keys k
                    ON f.k <=> k.k AND k.batch=1 ORDER BY f.id
                """))
            }
        }
        sql "SET runtime_filter_mode='OFF'"
        assertEquals([[5L],[5L]], sql(query))
        assertFalse((sql "EXPLAIN ${query}").any { it[0].contains("RangePruningFilterIds:") })
    } finally {
        sql "SET enable_olap_runtime_filter_partition_prune=${saved}"
    }
}
