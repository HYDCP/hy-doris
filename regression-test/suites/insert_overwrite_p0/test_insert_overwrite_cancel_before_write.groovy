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

import com.mysql.cj.jdbc.ServerPreparedStatement

import java.sql.PreparedStatement
import java.sql.SQLException

suite("test_insert_overwrite_cancel_before_write", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_iot_cancel_before_write"
    sql """
        CREATE TABLE test_iot_cancel_before_write (id INT NOT NULL)
        DUPLICATE KEY(id)
        PARTITION BY RANGE(id) (
            PARTITION p1 VALUES LESS THAN (10),
            PARTITION p2 VALUES LESS THAN (20)
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO test_iot_cancel_before_write VALUES (1), (11)"

    def checkCancellation = { String stage, String partition, String source = "SELECT 2" ->
        String point = "InsertOverwriteTableCommand.cancelBefore." + stage
        try {
            GetDebugPoint().enableDebugPointForAllFEs(point, [table_name: "test_iot_cancel_before_write"])
            test {
                sql "INSERT OVERWRITE TABLE test_iot_cancel_before_write ${partition} ${source}"
                exception "insert overwrite is cancelled before ${stage},"
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs(point)
        }
        assertEquals([[1], [11]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))
        assertTrue(sql("SHOW TEMPORARY PARTITIONS FROM test_iot_cancel_before_write").isEmpty())
    }

    checkCancellation("registerTask", "")
    checkCancellation("addTempPartitions", "PARTITION(p1)")
    checkCancellation("insertInto", "")
    checkCancellation("insertInto", "PARTITION(p1)")
    checkCancellation("registerTaskGroup", "PARTITION(*)")
    checkCancellation("insertInto", "PARTITION(*)")

    ["", "PARTITION(p1)", "PARTITION(*)"].each { partition ->
        checkCancellation("beginTransaction", partition)
        checkCancellation("beginTransaction", partition, "SELECT 2 WHERE 1 = 0")
        checkCancellation("publishEmpty", partition, "SELECT 2 WHERE 1 = 0")
    }

    // Reuse the same server handle. A new SQL string would not exercise prepared statement retries.
    String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName)
    connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
        ["PARTITION(p1)", "PARTITION(*)"].each { partition ->
            String query = "INSERT OVERWRITE TABLE test_iot_cancel_before_write ${partition} SELECT ?"
            try (PreparedStatement stmt = prepareStatement(query)) {
                assertTrue(stmt instanceof ServerPreparedStatement)
                long handle = stmt.getQuery().getServerStatementId()
                String point = "InsertOverwriteTableCommand.cancelBefore.beginTransaction"
                stmt.setInt(1, 2)
                try {
                    GetDebugPoint().enableDebugPointForAllFEs(point, [table_name: "test_iot_cancel_before_write"])
                    def error = assertThrows(SQLException.class, { stmt.execute() })
                    assertTrue(error.message.contains("insert overwrite is cancelled before beginTransaction,"))
                } finally {
                    GetDebugPoint().disableDebugPointForAllFEs(point)
                }
                assertEquals([[1], [11]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))
                assertTrue(sql("SHOW TEMPORARY PARTITIONS FROM test_iot_cancel_before_write").isEmpty())
                [2, 1].each { value ->
                    stmt.setInt(1, value)
                    stmt.execute()
                    assertEquals(handle, stmt.getQuery().getServerStatementId())
                    assertEquals([[value], [11]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))
                    assertTrue(sql("SHOW TEMPORARY PARTITIONS FROM test_iot_cancel_before_write").isEmpty())
                }
            }
        }
    }

    // A subsequent overwrite must still succeed.
    sql "INSERT OVERWRITE TABLE test_iot_cancel_before_write PARTITION(*) SELECT 2"
    assertEquals([[2], [11]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))
    sql "INSERT OVERWRITE TABLE test_iot_cancel_before_write SELECT 3"
    assertEquals([[3]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))

    sql "INSERT OVERWRITE TABLE test_iot_cancel_before_write PARTITION(p1) SELECT 2 WHERE 1 = 0"
    assertTrue(sql("SELECT id FROM test_iot_cancel_before_write").isEmpty())
    sql "INSERT INTO test_iot_cancel_before_write VALUES (3)"

    // Creating the second temporary partition fails after the first one has been created.
    sql "ALTER TABLE test_iot_cancel_before_write ADD TEMPORARY PARTITION keep_p2 VALUES [(10), (20))"
    sql "INSERT INTO test_iot_cancel_before_write TEMPORARY PARTITION(keep_p2) VALUES (12)"
    test {
        sql "INSERT OVERWRITE TABLE test_iot_cancel_before_write PARTITION(p1, p2) SELECT 4"
        exception "is intersected with range"
    }
    assertEquals(1, sql("SHOW TEMPORARY PARTITIONS FROM test_iot_cancel_before_write").size())
    assertEquals([[12]], sql("SELECT id FROM test_iot_cancel_before_write TEMPORARY PARTITION(keep_p2) ORDER BY id"))
    assertEquals([[3]], sql("SELECT id FROM test_iot_cancel_before_write ORDER BY id"))
}
