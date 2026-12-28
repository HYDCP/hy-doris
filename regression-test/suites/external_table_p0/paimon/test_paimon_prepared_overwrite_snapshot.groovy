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

suite("test_paimon_prepared_overwrite_snapshot",
        "p0,external,doris,external_docker,external_docker_doris,nonConcurrent") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enablePaimonTest"))) {
        logger.info("disable paimon test.")
        return
    }
    String catalog = "test_paimon_prepared_overwrite_catalog"
    String endpoint = "http://${config.externalEnvIp}:${config.iceberg_minio_port}"
    sql "DROP CATALOG IF EXISTS ${catalog}"
    sql """
        CREATE CATALOG ${catalog} PROPERTIES (
            'type' = 'paimon',
            'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = '${endpoint}',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password',
            's3.path.style.access' = 'true'
        )
    """
    try {
        sql "DROP TABLE IF EXISTS test_ps_overwrite_keys"
        sql "DROP TABLE IF EXISTS test_ps_overwrite_dst"
        sql """CREATE TABLE test_ps_overwrite_keys (id INT) DUPLICATE KEY(id)
               DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
        sql "CREATE TABLE test_ps_overwrite_dst LIKE test_ps_overwrite_keys"
        sql "INSERT INTO test_ps_overwrite_keys VALUES (0), (2)"

        // run04.sql appends ids 1, 2 and 3 in separate snapshots.
        String src = "${catalog}.test_paimon_incr_read_db.paimon_incr"
        assertEquals([[1], [2], [3]], sql("SELECT id FROM ${src} ORDER BY id"))
        assertEquals([[1]], sql("SELECT id FROM ${src} FOR VERSION AS OF 1 ORDER BY id"))

        // Only the group key refers to Paimon. Snapshot 1 groups both keys together (mod 2),
        // whereas the latest snapshot splits them (mod 4).
        String query = """
            INSERT OVERWRITE TABLE test_ps_overwrite_dst
            SELECT count(*) FROM test_ps_overwrite_keys k WHERE k.id >= ?
            GROUP BY k.id % ((SELECT id FROM ${src} FOR VERSION AS OF 1 ORDER BY id DESC LIMIT 1) + 1)
        """
        String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName)
        connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
            [false, true].each { preload ->
                sql "SET enable_preload_external_metadata = ${preload}"
                sql "INSERT OVERWRITE TABLE test_ps_overwrite_dst SELECT 99"
                try (PreparedStatement stmt = prepareStatement(query)) {
                    assertTrue(stmt instanceof ServerPreparedStatement)
                    long handle = stmt.getQuery().getServerStatementId()
                    String point = "InsertOverwriteTableCommand.cancelBefore.registerTask"
                    stmt.setInt(1, 0)
                    try {
                        GetDebugPoint().enableDebugPointForAllFEs(point, [table_name: "test_ps_overwrite_dst"])
                        def error = assertThrows(SQLException.class, { stmt.execute() })
                        assertTrue(error.message.contains("insert overwrite is cancelled before registerTask,"))
                    } finally {
                        GetDebugPoint().disableDebugPointForAllFEs(point)
                    }
                    assertEquals([[99]], sql("SELECT id FROM test_ps_overwrite_dst ORDER BY id"))
                    stmt.execute()
                    assertEquals(handle, stmt.getQuery().getServerStatementId())
                    assertEquals([[2]], sql("SELECT id FROM test_ps_overwrite_dst ORDER BY id"))

                    try (PreparedStatement fresh = prepareStatement(query)) {
                        assertTrue(fresh instanceof ServerPreparedStatement)
                        assertTrue(handle != fresh.getQuery().getServerStatementId())
                        fresh.setInt(1, 0)
                        fresh.execute()
                        assertEquals([[2]], sql("SELECT id FROM test_ps_overwrite_dst ORDER BY id"))
                    }
                }
            }
        }
    } finally {
        sql "DROP CATALOG IF EXISTS ${catalog}"
    }
}
