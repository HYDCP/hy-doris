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

import org.apache.doris.regression.action.ProfileAction

suite("paimon_base_filesystem", "p0,external,doris,external_docker,external_docker_doris,new_catalog_property") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")

    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    try {
        String catalog_obs = "paimon_base_filesystem_paimon_obs"
        String catalog_oss = "paimon_base_filesystem_paimon_oss"
        String catalog_cos = "paimon_base_filesystem_paimon_cos"
        String catalog_cosn = "paimon_base_filesystem_paimon_cosn"
        String aliYunAk = context.config.otherConfigs.get("aliYunAk")
        String aliYunSk = context.config.otherConfigs.get("aliYunSk")
        String aliYunEndpoint = context.config.otherConfigs.get("aliYunEndpoint")
        String bucket = context.config.otherConfigs.get("aliYunBucket")
        String hwYunAk = context.config.otherConfigs.get("hwYunAk")
        String hwYunSk = context.config.otherConfigs.get("hwYunSk")
        String txYunAk = context.config.otherConfigs.get("txYunAk")
        String txYunSk = context.config.otherConfigs.get("txYunSk")

        def obs = """select * from ${catalog_obs}.db1.all_table order by c1 limit 1;"""
        def oss = """select * from ${catalog_oss}.db1.all_table order by c1 limit 1;"""
        def cos = """select * from ${catalog_cos}.db1.all_table order by c1 limit 1;"""
        def cosn = """select * from ${catalog_cosn}.db1.all_table order by c1 limit 1;"""

        sql """drop catalog if exists ${catalog_obs};"""
        sql """drop catalog if exists ${catalog_oss};"""
        sql """drop catalog if exists ${catalog_cos};"""
        sql """drop catalog if exists ${catalog_cosn};"""

        sql """
            create catalog if not exists ${catalog_cos} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "s3://sdb-qa-datalake-test-1308700295/regression/paimon1",
                "s3.access_key" = "${txYunAk}",
                "s3.secret_key" = "${txYunSk}",
                "s3.endpoint" = "cos.ap-beijing.myqcloud.com"
            );
        """
        sql """
            create catalog if not exists ${catalog_cosn} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "cosn://sdb-qa-datalake-test-1308700295/regression/paimon1",
                "cos.access_key" = "${txYunAk}",
                "cos.secret_key" = "${txYunSk}",
                "cos.endpoint" = "cos.ap-beijing.myqcloud.com"
            );
        """
        sql """
            create catalog if not exists ${catalog_oss} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "oss://${bucket}/regression/paimon1",
                "oss.access_key"="${aliYunAk}",
                "oss.secret_key"="${aliYunSk}",
                "oss.endpoint"="${aliYunEndpoint}"
            );
        """
        sql """
            create catalog if not exists ${catalog_obs} properties (
                "type" = "paimon",
                "paimon.catalog.type"="filesystem",
                "warehouse" = "obs://doris-build/regression/paimon1",
                "obs.access_key"="${hwYunAk}",
                "obs.secret_key"="${hwYunSk}",
                "obs.endpoint"="obs.cn-north-4.myhuaweicloud.com"
            );
        """
        logger.info("catalog " + catalog_obs + " created")
        logger.info("catalog " + catalog_oss + " created")
        logger.info("catalog " + catalog_cos + " created")
        logger.info("catalog " + catalog_cosn + " created")

        sql """ switch ${catalog_oss} """
        sql """ show databases """
        sql """ use ${catalog_oss}.db1 """
        // sql """ show tables """
        // 3.1 new features
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""

        sql """ switch ${catalog_obs} """
        sql """ show databases """
        sql """ use ${catalog_obs}.db1 """
        // sql """ show tables """
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""

        sql """ switch ${catalog_cos} """
        sql """ show databases """
        sql """ use ${catalog_cos}.db1 """
        // sql """ show tables """
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""

        sql """ switch ${catalog_cosn} """
        sql """ show databases """
        sql """ use ${catalog_cosn}.db1 """
        // sql """ show tables """
        // batch incremental
        sql """SELECT * FROM all_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM all_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM all_table\$snapshots;"""


        sql """set force_jni_scanner=false"""
        qt_oss oss
        qt_obs obs
        qt_cos cos
        qt_cosn cosn

        sql """set force_jni_scanner=true"""
        qt_oss oss
        qt_obs obs
        qt_cos cos
        qt_cosn cosn

        sql "create database if not exists internal.paimon_unlocked_split_test"
        sql "drop table if exists internal.paimon_unlocked_split_test.ids"
        sql """
            create table internal.paimon_unlocked_split_test.ids (id int not null)
            duplicate key(id) distributed by hash(id) buckets 1
            properties ("replication_num" = "1")
        """
        sql "insert into internal.paimon_unlocked_split_test.ids values (1), (2), (3)"
        def mixedQuery = """
            select i.id, p.c13
            from internal.paimon_unlocked_split_test.ids i
            join ${catalog_oss}.db1.all_table p on i.id = p.c1
            where p.c1 < unix_timestamp()
            order by i.id, p.c13
        """
        // Pushing conjuncts through a window can change their order between planning passes.
        def windowQuery = """
            select p.c1, p.c2, p.c3, p.rn, i.id
            from (
                select c1, c2, c3, row_number() over (partition by c1, c2, c3 order by c4) as rn
                from ${catalog_oss}.db1.all_table
            ) p left join internal.paimon_unlocked_split_test.ids i on p.c1 = i.id
            where p.c1 > 0 and p.c1 < 50 and p.c2 > 0 and p.c2 < 30 and p.c3 > -11 and p.c3 < 10
            order by p.c1, p.c2, p.c3, p.rn, i.id
        """
        sql "set enable_preload_external_metadata = true"
        sql "set enable_profile = true"
        def profileAction = new ProfileAction(context)
        def assertOutsideLockProfile = { String token ->
            String profile = ""
            for (int retry = 0; retry < 20 && !profile.contains("paimon_plan_splits/outside_lock"); retry++) {
                def entry = profileAction.getProfileList().find {
                    it["Sql Statement"].toString().contains(token)
                }
                if (entry != null) {
                    profile = profileAction.getProfile(entry["Profile ID"].toString())
                }
                if (!profile.contains("paimon_plan_splits/outside_lock")) {
                    Thread.sleep(200)
                }
            }
            assertTrue(profile.contains("paimon_plan_splits/outside_lock"))
            assertFalse(profile.contains("paimon_plan_splits/in_lock"))
        }
        for (boolean useJni : [false, true]) {
            sql "set force_jni_scanner = ${useJni}"
            for (String query : [mixedQuery, windowQuery]) {
                sql "set external_scan_split_outside_lock_mode = 'OFF'"
                def expected = sql query
                assertFalse(expected.isEmpty())
                sql "set external_scan_split_outside_lock_mode = 'PAIMON'"
                def token = "external_split_" + UUID.randomUUID().toString()
                def profiledQuery = query.replaceFirst("select", "select /* " + token + " */")
                assertEquals(expected, sql(profiledQuery))
                assertOutsideLockProfile(token)
            }
        }

        // Force recollection after SET_VAR enables preload. The CTE shadows the real table in its own body.
        sql "switch internal"
        sql "use paimon_unlocked_split_test"
        sql "set force_jni_scanner = false"
        sql "set external_scan_split_outside_lock_mode = 'OFF'"
        sql "set enable_preload_external_metadata = false"
        def shadowExpected = sql mixedQuery
        assertFalse(shadowExpected.isEmpty())
        def shadowToken = "paimon_shadow_" + UUID.randomUUID().toString()
        def shadowResult = sql """
            with ids as (select id from ids)
            select /*+ SET_VAR(enable_preload_external_metadata=true,
                external_scan_split_outside_lock_mode='PAIMON') */ /* ${shadowToken} */ i.id, p.c13
            from ids i join ${catalog_oss}.db1.all_table p on i.id = p.c1
            where p.c1 < unix_timestamp()
            order by i.id, p.c13
        """
        assertEquals(shadowExpected, shadowResult)
        assertOutsideLockProfile(shadowToken)

        // Leading WITH belongs to the INSERT command. Its hints must be effective before target locking.
        sql "drop table if exists paimon_insert_result"
        sql """
            create table paimon_insert_result (id int, p_value string)
            duplicate key(id) distributed by hash(id) buckets 1 properties ("replication_num" = "1")
        """
        def timeoutQuery = "select @@session.query_timeout, @@session.insert_timeout, @@session.max_execution_time"
        def originalTimeout = sql timeoutQuery
        def insertToken = "paimon_insert_" + UUID.randomUUID().toString()
        sql """
            with src as (
                select /*+ SET_VAR(enable_preload_external_metadata=true,external_scan_split_outside_lock_mode='PAIMON',
                    max_execution_time=120000,insert_timeout=120) */ c1, c13
                from ${catalog_oss}.db1.all_table where c1 < unix_timestamp()
            )
            insert into paimon_insert_result select /* ${insertToken} */ i.id, p.c13
            from ids i join src p on i.id = p.c1
        """
        assertEquals(originalTimeout, sql(timeoutQuery))
        assertEquals(shadowExpected, sql("select id, p_value from paimon_insert_result order by id, p_value"))
        assertOutsideLockProfile(insertToken)
        sql "set enable_preload_external_metadata = true"
        def ctasSource = """
            select i.id, 1 as scan_branch, p.c13 as p_value
            from internal.paimon_unlocked_split_test.ids i
            join ${catalog_oss}.db1.all_table p on i.id = p.c1
            where p.c13 is not null
            union all
            select i.id, 2 as scan_branch, p.c13 as p_value
            from internal.paimon_unlocked_split_test.ids i
            join ${catalog_oss}.db1.all_table p on i.id = p.c1
            where p.c13 like '13%'
        """
        def expectedCtas = sql "select * from (${ctasSource}) s order by id, scan_branch, p_value"
        assertFalse(expectedCtas.isEmpty())
        sql "drop table if exists internal.paimon_unlocked_split_test.ctas_result"
        sql "set external_scan_split_outside_lock_mode = 'PAIMON'"
        def ctasToken = "ctas_external_split_" + UUID.randomUUID().toString()
        sql """
            create table /* ${ctasToken} */ internal.paimon_unlocked_split_test.ctas_result
            distributed by hash(id) buckets 1 properties ("replication_num" = "1")
            as ${ctasSource}
        """
        def ctasResult = """
            select id, scan_branch, p_value from internal.paimon_unlocked_split_test.ctas_result
            order by id, scan_branch, p_value
        """
        assertEquals(expectedCtas, sql(ctasResult))
        assertOutsideLockProfile(ctasToken)
        sql """
            create table if not exists internal.paimon_unlocked_split_test.ctas_result
            distributed by hash(id) buckets 1 properties ("replication_num" = "1")
            as select 100 as id, 3 as scan_branch, 'untouched' as p_value
        """
        assertEquals(expectedCtas, sql(ctasResult))
    } finally {
        sql "set external_scan_split_outside_lock_mode = 'OFF'"
        sql "set enable_preload_external_metadata = false"
        sql "set enable_profile = false"
        sql """set force_jni_scanner=false"""
    }
}

