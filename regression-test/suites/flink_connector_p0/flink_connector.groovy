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

// The cases is copied from https://github.com/trinodb/trino/tree/master
// /testing/trino-product-tests/src/main/resources/sql-tests/testcases/tpcds
// and modified by Doris.

import static java.util.concurrent.TimeUnit.SECONDS
import org.awaitility.Awaitility

suite("flink_connector") {

    def tableName = "flink_connector"
    sql """DROP TABLE IF EXISTS ${tableName}"""
    sql new File("""${context.file.parent}/ddl/create.sql""").text

    runFlinkConnectorJob("flink-doris-demo.jar",
            "364a08226897f0cb8718deb4cf32d488bf77c16186a491e8fe2c26147b5ead67",
            "com.doris.DorisFlinkDfSinkDemo", "${context.dbName}.${tableName}")

    // The publish in the commit phase is asynchronous
    Awaitility.await().atMost(30, SECONDS).pollInterval(1, SECONDS).await().until(
            {
                def result = sql """ select count(1) from $tableName"""
                logger.info("retry count: $result")
                result[0][0] == 6
            })
    qt_select """ select * from $tableName order by order_id"""
}
