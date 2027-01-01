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

import org.apache.commons.codec.digest.DigestUtils
import org.apache.doris.regression.suite.Suite

import java.nio.file.Files
import java.util.concurrent.TimeUnit
import java.util.jar.JarFile

Suite.metaClass.createTestTable = { String tableName, boolean uniqueTable = false ->
    Suite suite = delegate as Suite
    def sql = { String sqlStr ->
        suite.sql sqlStr
    }

    sql "set enable_nereids_planner=true"
    sql "set enable_fallback_to_original_planner=false"

    sql "drop table if exists ${tableName}"

    sql """
        create table ${tableName}
        (
            id int,
            value int
        )
        ${uniqueTable ? "unique key(id)" : ""}
        partition by range(id)
        (
            partition p1 values[('1'), ('2')),
            partition p2 values[('2'), ('3')),
            partition p3 values[('3'), ('4')),
            partition p4 values[('4'), ('5')),
            partition p5 values[('5'), ('6'))
        )
        distributed by hash(id)
        properties(
            'replication_num'='1'
        )
        """

    sql """
        insert into ${tableName}
        values (1, 1), (1, 2),
               (2, 1), (2, 2), 
               (3, 1), (3, 2),
               (4, 1), (4, 2),
               (5, 1), (5, 2)
        """

    sql "sync"
}


logger.info("Added 'createTestTable' function to Suite")

Suite.metaClass.runFlinkConnectorJob = { String jarName, String expectedSha256, String mainClass, String target ->
    Suite suite = delegate as Suite
    def runChecked = { List<String> command, String step ->
        final int timeoutMinutes = 20
        // Redirect both streams so a verbose Flink job cannot block on a full pipe.
        File output = File.createTempFile("flink-connector-", ".log")
        try {
            Process process = new ProcessBuilder(command)
                    .redirectErrorStream(true).redirectOutput(output).start()
            boolean finished = false
            try {
                finished = process.waitFor(timeoutMinutes, TimeUnit.MINUTES)
            } finally {
                if (!finished) {
                    process.destroyForcibly().waitFor()
                }
            }
            if (!finished || process.exitValue() != 0) {
                def reason = finished ? "exited with code ${process.exitValue()}" : "timed out after ${timeoutMinutes} minutes"
                def tail = output.withInputStream { stream ->
                    stream.skip(Math.max(0L, output.length() - 4096L))
                    stream.getText("UTF-8")
                }
                throw new IllegalStateException("${step} (${jarName}) ${reason}: ${tail}")
            }
        } finally {
            Files.deleteIfExists(output.toPath())
        }
    }

    // A configured cache is read-only. Never overwrite its JARs or fall back to a network download.
    String jarDir = suite.context.config.otherConfigs.get("flinkConnectorJarDir")
    assert jarDir == null || !jarDir.trim().isEmpty() : "flinkConnectorJarDir must not be blank"
    File jar = jarDir ? new File(jarDir, jarName) : File.createTempFile("flink-connector-", ".jar")
    try {
        if (!jarDir) {
            String url = "${suite.getS3Url()}/regression/${jarName}"
            runChecked(["wget", "--no-verbose", "--tries=5", "--timeout=30", "-O", jar.path, url], "Download")
        }
        assert jar.isFile() : "Missing Flink JAR: ${jar}"
        def actual = jar.withInputStream { DigestUtils.sha256Hex(it) }
        assert actual == expectedSha256 : "Unexpected SHA-256 for ${jarName}: ${actual}"
        new JarFile(jar).withCloseable { archive ->
            def entry = mainClass.replace('.', '/') + '.class'
            assert archive.getJarEntry(entry) != null : "Missing ${entry} in ${jarName}"
        }

        def command = [new File(System.getProperty("java.home"), "bin/java").path]
        if (System.getProperty("java.version").startsWith("17")) {
            command.addAll(["--add-opens=java.base/java.nio=ALL-UNNAMED",
                            "--add-opens=java.base/java.lang=ALL-UNNAMED"])
        }
        command.addAll(["-cp", jar.absolutePath, mainClass, suite.context.config.feHttpAddress,
                        target, suite.context.config.feHttpUser])
        suite.logger.info("Running ${mainClass} with ${jar} for ${target}")
        runChecked(command, mainClass)
    } finally {
        if (!jarDir) {
            Files.deleteIfExists(jar.toPath())
        }
    }
}
