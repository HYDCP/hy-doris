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

import groovy.json.JsonSlurper
import groovy.util.logging.Slf4j
import org.apache.doris.regression.action.HttpCliAction
import org.apache.doris.regression.suite.Suite

import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit

// No shared session state. Each suite supplies its own scan IDs, counters and assertions.
@Slf4j
class OlapRfChecks {
    final Suite suite

    OlapRfChecks(Suite suite) {
        this.suite = suite
    }

    private String readVar(String name) {
        def rows = suite.jdbc_sql("SHOW VARIABLES LIKE '$name'").findAll { it[0].equalsIgnoreCase(name) }
        assert rows.size() == 1 : "Missing or ambiguous variable $name"
        return rows[0][1].toString()
    }

    void set(String name, Object value) {
        String text = value.toString()
        suite.jdbc_sql("SET $name = '" + text.replace("\\", "\\\\").replace("'", "''") + "'")
        String actual = readVar(name)
        if (name == 'runtime_filter_type') {
            assert actual.split(',')*.trim().toSet() == text.split(',')*.trim().toSet()
            return
        }
        assert actual.equalsIgnoreCase(text) : "$name expected $text, got $actual"
    }

    void withVars(Map vars, Closure run) {
        def saved = vars.collectEntries { name, value -> [(name): readVar(name)] }
        Throwable primary = null
        try {
            vars.each { name, value -> set(name, value) }
            run()
        } catch (Throwable failure) {
            primary = failure
            throw failure
        } finally {
            def errors = []
            saved.each { name, value ->
                try {
                    set(name, value)
                } catch (Throwable failure) {
                    errors << failure
                }
            }
            if (errors) {
                def error = primary ?: new IllegalStateException("Failed to restore RF session")
                errors.each { error.addSuppressed(it) }
                if (!primary) {
                    throw error
                }
            }
        }
    }

    void withProfile(Map options, Closure run) {
        withVars([enable_profile: true, profile_level: 2, auto_profile_threshold_ms: -1,
                  enable_sql_cache: false, enable_query_cache: false,
                  ignore_runtime_filter_ids: '', fuzzy_disable_runtime_filter_in_be: false,
                  enable_runtime_filter_prune: false, runtime_filter_mode: 'GLOBAL',
                  runtime_filter_type: 'IN', runtime_filter_max_in_num: 1024,
                  parallel_pipeline_task_num: 1, runtime_filter_wait_infinitely: true,
                  disable_join_reorder: true] + options, run)
    }

    // Check both exits in the same connection. The sentinel must not hide a restoration failure.
    void checkRestore(Map entry, Map options) {
        withVars([enable_sql_cache: true, enable_query_cache: true, auto_profile_threshold_ms: 1000,
                  ignore_runtime_filter_ids: '0', fuzzy_disable_runtime_filter_in_be: true] + entry) {
            withProfile(options) {}
            def sentinel = new AssertionError('expected RF test failure')
            try {
                withProfile(options) { throw sentinel }
            } catch (AssertionError failure) {
                assert failure.is(sentinel) && !failure.suppressed
            }
        }
    }

    String explain(String query) {
        return suite.jdbc_sql("EXPLAIN $query").collect { it[0] }.join('\n')
    }

    // Same table may be scanned twice. Match the static selection before mapping to a plan node.
    static List targets(String plan, List expected) {
        def scans = []
        for (String block in plan.split(/(?m)(?=^[ |+\-]*\d+:V\w+)/)) {
            def header = block =~ /(?m)^[ |+\-]*(\d+):VOlapScanNode\b/
            if (!header.find()) {
                continue
            }
            def table = block =~ /(?i)\bTABLE:\s*(?:[^\s(]+\.)?([\w]+)\s*(?:\(|,)/
            def parts = block =~ /partitions=(\d+)\/(\d+)/
            def tablets = block =~ /tablets=(\d+)\/(\d+)/
            assert table.find() && parts.find() && tablets.find() : "Missing scan metadata in $block"
            scans << [id: header.group(1) as int, table: table.group(1), plan: block,
                      partitions: parts.group(1) as int, total: parts.group(2) as int,
                      tablets: tablets.group(1) as int, available: tablets.group(2) as int]
        }
        def found = expected.collect { spec ->
            def matched = scans.findAll { it.table == spec.table && it.partitions == spec.partitions }
            assert matched.size() == 1 : "Cannot identify $spec in $plan"
            def scan = matched[0]
            assert scan.tablets == spec.tablets : "Unexpected tablet count for $spec in $plan"
            return scan
        }
        assert found*.id.toSet().size() == expected.size() : "Ambiguous scan mapping in $plan"
        return found
    }

    private static long units(String value) {
        // Large UNIT counters include the exact unscaled integer in parentheses.
        def m = value =~ /^\d+(?:\.\d+)?[KMGT]\s*\((\d+)\)$/
        if (value ==~ /\d+/) {
            return Long.parseLong(value)
        }
        assert m.matches() : "Unexpected counter $value"
        return Long.parseLong(m.group(1))
    }

    static Map snapshot(String id, int status, String body, List scans, List counters) {
        assert status == 200 : "Profile $id HTTP $status"
        def json = new JsonSlurper().parseText(body)
        if (json.code == 1 && json.data == "ID $id does not exist") {
            return [waiting: 'not registered']
        }
        assert json.code == 0 && json.data instanceof String : "Profile $id error code $json.code"
        String text = json.data
        assert !text.contains('This profile is not complete') : "Incomplete archived profile $id"
        def lines = text.readLines()
        int begin = lines.findIndexOf { it.startsWith('Execution Profile ') }
        if (begin < 0) {
            return [waiting: 'no execution detail']
        }
        assert lines[begin].trim() == "Execution Profile $id:" : "Profile ID mismatch for $id"
        def rows = [:]
        def byId = scans.collectEntries { [(it.id): it] }
        def fragment, pipeline, host, task, active
        def fields = ['TabletNum'] + counters
        for (int i = begin + 1; i < lines.size(); ++i) {
            String line = lines[i].trim()
            def m
            if (line.startsWith('Execution Profile ')) {
                assert line == "Execution Profile $id:"
                active = task = null
            } else if ((m = line =~ /^Fragment (\d+):/).find()) {
                fragment = m.group(1)
                active = task = null
                pipeline = null
            } else if ((m = line =~ /^Pipeline\s*:\s*(\d+)\s+\(host=(.+)\):/).find()) {
                pipeline = m.group(1)
                host = m.group(2)
                active = task = null
            } else if ((m = line =~ /^PipelineTask \(index=(\d+)\)/).find()) {
                task = [index: m.group(1)]
                active = null
            } else if (task && line.startsWith('- TaskState:')) {
                task.state = line.split(':', 2)[1].trim()
            } else if (task && line.startsWith('- WakeUpEarly:')) {
                task.wake = line.split(':', 2)[1].trim()
            } else if ((m = line =~ /^OLAP_SCAN_OPERATOR \(id=(\d+)\b.*table name = ([\w]+)/).find()) {
                active = null
                def scan = byId[m.group(1) as int]
                if (scan != null) {
                    assert scan.table == m.group(2) && pipeline != null && task != null : "Wrong target in $line"
                    def key = [fragment, host, pipeline, task.index, scan.id]
                    active = [task: task, scan: scan.id, key: key]
                    rows.computeIfAbsent(key) { [] } << active
                }
            } else if (line ==~ /^\w+_OPERATOR \(.*/) {
                active = null
            } else if (active && (m = line =~ /^-\s+(\w+):\s*(.*)$/).matches()) {
                String name = m.group(1)
                String value = m.group(2).trim()
                if (fields.contains(name)) {
                    assert !active.containsKey(name) : "Duplicate $name for $id"
                    active[name] = units(value)
                } else if (name.endsWith('SkipReasons') || name.endsWith('SkipReason')
                        || name == 'RealRuntimeFilterType') {
                    active[name] = value
                }
            }
        }
        def unique = rows.collect { key, copies ->
            assert copies.every { it == copies[0] } : "Conflicting profile entries $id $key"
            copies[0]
        }
        for (def scan : scans) {
            def records = unique.findAll { it.scan == scan.id }
            long total = records.sum(0L) { it.TabletNum ?: 0L }
            assert total <= scan.tablets : "Too many tasks for $id scan $scan.id"
            if (total < scan.tablets || records.any { !it.containsKey('TabletNum') }) {
                return [waiting: "scan $scan.id tasks $total/$scan.tablets"]
            }
            if (records.any { it.TabletNum && (it.task.state != 'Finished' || it.task.wake != 'false'
                    || !it.keySet().containsAll(fields)) }) {
                return [waiting: "scan $scan.id tasks or counters pending: $records"]
            }
        }
        return [rows: unique.findAll { it.TabletNum > 0 }, text: text]
    }

    // Only re-read the same query. A complete snapshot is returned once even if its counts are wrong.
    static Map awaitSnapshot(String id, List scans, List counters, Closure fetch,
                             long timeoutMs = 29500, long delayMs = 250) {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        String last = 'no response'
        while (System.nanoTime() < end) {
            def response = fetch()
            def result = snapshot(id, response.status, response.body, scans, counters)
            if (!result.waiting) {
                return result
            }
            last = result.waiting
            long remaining = TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime())
            if (remaining > 0) {
                Thread.sleep(Math.min(delayMs, remaining))
            }
        }
        throw new IllegalStateException("Profile $id timed out: $last")
    }

    private Map profile(String id, List scans, List counters) {
        assert id ==~ /(?i)[0-9a-f]{1,16}-[0-9a-f]{1,16}/ : "Unexpected query id $id"
        def context = suite.context
        def addr = context.getFeHttpAddress()
        def http = new HttpCliAction(context)
        http.endpoint("$addr.hostString:$addr.port")
        http.op('get')
        http.printResponse(false)
        if (context.config.isCloudMode()) {
            http.basicAuthorization(context.config.feCloudHttpUser, context.config.feCloudHttpPassword)
        } else {
            http.basicAuthorization(context.config.feHttpUser, context.config.feHttpPassword)
        }
        // Bound the HTTP call itself too. Do not leak a connection or a polling thread on timeout.
        def loader = new FutureTask<Map>({
            awaitSnapshot(id, scans, counters, {
                def response = [:]
                http.uri("/rest/v1/query_profile/text/$id")
                http.check { status, body -> response.status = status; response.body = body }
                http.run()
                return response
            })
        } as java.util.concurrent.Callable<Map>)
        Thread.startDaemon("olap-rf-$id") { loader.run() }
        try {
            return loader.get(30, TimeUnit.SECONDS)
        } catch (java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("Timed out reading profile $id for scans " + scans*.id, e)
        } finally {
            loader.cancel(true)
            http.@httpClient.close()
        }
    }

    static void checkRows(String id, List results, List expected) {
        assert results == expected : "$id rows $results, expected $expected"
    }

    List capture(String query, List expected, List specs, List counters, Closure verify = null) {
        String plan = explain(query)
        def scans = targets(plan, specs)
        def results = suite.jdbc_sql(query)
        String id = suite.jdbc_sql("SELECT LAST_QUERY_ID()")[0][0]
        checkRows(id, results, expected)
        def result = profile(id, scans, counters)
        if (verify) {
            verify(plan, result.text)
        }
        scans.each { scan ->
            scan.rows = result.rows.findAll { it.scan == scan.id }
            scan.queryId = id
            log.info("RF query $id scan $scan.id $scan.table $scan.rows")
        }
        return scans
    }
}

Suite.metaClass.olapRfChecks = { -> new OlapRfChecks(delegate as Suite) }
logger.info("Added 'olapRfChecks' function to Suite")
