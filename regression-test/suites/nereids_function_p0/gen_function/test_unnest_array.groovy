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

suite("test_unnest_array") {
    order_qt_select "SELECT UNNEST([1, 2, 2])"
    order_qt_from "SELECT u.code FROM UNNEST(['001', '002']) AS u(code)"
    order_qt_star "SELECT * FROM UNNEST([1, NULL, 2])"
    order_qt_nested_array "SELECT u.* FROM UNNEST([[1, 2], [3]]) AS u"
    order_qt_empty "SELECT UNNEST([])"
    order_qt_null_array "SELECT UNNEST(CAST(NULL AS ARRAY<INT>))"
    order_qt_null_item "SELECT UNNEST([NULL, 2, NULL])"
    order_qt_alias "SELECT UNNEST(STRING_TO_ARRAY('001, 002, 002', ', '))"
    order_qt_alias_empty "SELECT UNNEST(STRING_TO_ARRAY('', ', '))"
    order_qt_distinct "SELECT DISTINCT UNNEST([1, 2, 2]) AS code ORDER BY code"
    order_qt_expression "SELECT UNNEST([1, 2, 2]) + 1 AS code ORDER BY code"
    order_qt_identifier "SELECT unnest FROM (SELECT 7 AS unnest) t"
    order_qt_in """
        SELECT id FROM (
            SELECT 1 AS id, '001' AS org_code
            UNION ALL SELECT 2, '002'
            UNION ALL SELECT 3, '003'
        ) AS src
        WHERE org_code IN (SELECT UNNEST(SPLIT_BY_STRING('001, 002, 002', ', ')))
        ORDER BY id
    """

    sql "DROP TABLE IF EXISTS test_unnest_orgs"
    sql """
        CREATE TABLE test_unnest_orgs (
            id INT, dept_code_lv1 STRING, region_num STRING, branch_num STRING,
            region_branch_num STRING, belong_org_num STRING, oper_no STRING, codes ARRAY<STRING>
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_unnest_orgs VALUES
            (1, '001', NULL, NULL, NULL, NULL, NULL, ['001', '002', '002']),
            (2, NULL, '002', NULL, NULL, NULL, NULL, []),
            (3, NULL, NULL, '001', NULL, NULL, NULL, NULL),
            (4, NULL, NULL, NULL, '002', NULL, NULL, [NULL, '003']),
            (5, NULL, NULL, NULL, NULL, '001', NULL, [NULL]),
            (6, NULL, NULL, NULL, NULL, NULL, '002', ['002']),
            (7, '002', '001', '002', '001', '002', '001', []),
            (8, '1', '2', '01', '02', '003', '004', []),
            (9, NULL, NULL, NULL, NULL, NULL, NULL, [])
    """
    // Each field alone can match. Overlapping matches and duplicate parameters must not duplicate row 7.
    def orgList = """(SELECT UNNEST(STRING_TO_ARRAY(
            REPLACE(REPLACE('[001, 002, 002]', '[', ''), ']', ''), ', ')))"""
    // A separate IN subquery may expand a list inside a conditional filter on an aggregate query.
    def filteredCount = sql """
        SELECT CAST(COUNT(*) AS STRING) FROM test_unnest_orgs
        WHERE CASE WHEN '001' = '空值' THEN TRUE ELSE dept_code_lv1 IN ${orgList} END
    """
    assertEquals([["2"]], filteredCount)
    order_qt_six_in """
        SELECT id FROM test_unnest_orgs
        WHERE dept_code_lv1 IN ${orgList} OR region_num IN ${orgList}
           OR branch_num IN ${orgList} OR region_branch_num IN ${orgList}
           OR belong_org_num IN ${orgList} OR oper_no IN ${orgList}
        ORDER BY id
    """
    order_qt_null_in """
        SELECT id FROM test_unnest_orgs
        WHERE dept_code_lv1 IN (SELECT UNNEST(['001', NULL]))
           OR region_num IN (SELECT UNNEST(['002', NULL]))
        ORDER BY id
    """
    order_qt_empty_in """
        SELECT COUNT(*) FROM test_unnest_orgs
        WHERE dept_code_lv1 IN (SELECT UNNEST(CAST(NULL AS ARRAY<STRING>)))
           OR region_num IN (SELECT UNNEST([]))
    """
    order_qt_select_column "SELECT id, UNNEST(codes) AS code FROM test_unnest_orgs ORDER BY id, code"
    order_qt_from_column """
        SELECT id, u.code FROM test_unnest_orgs t, UNNEST(t.codes) AS u(code) ORDER BY id, u.code
    """
    order_qt_cross """
        SELECT id, u.code FROM test_unnest_orgs t CROSS JOIN UNNEST(t.codes) u(code) ORDER BY id, u.code
    """
    order_qt_explode """
        SELECT id, u.code FROM test_unnest_orgs t LATERAL VIEW EXPLODE(t.codes) u AS code ORDER BY id, u.code
    """
    order_qt_split_column """
        SELECT id, UNNEST(STRING_TO_ARRAY(dept_code_lv1, ', ')) AS code FROM test_unnest_orgs ORDER BY id, code
    """

    def lateralCodes = sql """
        SELECT u.code FROM test_unnest_orgs t LATERAL VIEW UNNEST(t.codes) u AS code
        WHERE t.id = 1 ORDER BY u.code
    """
    assertEquals([["001"], ["002"], ["002"]], lateralCodes)
    // A single ARRAY of STRUCT produces one column. Multi-array EXPLODE still exposes both aliases.
    def structItems = sql """
        SELECT struct_element(u.item, 'k'), struct_element(u.item, 'v')
        FROM (SELECT ARRAY(NAMED_STRUCT('k', 'key', 'v', '001')) AS items) t
        LATERAL VIEW UNNEST(t.items) u AS item ORDER BY 1, 2
    """
    assertEquals([["key", "001"]], structItems)
    def explodedPairs = sql """
        SELECT u.n, u.code FROM (SELECT ['1', '2'] AS nums, ['001', '002'] AS codes) t
        LATERAL VIEW EXPLODE(t.nums, t.codes) u AS n, code ORDER BY u.n
    """
    assertEquals([["1", "001"], ["2", "002"]], explodedPairs)

    // The comma joins a with the whole right-hand relation. Only u is null-extended.
    def rightRows = sql """
        SELECT a.k, u.x, b.z
        FROM (SELECT 'a1' AS k UNION ALL SELECT 'a2') a,
             UNNEST(['x']) u(x) RIGHT JOIN (SELECT 'z' AS z) b ON FALSE
        ORDER BY a.k
    """
    assertEquals([["a1", null, "z"], ["a2", null, "z"]], rightRows)
    def semiRows = sql """
        SELECT * FROM (SELECT 'a1' AS k UNION ALL SELECT 'a2') a,
             UNNEST(['x']) u(x) RIGHT SEMI JOIN (SELECT 'x' AS z) b ON u.x = b.z
        ORDER BY a.k
    """
    assertEquals([["a1", "x"], ["a2", "x"]], semiRows)
    test {
        sql "SELECT * FROM (SELECT 10 k) a, UNNEST([1]) u(x) JOIN (SELECT 10 k) b USING(k)"
        exception "Unknown column 'k'"
    }
    test {
        sql "SELECT * FROM (SELECT 10 k) a, UNNEST([1]) u(x) JOIN (SELECT 10 z) b ON a.k = b.z"
        exception "Unknown column 'k'"
    }

    // A real source column can have the same name as the temporary SELECT UNNEST slot.
    def sortedCodes = sql '''
        SELECT UNNEST(arr) AS v
        FROM (SELECT 1 AS `$c$1`, ['009'] AS arr UNION ALL SELECT 2, ['001']) t
        ORDER BY `$c$1` LIMIT 1
    '''
    assertEquals([["009"]], sortedCodes)
    def filteredCodes = sql '''
        SELECT UNNEST(arr) AS v
        FROM (SELECT 1 AS `$c$1`, ['009'] AS arr UNION ALL SELECT 2, ['001']) t
        HAVING `$c$1` = 1 ORDER BY v
    '''
    assertEquals([["009"]], filteredCodes)
    test {
        sql 'SELECT UNNEST([1, 2]) AS v ORDER BY `$c$1`'
        exception "Unknown column"
    }
    test {
        sql 'SELECT UNNEST([1, 2]) AS v HAVING `$c$1` = 1'
        exception "Unknown column"
    }

    // A quoted zero must refer to a real column, never the synthetic one-row input.
    test {
        sql 'SELECT x FROM UNNEST(ARRAY(`0`)) u(x)'
        exception "Unknown column '0'"
    }
    test {
        sql 'SELECT a.`0` FROM (SELECT 7 AS `0`) a WHERE 0 IN (SELECT UNNEST(ARRAY(`0`)))'
        exception "UNNEST cannot reference an outer query column"
    }
    test {
        sql 'SELECT a.`0` FROM (SELECT 7 AS `0`) a WHERE 0 IN (SELECT x FROM UNNEST(ARRAY(`0`)) u(x))'
        exception "UNNEST cannot reference an outer query column"
    }
    test {
        sql 'SELECT UNNEST([1]) WHERE TRUE OR `0` = 1'
        exception "Unknown column '0'"
    }
    test {
        sql 'SELECT UNNEST([1, 2]) AS v WHERE `0` = 1'
        exception "Unknown column '0'"
    }
    test {
        sql 'SELECT UNNEST([1]) WHERE EXISTS (SELECT 1 FROM test_unnest_orgs WHERE id = `0`)'
        exception "Unknown column '0'"
    }
    test {
        sql 'SELECT UNNEST([1, 2]) AS v ORDER BY `0`'
        exception "Unknown column '0'"
    }
    def realZero = sql '''
        SELECT a.`0`, u.x FROM (SELECT '007' AS `0`) a, UNNEST(ARRAY(`0`)) u(x) ORDER BY u.x
    '''
    assertEquals([["007", "007"]], realZero)

    // A qualified star must not merge UNNEST and another relation with the same alias.
    test {
        sql "SELECT t.* FROM UNNEST([1]) t(id) JOIN (SELECT 3 z) t ON TRUE"
        exception "Not unique table/alias"
    }
    test {
        sql "SELECT u.* FROM UNNEST([1]) u(x), UNNEST([2]) u(y)"
        exception "Not unique table/alias"
    }
    test {
        sql "SELECT u.* FROM test_unnest_orgs u CROSS JOIN UNNEST(u.codes) U(code)"
        exception "Not unique table/alias"
    }
    def scopedAliases = sql """
        SELECT u.* FROM (SELECT u.y FROM UNNEST(['inner']) u(y)) t, UNNEST(['outer']) u(x) ORDER BY u.x
    """
    assertEquals([["outer"]], scopedAliases)

    // Put the window and the expansion in separate stages to choose which rows to count.
    test {
        sql "SELECT UNNEST([1, 2]), COUNT(*) OVER ()"
        exception "UNNEST and window functions"
    }
    test {
        sql "SELECT ROW_NUMBER() OVER (ORDER BY id), UNNEST(codes) FROM test_unnest_orgs"
        exception "UNNEST and window functions"
    }
    test {
        sql "SELECT UNNEST([7, 7]), TRUE OR ROW_NUMBER() OVER () = 2 FROM test_unnest_orgs"
        exception "UNNEST and window functions"
    }
    def countBefore = sql """
        SELECT UNNEST(['a', 'b']) AS v, CAST(n AS STRING)
        FROM (SELECT COUNT(*) OVER () AS n FROM (SELECT 1 AS id) s) t ORDER BY v
    """
    assertEquals([["a", "1"], ["b", "1"]], countBefore)
    def countAfter = sql """
        SELECT v, CAST(COUNT(*) OVER () AS STRING) FROM UNNEST(['a', 'b']) u(v) ORDER BY v
    """
    assertEquals([["a", "2"], ["b", "2"]], countAfter)

    test {
        sql "SELECT UNNEST(42)"
        exception "UNNEST requires an ARRAY"
    }
    test {
        sql "SELECT UNNEST([1]), UNNEST([2])"
        exception "Only one UNNEST"
    }
    test {
        sql "SELECT * FROM UNNEST([1]) AS u(code, extra)"
        exception "exactly one column alias"
    }
    test {
        sql "SELECT * FROM test_unnest_orgs t LATERAL VIEW UNNEST(t.codes) u AS code, extra"
        exception "exactly one column alias"
    }
    test {
        sql "SELECT * FROM (SELECT 1) t LATERAL VIEW UNNEST(ARRAY(STRUCT(1, 2))) u AS a, b"
        exception "exactly one column alias"
    }
    test {
        sql "SELECT COUNT(*, UNNEST([1, 2]))"
        exception "requires '*' as its only argument"
    }
    test {
        sql "SELECT COUNT(UNNEST([1, 2]), *) OVER ()"
        exception "requires '*' as its only argument"
    }
    test {
        sql "SELECT CASE WHEN FALSE THEN UNNEST([1, 2]) ELSE 3 END"
        exception "UNNEST is not supported in conditional branches"
    }
    test {
        sql "SELECT IF(FALSE, UNNEST([]), 1)"
        exception "UNNEST is not supported in conditional branches"
    }
    test {
        sql "SELECT COALESCE(3, UNNEST([]))"
        exception "UNNEST is not supported in conditional branches"
    }
    test {
        sql "SELECT ARRAY_MAP(x -> UNNEST(x), [[1, 2], [3]])"
        exception "UNNEST is not supported in a lambda body"
    }
    test {
        sql "SELECT EXTRACT(UNNEST FROM [1, 2])"
        exception "UNNEST is not a valid EXTRACT field"
    }
    test {
        sql "SELECT TRUE OR EXTRACT(UNNEST FROM [TRUE, FALSE])"
        exception "UNNEST is not a valid EXTRACT field"
    }
    def years = sql """
        SELECT CAST(EXTRACT(YEAR FROM u.unnest) AS STRING)
        FROM UNNEST(ARRAY(CAST('2025-05-29' AS DATE))) u(unnest) ORDER BY 1
    """
    assertEquals([["2025"]], years)

    // The generated column is unused, but LEADING must preserve the number of rows.
    def leadingCount = sql """
        SELECT /*+ LEADING(a b c) */ CAST(COUNT(*) AS STRING)
        FROM (SELECT 1 k) a, (SELECT 2 k) b, UNNEST(ARRAY(a.k, b.k)) u(v), (SELECT 3 k) c
    """
    assertEquals([["2"]], leadingCount)
    def leadingRows = sql """
        SELECT /*+ LEADING(a b c) */ CAST(a.k + b.k + c.k AS STRING)
        FROM (SELECT 1 k) a CROSS JOIN (SELECT 2 k) b
        CROSS JOIN UNNEST(ARRAY(a.k, b.k)) u(v) CROSS JOIN (SELECT 3 k) c ORDER BY 1
    """
    assertEquals([["6"], ["6"]], leadingRows)

    def previousCache = sql("SELECT @@enable_sql_cache")[0][0]
    try {
        sql "SET enable_sql_cache = true"
        test {
            sql """SELECT UNNEST([7, 7]), (COUNT(*) + NULL) + RAND()
                   FROM (SELECT 1 k UNION ALL SELECT 2) t"""
            exception "UNNEST and aggregate functions"
        }
        def nullRows = sql "SELECT (UNNEST([1, 2]) + NULL) + RAND() AS v ORDER BY v"
        assertEquals([[null], [null]], nullRows)
        def emptyRows = sql "SELECT (UNNEST(CAST([] AS ARRAY<INT>)) + NULL) + RAND() AS v"
        assertEquals([], emptyRows)
        test {
            sql "SELECT IF(TRUE, (UNNEST([1, 2]) + NULL) + RAND(), 0)"
            exception "UNNEST is not supported in conditional branches"
        }
    } finally {
        sql "SET enable_sql_cache = ${previousCache}"
    }

    def previousMode = sql("SELECT @@sql_mode")[0][0]
    try {
        // HAVING must not count expanded rows or turn an empty array into one NULL row.
        sql "SET sql_mode = 'ONLY_FULL_GROUP_BY'"
        test {
            sql "SELECT UNNEST([7, 7]) + NULL AS v HAVING COUNT(*) = 2"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        test {
            sql "SELECT UNNEST([]) + NULL AS v HAVING COUNT(*) = 0"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        test {
            sql "SELECT DISTINCT UNNEST([7, 7]) AS v FROM (SELECT 1 k) t HAVING SUM(k) = 2"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        test {
            sql "SELECT UNNEST([7, 7]) AS v FROM (SELECT 1 k UNION ALL SELECT 2) t HAVING TRUE OR COUNT(*) = 1"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        // Lambda arguments have their own scope, but COUNT still counts rows of this query block.
        test {
            sql "SELECT UNNEST([]) + NULL AS v HAVING ARRAY_SUM(ARRAY_MAP(x -> COUNT(*), [1])) = 0"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        test {
            sql """SELECT UNNEST([7, 7]), TRUE OR COUNT(*) = 2
                   FROM (SELECT 1 k UNION ALL SELECT 2) t"""
            exception "UNNEST and aggregate functions"
        }
        // DISTINCT must not make ORDER BY count the frequency of each array element.
        test {
            sql "SELECT DISTINCT UNNEST([1, 2, 2]) AS v ORDER BY COUNT(*) DESC, v LIMIT 1"
            exception "SELECT-list UNNEST does not support aggregate functions in ORDER BY"
        }

        test {
            sql """SELECT DISTINCT UNNEST([1, 2, 2]) AS v
                   ORDER BY ARRAY_SUM(ARRAY_MAP(x -> COUNT(*), [1])) DESC, v LIMIT 1"""
            exception "SELECT-list UNNEST does not support aggregate functions in ORDER BY"
        }

        sql "SET sql_mode = ''"
        test {
            sql "SELECT FALSE AND SUM(id) = 1, UNNEST(codes) FROM test_unnest_orgs"
            exception "UNNEST and aggregate functions"
        }
        test {
            sql "SELECT UNNEST([7, 7]) AS v, COUNT(*) AS n FROM (SELECT 1 AS k) t"
            exception "UNNEST and aggregate functions"
        }
        test {
            sql "SELECT k, UNNEST([7, 7]) AS v FROM (SELECT 1 k) t HAVING COUNT(*) = 2"
            exception "SELECT-list UNNEST does not support aggregate functions in HAVING"
        }
        test {
            sql "SELECT DISTINCT UNNEST([1, 2, 2]) AS v HAVING v > 0 ORDER BY ABS(COUNT(*)) DESC, v LIMIT 1"
            exception "SELECT-list UNNEST does not support aggregate functions in ORDER BY"
        }
        def beforeExpansion = sql """
            SELECT CAST(UNNEST([7, 7]) AS STRING) AS v, CAST(n AS STRING)
            FROM (SELECT COUNT(*) AS n FROM (SELECT 1 AS k) t) s ORDER BY v
        """
        assertEquals([["7", "1"], ["7", "1"]], beforeExpansion)
        assertEquals([["2"]], sql("SELECT CAST(COUNT(*) AS STRING) FROM UNNEST([7, 7]) u(v)"))
    } finally {
        sql "SET sql_mode = '${previousMode}'"
    }

    sql "DROP FUNCTION IF EXISTS unnest_hidden_sum(INT)"
    sql "CREATE ALIAS FUNCTION unnest_hidden_sum(INT) WITH PARAMETER(n) AS IF(TRUE OR SUM(n) = 1, 1, 0)"
    try {
        test {
            sql "SELECT UNNEST([7, 7]), unnest_hidden_sum(1) FROM test_unnest_orgs"
            exception "UNNEST and aggregate functions"
        }
        test {
            sql "SELECT DISTINCT UNNEST([1, 2, 2]) v ORDER BY unnest_hidden_sum(1), v LIMIT 1"
            exception "SELECT-list UNNEST does not support aggregate functions in ORDER BY"
        }
    } finally {
        sql "DROP FUNCTION IF EXISTS unnest_hidden_sum(INT)"
    }

    sql "DROP FUNCTION IF EXISTS unnest_alias_expand(INT)"
    sql "DROP FUNCTION IF EXISTS unnest_alias_nested(INT)"
    sql "DROP FUNCTION IF EXISTS unnest_alias_abs(INT)"
    sql "DROP FUNCTION IF EXISTS unnest_alias_fold(INT)"
    sql "DROP FUNCTION IF EXISTS unnest_alias_or(INT, INT)"
    try {
        sql "CREATE ALIAS FUNCTION unnest_alias_expand(INT) WITH PARAMETER(n) AS UNNEST(ARRAY(n, n))"
        sql """CREATE ALIAS FUNCTION unnest_alias_nested(INT) WITH PARAMETER(n)
               AS IF(TRUE OR unnest_alias_expand(n) = 1, 1, 0)"""
        sql "CREATE ALIAS FUNCTION unnest_alias_abs(INT) WITH PARAMETER(n) AS ABS(n)"
        sql "CREATE ALIAS FUNCTION unnest_alias_fold(INT) WITH PARAMETER(n) AS IF(TRUE OR n = 1, 1, 0)"
        sql """CREATE ALIAS FUNCTION unnest_alias_or(INT, INT) WITH PARAMETER(x, y)
               AS IF(x = 1 OR y = 1, 1, 0)"""
        def hiddenUnnestQueries = [
            "SELECT unnest_alias_expand(7)",
            "SELECT *, unnest_alias_expand(7)",
            "SELECT TRUE OR unnest_alias_expand(1) = 1, COUNT(*) FROM test_unnest_orgs",
            "SELECT FALSE AND unnest_alias_expand(1) = 1",
            "SELECT 1 BETWEEN unnest_alias_expand(1) AND unnest_alias_expand(1)",
            "SELECT unnest_alias_nested(1)"
        ]
        hiddenUnnestQueries.each { query ->
            test {
                sql query
                exception "UNNEST is not supported in alias function"
            }
        }
        test {
            sql "SELECT unnest_alias_fold(UNNEST([1, 2]))"
            exception "cannot discard UNNEST"
        }
        test {
            sql "SELECT unnest_alias_or(UNNEST([1, 2]), UNNEST([1, 2]))"
            exception "Only one UNNEST"
        }
        def explicitUnnest = sql """
            SELECT CAST(unnest_alias_abs(UNNEST([-1, -1, -2])) AS STRING) AS v ORDER BY v
        """
        assertEquals([["1"], ["1"], ["2"]], explicitUnnest)
        def explicitExplode = sql """
            SELECT CAST(unnest_alias_abs(x) AS STRING) AS v FROM (SELECT [-1, -1, -2] a) t
            LATERAL VIEW EXPLODE(a) u AS x ORDER BY v
        """
        assertEquals(explicitUnnest, explicitExplode)

        // The short and qualified names bind to the same alias. The value can only be 0 or 2.
        def db = context.config.getDbNameByFile(context.file)
        def betweenCount = sql """
            SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096", "const_value"="1")
            WHERE IF(RAND() < 0.5, 0, 2) BETWEEN unnest_alias_abs(number) AND ${db}.unnest_alias_abs(number)
        """
        assertEquals([["0"]], betweenCount)
        def notBetweenCount = sql """
            SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096", "const_value"="1")
            WHERE IF(RAND() < 0.5, 0, 2) NOT BETWEEN ${db}.unnest_alias_abs(number) AND unnest_alias_abs(number)
        """
        assertEquals([["4096"]], notBetweenCount)

        // The first inner BETWEEN becomes equality during parsing, the other only after binding.
        def shortBound = "IF(number BETWEEN unnest_alias_abs(number) AND unnest_alias_abs(number), 1, 0)"
        def mixedBound = "IF(number BETWEEN unnest_alias_abs(number) AND ${db}.unnest_alias_abs(number), 1, 0)"
        try {
            for (cache in [false, true]) {
                sql "SET enable_sql_cache = ${cache}"
                def shortFilter = "ARRAY_SIZE(ARRAY_FILTER(x -> x > unnest_alias_abs(1), [1,2]))"
                def qualifiedFilter = "ARRAY_SIZE(ARRAY_FILTER(x -> x > ${db}.unnest_alias_abs(1), [1,2]))"
                def lambdaCount = sql """
                    SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096")
                    WHERE IF(RAND() < 0.5, 0, 2) BETWEEN ${shortFilter} AND ${qualifiedFilter}
                """
                assertEquals([["0"]], lambdaCount)
                def lambdaValues = sql """
                    SELECT CAST(UNNEST([1,1,2,NULL]) NOT BETWEEN ${qualifiedFilter} AND ${shortFilter} AS STRING) v
                    ORDER BY v NULLS LAST
                """
                assertEquals([["0"], ["0"], ["1"], [null]], lambdaValues)
                def caseFilter = sql """
                    SELECT CAST(RAND() BETWEEN ARRAY_SIZE(ARRAY_FILTER(x -> x > 0, [1,2]))
                        AND array_size(array_filter(x -> x > 0, [1,2])) AS STRING)
                """
                assertEquals([["0"]], caseFilter)
                // Both spellings are independent calls. The result varies but must be a non-NULL boolean.
                def volatileBounds = sql "SELECT CAST(RAND() BETWEEN ABS(RAND()) AND abs(rand()) AS STRING)"
                assert volatileBounds[0][0] in ["0", "1"]
                def nestedCount = sql """
                    SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096", "const_value"="1")
                    WHERE IF(RAND() < 0.5, 0, 2) BETWEEN ${shortBound} AND ${mixedBound}
                """
                assertEquals([["0"]], nestedCount)
                def nestedNotCount = sql """
                    SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096", "const_value"="1")
                    WHERE IF(RAND() < 0.5, 0, 2) NOT BETWEEN ${mixedBound} AND ${shortBound}
                """
                assertEquals([["4096"]], nestedNotCount)
                def mixedCaseCount = sql """
                    SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="4096", "const_value"="1")
                    WHERE IF(RAND() < 0.5, 0, 2) BETWEEN
                        IF(number BETWEEN UNNEST_ALIAS_ABS(number) AND unnest_alias_abs(number), 1, 0)
                        AND IF(number BETWEEN UNNEST_ALIAS_ABS(number) AND ${db}.unnest_alias_abs(number), 1, 0)
                """
                assertEquals([["0"]], mixedCaseCount)
                def nestedValues = sql """
                    SELECT CAST(UNNEST([1,1,2,NULL]) BETWEEN ${shortBound} AND ${mixedBound} AS STRING) v
                    FROM numbers("number"="1", "const_value"="1") ORDER BY v NULLS LAST
                """
                assertEquals([["0"], ["1"], ["1"], [null]], nestedValues)
                test {
                    sql """
                        SELECT IF(RAND() < 0.5, 0, 2) BETWEEN
                            IF(number >= UNNEST_ALIAS_ABS(number) AND number <= unnest_alias_abs(number)
                                AND number > 0, 1, 0)
                            AND IF(number BETWEEN UNNEST_ALIAS_ABS(number) AND ${db}.unnest_alias_abs(number)
                                AND number > 0, 1, 0)
                        FROM numbers("number"="1")
                    """
                    exception "BETWEEN cannot evaluate"
                }
            }
        } finally {
            sql "SET enable_sql_cache = ${previousCache}"
        }

        def differentArguments = sql """
            SELECT CAST(COUNT(*) AS STRING) FROM numbers("number"="32")
            WHERE RAND() BETWEEN unnest_alias_abs(0) AND ${db}.unnest_alias_abs(1)
        """
        assertEquals([["32"]], differentArguments)
        def betweenValues = sql """
            SELECT CAST(UNNEST([1,1,2,NULL]) BETWEEN unnest_alias_abs(1) AND ${db}.unnest_alias_abs(1) AS STRING) v
            ORDER BY v NULLS LAST
        """
        assertEquals([["0"], ["1"], ["1"], [null]], betweenValues)
        def notBetweenValues = sql """
            SELECT CAST(UNNEST([1,1,2,NULL]) NOT BETWEEN ${db}.unnest_alias_abs(1) AND unnest_alias_abs(1) AS STRING) v
            ORDER BY v NULLS LAST
        """
        assertEquals([["0"], ["0"], ["1"], [null]], notBetweenValues)
        def emptyBetween = sql """
            SELECT UNNEST(CAST([] AS ARRAY<INT>)) BETWEEN unnest_alias_abs(1) AND ${db}.unnest_alias_abs(1)
        """
        assertEquals([], emptyBetween)
        test {
            sql "SELECT 1 BETWEEN unnest_alias_expand(1) AND ${db}.unnest_alias_expand(1)"
            exception "UNNEST is not supported in alias function"
        }
        test {
            sql "SELECT UNNEST([1,2]), UNNEST([1,2]) BETWEEN unnest_alias_abs(1) AND ${db}.unnest_alias_abs(1)"
            exception "Only one UNNEST"
        }
    } finally {
        sql "DROP FUNCTION IF EXISTS unnest_alias_nested(INT)"
        sql "DROP FUNCTION IF EXISTS unnest_alias_expand(INT)"
        sql "DROP FUNCTION IF EXISTS unnest_alias_abs(INT)"
        sql "DROP FUNCTION IF EXISTS unnest_alias_fold(INT)"
        sql "DROP FUNCTION IF EXISTS unnest_alias_or(INT, INT)"
    }

    def filteredDistinct = sql """
        SELECT DISTINCT UNNEST(['a', 'b', 'b']) AS v HAVING v > 'a' ORDER BY v
    """
    assertEquals([["b"]], filteredDistinct)
    def separateAggregate = sql """
        SELECT UNNEST(['a', 'b']) AS v HAVING (SELECT COUNT(*) FROM (SELECT 1) s) = 1 ORDER BY v
    """
    assertEquals([["a"], ["b"]], separateAggregate)
    def scalarLambda = sql """
        SELECT UNNEST(['a', 'b', 'b']) AS v
        HAVING ARRAY_SUM(ARRAY_MAP(x -> x + 1, [1])) = 2 ORDER BY v
    """
    assertEquals([["a"], ["b"], ["b"]], scalarLambda)
    def groupedUnnest = sql """
        SELECT v FROM UNNEST(['a', 'b', 'b']) u(v) GROUP BY v HAVING COUNT(*) > 0 ORDER BY COUNT(*) DESC, v
    """
    assertEquals([["b"], ["a"]], groupedUnnest)
    def groupedExplode = sql """
        SELECT v FROM (SELECT ['a', 'b', 'b'] codes) t LATERAL VIEW EXPLODE(codes) u AS v
        GROUP BY v HAVING COUNT(*) > 0 ORDER BY COUNT(*) DESC, v
    """
    assertEquals(groupedUnnest, groupedExplode)

    test {
        sql "SELECT 1 BETWEEN UNNEST([1, 2]) AND missing_db.UNNEST([1, 2])"
        exception "missing_db.UNNEST"
    }
    test {
        sql "SELECT 1 BETWEEN UNNEST([1, 2]) AND UNNEST([1, 2])"
        exception "UNNEST is not supported in both BETWEEN bounds"
    }
    test {
        sql 'SELECT *, ``.UNNEST([1, 2]) AS v'
        exception "UNNEST cannot have an empty database name"
    }
    test {
        sql 'SELECT TRUE OR ``.UNNEST([TRUE, FALSE])'
        exception "UNNEST cannot have an empty database name"
    }

    test {
        sql "SELECT FALSE AND UNNEST([TRUE, FALSE])"
        exception "UNNEST is not supported inside AND/OR"
    }
    test {
        sql "SELECT TRUE OR UNNEST([TRUE, FALSE])"
        exception "UNNEST is not supported inside AND/OR"
    }
    test {
        sql "SELECT id FROM test_unnest_orgs WHERE FALSE AND UNNEST([TRUE, FALSE])"
        exception "UNNEST is not supported inside AND/OR"
    }
}
