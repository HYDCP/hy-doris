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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.analysis.FunctionName;
import org.apache.doris.catalog.AliasFunction;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SplitByString;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class UnnestTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("unnest_db");
        connectContext.setDatabase("unnest_db");
        createTable("create table orgs (id int, codes array<string>, dept_code_lv1 string, region_num string,"
                + " branch_num string, region_branch_num string, belong_org_num string, oper_no string)"
                + " duplicate key(id) distributed by hash(id) buckets 1 properties('replication_num'='1')");
    }

    private Plan analyze(String sql) {
        return PlanChecker.from(connectContext).analyze(sql).getPlan();
    }

    private LogicalGenerate<?> singleGenerate(Plan plan) {
        List<LogicalGenerate<?>> generators = plan.collectToList(LogicalGenerate.class::isInstance);
        Assertions.assertEquals(1, generators.size());
        LogicalGenerate<?> generate = generators.get(0);
        Assertions.assertTrue(generate.getGenerators().get(0) instanceof Explode);
        return generate;
    }

    @Test
    void testProjectionAndFrom() {
        for (String sql : new String[] {"select unnest([1,2,2]) as code",
                "select * from unnest(['001','002']) as u(code)",
                "select u.code from unnest(['001','002']) u(code)"}) {
            Plan plan = analyze(sql);
            Assertions.assertEquals(1, plan.getOutput().size());
            Assertions.assertEquals("code", plan.getOutput().get(0).getName());
            Assertions.assertTrue(singleGenerate(plan).child() instanceof LogicalOneRowRelation);
        }
        Assertions.assertEquals("unnest", analyze("select * from unnest([1])").getOutput().get(0).getName());
        Assertions.assertEquals("u", analyze("select u.u from unnest([1]) as u").getOutput().get(0).getName());
    }

    @Test
    void testStringToArrayAlias() {
        Plan plan = analyze("select unnest(string_to_array(dept_code_lv1, ', ')) as code from orgs");
        LogicalGenerate<?> generate = singleGenerate(plan);
        Assertions.assertTrue(generate.getGenerators().get(0).child(0) instanceof SplitByString);
        Assertions.assertTrue(plan.getOutput().get(0).nullable());
        Assertions.assertThrows(AnalysisException.class, () -> analyze("select string_to_array('a,b', ',', 'b')"));
    }

    @Test
    void testIndependentInSubqueries() {
        String predicate = Stream.of("dept_code_lv1", "region_num", "branch_num", "region_branch_num",
                        "belong_org_num", "oper_no")
                .map(col -> col + " in (select unnest(string_to_array("
                        + "replace(replace('[001, 002, 002]', '[', ''), ']', ''), ', ')))")
                .collect(Collectors.joining(" or "));
        Plan plan = analyze("select id from orgs where " + predicate);
        Assertions.assertEquals(1, plan.collectToList(LogicalOlapScan.class::isInstance).size());
        List<LogicalGenerate<?>> generators = plan.collectToList(LogicalGenerate.class::isInstance);
        Assertions.assertEquals(6, generators.size());
        for (LogicalGenerate<?> generate : generators) {
            Assertions.assertTrue(generate.child() instanceof LogicalOneRowRelation);
            Assertions.assertTrue(generate.getInputSlots().isEmpty());
            Assertions.assertTrue(generate.getGenerators().get(0) instanceof Explode);
        }
    }

    @Test
    void testRowDependent() {
        for (String sql : new String[] {"select id, unnest(codes) as code from orgs",
                "select id, u.code from orgs, unnest(orgs.codes) as u(code)",
                "select id, u.code from orgs cross join unnest(orgs.codes) u(code)",
                "select id, u.code from orgs lateral view unnest(codes) u as code",
                "select id, u.code from orgs lateral view explode(codes) u as code"}) {
            Plan plan = analyze(sql);
            Assertions.assertEquals(2, plan.getOutput().size());
            LogicalGenerate<?> generate = singleGenerate(plan);
            Assertions.assertEquals("codes", generate.getInputSlots().iterator().next().getName());
        }
    }

    @Test
    void testCommaDoesNotChangeJoinScope() {
        String from = "select * from (select 10 k) a, unnest([1]) u(x) ";
        for (String join : new String[] {"right join", "full join", "right semi join", "right anti join"}) {
            Plan plan = analyze(from + join + " (select 2 z) b on u.x = b.z");
            Assertions.assertTrue(singleGenerate(plan).child() instanceof LogicalOneRowRelation, join);
            Assertions.assertTrue(plan.anyMatch(p -> p instanceof LogicalJoin
                    && ((LogicalJoin<?, ?>) p).getJoinType() == JoinType.CROSS_JOIN), join);
            Assertions.assertEquals("k", plan.getOutput().get(0).getName(), join);
        }
        for (String sql : new String[] {from + "join (select 10 k) b using(k)",
                from + "join (select 10 z) b on a.k = b.z",
                "select * from orgs a, unnest(a.codes) u(x) join orgs b on u.x = b.region_num"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("Unknown column"), sql);
        }
        singleGenerate(analyze("select u.x from orgs a cross join unnest(a.codes) u(x)"
                + " join orgs b on u.x = b.region_num"));
    }

    @Test
    void testUnnestInternalSlotIsNotInScope() {
        String query = "select unnest(arr) as v from (select 1 as `$c$1`, [9] as arr union all select 2, [1]) t";
        for (String key : new String[] {"`$c$1`", "t.`$c$1`"}) {
            Plan plan = analyze(query + " order by " + key + " limit 1");
            List<LogicalSort<?>> sorts = plan.collectToList(LogicalSort.class::isInstance);
            Assertions.assertEquals(1, sorts.size());
            Assertions.assertEquals(singleGenerate(plan).child().getOutput().get(0),
                    sorts.get(0).getOrderKeys().get(0).getExpr(), key);
        }
        for (String clause : new String[] {"order by `$c$1`", "having `$c$1` = 1"}) {
            String sql = "select unnest([1,2]) as v " + clause;
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("Unknown column"), sql);
        }
        singleGenerate(analyze(query + " having `$c$1` = 1 order by v"));
        singleGenerate(analyze("select id from orgs lateral view explode(codes) u as code order by u.code"));
        singleGenerate(analyze("select id from orgs, unnest(codes) u(code) order by u.code"));
    }

    @Test
    void testUnnestCannotReadDummyInput() {
        for (String sql : new String[] {"select x from unnest(array(`0`)) u(x)",
                "select unnest(array(`0`))", "select unnest(array(`0` + 1)) from dual",
                "select `0`, unnest([1])", "select unnest(array(true or `0` = 1))",
                "select * from unnest(array(true or `0` = 1)) u(x)",
                "select unnest([1]) as v where true or `0` = 1",
                "select unnest([1]) as v where `0` = 1", "select unnest([1]) as v having `0` = 1",
                "select unnest([1]) as v where true order by `0`",
                "select unnest([1]) where exists (select 1 from orgs where id = `0`)",
                "select unnest([1]), (select max(id) from orgs where id = `0`)",
                "select * from unnest(array((select max(id) from orgs where id = `0`))) u(x)",
                "select * from (select 7 as `0`) a, unnest(array(`0`)) u(x) join (select 1) b on true"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("Unknown column '0'"), sql);
        }
        Assertions.assertThrows(AnalysisException.class, () -> analyze("select *, unnest([1])"));
        for (String subquery : new String[] {"select unnest(array(`0`))", "select x from unnest(array(`0`)) u(x)"}) {
            String sql = "select a.`0` from (select 7 as `0`) a where 0 in (" + subquery + ")";
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST cannot reference an outer query column"), sql);
        }
        for (String sql : new String[] {"select unnest(array(0)) as `0` order by `0`",
                "select u.`0` from unnest(array(0)) u(`0`)",
                "select unnest(array_map(`0` -> `0` + 1, [1,2])) as `0`"}) {
            Plan plan = analyze(sql);
            Assertions.assertEquals("0", plan.getOutput().get(0).getName());
            Assertions.assertTrue(singleGenerate(plan).getInputSlots().isEmpty());
        }
        for (String sql : new String[] {"select a.`0`, unnest(array(`0`)) from (select 7 as `0`) a",
                "select a.`0`, u.x from (select 7 as `0`) a, unnest(array(`0`)) u(x)"}) {
            Plan plan = analyze(sql);
            Assertions.assertTrue(singleGenerate(plan).getInputSlots().contains(plan.getOutput().get(0)), sql);
        }
    }

    @Test
    void testUnnestRelationAliases() {
        for (String sql : new String[] {"select t.* from unnest([1]) t(id) join (select 3 z) t on true",
                "select * from (select 1 id) t join unnest([1]) t(id) using(id)",
                "select u.* from unnest([1]) u(x), unnest([2]) u(y)",
                "select unnest.* from unnest([1]), unnest([2])",
                "select u.* from orgs u cross join unnest(u.codes) U(code)",
                "select orgs.* from orgs, unnest(codes) orgs(code)",
                "select u.* from (select 1 k) u, (unnest([1]) u(x) join (select 2 y) b on true)",
                "select u.* from orgs u lateral view unnest(codes) u as code",
                "select u.* from orgs lateral view explode(codes) u as x, unnest([1]) u(y)"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("Not unique table/alias"), sql);
        }
        for (String sql : new String[] {"select u.* from unnest([1]) u(x), unnest([2]) v(y)",
                "select u.* from (select u.y from unnest([2]) u(y)) t, unnest([1]) u(x)",
                "select u.* from unnest([1]) u(x) where u.x in (select u.y from unnest([2]) u(y))"}) {
            Plan plan = analyze(sql);
            Assertions.assertEquals(1, plan.getOutput().size(), sql);
            Assertions.assertEquals("x", plan.getOutput().get(0).getName(), sql);
        }
    }

    @Test
    void testSingleArrayColumnAliases() {
        for (String sql : new String[] {"select * from unnest([1]) u(a,b)",
                "select * from orgs, unnest(codes) u(a,b)",
                "select * from orgs cross join unnest(codes) u(a,b)",
                "select * from orgs lateral view UnNeSt(codes) u as a,b",
                "select * from orgs lateral view unnest(array(struct(1,2))) u as a,b",
                "select * from orgs lateral view explode(codes) e as c lateral view unnest(codes) u as a,b"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("exactly one column alias"), sql);
        }
        Plan plan = analyze("select u.a, u.b from orgs lateral view explode(codes, codes) u as a,b");
        Assertions.assertEquals(2, singleGenerate(plan).getGenerators().get(0).arity());
        Assertions.assertEquals("a", plan.getOutput().get(0).getName());
        Assertions.assertEquals("b", plan.getOutput().get(1).getName());
    }

    @Test
    void testUnnestEvaluationScope() {
        for (String sql : new String[] {"select if(false, unnest([]), 1)",
                "select if(true, 1, unnest([1,2]) + 1)",
                "select case when id = 1 then unnest(codes) else 'x' end from orgs",
                "select coalesce(3, unnest([]))", "select ifnull(1, unnest([1,2]))",
                "select nullif(1, unnest([1,2]))", "select false and unnest([true,false])",
                "select true or unnest([true,false])", "select true or unnest([1,2]) = 1",
                "select id from orgs where false and unnest([true,false])",
                "select id from orgs where true or (UnNeSt(codes) = '001')",
                "select array_map(x -> unnest(x), [[1,2],[3]])",
                "select array_map(x -> x + unnest([1,2]), [3,4])"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST is not supported in"), sql);
        }
        singleGenerate(analyze("select unnest(if(id = 1, codes, [])) from orgs"));
        singleGenerate(analyze("select unnest(array_map(x -> x + 1, [1,2]))"));
        singleGenerate(analyze("select coalesce(unnest([1,null]), 0)"));
    }

    @Test
    void testLeadingKeepsUnnestWithoutOutputReference() {
        for (String join : new String[] {", ", " cross join "}) {
            singleGenerate(analyze("select /*+ LEADING(a b c) */ count(*) from (select 1 k) a"
                    + join + "(select 2 k) b" + join + "unnest(array(a.k,b.k)) u(v)" + join + "(select 3 k) c"));
        }
    }

    @Test
    void testSqlCacheKeepsUnnestBeforeNullFolding() {
        boolean previous = connectContext.getSessionVariable().isEnableSqlCache();
        try {
            connectContext.getSessionVariable().setEnableSqlCache(true);
            singleGenerate(analyze("select (unnest([1,2]) + null) + rand() as v"));
            Assertions.assertTrue(connectContext.getStatementContext().getSqlCacheContext().get()
                    .isCannotProcessExpression());
            Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select if(true, (unnest([1,2]) + null) + rand(), 0)"));
        } finally {
            connectContext.getSessionVariable().setEnableSqlCache(previous);
        }
    }

    @Test
    void testUnnestAggregateEvaluationOrder() {
        long previous = connectContext.getSessionVariable().getSqlMode();
        try {
            connectContext.getSessionVariable().setSqlMode(0);
            for (String sql : new String[] {"select unnest([7,7]) as v, count(*) as n from (select 1 k) t",
                    "select unnest([7,7]) + sum(id) from orgs", "select sum(unnest([1,2]))"}) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
                Assertions.assertTrue(error.getMessage().contains("UNNEST and aggregate functions"), sql);
            }
            singleGenerate(analyze("select unnest([7,7]), n from (select count(*) n from orgs) t"));
            singleGenerate(analyze("select count(*) from unnest([7,7]) u(v)"));
        } finally {
            connectContext.getSessionVariable().setSqlMode(previous);
        }
    }

    @Test
    void testUnnestBeforeAggregateFolding() {
        boolean previous = connectContext.getSessionVariable().isEnableSqlCache();
        try {
            for (boolean cache : new boolean[] {false, true}) {
                connectContext.getSessionVariable().setEnableSqlCache(cache);
                for (String sql : new String[] {
                        "select unnest([7,7]), true or count(*) = 2 from orgs",
                        "select false and sum(id) = 1, unnest(codes) from orgs",
                        "select unnest([7,7]), (count(*) + null) + rand() from orgs",
                        "select unnest([7,7]), array_map(x -> true or count(*) = 1, [1]) from orgs"}) {
                    AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
                    Assertions.assertTrue(error.getMessage().contains("UNNEST and aggregate functions"), sql);
                }
            }
        } finally {
            connectContext.getSessionVariable().setEnableSqlCache(previous);
        }
    }

    @Test
    void testFoldedAggregateInAliasFunction() throws Exception {
        createFunction("create alias function hidden_sum(int) with parameter(n) as if(true or sum(n) = 1, 1, 0)");
        createFunction("create alias function scalar_abs(int) with parameter(n) as abs(n)");
        for (String sql : new String[] {"select unnest([1,2]), hidden_sum(1) from orgs",
                "select unnest([]) + null as v having hidden_sum(1) > 0",
                "select distinct unnest([1,2,2]) v order by scalar_abs(hidden_sum(1)), v"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST"), sql);
        }
        singleGenerate(analyze("select unnest([1,2]), scalar_abs(id) from orgs"));
    }

    @Test
    void testJsonNullConversionCannotDropUnnest() {
        for (String sql : new String[] {
                "select json_array(unnest([]))",
                "select json_object('v', unnest([null,null])), count(*) from orgs",
                "select json_array(unnest(null)) v from orgs having count(*) = 2",
                "select json_set('{}', '$.v', unnest([])) v from orgs order by true or count(*) = 2",
                "select json_insert('{}', '$.v', unnest([null]))",
                "select json_replace('{}', '$.v', unnest([null]))",
                "select unnest([1,2]), json_array(unnest([]))"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("Cannot replace UNNEST with a JSON null"), sql);
        }
        analyze("select json_array(null), json_object('v', null), json_set('{}', '$.v', null)");
        singleGenerate(analyze("select json_array(unnest(cast([] as array<int>)))"));
        singleGenerate(analyze("select json_array(v) from unnest([null,null]) u(v)"));
    }

    @Test
    void testFoldedBoundAliasScope() throws Exception {
        boolean preferUdf = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String previousDb = connectContext.getDatabase();
        createDatabase("unnest_bounds");
        try {
            connectContext.setDatabase("unnest_bounds");
            connectContext.getSessionVariable().preferUdfOverBuiltin = false;
            // Exercise delayed and immediate recursion using only in-memory definitions.
            replayAlias("abs", "if(n between abs(n) and unnest_bounds.abs(n), 1, 0)");
            replayAlias("ceil", "if(n between floor(n) and unnest_bounds.floor(n), 1, 0)");
            replayAlias("floor", "if(n between ceil(n) and unnest_bounds.ceil(n), 1, 0)");
            replayAlias("round", "unnest_bounds.round(n)");
            for (String sql : new String[] {
                    "select unnest([7,7]), 1 between round(1) and unnest_bounds.round(1)",
                    "select unnest([7,7]) v having round(1)=1 and unnest_bounds.round(1)=1",
                    "select unnest([7,7]), unnest_bounds.abs(1)",
                    "select unnest([7,7]) v having unnest_bounds.abs(1) = 1",
                    "select unnest([7,7]) v order by unnest_bounds.ceil(1)"}) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
                Assertions.assertTrue(error.getMessage().contains("Recursive alias function"), sql);
            }
            // Reusing one parsed definition in separate branches is not recursion.
            replayAlias("safe_abs", "abs(n)");
            replayAlias("bounded", "if(n between safe_abs(n) and unnest_bounds.safe_abs(n), 1, 0)");
            singleGenerate(analyze("select unnest([7,7]), bounded(1), bounded(2), safe_abs(safe_abs(1))"));
            singleGenerate(analyze("select x, bounded(1) from unnest([7,7]) t(x)"));
        } finally {
            connectContext.setDatabase(previousDb);
            connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
        }
    }

    @Test
    void testFoldedBoundAliasWidth() throws Exception {
        String previousDb = connectContext.getDatabase();
        int previousLimit = Config.expr_children_limit;
        createDatabase("unnest_width");
        try {
            connectContext.setDatabase("unnest_width");
            // The retained expression grows linearly. NOT visits its child twice before validation.
            Config.expr_children_limit = 48;
            for (String prefix : new String[] {"f", "g"}) {
                String operator = prefix.equals("f") ? " between " : " not between ";
                replayAlias(prefix + "0", "abs(n)");
                for (int i = 1; i <= 6; i++) {
                    String call = prefix + (i - 1) + "(n)";
                    replayAlias(prefix + i, "if(n" + operator + call + " and unnest_width." + call + ", 1, 0)");
                }
                analyze("select " + prefix + "6(1)");
                singleGenerate(analyze("select x, " + prefix + "6(1) from unnest([7,7]) t(x)"));
                singleGenerate(analyze("select unnest([7,7]), " + prefix + "2(1)"));
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> analyze("select unnest([7,7]), " + prefix + "6(1)"));
                Assertions.assertTrue(error.getMessage().contains("Folded BETWEEN bounds"), error.getMessage());
            }
        } finally {
            Config.expr_children_limit = previousLimit;
            connectContext.setDatabase(previousDb);
        }
    }

    @Test
    void testRejectSubqueryInAliasDefinition() throws Exception {
        String ddl = "create alias function reject_subquery(int) with parameter(n) as ";
        for (String body : new String[] {"if(n = 1, (select unnest(array(1,2))), 0)",
                "if(n = 1, (select 42), 0)", "array_map(x -> if(x=1, (select 42), 0), array(n))"}) {
            org.apache.doris.common.AnalysisException error = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class, () -> parseAndAnalyzeStmt(ddl + body));
            Assertions.assertTrue(error.getMessage().contains("Subqueries are not supported in alias function"), body);
        }
        createFunction(ddl + "abs(n)");
        analyze("select reject_subquery(-7)");
    }

    @Test
    void testSelectUnnestWithShadowedAggregate() throws Exception {
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        boolean cache = connectContext.getSessionVariable().isEnableSqlCache();
        String db = connectContext.getDatabase();
        createDatabase("unnest_agg_shadow");
        try {
            connectContext.setDatabase("unnest_agg_shadow");
            connectContext.getSessionVariable().preferUdfOverBuiltin = false;
            createFunction("create alias function sum(int) with parameter(n) as abs(n)");
            createFunction("create alias function safe_abs(int) with parameter(n) as abs(n)");
            String scalar = "unnest_agg_shadow.sum(1)";
            String between = "1 between " + scalar + " and sum(1)";
            String from = " from (select 1 k union all select 2) t";
            String project = "select unnest([7,7]) v" + from;
            for (boolean enabled : new boolean[] {true, false}) {
                connectContext.getSessionVariable().setEnableSqlCache(enabled);
                for (String sql : new String[] {project + " having " + scalar + "=1 and sum(1)=1",
                        project + " having sum(1)=1 and " + scalar + "=1",
                        project + " having " + between, project + " having 1 between sum(1) and " + scalar,
                        project + " having 1 not between " + scalar + " and sum(1)",
                        "select unnest([7,7]), " + between + from, project + " order by " + between,
                        "select distinct unnest([7,7]) v" + from + " order by " + between,
                        project + " having array_sum(array_map(x -> x between unnest_agg_shadow.sum(x)"
                                + " and sum(x), [1])) > 0"}) {
                    AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
                    Assertions.assertTrue(error.getMessage().contains("UNNEST"), sql + ": " + error.getMessage());
                }
            }
            singleGenerate(analyze(project + " having 1 between safe_abs(1) and unnest_agg_shadow.safe_abs(1)"));
            singleGenerate(analyze(project + " having " + scalar + "=1 and (select sum(1))=1"));
            analyze("select 7" + from + " having " + between);
            connectContext.getSessionVariable().preferUdfOverBuiltin = true;
            singleGenerate(analyze(project + " having " + between));
        } finally {
            connectContext.getSessionVariable().setEnableSqlCache(cache);
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            connectContext.setDatabase(db);
        }
    }

    @Test
    void testRejectUnnestInAliasDefinition() throws Exception {
        for (String body : new String[] {"UnNeSt(array(n,n))", "abs(unnest(array(n)))",
                "if(true or unnest(array(n)) = 1, 1, 0)", "cast(unnest(array(n)) as int)",
                "array_map(x -> unnest(array(x, n)), array(n))",
                "array_map((x, y) -> abs(UnNeSt(array(x, y))), array(n), array(n))",
                "abs(unnest(array(n)) over ())",
                "array_map(x -> abs(unnest(array(x)) over ()), array(n))",
                "abs(sum(n) over (partition by unnest(array(n))))"}) {
            org.apache.doris.common.AnalysisException error = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> createFunction("create alias function reject_expand(int) with parameter(n) as " + body));
            Assertions.assertTrue(error.getMessage().contains("Unqualified UNNEST"), body);
        }
        // The rejected definitions must not reserve the signature.
        createFunction("create alias function reject_expand(int) with parameter(n) as abs(n)");
        analyze("select reject_expand(-7)");
    }

    private void replayAlias(String name, String body) throws Exception {
        String db = connectContext.getDatabase();
        AliasFunction alias = AliasFunction.createFunction(new FunctionName(db, name), new Type[] {Type.INT},
                Type.VARCHAR, false, Collections.singletonList("n"), AliasFunction.getExpr("select " + body));
        Env.getCurrentInternalCatalog().getDbOrAnalysisException(db).replayAddFunction(alias);
    }

    @Test
    void testUnnestInHistoricalAliasFunction() throws Exception {
        replayAlias("alias_expand", "unnest(array(n,n))");
        replayAlias("alias_empty", "unnest(array_remove(array(n),n))");
        replayAlias("alias_inline", "abs(unnest(array(n,n)))");
        createFunction("create alias function alias_nested(int) with parameter(n)"
                + " as if(true or alias_expand(n) = 1, 1, 0)");
        for (String sql : new String[] {"select alias_expand(7)", "select alias_inline(1)", "select alias_nested(1)",
                "select true or alias_empty(1) = 1", "select false and alias_empty(1) = 1",
                "select true or alias_empty(1) = 1, count(*) from orgs",
                "select *, alias_expand(7)", "select 1 between alias_expand(1) and alias_expand(1)",
                "select 1 not between alias_expand(1) and alias_expand(1)",
                "select id from orgs where true or alias_empty(id) = 1"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST is not supported in alias function"), sql);
        }
    }

    @Test
    void testUnnestAsAliasArgument() throws Exception {
        createFunction("create alias function alias_fold(int) with parameter(n) as if(true or n = 1, 1, 0)");
        createFunction("create alias function alias_abs(int) with parameter(n) as abs(n)");
        createFunction("create alias function alias_or(int,int) with parameter(x,y) as if(x = 1 or y = 1, 1, 0)");
        singleGenerate(analyze("select alias_abs(unnest([-1,-2]))"));
        singleGenerate(analyze("select unnest(array(alias_abs(-1), alias_abs(-2)))"));
        AnalysisException erased = Assertions.assertThrows(AnalysisException.class,
                () -> analyze("select alias_fold(unnest([1,2]))"));
        Assertions.assertTrue(erased.getMessage().contains("cannot discard UNNEST"));
        AnalysisException merged = Assertions.assertThrows(AnalysisException.class,
                () -> analyze("select alias_or(unnest([1,2]), unnest([1,2]))"));
        Assertions.assertTrue(merged.getMessage().contains("Only one UNNEST"));
    }

    @Test
    void testScalarAliasNamedUnnest() throws Exception {
        String previousDb = connectContext.getDatabase();
        boolean previous = connectContext.getSessionVariable().preferUdfOverBuiltin;
        createDatabase("unnest_shadow");
        try {
            connectContext.setDatabase("unnest_shadow");
            connectContext.getSessionVariable().preferUdfOverBuiltin = true;
            createFunction("create alias function unnest(int) with parameter(n) as abs(n)");
            Assertions.assertThrows(org.apache.doris.common.AnalysisException.class, () ->
                    createFunction("create alias function call_scalar(int) with parameter(n) as unnest(n)"));
            createFunction("create alias function call_scalar(int) with parameter(n) as unnest_shadow.unnest(n)");
            createFunction("create alias function map_scalar(int) with parameter(n)"
                    + " as array_map(x -> unnest_shadow.unnest(x), array(n))");
            parseAndAnalyzeStmt("create alias function window_scalar(int) with parameter(n)"
                    + " as abs(unnest_shadow.unnest(n) over ())");
            replayAlias("old_scalar", "unnest(array(n,n))");
            Assertions.assertFalse(analyze("select call_scalar(-7)").containsType(LogicalGenerate.class));
            connectContext.getSessionVariable().preferUdfOverBuiltin = false;
            Assertions.assertFalse(analyze("select call_scalar(-7)").containsType(LogicalGenerate.class));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select old_scalar(1)"));
            Assertions.assertTrue(error.getMessage().contains("UNNEST is not supported in alias function"));
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            connectContext.setDatabase(previousDb);
        }
    }

    @Test
    void testSelectUnnestWithHavingAndOrderByAggregates() {
        long previous = connectContext.getSessionVariable().getSqlMode();
        try {
            for (long mode : new long[] {SqlModeHelper.MODE_ONLY_FULL_GROUP_BY, 0}) {
                connectContext.getSessionVariable().setSqlMode(mode);
                for (String sql : new String[] {"select unnest([7,7]) + null as v having count(*) = 2",
                        "select unnest([]) + null as v having count(*) = 0",
                        "select k, unnest([7,7]) as v from (select 1 k) t having count(*) = 2",
                        "select distinct unnest([7,7]) as v from orgs having sum(id) > 0",
                        "select unnest([7,7]) as v from orgs having true or count(*) = 1",
                        "select distinct unnest([1,2,2]) as v order by count(*) desc, v limit 1",
                        "select unnest([]) + null as v having array_sum(array_map(x -> count(*), [1])) = 0",
                        "select unnest([7,7]) as v having true or array_sum(array_map(x -> sum(1), [1])) = 2",
                        "select distinct unnest([1,2,2]) as v order by"
                                + " array_sum(array_map(x -> array_sum(array_map(y -> count(*), [1])), [1])) desc, v",
                        "select distinct unnest(codes) as v from orgs having v > 'a' order by v, abs(sum(id))"}) {
                    AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
                    Assertions.assertTrue(error.getMessage().contains("SELECT-list UNNEST"), sql);
                }
            }
        } finally {
            connectContext.getSessionVariable().setSqlMode(previous);
        }
    }

    @Test
    void testUnnestAggregateScope() {
        for (String sql : new String[] {"select distinct unnest([1,2,2]) as v having v > 1 order by v",
                "select unnest([1,2]) as v having (select count(*) from orgs) > 0",
                "select unnest([1,2]), (select count(*) from orgs)",
                "select unnest([1,2]) as v having array_sum(array_map(x -> x + 1, [1])) > 0 order by v",
                "select unnest([7,7]) from (select count(*) n from orgs having count(*) = 1) t",
                "select v from (select unnest([1,2,2]) v) t group by v having count(*) > 1 order by count(*)",
                "select v from unnest([1,2,2]) u(v) group by v having count(*) > 1 order by count(*)",
                "select count(*) from orgs lateral view explode(codes) u as v having count(*) > 0"}) {
            singleGenerate(analyze(sql));
        }
    }

    @Test
    void testUnnestWindowEvaluationOrder() {
        for (String sql : new String[] {"select unnest([1,2]), count(*) over ()",
                "select row_number() over (order by id), unnest(codes) from orgs",
                "select unnest([7,7]), true or row_number() over () = 2 from orgs",
                "select unnest([1,2]) + count(*) over (partition by id) from orgs",
                "select sum(unnest(scores)) over () from (select [1,2] scores) t"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST and window functions"), sql);
        }
        for (String sql : new String[] {"select x, count(*) over () from unnest([1,2]) u(x)",
                "select x, count(*) over () from orgs lateral view explode(codes) u as x",
                "select unnest(codes), n from (select codes, count(*) over () n from orgs) t",
                "select v, count(*) over () from (select unnest([1,2]) v) t"}) {
            Plan plan = analyze(sql);
            Assertions.assertEquals(2, plan.getOutput().size(), sql);
            singleGenerate(plan);
        }
    }

    @Test
    void testStarDoesNotExposeInternalSlot() {
        Plan plan = analyze("select *, unnest(codes) as code from orgs");
        Assertions.assertEquals(analyze("select * from orgs").getOutput().size() + 1, plan.getOutput().size());
        Assertions.assertEquals("code", plan.getOutput().get(plan.getOutput().size() - 1).getName());
    }

    @Test
    void testInvalidPlacementAndArguments() {
        for (String sql : new String[] {"select unnest(1)", "select unnest([1]), unnest([2])",
                "select unnest(unnest([[1]]))",
                "select unnest([1], [2])", "select * from unnest([1],[2]) u(a,b)",
                "select unnest(map(1,2))", "select unnest(to_bitmap(1))",
                "select * from unnest([1]) with ordinality",
                "select * from orgs lateral view explode(unnest([[1]])) u as x",
                "select id from orgs where unnest(codes) = '001'",
                "select id from orgs where dept_code_lv1 in (select unnest(orgs.codes))",
                "select explode([1])"}) {
            Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
        }
    }
}
