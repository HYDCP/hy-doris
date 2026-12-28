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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SplitByString;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdf;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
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
    void testUnnestInAliasFunction() throws Exception {
        createFunction("create alias function alias_expand(int) with parameter(n) as unnest(array(n,n))");
        createFunction("create alias function alias_empty(int) with parameter(n)"
                + " as unnest(array_remove(array(n),n))");
        createFunction("create alias function alias_nested(int) with parameter(n)"
                + " as if(true or alias_expand(n) = 1, 1, 0)");
        createFunction("create alias function alias_inline(int) with parameter(n) as abs(unnest(array(n,n)))");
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
            createFunction("create alias function call_scalar(int) with parameter(n) as unnest(n)");
            Assertions.assertFalse(analyze("select call_scalar(-7)").containsType(LogicalGenerate.class));
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = previous;
            connectContext.setDatabase(previousDb);
        }
    }

    @Test
    void testBetweenWithQualifiedAlias() throws Exception {
        createFunction("create alias function abs221(int) with parameter(n) as abs(n)");
        createDatabase("between_other");
        createFunction("create alias function between_other.abs221(int) with parameter(n) as abs(n + 2)");
        String local = "if(1 between abs221(1) and abs221(1), 1, 0)";
        String qualified = "if(1 between abs221(1) and unnest_db.abs221(1), 1, 0)";
        String mixedCase = "if(1 between ABS221(1) and unnest_db.abs221(1), 1, 0)";
        for (String bounds : new String[] {"abs221(1) and unnest_db.abs221(1)",
                "unnest_db.abs221(1) and abs221(1)", "abs(abs221(1)) and abs(unnest_db.abs221(1))",
                "ABS221(1) and unnest_db.abs221(1)", local + " and " + qualified, qualified + " and " + local,
                "if(1 = abs221(1), 1, 0) and " + qualified,
                "if(1 between ABS221(1) and abs221(1), 1, 0) and " + mixedCase}) {
            for (String op : new String[] {" between ", " not between "}) {
                singleGenerate(analyze("select unnest([1,1,2,null])" + op + bounds));
                Plan plan = analyze("select id from orgs where if(rand() < 0.5, 0, 2)" + op + bounds);
                LogicalFilter<?> filter = plan.<LogicalFilter<?>>collectToList(LogicalFilter.class::isInstance).get(0);
                Assertions.assertEquals(1, filter.getConjuncts().size());
                Expression predicate = filter.getConjuncts().iterator().next();
                Assertions.assertTrue(predicate.containsType(EqualTo.class));
                Assertions.assertFalse(predicate.containsType(GreaterThanEqual.class, LessThanEqual.class));
            }
        }
        analyze("select rand() between 0 and unnest_db.abs221(1)");
        analyze("select rand() between abs221(0) and unnest_db.abs221(1)");
        String range = " between abs221(1) and between_other.abs221(1)";
        Plan plan = analyze("select id from orgs where id" + range);
        LogicalFilter<?> filter = plan.<LogicalFilter<?>>collectToList(LogicalFilter.class::isInstance).get(0);
        Assertions.assertTrue(filter.getConjuncts().stream().anyMatch(e -> e.containsType(GreaterThanEqual.class)));
        Assertions.assertTrue(filter.getConjuncts().stream().anyMatch(e -> e.containsType(LessThanEqual.class)));
        String different = "if(1 between between_other.abs221(1) and abs221(1), 1, 0)";
        for (String value : new String[] {"if(rand() < 0.5, 0, 4)", "unnest([1,2])"}) {
            AnalysisException unsafe = Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select " + value + range));
            Assertions.assertTrue(unsafe.getMessage().contains("BETWEEN cannot evaluate"));
            AnalysisException nested = Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select " + value + " between " + local + " and " + different));
            Assertions.assertTrue(nested.getMessage().contains("BETWEEN cannot evaluate"));
            AnalysisException explicitRange = Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select " + value + " between if(1 >= ABS221(1) and 1 <= abs221(1), 1, 0)"
                            + " and " + mixedCase));
            Assertions.assertTrue(explicitRange.getMessage().contains("BETWEEN cannot evaluate"));
        }
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> analyze("select unnest([1,2]), unnest([1,2]) between abs221(1) and unnest_db.abs221(1)"));
        Assertions.assertTrue(error.getMessage().contains("Only one UNNEST"));
    }

    @Test
    void testBetweenLambdaArguments() throws Exception {
        createDatabase("lambda_other");
        createFunction("create alias function bound_abs(int) with parameter(n) as abs(n)");
        createFunction("create alias function lambda_other.bound_abs(int) with parameter(n) as abs(n + 2)");
        String filter = "array_size(array_filter(x -> x > bound_abs(1), [1,2]))";
        String input = "array_sum(array_map(x -> x, ARRAY(bound_abs(1))))";
        for (String bound : new String[] {filter, input, "array_sum(array_map((x,y) -> bound_abs(x-y), [3],[2]))"}) {
            String same = bound.replace("bound_abs", "unnest_db.bound_abs");
            String other = bound.replace("bound_abs", "lambda_other.bound_abs");
            for (String op : new String[] {" between ", " not between "}) {
                singleGenerate(analyze("select unnest([1,1,2,null])" + op + bound + " and " + same));
                analyze("select rand()" + op + same + " and " + bound);
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> analyze("select rand()" + op + bound + " and " + other));
                Assertions.assertTrue(error.getMessage().contains("BETWEEN cannot evaluate"));
            }
        }
        analyze("select rand() between ARRAY_SIZE(ARRAY_FILTER(x -> x > 0, [1,2]))"
                + " and array_size(array_filter(x -> x > 0, [1,2]))");
    }

    public static class BetweenUdf {
        public Integer evaluate(Integer value) {
            return value;
        }
    }

    @Test
    void testBetweenVolatileAndJavaBounds() throws Exception {
        createDatabase("java_other");
        String definition = "bound_java(int) returns int properties('type'='JAVA_UDF', 'symbol'='"
                + BetweenUdf.class.getName() + "')";
        createFunction("create function " + definition);
        createFunction("create function java_other." + definition);
        for (String bounds : new String[] {"RAND() and rand()", "ABS(RAND()) and abs(rand())",
                "bound_java(1) and BOUND_JAVA(1)"}) {
            Plan plan = analyze("select id from orgs where rand() between " + bounds);
            LogicalFilter<?> filter = plan.<LogicalFilter<?>>collectToList(LogicalFilter.class::isInstance).get(0);
            Assertions.assertTrue(filter.getConjuncts().stream().anyMatch(e -> e.containsType(GreaterThanEqual.class)));
            Assertions.assertTrue(filter.getConjuncts().stream().anyMatch(e -> e.containsType(LessThanEqual.class)));
            Assertions.assertThrows(AnalysisException.class,
                    () -> analyze("select unnest([1,2]) between " + bounds));
        }
        Plan plan = analyze("select id from orgs where id between bound_java(1) and java_other.bound_java(1)");
        LogicalFilter<?> filter = plan.<LogicalFilter<?>>collectToList(LogicalFilter.class::isInstance).get(0);
        List<JavaUdf> calls = filter.getConjuncts().stream()
                .flatMap(expr -> expr.<JavaUdf>collectToList(JavaUdf.class::isInstance).stream())
                .collect(Collectors.toList());
        Assertions.assertEquals(2, calls.size());
        Assertions.assertNotEquals(calls.get(0), calls.get(1));
        Assertions.assertEquals(calls.get(0), calls.get(0).withChildren(calls.get(0).children()));
        singleGenerate(analyze("select unnest([1,2]) between bound_java(1) and unnest_db.bound_java(1)"));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> analyze("select rand() between bound_java(1) and java_other.bound_java(1)"));
        Assertions.assertTrue(error.getMessage().contains("BETWEEN cannot evaluate"));
    }

    @Test
    void testDifferentAliasFunctionsBeforeSimplification() throws Exception {
        for (String sql : new String[] {"select 1 between unnest([1,2]) and missing_db.unnest([1,2])",
                "select 1 between missing_db.unnest([1,2]) and unnest([1,2])"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("missing_db.unnest"), sql);
        }
        createDatabase("unnest_other");
        createFunction("create alias function alias_same(int) with parameter(n) as abs(n)");
        createFunction("create alias function unnest_other.alias_same(int) with parameter(n) as unnest(array(n,n))");
        for (String sql : new String[] {
                "select 1 between alias_same(1) and unnest_other.alias_same(1)",
                "select 1 where alias_same(1) = 1 and unnest_other.alias_same(1) = 1"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(sql), sql);
            Assertions.assertTrue(error.getMessage().contains("UNNEST is not supported in alias function"), sql);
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
