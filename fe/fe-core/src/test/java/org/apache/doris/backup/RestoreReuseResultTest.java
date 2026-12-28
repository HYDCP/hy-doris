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

package org.apache.doris.backup;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The lookups of RestoreReuseResult by the table and the partition the tasks of the restore work on (getKept,
 * getIncremental) answer from an index that is not persisted. The answers are those of a scan of the decisions, the
 * first decision in the order of the list: for a restore in place and for an atomic restore (the staging ids), for
 * decisions that name the same partition, after decisions are added, and after the result is read from the journal.
 */
public class RestoreReuseResultTest {
    // the ids of the decisions are in [1, TABLES] and [1, PARTITIONS], the lookups try the ones around them too
    private static final int TABLES = 5;
    private static final int PARTITIONS = 7;

    private static RestoreReuseResult.Decision decision(long tableId, long partitionId, boolean kept,
            boolean incremental) {
        RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
        decision.tableId = tableId;
        decision.partitionId = partitionId;
        decision.tableName = "t" + tableId;
        decision.partitionName = "p" + partitionId;
        decision.version = 10;
        decision.kept = kept;
        decision.incremental = incremental;
        decision.reason = kept ? RestoreReuseResult.KEPT_STATE_TOKEN
                : incremental ? RestoreReuseResult.INCREMENTAL_VERIFIED : RestoreReuseResult.DOWNLOAD_CHANGED;
        return decision;
    }

    // an atomic restore: the ids are those of the table being replaced, the tasks work on the staging ones
    private static RestoreReuseResult.Decision atomic(long tableId, long partitionId, long stagingTableId,
            long stagingPartitionId, boolean kept, boolean incremental) {
        RestoreReuseResult.Decision decision = decision(tableId, partitionId, kept, incremental);
        decision.atomic = true;
        decision.stagingTableId = stagingTableId;
        decision.stagingPartitionId = stagingPartitionId;
        return decision;
    }

    // getKept as it was before the index: the scan
    private static RestoreReuseResult.Decision scanKept(RestoreReuseResult result, long tableId, long partitionId) {
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.kept && decision.restoredTableId() == tableId
                    && decision.restoredPartitionId() == partitionId) {
                return decision;
            }
        }
        return null;
    }

    // getIncremental as it was before the index: the scan
    private static RestoreReuseResult.Decision scanIncremental(RestoreReuseResult result, long tableId,
            long partitionId) {
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.incremental && decision.restoredTableId() == tableId
                    && decision.restoredPartitionId() == partitionId) {
                return decision;
            }
        }
        return null;
    }

    private static void assertSameAsTheScan(RestoreReuseResult result) {
        for (long tableId = 0; tableId <= TABLES + 1; tableId++) {
            for (long partitionId = 0; partitionId <= PARTITIONS + 1; partitionId++) {
                String key = "(" + tableId + ", " + partitionId + ")";
                Assertions.assertSame(scanKept(result, tableId, partitionId), result.getKept(tableId, partitionId),
                        "kept " + key);
                Assertions.assertSame(scanIncremental(result, tableId, partitionId),
                        result.getIncremental(tableId, partitionId), "incremental " + key);
            }
        }
    }

    // ids of a small range, so that decisions meet: the same partition, the staging ids of one are the ids of another
    private static void addRandomDecision(RestoreReuseResult result, Random random) {
        long tableId = 1 + random.nextInt(TABLES);
        long partitionId = 1 + random.nextInt(PARTITIONS);
        boolean kept = random.nextInt(10) < 4;
        boolean incremental = random.nextInt(10) < 3;
        if (random.nextBoolean()) {
            result.addDecision(atomic(tableId, partitionId, 1 + random.nextInt(TABLES),
                    1 + random.nextInt(PARTITIONS), kept, incremental));
        } else {
            result.addDecision(decision(tableId, partitionId, kept, incremental));
        }
    }

    private static RestoreReuseResult randomResult(Random random, int count) {
        RestoreReuseResult result = new RestoreReuseResult();
        for (int i = 0; i < count; i++) {
            addRandomDecision(result, random);
        }
        return result;
    }

    // what the journal does to the result of a job: written as text, read again
    private static RestoreReuseResult readAgain(RestoreReuseResult result) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(result), RestoreReuseResult.class);
    }

    @Test
    public void testEmptyResultFindsNothing() {
        RestoreReuseResult result = new RestoreReuseResult();
        Assertions.assertNull(result.getKept(0, 0));
        Assertions.assertNull(result.getIncremental(0, 0));
        assertSameAsTheScan(result);
        assertSameAsTheScan(readAgain(result));
    }

    @Test
    public void testKeptAndIncrementalAreFoundByTheIdsTheTasksWorkOn() {
        RestoreReuseResult result = new RestoreReuseResult();
        RestoreReuseResult.Decision kept = decision(1, 1, true, false);
        RestoreReuseResult.Decision incremental = decision(1, 2, false, true);
        RestoreReuseResult.Decision download = decision(1, 3, false, false);
        RestoreReuseResult.Decision atomicKept = atomic(2, 1, 20, 10, true, false);
        RestoreReuseResult.Decision atomicIncremental = atomic(2, 2, 20, 20, false, true);
        for (RestoreReuseResult.Decision decision : Lists.newArrayList(kept, incremental, download, atomicKept,
                atomicIncremental)) {
            result.addDecision(decision);
        }

        // a restore in place: the ids of the table and the partition
        Assertions.assertSame(kept, result.getKept(1, 1));
        Assertions.assertNull(result.getIncremental(1, 1));
        Assertions.assertSame(incremental, result.getIncremental(1, 2));
        Assertions.assertNull(result.getKept(1, 2));
        // downloaded as a whole: neither
        Assertions.assertNull(result.getKept(1, 3));
        Assertions.assertNull(result.getIncremental(1, 3));
        // an atomic restore: the ids of the staging table, not those of the table being replaced
        Assertions.assertSame(atomicKept, result.getKept(20, 10));
        Assertions.assertNull(result.getKept(2, 1));
        Assertions.assertNull(result.getIncremental(20, 10));
        Assertions.assertSame(atomicIncremental, result.getIncremental(20, 20));
        Assertions.assertNull(result.getIncremental(2, 2));
        Assertions.assertNull(result.getKept(20, 20));
        // ids of no decision
        Assertions.assertNull(result.getKept(9, 9));
        Assertions.assertNull(result.getIncremental(9, 9));
        assertSameAsTheScan(result);
    }

    // The first decision in the order of the list answers, as the scan did.
    @Test
    public void testTheFirstDecisionOfThePartitionInTheOrderOfTheListAnswers() {
        RestoreReuseResult result = new RestoreReuseResult();
        RestoreReuseResult.Decision download = decision(1, 1, false, false);
        RestoreReuseResult.Decision incrementalFirst = decision(1, 1, false, true);
        RestoreReuseResult.Decision keptFirst = decision(1, 1, true, false);
        RestoreReuseResult.Decision keptSecond = decision(1, 1, true, false);
        RestoreReuseResult.Decision incrementalSecond = decision(1, 1, false, true);
        // a decision of an atomic restore whose staging partition has the ids of the partition above
        RestoreReuseResult.Decision atomicKept = atomic(9, 9, 1, 1, true, false);
        for (RestoreReuseResult.Decision decision : Lists.newArrayList(download, incrementalFirst, keptFirst,
                keptSecond, incrementalSecond, atomicKept)) {
            result.addDecision(decision);
        }
        Assertions.assertSame(keptFirst, result.getKept(1, 1));
        Assertions.assertSame(incrementalFirst, result.getIncremental(1, 1));
        // the table being replaced of the atomic decision does not name it
        Assertions.assertNull(result.getKept(9, 9));
        assertSameAsTheScan(result);

        RestoreReuseResult reversed = new RestoreReuseResult();
        for (RestoreReuseResult.Decision decision : Lists.newArrayList(atomicKept, keptSecond, keptFirst)) {
            reversed.addDecision(decision);
        }
        Assertions.assertSame(atomicKept, reversed.getKept(1, 1));
        assertSameAsTheScan(reversed);
    }

    // A decision which is both kept and incremental (the restore never makes one) is answered as the scan did.
    @Test
    public void testADecisionOfBothKindsIsFoundByBoth() {
        RestoreReuseResult result = new RestoreReuseResult();
        RestoreReuseResult.Decision both = decision(1, 1, true, true);
        result.addDecision(both);
        Assertions.assertSame(both, result.getKept(1, 1));
        Assertions.assertSame(both, result.getIncremental(1, 1));
        assertSameAsTheScan(result);
    }

    @Test
    public void testDecisionsAddedAfterALookupAreFound() {
        RestoreReuseResult result = new RestoreReuseResult();
        Assertions.assertNull(result.getKept(1, 1));
        Assertions.assertNull(result.getIncremental(1, 2));

        RestoreReuseResult.Decision first = decision(1, 1, true, false);
        result.addDecision(first);
        Assertions.assertSame(first, result.getKept(1, 1));
        Assertions.assertNull(result.getIncremental(1, 2));

        RestoreReuseResult.Decision second = decision(1, 2, false, true);
        result.addDecision(second);
        Assertions.assertSame(second, result.getIncremental(1, 2));
        Assertions.assertSame(first, result.getKept(1, 1));

        // another decision of the first partition: the first one still answers
        result.addDecision(decision(1, 1, true, false));
        Assertions.assertSame(first, result.getKept(1, 1));

        // whatever is added, the answers are those of the scan
        Random random = new Random(3);
        RestoreReuseResult grown = new RestoreReuseResult();
        for (int i = 0; i < 60; i++) {
            addRandomDecision(grown, random);
            assertSameAsTheScan(grown);
        }
    }

    @Test
    public void testAnswersAreThoseOfTheScanForManyDecisions() {
        for (int seed = 0; seed < 20; seed++) {
            Random random = new Random(seed);
            RestoreReuseResult result = randomResult(random, 1 + random.nextInt(300));
            assertSameAsTheScan(result);
        }
    }

    @Test
    public void testIndexIsBuiltOnceAndDroppedWhenADecisionIsAdded() {
        RestoreReuseResult result = randomResult(new Random(5), 30);
        Assertions.assertNull(Deencapsulation.getField(result, "decisionsByRestored"));
        result.getKept(1, 1);
        Object index = Deencapsulation.getField(result, "decisionsByRestored");
        Assertions.assertNotNull(index);
        // not built again by the next lookups, of whatever kind
        result.getIncremental(2, 2);
        result.getKept(3, 3);
        result.getKept(100, 100);
        Assertions.assertSame(index, Deencapsulation.getField(result, "decisionsByRestored"));
        // the decisions are not changed by it
        Assertions.assertEquals(30, result.getDecisions().size());

        result.addDecision(decision(1, 1, true, false));
        Assertions.assertNull(Deencapsulation.getField(result, "decisionsByRestored"));
        result.getKept(1, 1);
        Assertions.assertNotNull(Deencapsulation.getField(result, "decisionsByRestored"));
    }

    // What is written to the journal is what it was before the index: no new field, with the index built or not.
    @Test
    public void testIndexIsNotPersisted() {
        RestoreReuseResult result = randomResult(new Random(1), 50);
        String withoutIndex = GsonUtils.GSON.toJson(result);
        assertSameAsTheScan(result);
        Assertions.assertNotNull(Deencapsulation.getField(result, "decisionsByRestored"));
        Assertions.assertEquals(withoutIndex, GsonUtils.GSON.toJson(result));
        Assertions.assertEquals(withoutIndex, result.toString());
        Assertions.assertEquals(Sets.newHashSet("d", "rc"),
                JsonParser.parseString(withoutIndex).getAsJsonObject().keySet());
    }

    // The result read from the journal has no index (the replay, the image): the first lookup builds it.
    @Test
    public void testResultReadFromTheJournalBuildsTheIndexWhenAsked() {
        for (int seed = 0; seed < 10; seed++) {
            Random random = new Random(100 + seed);
            RestoreReuseResult result = randomResult(random, 1 + random.nextInt(200));
            RestoreReuseResult read = readAgain(result);
            Assertions.assertNull(Deencapsulation.getField(read, "decisionsByRestored"));
            Assertions.assertEquals(result.getDecisions().size(), read.getDecisions().size());
            assertSameAsTheScan(read);
            Assertions.assertNotNull(Deencapsulation.getField(read, "decisionsByRestored"));
            // the same answers as the result that was written, decision by decision
            for (long tableId = 0; tableId <= TABLES + 1; tableId++) {
                for (long partitionId = 0; partitionId <= PARTITIONS + 1; partitionId++) {
                    Assertions.assertEquals(String.valueOf(result.getKept(tableId, partitionId)),
                            String.valueOf(read.getKept(tableId, partitionId)));
                    Assertions.assertEquals(String.valueOf(result.getIncremental(tableId, partitionId)),
                            String.valueOf(read.getIncremental(tableId, partitionId)));
                }
            }
            // and it goes on to take decisions
            addRandomDecision(read, random);
            assertSameAsTheScan(read);
        }
    }

    // The journal of an FE before the index: a result of two decisions, an atomic one among them.
    @Test
    public void testResultOfTheJournalOfAnOlderVersionIsAnswered() {
        String json = "{\"d\":[{\"tid\":1,\"pid\":2,\"tn\":\"t\",\"pn\":\"p2\",\"v\":10,\"b\":100,\"l\":\"full\","
                + "\"ab\":300,\"p\":\"a\",\"k\":true,\"i\":false,\"tv\":0,\"r\":\"KEPT_STATE_TOKEN\","
                + "\"at\":false,\"stid\":0,\"spid\":0,\"te\":true},"
                + "{\"tid\":3,\"pid\":4,\"tn\":\"u\",\"pn\":\"p4\",\"v\":10,\"b\":100,\"l\":\"full\","
                + "\"ab\":300,\"p\":\"a\",\"k\":false,\"i\":true,\"tv\":12,\"r\":\"INCREMENTAL_VERIFIED\","
                + "\"at\":true,\"stid\":30,\"spid\":40,\"te\":false}],\"rc\":{\"L0_NO_LINEAGE\":2}}";
        RestoreReuseResult result = GsonUtils.GSON.fromJson(json, RestoreReuseResult.class);
        Assertions.assertEquals(2, result.getDecisions().size());
        RestoreReuseResult.Decision kept = result.getKept(1, 2);
        Assertions.assertNotNull(kept);
        Assertions.assertEquals("p2", kept.partitionName);
        Assertions.assertTrue(kept.tokenEqual);
        Assertions.assertNull(result.getIncremental(1, 2));
        RestoreReuseResult.Decision incremental = result.getIncremental(30, 40);
        Assertions.assertNotNull(incremental);
        Assertions.assertEquals("p4", incremental.partitionName);
        Assertions.assertEquals(12, incremental.targetVersion);
        // the ids of the table being replaced are not the ones the tasks work on
        Assertions.assertNull(result.getIncremental(3, 4));
        Assertions.assertNull(result.getKept(30, 40));
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertEquals(1, result.getIncrementalAtomicPartitions());
        assertSameAsTheScan(result);
    }

    @Test
    public void testManyThreadsAskingAtOnceAllGetTheAnswersOfTheScan() throws Exception {
        RestoreReuseResult result = readAgain(randomResult(new Random(7), 400));
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> futures = Lists.newArrayList();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    for (long tableId = 0; tableId <= TABLES + 1; tableId++) {
                        for (long partitionId = 0; partitionId <= PARTITIONS + 1; partitionId++) {
                            if (result.getKept(tableId, partitionId) != scanKept(result, tableId, partitionId)
                                    || result.getIncremental(tableId, partitionId)
                                            != scanIncremental(result, tableId, partitionId)) {
                                return false;
                            }
                        }
                    }
                    return true;
                }));
            }
            start.countDown();
            for (Future<Boolean> future : futures) {
                Assertions.assertTrue(future.get(60, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }
        assertSameAsTheScan(result);
    }
}
