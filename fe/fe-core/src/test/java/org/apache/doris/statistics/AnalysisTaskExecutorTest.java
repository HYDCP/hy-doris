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

package org.apache.doris.statistics;

import org.apache.doris.catalog.Env;
import org.apache.doris.statistics.AnalysisInfo.ScheduleType;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class AnalysisTaskExecutorTest extends TestWithFeService {

    private AnalysisJob createJob(OlapAnalysisTask... tasks) {
        AnalysisInfo info = new AnalysisInfoBuilder().setScheduleType(ScheduleType.ONCE)
                .setJobColumns(new HashSet<>()).setPartitionNames(new HashSet<>(Collections.singleton("p1"))).build();
        info.statisticsPublication = Env.getCurrentEnv().getAnalysisManager().captureStatisticsPublication(info.tblId);
        for (int i = 0; i < tasks.length; i++) {
            tasks[i].info = new AnalysisInfoBuilder(info).setTaskId(i + 1).build();
        }
        return new AnalysisJob(info, Arrays.asList(tasks));
    }

    @Test
    public void testExpiredJobCancellation() throws Exception {
        CountDownLatch cancelled = new CountDownLatch(1);
        OlapAnalysisTask task = new OlapAnalysisTask() {
            @Override
            public void cancel() {
                killed = true;
                cancelled.countDown();
            }

            @Override
            public String toString() {
                return "expired task";
            }
        };
        AnalysisJob job = createJob(task);
        AnalysisTaskExecutor executor = new AnalysisTaskExecutor(1);
        AnalysisTaskWrapper wrapper = new AnalysisTaskWrapper(executor, task);
        // The default start time is zero. Only the actual timeout monitor should consume this entry.
        executor.putJob(wrapper);
        Assertions.assertTrue(cancelled.await(10, TimeUnit.SECONDS));
        Assertions.assertTrue(wrapper.isCancelled());
        Assertions.assertTrue(task.killed);
        Assertions.assertTrue(job.killed);
        Assertions.assertTrue(executor.getTaskQueue().isEmpty());
    }

    @Test
    public void testTaskExecution() throws Exception {
        OlapAnalysisTask task = new OlapAnalysisTask() {
            @Override
            public void doExecute() {
                job.taskDoneWithoutData(this);
            }
        };
        AnalysisJob job = createJob(task);
        job.analysisManager = Mockito.mock(AnalysisManager.class);
        AnalysisTaskExecutor executor = new AnalysisTaskExecutor(1);
        executor.submitTask(task).get(10, TimeUnit.SECONDS);

        Assertions.assertFalse(job.killed);
        Mockito.verify(job.analysisManager).updateTaskStatus(Mockito.same(task.info),
                Mockito.eq(AnalysisState.FINISHED), Mockito.eq(""), Mockito.anyLong());
    }

    @Test
    public void testFailureDefersCleanupUntilLastWorkerExits() throws Exception {
        CountDownLatch scanning = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        OlapAnalysisTask reader = new OlapAnalysisTask() {
            @Override
            public void doExecute() throws Exception {
                scanning.countDown();
                if (!resume.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("scan was not released");
                }
                job.taskDoneWithoutData(this);
            }
        };
        OlapAnalysisTask failing = new OlapAnalysisTask() {
            @Override
            public void doExecute() {
                throw new IllegalStateException("scan failed");
            }

            @Override
            public String toString() {
                return "failing scan";
            }
        };
        AnalysisJob job = createJob(reader, failing);
        job.getJobInfo().partitionUpdateRows.put(1L, 17L);
        job.analysisManager = Mockito.mock(AnalysisManager.class);
        AnalysisTaskExecutor executor = new AnalysisTaskExecutor(2);
        Future<?> first = executor.submitTask(reader);
        try {
            Assertions.assertTrue(scanning.await(10, TimeUnit.SECONDS));
            executor.submitTask(failing).get(10, TimeUnit.SECONDS);
            Assertions.assertTrue(job.killed);
            Assertions.assertTrue(reader.killed);
            Assertions.assertEquals(Collections.singleton("p1"), reader.info.partitionNames);
            Assertions.assertEquals(Collections.singletonMap(1L, 17L), job.getJobInfo().partitionUpdateRows);
        } finally {
            resume.countDown();
            first.get(10, TimeUnit.SECONDS);
        }
        Assertions.assertTrue(reader.info.partitionNames.isEmpty());
        Assertions.assertTrue(job.getJobInfo().partitionUpdateRows.isEmpty());
        for (OlapAnalysisTask task : Arrays.asList(reader, failing)) {
            Mockito.verify(job.analysisManager).updateTaskStatus(Mockito.same(task.info),
                    Mockito.eq(AnalysisState.FAILED), Mockito.contains("scan failed"), Mockito.anyLong());
        }
        Mockito.verifyNoMoreInteractions(job.analysisManager);
    }
}
