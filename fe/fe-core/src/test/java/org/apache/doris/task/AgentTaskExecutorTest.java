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

package org.apache.doris.task;

import org.apache.doris.common.Config;

import com.google.common.collect.Lists;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class AgentTaskExecutorTest {
    private static final long BACKEND_ID = 10001;

    private static int savedMaxAgentTaskThreadsNum;

    @BeforeClass
    public static void setUp() {
        // The pool is created when AgentTaskExecutor is loaded, so this relies on every test class running in
        // its own JVM (reuseForks=false in fe-core/pom.xml).
        savedMaxAgentTaskThreadsNum = Config.max_agent_task_threads_num;
        Config.max_agent_task_threads_num = 1;
    }

    @AfterClass
    public static void tearDown() {
        Config.max_agent_task_threads_num = savedMaxAgentTaskThreadsNum;
    }

    @Test
    public void testSubmitRejected() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AgentBatchTask blockingTask = new AgentBatchTask() {
            @Override
            public void run() {
                started.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        try {
            Assert.assertTrue(AgentTaskExecutor.submit(blockingTask));
            Assert.assertTrue(started.await(10, TimeUnit.SECONDS));

            // the only thread of the pool is busy, the next batch task is rejected
            AgentBoundedBatchTask rejectedTask = new AgentBoundedBatchTask(10, 1);
            DownloadTask downloadTask = new DownloadTask(null, BACKEND_ID, 1, 1, 1, Lists.newArrayList());
            rejectedTask.addTask(downloadTask);
            Assert.assertFalse(AgentTaskExecutor.submit(rejectedTask));
            Assert.assertEquals(1, downloadTask.getFailedTimes());
            // it never runs, so it never stops
            Assert.assertFalse(rejectedTask.isStopped());
        } finally {
            release.countDown();
        }
    }
}
