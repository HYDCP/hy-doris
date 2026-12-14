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

import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.statistics.AnalysisInfo.ScheduleType;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalTime;
import java.util.concurrent.FutureTask;

public class AnalysisTaskWrapper extends FutureTask<Void> {

    private static final Logger LOG = LogManager.getLogger(AnalysisTaskWrapper.class);
    private static final String STATISTICS_ANALYZE_OOM_HINT = "For statistics analyze, you can increase "
            + "`statistics_sql_mem_limit_in_bytes`, decrease `huge_table_default_sample_rows`, "
            + "or use `statistics_max_string_column_length` to skip large string columns.";

    private final BaseAnalysisTask task;

    private long startTime;

    private final AnalysisTaskExecutor executor;

    public AnalysisTaskWrapper(AnalysisTaskExecutor executor, BaseAnalysisTask job) {
        super(() -> {
            job.execute();
            return null;
        });
        this.executor = executor;
        this.task = job;
    }

    @Override
    public void run() {
        startTime = System.currentTimeMillis();
        try {
            if (task.killed) {
                return;
            }
            if (task.info.scheduleType.equals(ScheduleType.AUTOMATIC) && !StatisticsUtil.inAnalyzeTime(
                    LocalTime.now(TimeUtils.getTimeZone().toZoneId()))) {
                // TODO: Do we need a separate AnalysisState here?
                task.job.taskFailed(task, "Auto task"
                                + "doesn't get executed within specified time range");
                return;
            }
            executor.putJob(this);
            super.run();
            get();
        } catch (Exception e) {
            if (!task.killed && !isCancelled()) {
                LOG.warn("Analyze {} failed.", task, e);
                task.job.taskFailed(task, appendStatisticsAnalyzeOOMHint(Util.getRootCauseMessage(e)));
            }
        }
    }

    public boolean cancel(String msg) {
        // A task can complete just after the timed wait expires. Never interrupt a metadata write.
        if (!super.cancel(false)) {
            return false;
        }
        try {
            LOG.warn("{} cancelled, cost time:{}", task.toString(), System.currentTimeMillis() - startTime);
            task.cancel();
        } catch (Exception e) {
            LOG.warn("Cancel job failed job info: {}, cause: {}",
                    msg, appendStatisticsAnalyzeOOMHint(Util.getRootCauseMessage(e)), e);
        }
        return true;
    }

    private String appendStatisticsAnalyzeOOMHint(String msg) {
        if (msg == null || !msg.contains("MEM_LIMIT_EXCEEDED")
                || msg.contains("statistics_sql_mem_limit_in_bytes")) {
            return msg;
        }
        return msg + "\n" + STATISTICS_ANALYZE_OOM_HINT;
    }

    public long getStartTime() {
        return startTime;
    }
}
