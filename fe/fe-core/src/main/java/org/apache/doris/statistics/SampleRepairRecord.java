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

import com.google.gson.annotations.SerializedName;

final class SampleRepairRecord {
    enum State {
        PENDING,
        RUNNING,
        RETRY_WAIT,
        SUCCEEDED,
        INVALID,
        CANCELLED,
        EXHAUSTED,
        REMOVED
    }

    @SerializedName("repair")
    final SampleStatsRepair repair;
    @SerializedName("id")
    final long id;
    @SerializedName("firstSeenMillis")
    final long firstSeenMillis;
    @SerializedName("attempts")
    final int attempts;
    @SerializedName("ownerEpoch")
    final long ownerEpoch;
    @SerializedName("state")
    final State state;

    SampleRepairRecord(SampleStatsRepair repair, long id, long firstSeenMillis, int attempts, long ownerEpoch,
            State state) {
        this.repair = repair;
        this.id = id;
        this.firstSeenMillis = firstSeenMillis;
        this.attempts = attempts;
        this.ownerEpoch = ownerEpoch;
        this.state = state;
    }

    SampleRepairRecord withState(State state) {
        return new SampleRepairRecord(repair, id, firstSeenMillis, attempts, ownerEpoch, state);
    }

    SampleRepairRecord start(long epoch) {
        return new SampleRepairRecord(repair, id, firstSeenMillis, attempts + 1, epoch, State.RUNNING);
    }

    boolean isPending() {
        return state == State.PENDING || state == State.RETRY_WAIT;
    }

    boolean sameAttempt(SampleRepairRecord other) {
        return other != null && id == other.id && attempts == other.attempts && ownerEpoch == other.ownerEpoch;
    }
}
