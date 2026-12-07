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

#pragma once

#include <gen_cpp/BackendService_types.h>

#include "runtime/workload_management/workload_comparator.h"

namespace doris {

enum WorkloadMetricType {
    QUERY_TIME,
    SCAN_ROWS,
    SCAN_BYTES,
    QUERY_MEMORY_BYTES,
    USERNAME,
    SCAN_BYTES_FROM_REMOTE_STORAGE
};

class WorkloadCondition {
public:
    WorkloadCondition() = default;
    virtual ~WorkloadCondition() = default;

    virtual bool eval(std::string str_val) = 0;

    virtual WorkloadMetricType get_workload_metric_type() = 0;
};

class WorkloadConditionQueryTime : public WorkloadCondition {
public:
    WorkloadConditionQueryTime(WorkloadCompareOperator op, std::string str_val);

    bool eval(std::string str_val) override;

    WorkloadMetricType get_workload_metric_type() override {
        return WorkloadMetricType::QUERY_TIME;
    }

private:
    int64_t _query_time;
    WorkloadCompareOperator _op;
};

class WorkloadConditionScanRows : public WorkloadCondition {
public:
    WorkloadConditionScanRows(WorkloadCompareOperator op, std::string str_val);
    bool eval(std::string str_val) override;
    WorkloadMetricType get_workload_metric_type() override { return WorkloadMetricType::SCAN_ROWS; }

private:
    int64_t _scan_rows;
    WorkloadCompareOperator _op;
};

class WorkloadConditionScanBytes : public WorkloadCondition {
public:
    WorkloadConditionScanBytes(WorkloadCompareOperator op, int64_t threshold,
                               WorkloadMetricType metric_type = WorkloadMetricType::SCAN_BYTES);
    static std::unique_ptr<WorkloadCondition> create_remote(WorkloadCompareOperator op,
                                                            const std::string& value);
    bool eval(std::string str_val) override;
    WorkloadMetricType get_workload_metric_type() override { return _metric_type; }

private:
    const WorkloadMetricType _metric_type;
    int64_t _scan_bytes;
    WorkloadCompareOperator _op;
};

class WorkloadConditionQueryMemory : public WorkloadCondition {
public:
    WorkloadConditionQueryMemory(WorkloadCompareOperator op, std::string str_val);
    bool eval(std::string str_val) override;
    WorkloadMetricType get_workload_metric_type() override {
        return WorkloadMetricType::QUERY_MEMORY_BYTES;
    }

private:
    int64_t _query_memory_bytes;
    WorkloadCompareOperator _op;
};

class WorkloadConditionUsername : public WorkloadCondition {
public:
    WorkloadConditionUsername(WorkloadCompareOperator op, std::string username);
    bool eval(std::string str_val) override;
    WorkloadMetricType get_workload_metric_type() override { return WorkloadMetricType::USERNAME; }

private:
    const WorkloadCompareOperator _op;
    const std::string _username;
};

class WorkloadConditionFactory {
public:
    static std::unique_ptr<WorkloadCondition> create_workload_condition(
            TWorkloadCondition* t_cond) {
        TWorkloadMetricType::type metric_name = t_cond->metric_name;
        if (TWorkloadMetricType::type::USERNAME == metric_name) {
            if (!t_cond->__isset.op || t_cond->op != TCompareOperator::type::EQUAL ||
                t_cond->value.empty()) {
                LOG(WARNING) << "Invalid username workload condition: expected equality and a "
                                "nonempty value";
                return nullptr;
            }
            return std::make_unique<WorkloadConditionUsername>(WorkloadCompareOperator::EQUAL,
                                                               t_cond->value);
        }
        WorkloadCompareOperator op =
                WorkloadCompareUtils::get_workload_compare_operator(t_cond->op);
        std::string str_val = t_cond->value;
        if (TWorkloadMetricType::type::QUERY_TIME == metric_name) {
            return std::make_unique<WorkloadConditionQueryTime>(op, str_val);
        } else if (TWorkloadMetricType::type::BE_SCAN_ROWS == metric_name) {
            return std::make_unique<WorkloadConditionScanRows>(op, str_val);
        } else if (TWorkloadMetricType::type::BE_SCAN_BYTES == metric_name) {
            return std::make_unique<WorkloadConditionScanBytes>(op, std::stol(str_val));
        } else if (TWorkloadMetricType::type::BE_SCAN_BYTES_FROM_REMOTE_STORAGE == metric_name) {
            return WorkloadConditionScanBytes::create_remote(op, str_val);
        } else if (TWorkloadMetricType::type::QUERY_BE_MEMORY_BYTES == metric_name) {
            return std::make_unique<WorkloadConditionQueryMemory>(op, str_val);
        }
        LOG(ERROR) << "not find a metric name " << metric_name;
        return nullptr;
    }
};

} // namespace doris
