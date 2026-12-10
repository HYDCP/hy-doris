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

#include <cstdint>
#include <string>
#include <vector>

#include "common/status.h"
#include "http/http_handler_with_auth.h"

namespace doris {

class HttpRequest;
class StorageEngine;

// Debug-only, read-only endpoint of the restore reuse prototype:
//   GET /api/_restore_digest?tablet_id=<id>&version=<v>
// returns the order-independent logical digest of the tablet at (0, v] as JSON.
// Debug only, off unless the BE config enable_restore_digest_http_api is true. When it is on the request must
// authenticate as an admin, whatever enable_all_http_auth says: the API reads whole tablets, and (with
// prefix_file) local files.
class RestoreDigestAction final : public HttpHandlerWithAuth {
public:
    RestoreDigestAction(ExecEnv* exec_env, StorageEngine& engine, TPrivilegeHier::type hier,
                        TPrivilegeType::type type);

    ~RestoreDigestAction() override = default;

    void handle(HttpRequest* req) override;

    // Every request is authenticated while the API is on, even if the other http APIs are not.
    bool auth_required() const override;

    // The largest decomposed digest file the prefix_file request reads (it is read into memory whole, and the
    // digest parsed from it is as large again). A file has at most 256 buckets of ~20 bytes for each rowset
    // and each mark, ~5 KB: 2000 rowsets (max_tablet_version_num) and 4096 marks (restore_digest_prefix_max_scans)
    // are ~30 MB, so this leaves room for more than twice of it.
    static constexpr int64_t kMaxPrefixFileBytes = 64LL << 20;

    // The number of threads of a digest computation: the one asked for, at least 1 and at most the BE config
    // restore_digest_threads, which is what the digest tasks of the BE use, so that a request can not take more
    // threads than the BE grants to a task.
    static int clamp_threads(int requested);

    // The prefix_file request reads only a regular file under <store>/snapshot/ of one of `store_paths`, of at
    // most `max_bytes`: the debug API must not read any other local file. On success `*real_path` is the
    // canonical path, `*size` its size. INVALID_ARGUMENT otherwise.
    static Status check_prefix_file(const std::vector<std::string>& store_paths,
                                    const std::string& path, int64_t max_bytes,
                                    std::string* real_path, int64_t* size);

    // The body of an error reply, {"status": ..., "msg": ...}.
    static std::string error_json(const std::string& status, const std::string& msg);

private:
    void handle_prefix_file(HttpRequest* req, int64_t tablet_id, int64_t version,
                            const std::string& path, const std::string& root);

    StorageEngine& _engine;
};

} // namespace doris
