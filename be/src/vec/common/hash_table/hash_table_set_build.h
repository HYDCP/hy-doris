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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <vector>

#ifdef BE_TEST
#include <exception>

#include "cpp/sync_point.h"
#endif

#include "common/status.h"
#include "pipeline/exec/set_sink_operator.h"
#include "runtime/runtime_state.h"
#include "util/defer_op.h"
#include "util/runtime_profile.h"
#include "vec/columns/column.h"
#include "vec/columns/column_nullable.h"
#include "vec/common/arena.h"
#include "vec/common/assert_cast.h"
#include "vec/common/hash_table/hash_map_context.h"
#include "vec/common/string_ref.h"

namespace doris::vectorized {
constexpr size_t CHECK_FRECUENCY = 65536;

#ifdef BE_TEST
// Throw only after SyncPoint has restored its lock and callback accounting.
inline void set_build_test_point(const char* name) {
    std::exception_ptr failure;
    TEST_SYNC_POINT_CALLBACK(name, &failure);
    if (failure) {
        std::rethrow_exception(failure);
    }
}
#endif

template <class HashTableContext, bool is_intersect>
struct HashTableBuild {
    template <typename Parent>
    HashTableBuild(Parent* parent, size_t rows, ColumnRawPtrs& build_raw_ptrs, RuntimeState* state)
            : _rows(rows), _build_raw_ptrs(build_raw_ptrs), _state(state) {}

    Status operator()(HashTableContext& ctx, Arena& arena, RuntimeProfile::Counter* wide_key_rows) {
        if constexpr (std::is_same_v<HashTableContext, SetSerializedHashTableContext>) {
            if (std::any_of(_build_raw_ptrs.begin(), _build_raw_ptrs.end(), [](const IColumn* col) {
                    if (col->is_nullable()) {
                        col = &assert_cast<const ColumnNullable&>(*col).get_nested_column();
                    }
                    return col->is_column_string64();
                })) {
                // Only inserted keys escape, via try_presis_key into the sink's arena.
                Defer release_temp([&] {
                    ctx.keys = nullptr;
                    ctx.arena.clear();
                    std::vector<StringRef>().swap(ctx.stored_keys);
                    std::vector<size_t>().swap(ctx.hash_values);
#ifdef BE_TEST
                    TEST_SYNC_POINT("SetBuild::release_temp");
#endif
                });
                RETURN_IF_ERROR(_init_wide_set_keys(ctx));
                if (wide_key_rows != nullptr) {
                    COUNTER_UPDATE(wide_key_rows, static_cast<int64_t>(_rows));
                }
                return _insert_all(ctx, arena);
            }
        }
        ctx.init_serialized_keys(_build_raw_ptrs, _rows);
        return _insert_all(ctx, arena);
    }

private:
    // Use the same row encoding as ordinary probing, regardless of the batch
    // serialization threshold. Keep Nullable wrappers for the null markers.
    Status _init_wide_set_keys(SetSerializedHashTableContext& ctx) {
#ifdef BE_TEST
        TEST_SYNC_POINT("SetBuild::init_wide_keys");
#endif
        constexpr size_t cancel_bytes = 64ULL * 1024 * 1024;
        size_t bytes_since_check = 0;
        RETURN_IF_CANCELLED(_state);
        ctx.arena.clear();
        ctx.stored_keys.resize(_rows);
        for (size_t i = 0; i < _rows; ++i) {
            if (i % CHECK_FRECUENCY == 0 || bytes_since_check >= cancel_bytes) {
                RETURN_IF_CANCELLED(_state);
                bytes_since_check = 0;
            }
            ctx.stored_keys[i] = ctx.serialize_keys_to_pool_contiguous(i, _build_raw_ptrs.size(),
                                                                       _build_raw_ptrs, ctx.arena);
            bytes_since_check += ctx.stored_keys[i].size;
        }
        RETURN_IF_CANCELLED(_state);
        ctx.keys = ctx.stored_keys.data();
#ifdef BE_TEST
        TEST_SYNC_POINT("SetBuild::before_hash");
#endif
        ctx.init_hash_values(_rows);
#ifdef BE_TEST
        TEST_SYNC_POINT("SetBuild::after_hash");
#endif
        RETURN_IF_CANCELLED(_state);
        return Status::OK();
    }

    Status _insert_all(HashTableContext& hash_table_ctx, Arena& arena) {
        using KeyGetter = typename HashTableContext::State;
        using Mapped = typename HashTableContext::Mapped;
        KeyGetter key_getter(_build_raw_ptrs);

        size_t k = 0;
        auto creator = [&](const auto& ctor, auto& key, auto& origin) {
            HashTableContext::try_presis_key(key, origin, arena);
            ctor(key, Mapped {k});
        };
        auto creator_for_null_key = [&](auto& mapped) { mapped = {k}; };

        for (; k < _rows; ++k) {
            if (k % CHECK_FRECUENCY == 0) {
                RETURN_IF_CANCELLED(_state);
            }
            hash_table_ctx.lazy_emplace(key_getter, k, creator, creator_for_null_key);
#ifdef BE_TEST
            if (k == 0) {
                set_build_test_point("SetBuild::first_insert");
            }
#endif
        }
        return Status::OK();
    }

    const size_t _rows;
    ColumnRawPtrs& _build_raw_ptrs;
    RuntimeState* _state = nullptr;
};

} // namespace doris::vectorized
