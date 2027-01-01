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

#include <gmock/gmock-more-matchers.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdlib>

#include "column_nullable_test.h"
#include "vec/columns/column.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/columns_number.h"
#include "vec/common/arena.h"
#include "vec/common/string_ref.h"
#include "vec/core/types.h"

using namespace doris;
using namespace doris::vectorized;

namespace {

std::vector<StringRef> serialize_nullable_keys(const ColumnNullable& src, Arena& arena) {
    const size_t width = src.get_max_row_byte_size();
    std::vector<StringRef> keys(src.size());
    for (auto& key : keys) {
        key = StringRef(arena.alloc(width), 0);
    }
    src.serialize_vec(keys, keys.size(), width);
    return keys;
}

} // namespace

TEST(ColumnNullableSerializationTest, DeserializeVecReusesClearedNullMap) {
    auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    src->insert_data("x", 1);
    Arena arena(4096);
    auto keys = serialize_nullable_keys(*src, arena);
    ASSERT_EQ(0, keys[0].data[0]);

    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    const ColumnNullable& result = *dst;
    dst->insert_default();
    ASSERT_TRUE(result.is_null_at(0));
    const auto* storage = result.get_null_map_data().data();
    dst->clear();
    ASSERT_EQ(0u, result.size());
    ASSERT_FALSE(result.has_null());

    dst->deserialize_vec(keys, 1);
    // Mutable access to the null map would invalidate the cache and hide a stale true.
    EXPECT_FALSE(result.has_null());
    ASSERT_EQ(1u, result.size());
    ASSERT_EQ(storage, result.get_null_map_data().data());
    ASSERT_FALSE(result.is_null_at(0));
    ASSERT_EQ(1u, result.get_nested_column().size());
    EXPECT_EQ("x", result.get_data_at(0).to_string());
    EXPECT_EQ(0u, keys[0].size);
}

TEST(ColumnNullableSerializationTest, DeserializeVecMixedBatch) {
    auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    src->insert_data("a", 1);
    src->insert_default();
    src->insert_data("b", 1);
    Arena arena(4096);
    auto keys = serialize_nullable_keys(*src, arena);

    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    dst->insert_many_defaults(3);
    dst->clear();
    dst->deserialize_vec(keys, keys.size());
    const ColumnNullable& result = *dst;
    EXPECT_TRUE(result.has_null());
    ASSERT_EQ(3u, result.size());
    ASSERT_EQ(3u, result.get_nested_column().size());
    ASSERT_FALSE(result.is_null_at(0));
    ASSERT_TRUE(result.is_null_at(1));
    ASSERT_FALSE(result.is_null_at(2));
    EXPECT_EQ("a", result.get_data_at(0).to_string());
    EXPECT_EQ("b", result.get_data_at(2).to_string());
    for (const auto& key : keys) {
        EXPECT_EQ(0u, key.size);
    }
}

TEST(ColumnNullableSerializationTest, DeserializeVecEmptyBatch) {
    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    const ColumnNullable& result = *dst;
    std::vector<StringRef> keys;
    dst->deserialize_vec(keys, 0);
    EXPECT_FALSE(result.has_null());
    EXPECT_EQ(0u, result.size());
    EXPECT_EQ(0u, result.get_nested_column().size());

    dst->insert_default();
    dst->deserialize_vec(keys, 0);
    EXPECT_TRUE(result.has_null());
    ASSERT_EQ(1u, result.size());
    EXPECT_EQ(1u, result.get_nested_column().size());
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_TRUE(keys.empty());
}

TEST(ColumnNullableSerializationTest, DeserializeVecAppendValueAfterNull) {
    auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    src->insert_data("x", 1);
    Arena arena(4096);
    auto keys = serialize_nullable_keys(*src, arena);

    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    dst->insert_default();
    dst->deserialize_vec(keys, 1);
    const ColumnNullable& result = *dst;
    EXPECT_TRUE(result.has_null());
    ASSERT_EQ(2u, result.size());
    ASSERT_EQ(2u, result.get_nested_column().size());
    ASSERT_TRUE(result.is_null_at(0));
    ASSERT_FALSE(result.is_null_at(1));
    EXPECT_EQ("x", result.get_data_at(1).to_string());
    EXPECT_EQ(0u, keys[0].size);
}

TEST(ColumnNullableSerializationTest, DeserializeVecRefreshesExistingNullState) {
    auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    src->insert_data("b", 1);
    Arena arena(4096);
    auto keys = serialize_nullable_keys(*src, arena);

    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    dst->insert_data("a", 1);
    // This operation leaves the row unchanged but sets the cached NULL flag.
    dst->insert_many_defaults(0);
    dst->deserialize_vec(keys, 1);
    const ColumnNullable& result = *dst;
    EXPECT_FALSE(result.has_null());
    ASSERT_EQ(2u, result.size());
    ASSERT_FALSE(result.is_null_at(0));
    ASSERT_FALSE(result.is_null_at(1));
    EXPECT_EQ("a", result.get_data_at(0).to_string());
    EXPECT_EQ("b", result.get_data_at(1).to_string());
    EXPECT_EQ(0u, keys[0].size);
}

TEST(ColumnNullableSerializationTest, DeserializeVecAppendNullAfterValue) {
    auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    src->insert_default();
    // Use a real second key. Its zero value also makes an incorrect string length read safe.
    auto tail = ColumnInt32::create(1, 0);
    Arena arena(4096);
    const size_t width = src->get_max_row_byte_size() + tail->get_max_row_byte_size();
    auto* begin = arena.alloc(width);
    std::vector<StringRef> keys {StringRef(begin, 0)};
    src->serialize_vec(keys, 1, width);
    tail->serialize_vec(keys, 1, width);
    ASSERT_EQ(sizeof(UInt8) + sizeof(Int32), keys[0].size);

    auto dst = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    dst->insert_data("a", 1);
    dst->deserialize_vec(keys, 1);
    const ColumnNullable& result = *dst;
    EXPECT_TRUE(result.has_null());
    ASSERT_EQ(2u, result.size());
    ASSERT_EQ(2u, result.get_nested_column().size());
    ASSERT_FALSE(result.is_null_at(0));
    ASSERT_TRUE(result.is_null_at(1));
    EXPECT_EQ("a", result.get_data_at(0).to_string());
    ASSERT_EQ(sizeof(Int32), keys[0].size);
    ASSERT_EQ(begin + sizeof(UInt8), keys[0].data);
    auto decoded = ColumnInt32::create();
    decoded->deserialize_vec(keys, 1);
    ASSERT_EQ(1u, decoded->size());
    EXPECT_EQ(0, decoded->get_data()[0]);
    EXPECT_EQ(0u, keys[0].size);
}

TEST(ColumnNullableSerializationTest, column_nullable_column_vector) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable = create_column_nullable<Int64>(input_rows_count);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        EXPECT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_vector_all_null) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable = create_column_nullable<Int64>(input_rows_count, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        EXPECT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_vector_all_not_null) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable =
            create_column_nullable<Int64>(input_rows_count, false, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        EXPECT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_string) {
    const size_t input_rows_count = 4096;
    ColumnNullable::Ptr column_nullable = create_column_nullable<String>(input_rows_count);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_string_all_null) {
    const size_t input_rows_count = 4096;
    ColumnNullable::Ptr column_nullable = create_column_nullable<String>(input_rows_count, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_string_all_not_null) {
    const size_t input_rows_count = 4096;
    ColumnNullable::Ptr column_nullable =
            create_column_nullable<String>(input_rows_count, false, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_decimal) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable = create_column_nullable<Decimal64>(input_rows_count);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_decimal_all_null) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable = create_column_nullable<Decimal64>(input_rows_count, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, column_nullable_column_decimal_all_not_null) {
    const size_t input_rows_count = 4096 * 1000;
    ColumnNullable::Ptr column_nullable =
            create_column_nullable<Decimal64>(input_rows_count, false, true);
    Arena arena(4096);

    const size_t max_row_byte_size = column_nullable->get_max_row_byte_size();
    auto data = arena.alloc(input_rows_count * column_nullable->get_max_row_byte_size());
    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * column_nullable->get_max_row_byte_size(), 0);
    }

    column_nullable->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    result_column->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable->get_data_at(i), result_column->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable->get_data_at(i),
                               result_column->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, multiple_columns) {
    const size_t input_rows_count = 4096 * 100;
    auto column_nullable_decimal64 = create_column_nullable<Decimal64>(input_rows_count);
    auto column_nullable_int64 = create_column_nullable<Int64>(input_rows_count);
    auto column_nullable_string = create_column_nullable<String>(input_rows_count);

    size_t max_row_byte_size = 0;
    max_row_byte_size += column_nullable_decimal64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_int64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_string->get_max_row_byte_size();

    Arena arena(4096);
    auto data = arena.alloc(input_rows_count * max_row_byte_size);

    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * max_row_byte_size, 0);
    }

    column_nullable_decimal64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_int64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_string->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column_decimal64 =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_int64 =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_string =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());

    result_column_decimal64->deserialize_vec(data_strs, input_rows_count);
    result_column_int64->deserialize_vec(data_strs, input_rows_count);
    result_column_string->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable_decimal64->get_data_at(i),
                  result_column_decimal64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_decimal64->get_data_at(i),
                               result_column_decimal64->get_data_at(i));
        ASSERT_EQ(column_nullable_int64->get_data_at(i), result_column_int64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_int64->get_data_at(i),
                               result_column_int64->get_data_at(i));
        ASSERT_EQ(column_nullable_string->get_data_at(i), result_column_string->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_string->get_data_at(i),
                               result_column_string->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, multiple_columns_all_null) {
    const size_t input_rows_count = 4096 * 100;
    auto column_nullable_decimal64 = create_column_nullable<Decimal64>(input_rows_count, true);
    auto column_nullable_int64 = create_column_nullable<Int64>(input_rows_count, true);
    auto column_nullable_string = create_column_nullable<String>(input_rows_count, true);

    size_t max_row_byte_size = 0;
    max_row_byte_size += column_nullable_decimal64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_int64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_string->get_max_row_byte_size();

    Arena arena(4096);
    auto data = arena.alloc(input_rows_count * max_row_byte_size);

    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * max_row_byte_size, 0);
    }

    column_nullable_decimal64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_int64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_string->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column_decimal64 =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_int64 =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_string =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());

    result_column_decimal64->deserialize_vec(data_strs, input_rows_count);
    result_column_int64->deserialize_vec(data_strs, input_rows_count);
    result_column_string->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable_decimal64->get_data_at(i),
                  result_column_decimal64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_decimal64->get_data_at(i),
                               result_column_decimal64->get_data_at(i));
        ASSERT_EQ(column_nullable_int64->get_data_at(i), result_column_int64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_int64->get_data_at(i),
                               result_column_int64->get_data_at(i));
        ASSERT_EQ(column_nullable_string->get_data_at(i), result_column_string->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_string->get_data_at(i),
                               result_column_string->get_data_at(i));
    }
}

TEST(ColumnNullableSerializationTest, multiple_columns_all_not_null) {
    const size_t input_rows_count = 4096 * 100;
    auto column_nullable_decimal64 =
            create_column_nullable<Decimal64>(input_rows_count, false, true);
    auto column_nullable_int64 = create_column_nullable<Int64>(input_rows_count, false, true);
    auto column_nullable_string = create_column_nullable<String>(input_rows_count, false, true);

    size_t max_row_byte_size = 0;
    max_row_byte_size += column_nullable_decimal64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_int64->get_max_row_byte_size();
    max_row_byte_size += column_nullable_string->get_max_row_byte_size();

    Arena arena(4096);
    auto data = arena.alloc(input_rows_count * max_row_byte_size);

    std::vector<StringRef> data_strs(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i) {
        data_strs[i] = StringRef(data + i * max_row_byte_size, 0);
    }

    column_nullable_decimal64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_int64->serialize_vec(data_strs, input_rows_count, max_row_byte_size);
    column_nullable_string->serialize_vec(data_strs, input_rows_count, max_row_byte_size);

    ColumnNullable::MutablePtr result_column_decimal64 =
            ColumnNullable::create(ColumnDecimal64::create(0, 6), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_int64 =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ColumnNullable::MutablePtr result_column_string =
            ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());

    result_column_decimal64->deserialize_vec(data_strs, input_rows_count);
    result_column_int64->deserialize_vec(data_strs, input_rows_count);
    result_column_string->deserialize_vec(data_strs, input_rows_count);

    for (size_t i = 0; i < input_rows_count; ++i) {
        ASSERT_EQ(column_nullable_decimal64->get_data_at(i),
                  result_column_decimal64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_decimal64->get_data_at(i),
                               result_column_decimal64->get_data_at(i));
        ASSERT_EQ(column_nullable_int64->get_data_at(i), result_column_int64->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_int64->get_data_at(i),
                               result_column_int64->get_data_at(i));
        ASSERT_EQ(column_nullable_string->get_data_at(i), result_column_string->get_data_at(i))
                << fmt::format("source {}\nresult {}\n", column_nullable_string->get_data_at(i),
                               result_column_string->get_data_at(i));
    }
}
