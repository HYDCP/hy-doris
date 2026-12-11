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
#include "olap/rowset/beta_rowset.h"

#include <aws/core/auth/AWSAuthSigner.h>
#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/client/ClientConfiguration.h>
#include <aws/core/utils/Outcome.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/S3Errors.h>
#include <aws/s3/model/GetObjectResult.h>
#include <aws/s3/model/HeadObjectResult.h>
#include <fmt/format.h>
#include <gen_cpp/olap_common.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <stdint.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "gen_cpp/olap_file.pb.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/s3_file_system.h"
#include "io/fs/s3_obj_storage_client.h"
#include "json2pb/json_to_pb.h"
#include "olap/data_dir.h"
#include "olap/olap_common.h"
#include "olap/options.h"
#include "olap/rowset/rowset.h"
#include "olap/rowset/rowset_meta.h"
#include "olap/rowset/rowset_reader.h"
#include "olap/rowset/rowset_writer_context.h"
#include "olap/rowset/segment_v2/segment.h"
#include "olap/storage_engine.h"
#include "olap/storage_policy.h"
#include "olap/tablet_schema.h"
#include "runtime/exec_env.h"
#include "util/s3_util.h"
#include "util/slice.h"

namespace Aws {
namespace S3 {
namespace Model {
class GetObjectRequest;
class HeadObjectRequest;
} // namespace Model
} // namespace S3
} // namespace Aws
namespace doris {
struct RowsetReaderContext;
} // namespace doris

using std::string;

namespace doris {
using namespace ErrorCode;

static const uint32_t MAX_PATH_LEN = 1024;
static const std::string kTestDir = "./data_test/data/beta_rowset_test";

class BetaRowsetTest : public testing::Test {
public:
    static void SetUpTestSuite() {
        config::tablet_map_shard_size = 1;
        config::txn_map_shard_size = 1;
        config::txn_shard_size = 1;

        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        config::storage_root_path = std::string(buffer) + "/data_test";

        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

        EXPECT_TRUE(io::global_local_filesystem()->create_directory(kTestDir).ok());
    }

protected:
    OlapReaderStatistics _stats;

    // (k1 int, k2 varchar(20), k3 int) duplicated key (k1, k2)
    void create_tablet_schema(TabletSchemaSPtr tablet_schema) {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(DUP_KEYS);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("k1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(true);
        column_1->set_is_bf_column(false);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("k2");
        column_2->set_type(
                "INT"); // TODO change to varchar(20) when dict encoding for string is supported
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_nullable(true);
        column_2->set_is_key(true);
        column_2->set_is_nullable(true);
        column_2->set_is_bf_column(false);

        ColumnPB* column_3 = tablet_schema_pb.add_column();
        column_3->set_unique_id(3);
        column_3->set_name("v1");
        column_3->set_type("INT");
        column_3->set_length(4);
        column_3->set_is_key(false);
        column_3->set_is_nullable(false);
        column_3->set_is_bf_column(false);
        column_3->set_aggregation("SUM");

        tablet_schema->init_from_pb(tablet_schema_pb);
    }

    void create_rowset_writer_context(TabletSchemaSPtr tablet_schema,
                                      RowsetWriterContext* rowset_writer_context) {
        RowsetId rowset_id;
        rowset_id.init(10000);
        rowset_writer_context->rowset_id = rowset_id;
        rowset_writer_context->tablet_id = 12345;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_type = BETA_ROWSET;
        rowset_writer_context->tablet_path = kTestDir;
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 10;
        rowset_writer_context->version.second = 10;
    }

    void create_and_init_rowset_reader(Rowset* rowset, RowsetReaderContext& context,
                                       RowsetReaderSharedPtr* result) {
        auto s = rowset->create_reader(result);
        EXPECT_EQ(Status::OK(), s);
        EXPECT_TRUE(*result != nullptr);

        s = (*result)->init(&context);
        EXPECT_EQ(Status::OK(), s);
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end) {
        std::string json_rowset_meta = R"({
            "rowset_id": 540085,
            "tablet_id": 15674,
            "partition_id": 10000,
            "txn_id": 4045,
            "tablet_schema_hash": 567997588,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 3929,
            "total_disk_size": 84699,
            "data_disk_size": 84464,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670
        })";

        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
    }

    void construct_column(ColumnPB* column_pb, TabletIndexPB* tablet_index, int64_t index_id,
                          const std::string& index_name, int32_t col_unique_id,
                          const std::string& column_type, const std::string& column_name,
                          const std::map<std::string, std::string>& properties =
                                  std::map<std::string, std::string>(),
                          bool is_key = false) {
        column_pb->set_unique_id(col_unique_id);
        column_pb->set_name(column_name);
        column_pb->set_type(column_type);
        column_pb->set_is_key(is_key);
        column_pb->set_is_nullable(true);
        tablet_index->set_index_id(index_id);
        tablet_index->set_index_name(index_name);
        tablet_index->set_index_type(IndexType::INVERTED);
        tablet_index->add_col_unique_id(col_unique_id);
        if (!properties.empty()) {
            auto* pros = tablet_index->mutable_properties();
            for (const auto& [key, value] : properties) {
                (*pros)[key] = value;
            }
        }
    }

    // (key int, v1 string), the inverted index 10000 on key and 10001 on v1
    TabletSchemaSPtr create_index_schema(InvertedIndexStorageFormatPB format) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
        schema_pb.set_inverted_index_storage_format(format);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        return tablet_schema;
    }

private:
    std::unique_ptr<DataDir> _data_dir;
};

class S3ClientMock : public Aws::S3::S3Client {
    S3ClientMock() {}
    S3ClientMock(const Aws::Auth::AWSCredentials& credentials,
                 const Aws::Client::ClientConfiguration& clientConfiguration,
                 Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy signPayloads,
                 bool use_virtual_addressing)
            : Aws::S3::S3Client(credentials, clientConfiguration, signPayloads,
                                use_virtual_addressing) {}

    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.success = false;
        return response;
    }

    Aws::S3::Model::GetObjectOutcome GetObject(
            const Aws::S3::Model::GetObjectRequest& request) const override {
        Aws::S3::Model::GetObjectOutcome response;
        response.success = false;
        return response;
    }
};

class S3ClientMockGetError : public S3ClientMock {
    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.GetResult().SetContentLength(20);
        response.success = true;
        return response;
    }
};

class S3ClientMockGetErrorData : public S3ClientMock {
    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.GetResult().SetContentLength(20);
        response.success = true;
        return response;
    }

    Aws::S3::Model::GetObjectOutcome GetObject(
            const Aws::S3::Model::GetObjectRequest& request) const override {
        Aws::S3::Model::GetObjectOutcome response;
        response.GetResult().SetContentLength(4);
        response.success = true;
        return response;
    }
};

TEST_F(BetaRowsetTest, ReadTest) {
    RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();
    BetaRowset rowset(nullptr, rowset_meta, "");
    S3Conf s3_conf {.bucket = "bucket",
                    .prefix = "prefix",
                    .client_conf = {
                            .endpoint = "endpoint",
                            .region = "region",
                            .ak = "ak",
                            .sk = "sk",
                            .token = "",
                            .bucket = "",
                    }};
    std::string resource_id = "10000";
    auto res = io::S3FileSystem::create(std::move(s3_conf), io::FileSystem::TMP_FS_ID);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto fs = res.value();
    StorageResource storage_resource(fs);
    auto& client = fs->client_holder()->_client;
    // failed to head object
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        std::shared_ptr<Aws::S3::S3Client> s3_client = std::make_shared<S3ClientMock>(
                aws_cred, aws_config, Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
                true);

        client.reset(new io::S3ObjStorageClient(std::move(s3_client)));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }

    // failed to get object
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        client.reset(new io::S3ObjStorageClient(
                std::make_shared<Aws::S3::S3Client>(S3ClientMockGetError())));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }

    // get error data
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        client.reset(new io::S3ObjStorageClient(
                std::make_shared<Aws::S3::S3Client>(S3ClientMockGetErrorData())));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }
}

TEST_F(BetaRowsetTest, AddToBinlogTest) {
    RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();
    BetaRowset rowset(nullptr, rowset_meta, "");
    std::string resource_id = "10000";
    Status s = rowset.add_to_binlog();
    ASSERT_TRUE(s.ok()) << "first add_to_binlog(): " << s;
    s = rowset.add_to_binlog();
    ASSERT_TRUE(s.ok()) << "second add_to_binlog(): " << s;
}

TEST_F(BetaRowsetTest, GetIndexFileNames) {
    // v1
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V1);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        auto rowset_meta = std::make_shared<RowsetMeta>();
        init_rs_meta(rowset_meta, 1, 1);
        rowset_meta->set_num_segments(2);

        BetaRowset rowset(tablet_schema, rowset_meta, "");
        auto file_names = rowset.get_index_file_names();
        ASSERT_EQ(file_names[0], "540085_0_10000.idx");
        ASSERT_EQ(file_names[1], "540085_0_10001.idx");
        ASSERT_EQ(file_names[2], "540085_1_10000.idx");
        ASSERT_EQ(file_names[3], "540085_1_10001.idx");
    }

    // v2
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        auto rowset_meta = std::make_shared<RowsetMeta>();
        init_rs_meta(rowset_meta, 1, 1);
        rowset_meta->set_num_segments(2);

        BetaRowset rowset(tablet_schema, rowset_meta, "");
        auto file_names = rowset.get_index_file_names();
        ASSERT_EQ(file_names[0], "540085_0.idx");
        ASSERT_EQ(file_names[1], "540085_1.idx");
    }
}

static void write_test_file(const std::string& path, const std::string& content) {
    io::FileWriterPtr writer;
    ASSERT_TRUE(io::global_local_filesystem()->create_file(path, &writer).ok());
    ASSERT_TRUE(writer->append(Slice(content)).ok());
    ASSERT_TRUE(writer->close().ok());
}

static std::string test_file_md5(const std::string& path) {
    std::string md5;
    EXPECT_TRUE(io::global_local_filesystem()->md5sum(path, &md5).ok()) << path;
    return md5;
}

// the sorted names of the files of a directory
static std::vector<std::string> test_dir_files(const std::string& dir) {
    std::vector<io::FileInfo> files;
    bool exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->list(dir, true, &files, &exists).ok()) << dir;
    EXPECT_TRUE(exists) << dir;
    std::vector<std::string> names;
    for (const auto& file : files) {
        names.push_back(file.file_name);
    }
    std::sort(names.begin(), names.end());
    return names;
}

// a new empty directory
static std::string make_test_dir(const std::string& path) {
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(path).ok()) << path;
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(path).ok()) << path;
    return path;
}

// A segment has no file of the V1 index which has nothing to index in the segment: link_files_to
// skips the file, copy_files_to has to do the same and make the same rowset.
TEST_F(BetaRowsetTest, CopyFilesToSkipsMissingV1IndexFiles) {
    const std::string src_dir = make_test_dir(kTestDir + "/copy_files_v1/src");
    const std::string link_dir = make_test_dir(kTestDir + "/copy_files_v1/link");
    const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_v1/copy");

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);
    BetaRowset rowset(create_index_schema(InvertedIndexStorageFormatPB::V1), rowset_meta, src_dir);

    // segment 0 has the files of both indexes, segment 1 of the index 10001, segment 2 of none
    for (int seg = 0; seg < 3; ++seg) {
        write_test_file(fmt::format("{}/540085_{}.dat", src_dir, seg),
                        fmt::format("segment {}", seg));
    }
    write_test_file(src_dir + "/540085_0_10000.idx", "index 0 10000");
    write_test_file(src_dir + "/540085_0_10001.idx", "index 0 10001");
    write_test_file(src_dir + "/540085_1_10001.idx", "index 1 10001");

    RowsetId new_rowset_id;
    new_rowset_id.init(540086);
    Status st = rowset.link_files_to(link_dir, new_rowset_id);
    ASSERT_TRUE(st.ok()) << st;
    st = rowset.copy_files_to(copy_dir, new_rowset_id);
    ASSERT_TRUE(st.ok()) << st;

    const std::vector<std::string> expected = {"540086_0.dat",       "540086_0_10000.idx",
                                               "540086_0_10001.idx", "540086_1.dat",
                                               "540086_1_10001.idx", "540086_2.dat"};
    EXPECT_EQ(expected, test_dir_files(link_dir));
    EXPECT_EQ(expected, test_dir_files(copy_dir));
    for (const auto& name : expected) {
        EXPECT_EQ(test_file_md5(link_dir + "/" + name), test_file_md5(copy_dir + "/" + name))
                << name;
    }
}

// The V2 index file of every segment is copied, as a file of its own and not as a link.
TEST_F(BetaRowsetTest, CopyFilesToCopiesV2IndexFiles) {
    const std::string src_dir = make_test_dir(kTestDir + "/copy_files_v2/src");
    const std::string link_dir = make_test_dir(kTestDir + "/copy_files_v2/link");
    const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_v2/copy");

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(2);
    BetaRowset rowset(create_index_schema(InvertedIndexStorageFormatPB::V2), rowset_meta, src_dir);

    for (int seg = 0; seg < 2; ++seg) {
        write_test_file(fmt::format("{}/540085_{}.dat", src_dir, seg),
                        fmt::format("segment {}", seg));
        write_test_file(fmt::format("{}/540085_{}.idx", src_dir, seg),
                        fmt::format("index {}", seg));
    }

    RowsetId new_rowset_id;
    new_rowset_id.init(540086);
    Status st = rowset.link_files_to(link_dir, new_rowset_id);
    ASSERT_TRUE(st.ok()) << st;
    st = rowset.copy_files_to(copy_dir, new_rowset_id);
    ASSERT_TRUE(st.ok()) << st;

    const std::vector<std::string> expected = {"540086_0.dat", "540086_0.idx", "540086_1.dat",
                                               "540086_1.idx"};
    EXPECT_EQ(expected, test_dir_files(link_dir));
    EXPECT_EQ(expected, test_dir_files(copy_dir));
    for (const auto& name : expected) {
        EXPECT_EQ(test_file_md5(link_dir + "/" + name), test_file_md5(copy_dir + "/" + name))
                << name;
        EXPECT_EQ(1U, std::filesystem::hard_link_count(copy_dir + "/" + name)) << name;
    }
}

// The V2 index file of a segment has to be there for link_files_to, and for copy_files_to as well.
// Neither leaves a file of the segments before it.
TEST_F(BetaRowsetTest, CopyFilesToFailsLikeLinkOnMissingV2IndexFile) {
    const std::string src_dir = make_test_dir(kTestDir + "/copy_files_v2_missing/src");
    const std::string link_dir = make_test_dir(kTestDir + "/copy_files_v2_missing/link");
    const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_v2_missing/copy");

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(2);
    BetaRowset rowset(create_index_schema(InvertedIndexStorageFormatPB::V2), rowset_meta, src_dir);

    write_test_file(src_dir + "/540085_0.dat", "segment 0");
    write_test_file(src_dir + "/540085_0.idx", "index 0");
    write_test_file(src_dir + "/540085_1.dat", "segment 1");

    RowsetId new_rowset_id;
    new_rowset_id.init(540086);
    EXPECT_FALSE(rowset.link_files_to(link_dir, new_rowset_id).ok());
    Status st = rowset.copy_files_to(copy_dir, new_rowset_id);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<NOT_FOUND>()) << st;
    EXPECT_TRUE(test_dir_files(link_dir).empty());
    EXPECT_TRUE(test_dir_files(copy_dir).empty());
    EXPECT_EQ(3U, test_dir_files(src_dir).size());
}

// What a failed copy_files_to has copied is removed, and nothing else: the files which are in the
// directory already stay.
TEST_F(BetaRowsetTest, CopyFilesToRemovesTheCopiedFilesOnFailure) {
    const std::string src_dir = make_test_dir(kTestDir + "/copy_files_failure/src");

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);
    BetaRowset rowset(create_index_schema(InvertedIndexStorageFormatPB::V1), rowset_meta, src_dir);
    RowsetId new_rowset_id;
    new_rowset_id.init(540086);

    // the data file of segment 2 is lost
    write_test_file(src_dir + "/540085_0.dat", "segment 0");
    write_test_file(src_dir + "/540085_0_10000.idx", "index 0 10000");
    write_test_file(src_dir + "/540085_0_10001.idx", "index 0 10001");
    write_test_file(src_dir + "/540085_1.dat", "segment 1");
    write_test_file(src_dir + "/540085_1_10000.idx", "index 1 10000");
    {
        const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_failure/lost");
        write_test_file(copy_dir + "/other.txt", "other");
        Status st = rowset.copy_files_to(copy_dir, new_rowset_id);
        ASSERT_FALSE(st.ok());
        EXPECT_TRUE(st.is<NOT_FOUND>()) << st;
        EXPECT_EQ(std::vector<std::string> {"other.txt"}, test_dir_files(copy_dir));
    }

    write_test_file(src_dir + "/540085_2.dat", "segment 2");
    // a file of the destination which the rowset would be copied to: segment 1, and an index file
    for (const std::string& existing : {"540086_1.dat", "540086_0_10001.idx"}) {
        const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_failure/exists");
        write_test_file(copy_dir + "/" + existing, "somebody else's");
        const std::string md5 = test_file_md5(copy_dir + "/" + existing);
        Status st = rowset.copy_files_to(copy_dir, new_rowset_id);
        ASSERT_FALSE(st.ok()) << existing;
        EXPECT_TRUE(st.is<FILE_ALREADY_EXIST>()) << existing << " " << st;
        EXPECT_EQ(std::vector<std::string> {existing}, test_dir_files(copy_dir)) << existing;
        EXPECT_EQ(md5, test_file_md5(copy_dir + "/" + existing)) << existing;
    }

    // all of the files are there now: the same rowset is copied
    const std::string copy_dir = make_test_dir(kTestDir + "/copy_files_failure/complete");
    Status st = rowset.copy_files_to(copy_dir, new_rowset_id);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ((std::vector<std::string> {"540086_0.dat", "540086_0_10000.idx", "540086_0_10001.idx",
                                         "540086_1.dat", "540086_1_10000.idx", "540086_2.dat"}),
              test_dir_files(copy_dir));
}

} // namespace doris
