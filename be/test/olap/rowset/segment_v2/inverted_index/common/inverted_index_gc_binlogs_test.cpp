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

#include <gen_cpp/MasterService_types.h>
#include <gtest/gtest.h>

#include "olap/rowset/beta_rowset_writer.h"
#include "olap/rowset/rowset_factory.h"
#include "olap/rowset/rowset_meta_manager.h"
#include "olap/storage_engine.h"

namespace doris {

using namespace doris::vectorized;

constexpr static uint32_t MAX_PATH_LEN = 1024;
constexpr static std::string_view dest_dir = "./ut_dir/inverted_index_test";
constexpr static std::string_view tmp_dir = "./ut_dir/tmp";
static int64_t inc_id = 0;

class IndexGcBinglogsTest : public ::testing::Test {
protected:
    void SetUp() override {
        // absolute dir
        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        _curreent_dir = std::string(buffer);
        _absolute_dir = _curreent_dir + std::string(dest_dir);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_absolute_dir).ok());

        // tmp dir
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(tmp_dir).ok());
        std::vector<StorePath> paths;
        paths.emplace_back(std::string(tmp_dir), 1024000000);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        EXPECT_TRUE(tmp_file_dirs->init().ok());
        ExecEnv::GetInstance()->set_tmp_file_dir(std::move(tmp_file_dirs));

        // storage engine
        doris::EngineOptions options;
        auto engine = std::make_unique<StorageEngine>(options);
        _engine_ref = engine.get();
        _data_dir = std::make_unique<DataDir>(*_engine_ref, _absolute_dir);
        static_cast<void>(_data_dir->update_capacity());
        EXPECT_TRUE(_data_dir->init(true).ok());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        // tablet_schema
        TabletSchemaPB schema_pb;
        _schema_pb.set_keys_type(KeysType::DUP_KEYS);
        _schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

        construct_column(_schema_pb.add_column(), _schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(_schema_pb.add_column(), _schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
    }
    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        _engine_ref = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    void construct_column(ColumnPB* column_pb, TabletIndexPB* tablet_index, int64_t index_id,
                          const std::string& index_name, int32_t col_unique_id,
                          const std::string& column_type, const std::string& column_name,
                          bool parser = false) {
        column_pb->set_unique_id(col_unique_id);
        column_pb->set_name(column_name);
        column_pb->set_type(column_type);
        column_pb->set_is_key(false);
        column_pb->set_is_nullable(true);
        tablet_index->set_index_id(index_id);
        tablet_index->set_index_name(index_name);
        tablet_index->set_index_type(IndexType::INVERTED);
        tablet_index->add_col_unique_id(col_unique_id);
        if (parser) {
            auto* properties = tablet_index->mutable_properties();
            (*properties)[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_UNICODE;
        }
    }

    RowsetWriterContext rowset_writer_context() {
        RowsetWriterContext context;
        RowsetId rowset_id;
        rowset_id.init(inc_id);
        context.rowset_id = rowset_id;
        context.rowset_type = BETA_ROWSET;
        context.data_dir = _data_dir.get();
        context.rowset_state = VISIBLE;
        context.tablet_schema = _tablet_schema;
        context.tablet_path = _tablet->tablet_path();
        context.version = Version(inc_id, inc_id);
        context.max_rows_per_segment = 200;
        inc_id++;
        return context;
    }

    IndexGcBinglogsTest() = default;
    ~IndexGcBinglogsTest() override = default;

private:
    TabletSchemaSPtr _tablet_schema = nullptr;
    StorageEngine* _engine_ref = nullptr;
    std::unique_ptr<DataDir> _data_dir = nullptr;
    TabletSharedPtr _tablet = nullptr;
    std::string _absolute_dir;
    std::string _curreent_dir;
    TabletSchemaPB _schema_pb;
};

TEST_F(IndexGcBinglogsTest, gc_binlogs_test) {
    auto test = [&](InvertedIndexStorageFormatPB format) {
        TabletSchemaPB schema_pb = _schema_pb;
        _schema_pb.set_inverted_index_storage_format(format);
        _tablet_schema.reset(new TabletSchema);
        _tablet_schema->init_from_pb(schema_pb);
        TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));

        tablet_meta->set_tablet_uid(TabletUid(20, 20));
        tablet_meta.get()->_tablet_id = 200;
        _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
        EXPECT_TRUE(_tablet->init().ok());
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

        RowsetSharedPtr rowset;
        const auto& res =
                RowsetFactory::create_rowset_writer(*_engine_ref, rowset_writer_context(), false);
        EXPECT_TRUE(res.has_value()) << res.error();
        const auto& rowset_writer = res.value();

        Block block = _tablet_schema->create_block();
        auto columns = block.mutate_columns();

        vectorized::Field key = 10;
        vectorized::Field v1 = "v1";
        columns[0]->insert(key);
        columns[1]->insert(v1);

        EXPECT_TRUE(rowset_writer->add_block(&block).ok());
        EXPECT_TRUE(rowset_writer->flush().ok());
        EXPECT_TRUE(rowset_writer->build(rowset).ok());
        EXPECT_TRUE(rowset->add_to_binlog().ok());
        EXPECT_TRUE(_tablet->add_rowset(rowset).ok());
        EXPECT_TRUE(RowsetMetaManager::save(_data_dir->get_meta(), _tablet->tablet_uid(),
                                            rowset->rowset_id(),
                                            rowset->rowset_meta()->get_rowset_pb(), true)
                            .ok());
        _tablet->save_meta();
        _tablet->gc_binlogs(0);
    };
    test(InvertedIndexStorageFormatPB::V1);
    test(InvertedIndexStorageFormatPB::V2);
}

// A gc task FE made before a restore reset the partition to a lower version names a version larger
// than any version of the tablet that replaced it. It must not recycle the binlogs of the tablet.
TEST_F(IndexGcBinglogsTest, gc_binlogs_skips_version_larger_than_max_version) {
    _tablet_schema.reset(new TabletSchema);
    _tablet_schema->init_from_pb(_schema_pb);
    TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
    tablet_meta->set_tablet_uid(TabletUid(30, 30));
    tablet_meta.get()->_tablet_id = 300;
    _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
    EXPECT_TRUE(_tablet->init().ok());
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

    RowsetSharedPtr rowset;
    const auto& res =
            RowsetFactory::create_rowset_writer(*_engine_ref, rowset_writer_context(), false);
    EXPECT_TRUE(res.has_value()) << res.error();
    const auto& rowset_writer = res.value();
    Block block = _tablet_schema->create_block();
    auto columns = block.mutate_columns();
    vectorized::Field key = 10;
    vectorized::Field v1 = "v1";
    columns[0]->insert(key);
    columns[1]->insert(v1);
    EXPECT_TRUE(rowset_writer->add_block(&block).ok());
    EXPECT_TRUE(rowset_writer->flush().ok());
    EXPECT_TRUE(rowset_writer->build(rowset).ok());
    EXPECT_TRUE(rowset->add_to_binlog().ok());
    EXPECT_TRUE(_tablet->add_rowset(rowset).ok());
    EXPECT_TRUE(RowsetMetaManager::save(_data_dir->get_meta(), _tablet->tablet_uid(),
                                        rowset->rowset_id(), rowset->rowset_meta()->get_rowset_pb(),
                                        true)
                        .ok());
    _tablet->save_meta();

    const int64_t version = rowset->end_version();
    ASSERT_EQ(version, _tablet->max_version().second);
    auto binlog_num = [&]() {
        RowsetBinlogMetasPB metas_pb;
        EXPECT_TRUE(_tablet->get_rowset_binlog_metas(Version(0, version), &metas_pb).ok());
        return metas_pb.rowset_binlog_metas_size();
    };
    ASSERT_EQ(1, binlog_num());

    // a version larger than the max version of the tablet is skipped
    _tablet->gc_binlogs(version + 100);
    EXPECT_EQ(1, binlog_num());

    // the max version of the tablet is recycled
    _tablet->gc_binlogs(version);
    EXPECT_EQ(0, binlog_num());
}

// Regression test for the same-version race window: a delayed GC_BINLOG task built before an
// in-place overwrite restore (e.g., A <= v4 with restore_epoch=0) arrives after A was restored
// to v3 (tablet restore_epoch=5000) and written once to a new v4 (max_version == 4).
// Even though 4 > 4 is false, BE must skip the stale task based on restore_epoch so the new v4
// binlog metadata and files remain intact and readable; a task with restore_epoch=5000 recycles it.
TEST_F(IndexGcBinglogsTest, gc_binlogs_skips_stale_restore_epoch_even_at_same_version) {
    _tablet_schema.reset(new TabletSchema);
    _tablet_schema->init_from_pb(_schema_pb);
    TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
    tablet_meta->set_tablet_uid(TabletUid(40, 40));
    tablet_meta.get()->_tablet_id = 400;
    tablet_meta->set_restore_epoch(5000);
    _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
    EXPECT_TRUE(_tablet->init().ok());
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

    auto write_version = [&](int64_t ver) {
        RowsetWriterContext context = rowset_writer_context();
        context.version = Version(ver, ver);
        RowsetSharedPtr rowset;
        const auto& res = RowsetFactory::create_rowset_writer(*_engine_ref, context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        const auto& rowset_writer = res.value();
        Block block = _tablet_schema->create_block();
        auto columns = block.mutate_columns();
        vectorized::Field key = static_cast<int32_t>(ver);
        vectorized::Field v1 = "v" + std::to_string(ver);
        columns[0]->insert(key);
        columns[1]->insert(v1);
        EXPECT_TRUE(rowset_writer->add_block(&block).ok());
        EXPECT_TRUE(rowset_writer->flush().ok());
        EXPECT_TRUE(rowset_writer->build(rowset).ok());
        EXPECT_TRUE(rowset->add_to_binlog().ok());
        EXPECT_TRUE(_tablet->add_rowset(rowset).ok());
        EXPECT_TRUE(RowsetMetaManager::save(_data_dir->get_meta(), _tablet->tablet_uid(),
                                            rowset->rowset_id(),
                                            rowset->rowset_meta()->get_rowset_pb(), true)
                            .ok());
        return rowset;
    };

    // Simulate post-restore state: restored up to v3, then written once to a new v4.
    write_version(3);
    RowsetSharedPtr new_v4 = write_version(4);
    _tablet->save_meta();
    ASSERT_EQ(4, _tablet->max_version().second);

    auto binlog_v4_readable = [&]() {
        RowsetBinlogMetasPB metas_pb;
        if (!_tablet->get_rowset_binlog_metas(Version(4, 4), &metas_pb).ok() ||
            metas_pb.rowset_binlog_metas_size() != 1) {
            return false;
        }
        bool seg_exists = false;
        auto seg_path = _tablet->get_segment_filepath(new_v4->rowset_id().to_string(),
                                                      static_cast<int64_t>(0));
        return io::global_local_filesystem()->exists(seg_path, &seg_exists).ok() && seg_exists;
    };
    ASSERT_TRUE(binlog_v4_readable());

    // Delayed GC task from before the restore (restore_epoch=0, version=4 == max_version): must skip.
    _tablet->gc_binlogs(4, 0);
    EXPECT_TRUE(binlog_v4_readable());

    // Delayed GC task from an earlier restore epoch (4999 < 5000): must also skip.
    _tablet->gc_binlogs(4, 4999);
    EXPECT_TRUE(binlog_v4_readable());

    // Current restore epoch (5000 == 5000): recycles new v4 normally.
    _tablet->gc_binlogs(4, 5000);
    EXPECT_FALSE(binlog_v4_readable());
}

// Rolling upgrade / FE downgrade compatibility: when an older FE sends GC_BINLOG without
// restore_epoch (nullopt), BE skips the epoch check and falls back to the max_version guard so
// normal GC is never stuck after an FE downgrade.
TEST_F(IndexGcBinglogsTest, gc_binlogs_older_fe_without_restore_epoch_keeps_compatibility) {
    _tablet_schema.reset(new TabletSchema);
    _tablet_schema->init_from_pb(_schema_pb);
    TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
    tablet_meta->set_tablet_uid(TabletUid(50, 50));
    tablet_meta.get()->_tablet_id = 500;
    tablet_meta->set_restore_epoch(5000);
    _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
    EXPECT_TRUE(_tablet->init().ok());
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

    RowsetWriterContext context = rowset_writer_context();
    context.version = Version(4, 4);
    RowsetSharedPtr rowset;
    const auto& res = RowsetFactory::create_rowset_writer(*_engine_ref, context, false);
    EXPECT_TRUE(res.has_value()) << res.error();
    const auto& rowset_writer = res.value();
    Block block = _tablet_schema->create_block();
    auto columns = block.mutate_columns();
    vectorized::Field key = 4;
    vectorized::Field v1 = "v4";
    columns[0]->insert(key);
    columns[1]->insert(v1);
    EXPECT_TRUE(rowset_writer->add_block(&block).ok());
    EXPECT_TRUE(rowset_writer->flush().ok());
    EXPECT_TRUE(rowset_writer->build(rowset).ok());
    EXPECT_TRUE(rowset->add_to_binlog().ok());
    EXPECT_TRUE(_tablet->add_rowset(rowset).ok());
    EXPECT_TRUE(RowsetMetaManager::save(_data_dir->get_meta(), _tablet->tablet_uid(),
                                        rowset->rowset_id(), rowset->rowset_meta()->get_rowset_pb(),
                                        true)
                        .ok());
    _tablet->save_meta();

    auto binlog_num = [&]() {
        RowsetBinlogMetasPB metas_pb;
        EXPECT_TRUE(_tablet->get_rowset_binlog_metas(Version(0, 4), &metas_pb).ok());
        return metas_pb.rowset_binlog_metas_size();
    };
    ASSERT_EQ(1, binlog_num());

    // Older FE (nullopt) with version > max_version is still skipped.
    _tablet->gc_binlogs(10, std::nullopt);
    EXPECT_EQ(1, binlog_num());

    // Older FE (nullopt) with version <= max_version proceeds despite tablet restore_epoch=5000.
    _tablet->gc_binlogs(4, std::nullopt);
    EXPECT_EQ(0, binlog_num());
}

TEST_F(IndexGcBinglogsTest, tablet_meta_restore_epoch_pb_roundtrip) {
    _tablet_schema.reset(new TabletSchema);
    _tablet_schema->init_from_pb(_schema_pb);
    TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
    tablet_meta->set_tablet_uid(TabletUid(60, 60));
    tablet_meta.get()->_tablet_id = 600;
    _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
    EXPECT_TRUE(_tablet->init().ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

    // Default epoch 0 is omitted from TabletMetaPB.
    TabletMetaPB pb_zero;
    tablet_meta->to_meta_pb(&pb_zero);
    EXPECT_FALSE(pb_zero.has_restore_epoch());

    // Non-zero restore_epoch is persisted and restored across PB roundtrip and copy.
    tablet_meta->set_restore_epoch(5000);
    TabletMetaPB pb_set;
    tablet_meta->to_meta_pb(&pb_set);
    EXPECT_TRUE(pb_set.has_restore_epoch());
    EXPECT_EQ(5000, pb_set.restore_epoch());

    TabletMeta restored;
    restored.init_from_pb(pb_set);
    EXPECT_EQ(5000, restored.restore_epoch());
    EXPECT_EQ(*tablet_meta, restored);

    TabletMeta copied(restored);
    EXPECT_EQ(5000, copied.restore_epoch());
    EXPECT_EQ(restored, copied);

    copied.set_restore_epoch(6000);
    EXPECT_NE(restored, copied);
}

TEST_F(IndexGcBinglogsTest, tablet_report_info_reports_nonzero_restore_epoch) {
    _tablet_schema.reset(new TabletSchema);
    _tablet_schema->init_from_pb(_schema_pb);
    TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
    tablet_meta->set_tablet_uid(TabletUid(70, 70));
    tablet_meta.get()->_tablet_id = 700;
    _tablet.reset(new Tablet(*_engine_ref, tablet_meta, _data_dir.get()));
    EXPECT_TRUE(_tablet->init().ok());
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());

    TTabletInfo info_zero;
    _tablet->build_tablet_report_info(&info_zero, false, false);
    EXPECT_FALSE(info_zero.__isset.restore_epoch);

    {
        std::lock_guard<std::shared_mutex> wrlock(_tablet->get_header_lock());
        _tablet->tablet_meta()->set_restore_epoch(5000);
    }
    TTabletInfo info_set;
    _tablet->build_tablet_report_info(&info_set, false, false);
    EXPECT_TRUE(info_set.__isset.restore_epoch);
    EXPECT_EQ(5000, info_set.restore_epoch);
}

} // namespace doris
