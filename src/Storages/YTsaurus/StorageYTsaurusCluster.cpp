#include "config.h"

#if USE_YTSAURUS

#include <Storages/YTsaurus/StorageYTsaurusCluster.h>

#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Core/YTsaurus/YTsaurusQueries.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/Sources/YTsaurusSource.h>
#include <Storages/YTsaurus/ReadFromYTsaurusStep.h>
#include <Storages/YTsaurus/YTsaurusClusterTask.h>
#include <Storages/extractTableFunctionFromSelectQuery.h>

#include <fmt/ranges.h>

#include <deque>
#include <mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
}

namespace YTsaurusSetting
{
    extern const YTsaurusSettingsBool check_table_schema;
    extern const YTsaurusSettingsBool encode_utf8;
    extern const YTsaurusSettingsBool enable_heavy_proxy_redirection;
    extern const YTsaurusSettingsUInt64 max_streams;
    extern const YTsaurusSettingsUInt64 cluster_data_weight_per_partition;
    extern const YTsaurusSettingsUInt64 cluster_max_partition_count;
    extern const YTsaurusSettingsBool cluster_partition_tables;
}

StorageYTsaurusCluster::StorageYTsaurusCluster(
    const String & cluster_name_,
    const StorageID & table_id_,
    YTsaurusStorageConfiguration configuration_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_)
    : IStorageCluster(cluster_name_, table_id_, getLogger("StorageYTsaurusCluster (" + table_id_.getFullTableName() + ")"))
    , cypress_path(std::move(configuration_.cypress_path))
    , settings(configuration_.settings)
    , connection_info{
        .http_proxy_urls = std::move(configuration_.http_proxy_urls),
        .oauth_token = std::move(configuration_.oauth_token),
        .encode_utf8 = settings[YTsaurusSetting::encode_utf8],
        .enable_heavy_proxy_redirection = settings[YTsaurusSetting::enable_heavy_proxy_redirection],
    }
    , log(getLogger("StorageYTsaurusCluster"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    setInMemoryMetadata(storage_metadata);
}

void StorageYTsaurusCluster::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    read_column_names = column_names;
    IStorageCluster::read(query_plan, column_names, storage_snapshot, query_info, context, processed_stage, max_block_size, num_streams);
}

void StorageYTsaurusCluster::updateQueryToSendIfNeeded(
    ASTPtr & query,
    const StorageSnapshotPtr & /*storage_snapshot*/,
    const ContextPtr & /*context*/,
    const String & target_cluster_name,
    bool /*add_structure_and_format*/)
{
    /// The structure is a mandatory argument of `ytsaurusCluster`, so the nodes get it as it is.
    auto * table_function = extractTableFunctionFromSelectQuery(query);
    if (!table_function || !table_function->arguments || table_function->arguments->children.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected SELECT query from table function ytsaurusCluster, got '{}'", query->formatForErrorMessage());

    /// The nodes that run the query must know the cluster name, so it is the one of the cluster that runs it.
    if (!target_cluster_name.empty())
        table_function->arguments->children.front() = make_intrusive<ASTLiteral>(target_cluster_name);
}

namespace
{

/// The read tasks of one query. They are made on the first request of a node, not when the query is planned, so that
/// `EXPLAIN` does not lock the table.
struct YTsaurusClusterTasks
{
    std::mutex mutex;
    bool prepared = false;
    std::exception_ptr error;
    std::deque<String> tasks;
    /// Holds the transaction that the nodes read under; it is committed when the query is done and this is destroyed.
    YTsaurusTableLockPtr table_lock;
};

}

RemoteQueryExecutor::Extension StorageYTsaurusCluster::getTaskIteratorExtension(
    const ActionsDAG::Node * /*predicate*/,
    const ActionsDAG * filter_actions_dag,
    const ContextPtr & context,
    ClusterPtr cluster,
    StorageMetadataPtr storage_metadata_snapshot) const
{
    auto state = std::make_shared<YTsaurusClusterTasks>();
    /// The filter belongs to the query plan, which can be gone when the tasks are made, so it is copied.
    std::shared_ptr<const ActionsDAG> filter = filter_actions_dag ? std::make_shared<const ActionsDAG>(filter_actions_dag->clone()) : nullptr;

    /// Every task costs its stream a `read_table`, and with it the master requests for the table metadata (on a loaded
    /// cluster about 100 ms), so by default there is one task per reading stream of the cluster: the shards times the
    /// streams of a node (see `ReadFromYTsaurusStep::initializeDistributedPipeline`).
    const UInt64 cluster_streams = (cluster ? std::max<size_t>(1, cluster->getShardCount()) : 1)
        * std::max<UInt64>(1, std::min<UInt64>(settings[YTsaurusSetting::max_streams], context->getSettingsRef()[Setting::max_threads]));
    const UInt64 max_tasks = settings[YTsaurusSetting::cluster_max_partition_count] ? settings[YTsaurusSetting::cluster_max_partition_count] : cluster_streams;

    auto prepare_tasks = [state, filter, context, max_tasks, columns = storage_metadata_snapshot->getColumns(), column_names = read_column_names,
                    connection = connection_info, path = cypress_path, table_settings = settings, logger = log]()
    {
        YTsaurusClientPtr client = std::make_shared<YTsaurusClient>(context, connection);
        YTsaurusResolvedTable table = YTsaurusSourceFactory::resolveTable(client, path, table_settings);
        if (table.attributes.type != YTsaurusNodeType::STATIC_TABLE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ytsaurusCluster reads only static tables, and {} is not one", path);

        if (table_settings[YTsaurusSetting::check_table_schema])
        {
            auto sample_block = std::make_shared<Block>();
            for (const String & name : column_names)
            {
                NameAndTypePair column = columns.getPhysical(name);
                sample_block->insert({column.type, column.name});
            }
            String reason;
            if (!YTsaurusClient::checkSchemaCompatibility(table.attributes, sample_block, reason, /*allow_nullable=*/ false))
                throw Exception(ErrorCodes::INCORRECT_DATA, "ClickHouse table schema doesn't match with yt table. Reason: {}", reason);
        }

        std::optional<YTsaurusKeyRanges> key_ranges;
        if (filter)
            key_ranges = tryBuildYTsaurusStaticKeyRanges(*filter, columns, context, YTsaurusClient::getSortedKeyColumnNames(table.attributes));
        const YTsaurusKeyRanges * key_ranges_ptr = key_ranges ? &*key_ranges : nullptr;
        const String transaction_id = table.table_lock ? table.table_lock->getTransactionId() : String{};
        const UInt64 weight_per_task = table_settings[YTsaurusSetting::cluster_data_weight_per_partition];

        Strings ranges_attributes;
        String split;
        if (table_settings[YTsaurusSetting::cluster_partition_tables])
        {
            Strings attributes;
            if (String columns_attribute = buildYTsaurusColumnsAttribute(column_names); !columns_attribute.empty())
                attributes.push_back(std::move(columns_attribute));
            if (String key_ranges_attribute = buildYTsaurusRangesAttribute(key_ranges_ptr); !key_ranges_attribute.empty())
                attributes.push_back(std::move(key_ranges_attribute));
            String rich_path = ysonQuote(table.cypress_path);
            if (!attributes.empty())
                rich_path = fmt::format("<{}>{}", fmt::join(attributes, ";"), rich_path);

            std::vector<YTsaurusClient::TablePartition> partitions = client->partitionTable(rich_path, weight_per_task, max_tasks, transaction_id);
            UInt64 data_weight = 0;
            UInt64 rows = 0;
            for (YTsaurusClient::TablePartition & partition : partitions)
            {
                data_weight += partition.data_weight;
                rows += partition.row_count;
                ranges_attributes.push_back(std::move(partition.ranges_attribute));
            }
            split = fmt::format("by partition_tables ({} rows, {} bytes of data weight), path {}", rows, data_weight, rich_path);
        }
        else
        {
            /// By rows, within the key ranges if there are any: no request to YTsaurus is needed. Single keys are one task.
            const UInt64 row_count = table.attributes.row_count;
            UInt64 tasks = 1;
            if (!key_ranges || !key_ranges->points)
            {
                tasks = max_tasks;
                if (weight_per_task)
                    tasks = std::min(tasks, (table.attributes.data_weight + weight_per_task - 1) / weight_per_task);
                tasks = std::max<UInt64>(1, std::min(tasks, row_count));
            }
            /// A key range bounded on both sides is split by the key instead: a narrow one is in the rows of few tasks.
            std::vector<YTsaurusKeyRanges::Range> key_parts;
            if (tasks > 1 && key_ranges && key_ranges->split_by_key)
                key_parts = key_ranges->split_by_key(tasks);
            if (!key_parts.empty())
            {
                for (const YTsaurusKeyRanges::Range & key_part : key_parts)
                {
                    YTsaurusKeyRanges part;
                    part.ranges.push_back(key_part);
                    ranges_attributes.push_back(buildYTsaurusRangesAttribute(&part));
                }
            }
            else
            {
                const UInt64 rows_per_task = row_count / tasks;
                for (UInt64 i = 0; i < tasks; ++i)
                {
                    /// The last task reads to the end, so that the rows appended after the attributes were read are not lost.
                    ranges_attributes.push_back(tasks == 1
                        ? buildYTsaurusRangesAttribute(key_ranges_ptr)
                        : buildYTsaurusRangesAttribute(
                            key_ranges_ptr, i * rows_per_task, i + 1 == tasks ? std::nullopt : std::optional<UInt64>((i + 1) * rows_per_task)));
                }
            }
            split = fmt::format("by {} ({} rows, {} bytes of data weight of the table), key ranges {}",
                key_parts.empty() ? "rows" : "key", row_count, table.attributes.data_weight,
                key_ranges ? buildYTsaurusRangesAttribute(key_ranges_ptr) : "none");
        }

        for (String & ranges_attribute : ranges_attributes)
            state->tasks.push_back(YTsaurusClusterTask{
                .path = table.cypress_path,
                .ranges_attribute = std::move(ranges_attribute),
                .transaction_id = transaction_id,
            }.serialize());
        state->table_lock = table.table_lock;

        LOG_DEBUG(logger, "Will read static table {} on the cluster in {} tasks split {}", path, state->tasks.size(), split);
    };

    auto next_task = [state, prepare = std::move(prepare_tasks)](size_t, const std::atomic_bool &) mutable -> ClusterFunctionReadTaskResponsePtr
    {
        std::lock_guard lock(state->mutex);
        if (!state->prepared)
        {
            state->prepared = true;
            try
            {
                prepare();
            }
            catch (...)
            {
                state->error = std::current_exception();
            }
        }
        if (state->error)
            std::rethrow_exception(state->error);

        if (state->tasks.empty())
            return std::make_shared<ClusterFunctionReadTaskResponse>();
        String task = std::move(state->tasks.front());
        state->tasks.pop_front();
        return std::make_shared<ClusterFunctionReadTaskResponse>(task);
    };

    return RemoteQueryExecutor::Extension{.task_iterator = std::make_shared<TaskIterator>(std::move(next_task))};
}

}

#endif
