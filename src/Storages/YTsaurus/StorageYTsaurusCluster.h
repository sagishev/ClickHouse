#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Core/YTsaurus/YTsaurusClient.h>
#include <Storages/IStorageCluster.h>
#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>

namespace DB
{

/// The storage of `ytsaurusCluster` on the initiator. It sends the query to the nodes of the cluster and hands out
/// the read tasks to them: on the first request of a node it reads the table attributes (or locks the table with
/// `use_lock`, as `ytsaurus` does), splits the rows into one range per reading stream of the cluster (within the pushed
/// down key ranges; with `cluster_partition_tables` YTsaurus `partition_tables` splits them), and gives the ranges out
/// one by one. With the lock the nodes read under its transaction, which is committed when the query is done.
/// Static tables only.
class StorageYTsaurusCluster : public IStorageCluster
{
public:
    StorageYTsaurusCluster(
        const String & cluster_name_,
        const StorageID & table_id_,
        YTsaurusStorageConfiguration configuration_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_);

    std::string getName() const override { return "YTsaurusCluster"; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    RemoteQueryExecutor::Extension getTaskIteratorExtension(
        const ActionsDAG::Node * predicate,
        const ActionsDAG * filter_actions_dag,
        const ContextPtr & context,
        ClusterPtr cluster,
        StorageMetadataPtr storage_metadata_snapshot) const override;

    void updateQueryToSendIfNeeded(
        ASTPtr & query,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context,
        const String & target_cluster_name,
        bool add_structure_and_format) override;

private:
    const String cypress_path;
    YTsaurusSettings settings;
    YTsaurusClient::ConnectionInfo connection_info;
    /// The columns the query reads, for the `columns` attribute of `partition_tables`: the split is by their data weight.
    /// The storage of a table function lives for one query, so it is safe to keep them here.
    Names read_column_names;
    LoggerPtr log;
};

}

#endif
