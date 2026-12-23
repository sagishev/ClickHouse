#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Core/YTsaurus/YTsaurusClient.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <Common/Logger.h>

#include <optional>
#include <vector>

namespace DB
{

class ColumnsDescription;

/// The YPath `columns=[...]` attribute for `column_names`, or an empty string to read all columns.
String buildYTsaurusColumnsAttribute(const Names & column_names);

/// The key ranges of a sorted static table with key columns `key_columns` that can satisfy `filter_dag`, or `std::nullopt`
/// if the filter restricts no prefix of the key. `buildYTsaurusRangesAttribute` makes the YPath `ranges=[...]` of them.
std::optional<YTsaurusKeyRanges> tryBuildYTsaurusStaticKeyRanges(
    const ActionsDAG & filter_dag,
    const ColumnsDescription & columns,
    const ContextPtr & context,
    const std::vector<String> & key_columns);

class ReadFromYTsaurusStep : public SourceStepWithFilter
{
public:
    /// With `distributed_processing_` the step runs on a node of `ytsaurusCluster`: it does not resolve the table itself,
    /// but reads the ranges that the initiator hands out (see `StorageYTsaurusCluster`).
    ReadFromYTsaurusStep(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block_,
        YTsaurusClient::ConnectionInfo connection_info_,
        String cypress_path_,
        YTsaurusSettings settings_,
        size_t max_block_size_,
        size_t num_streams_,
        bool distributed_processing_ = false);

    String getName() const override { return "ReadFromYTsaurus"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    QueryPlanStepPtr clone() const override { return std::make_unique<ReadFromYTsaurusStep>(*this); }

private:
    void initializeDistributedPipeline(QueryPipelineBuilder & pipeline);

    SharedHeader sample_block;
    YTsaurusClient::ConnectionInfo connection_info;
    String cypress_path;
    YTsaurusSettings settings;
    size_t max_block_size;
    size_t num_streams;
    bool distributed_processing;
    LoggerPtr log;
};

}

#endif
