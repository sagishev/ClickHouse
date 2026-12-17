#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Core/YTsaurus/YTsaurusClient.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <Common/Logger.h>

namespace DB
{

class ReadFromYTsaurusStep : public SourceStepWithFilter
{
public:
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
        size_t num_streams_);

    String getName() const override { return "ReadFromYTsaurus"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    QueryPlanStepPtr clone() const override { return std::make_unique<ReadFromYTsaurusStep>(*this); }

private:
    SharedHeader sample_block;
    YTsaurusClient::ConnectionInfo connection_info;
    String cypress_path;
    YTsaurusSettings settings;
    size_t max_block_size;
    size_t num_streams;
    LoggerPtr log;
};

}

#endif
