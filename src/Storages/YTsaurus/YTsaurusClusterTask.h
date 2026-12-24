#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Core/Types.h>

namespace DB
{

/// One read task of `ytsaurusCluster`: a range of a table that the initiator hands out to a node of the cluster.
/// It travels as the `path` string of `ClusterFunctionReadTaskResponse`, serialized as JSON.
struct YTsaurusClusterTask
{
    /// The path to read, usually the id of the locked node (`#1-2-3-4`).
    String path;
    /// The YPath `ranges=[...]` attribute, in YSON, as `partition_tables` returned it.
    String ranges_attribute;
    /// The transaction that holds the snapshot lock of the table; empty if the table is not locked.
    String transaction_id;

    [[nodiscard]] String serialize() const;
    static YTsaurusClusterTask deserialize(const String & data);
};

}

#endif
