#include "config.h"

#if USE_YTSAURUS

#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <Storages/YTsaurus/StorageYTsaurusCluster.h>
#include <TableFunctions/ITableFunctionCluster.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/TableFunctionYtsaurus.h>
#include <TableFunctions/registerTableFunctions.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// ytsaurusCluster(cluster, 'http_proxy_url', 'cypress_path', 'oauth_token', 'structure' [, SETTINGS ...])
/// ytsaurusCluster(cluster, named_collection, 'structure' [, SETTINGS ...])
///
/// On the initiator it sends the query to all nodes of the cluster and hands out ranges of the table to them
/// (see `StorageYTsaurusCluster`). On a node it reads the ranges it gets from the initiator until there are none left.
class TableFunctionYTsaurusCluster : public ITableFunctionCluster<TableFunctionYTsaurus>
{
public:
    static constexpr auto name = "ytsaurusCluster";

    String getName() const override { return name; }

protected:
    StoragePtr executeImpl(
        const ASTPtr & /*ast_function*/,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription /*cached_columns*/,
        bool is_insert_query) const override
    {
        checkEnabled(context);
        if (is_insert_query)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table function {} is read only", name);

        auto columns = getActualTableStructure(context, is_insert_query);
        StoragePtr storage;
        if (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
            storage = std::make_shared<StorageYTsaurus>(
                StorageID(getDatabaseName(), table_name), *configuration, columns, ConstraintsDescription{}, String{},
                /*distributed_processing_=*/ true);
        else
            storage = std::make_shared<StorageYTsaurusCluster>(
                cluster_name, StorageID(getDatabaseName(), table_name), *configuration, columns, ConstraintsDescription{});
        storage->startup();
        return storage;
    }

    const char * getStorageEngineName() const override { return "YTsaurusCluster"; }
    const char * getNonClusteredStorageEngineName() const override { return "YTsaurus"; }
};

}

void registerTableFunctionYTsaurusCluster(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionYTsaurusCluster>(
    {.description = R"DOCS_MD(
<ExperimentalBadge/>

Reads a static table of a YTsaurus cluster in parallel on the nodes of a ClickHouse cluster.

The node that runs the query (the initiator) reads the table attributes, as [ytsaurus](/reference/functions/table-functions/ytsaurus)
does, and splits the rows of the table into ranges, one per reading stream of the cluster, but none smaller than
`cluster_data_weight_per_partition` bytes of the data weight of the table. A filter on the sort key restricts every range to the
key ranges it selects; a lookup of single keys is one range. The nodes of the cluster, the initiator among them, take the ranges
one by one, and the initiator merges their results. Dynamic tables are not supported.

## Syntax {#syntax}

```sql
ytsaurusCluster(cluster_name, http_proxy_url, cypress_path, oauth_token, structure [, SETTINGS ...])
ytsaurusCluster(cluster_name, named_collection, structure [, SETTINGS ...])
```

<Info>
This is an experimental feature that may change in backwards-incompatible ways in the future releases.
It is enabled by the same [enable_ytsaurus_table_function](/reference/settings/session-settings/enable#enable_ytsaurus_table_function)
setting as `ytsaurus`.
</Info>

## Arguments {#arguments}

- `cluster_name` — The name of a cluster from the `remote_servers` configuration that reads the table.
- `http_proxy_url` — URL to the YTsaurus http proxy.
- `cypress_path` — Cypress path of a static table.
- `oauth_token` — OAuth token. The nodes of the cluster read with it too.
- `structure` — The structure of the table.

The `SETTINGS` of [ytsaurus](/reference/functions/table-functions/ytsaurus) apply, and also:

- `cluster_data_weight_per_partition` — The data weight of the table per read task. Default 32 MiB.
- `cluster_max_partition_count` — The maximum number of read tasks, 0 (default) for one per reading stream of the cluster.
- `cluster_partition_tables` — Split with the YTsaurus `partition_tables` command by the data weight of the read columns within
  the key ranges, at the cost of one more round of master requests before the reading starts. Default 0.
- `max_streams` — How many tasks a node reads at once.

**Returned value**

A table with the specified structure.

**See Also**

- [ytsaurus](/reference/functions/table-functions/ytsaurus) table function
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction},
        /// ytsaurusCluster(cluster, 'http_proxy_url', 'cypress_path', 'oauth_token', 'structure')
        SecretArgumentsSpec{.positional_secret_slots = {3}, .secret_keys = {"oauth_token"}});
}

}

#endif
