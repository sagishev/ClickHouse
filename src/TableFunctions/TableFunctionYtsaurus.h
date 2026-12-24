#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <TableFunctions/ITableFunction.h>

#include <memory>

namespace DB
{

/// ytsaurus('http_proxy_url', 'cypress_path', 'oauth_token', 'structure' [, SETTINGS ...])
/// ytsaurus(named_collection, 'structure' [, SETTINGS ...])
class TableFunctionYTsaurus : public ITableFunction
{
public:
    static constexpr auto name = "ytsaurus";

    std::string getName() const override { return name; }

protected:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "YTsaurus"; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;
    /// The arguments of the function, without the cluster name of `ytsaurusCluster`.
    virtual void parseArgumentsImpl(ASTs & args, const ContextPtr & context);

    static void checkEnabled(const ContextPtr & context);

    std::shared_ptr<YTsaurusStorageConfiguration> configuration;
    String structure;
};

}

#endif
