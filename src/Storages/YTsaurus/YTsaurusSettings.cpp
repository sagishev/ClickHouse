#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
    extern const int BAD_ARGUMENTS;
}

/// Only dictionaries use lookups and `select_page_size`. The `YTsaurus` table engine and the `ytsaurus`
/// table function ignore these settings. They are loaded for the dictionary source via the config / named collection,
/// so they are rejected only when they appear in a query `SETTINGS` clause (`loadFromQuery`).
static constexpr std::array<std::string_view, 3> dictionary_only_setting_names{
    "lookup_throttler_max_requests_per_second", "lookup_max_rows_per_query", "select_page_size"};

#define LIST_OF_YTSAURUS_SETTINGS(DECLARE, ALIAS) \
    DECLARE(Bool, check_table_schema, true, "Check the ClickHouse and YTsaurus table schema for compatibility", 0) \
    DECLARE(Bool, skip_unknown_columns, true, "Skip columns with unknown type", 0) \
    DECLARE(Bool, force_read_table, false, "Force the use of read table instead of lookups for dynamic tables.", 0) \
    DECLARE(Bool, encode_utf8, false, "Enable the utf8 encoding in ytsaurus responses.", 0) \
    DECLARE(Bool, enable_heavy_proxy_redirection, true, "Enable redirection to heavy proxies for heavy queries. See: https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#hosts", 0) \
    DECLARE(Bool, use_lock, false, "Take a snapshot lock of the table in a transaction and read under it, to get a consistent snapshot. It costs three master mutations per query (start, lock, commit). See: https://ytsaurus.tech/docs/en/user-guide/storage/transactions#locks", 0) \
    DECLARE(String, metadata_read_from, "leader", "The master peer that serves the table attributes read before a query: `leader` (consistent and does not wait for the followers to catch up), `follower` (the YTsaurus default) or `cache` (the master cache: the fastest, may be stale). Without `use_lock` only.", 0) \
    DECLARE(Milliseconds, transaction_timeout_ms, 150000, "Timeout for YTSaurus transaction.", 0) \
    DECLARE(UInt64, min_rows_for_spawn_stream, 1000, "Min number of rows to spawn the new stream. To use 8 streams the table must hold at least 8 * `min_rows_for_spawn_stream` rows.", 0) \
    DECLARE(UInt64, max_streams, 4, "Max number of streams to read from static table.", 0) \
    DECLARE(UInt64Auto, input_row_limit, Field("auto"), "Maximum number of rows read per node per thread by `select_rows`. `0` sets a limit of zero rows. `auto` uses the YTsaurus cluster default.", 0) \
    DECLARE(UInt64Auto, output_row_limit, Field("auto"), "Maximum number of rows returned per node per thread by `select_rows`. `0` sets a limit of zero rows. `auto` uses the YTsaurus cluster default.", 0) \
    DECLARE(UInt64, select_page_size, 0, "Maximum rows per `select_rows` for full dictionary loads. `0` uses one request.", 0) \
    DECLARE(UInt64, lookup_throttler_max_requests_per_second, 200000, "Maximum number of lookup requests per second to YTsaurus. Set to 0 to disable throttling.", 0) \
    DECLARE(UInt64, lookup_max_rows_per_query, 0, "Maximum number of rows per YTsaurus lookup request. 0 (the default) is unlimited: a selective load is sent as a single request.", 0) \
    DECLARE(Bool, read_table_arrow_encoding, false, "Request the Apache Arrow IPC stream format instead of JSON when reading static tables via `read_table`. Faster and more compact for flat, scalar-typed schemas; complex and some temporal types may not map cleanly, so it is opt-in. Only affects static tables. Experimental.", 0) \
    DECLARE(UInt64, cluster_data_weight_per_partition, 32 * 1024 * 1024, "`ytsaurusCluster`: the data weight of one read task. By default the table is split by rows into `data_weight / cluster_data_weight_per_partition` tasks (the data weight of the whole table), but into no more tasks than `cluster_max_partition_count`. With `cluster_partition_tables` it is the data weight of the read columns in a partition.", 0) \
    DECLARE(UInt64, cluster_max_partition_count, 0, "`ytsaurusCluster`: the maximum number of read tasks; when the table would need more, the tasks get larger. 0 means one task per reading stream of the cluster (the shards times `max_streams`, at most `max_threads`), so that every stream asks YTsaurus for the table metadata once.", 0) \
    DECLARE(Bool, cluster_partition_tables, false, "`ytsaurusCluster`: split the table with YTsaurus `partition_tables` (by the data weight of the read columns within the pushed key ranges) instead of by rows. It costs one more round of master requests before the reading starts.", 0) \

DECLARE_SETTINGS_TRAITS(YTsaurusSettingsTraits, LIST_OF_YTSAURUS_SETTINGS, YTSAURUS_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(YTsaurusSettingsTraits, LIST_OF_YTSAURUS_SETTINGS, YTsaurusSettings, YTsaurusSetting)

YTsaurusSettings::YTsaurusSettings() : impl(std::make_unique<YTsaurusSettingsImpl>())
{
}

YTsaurusSettings::YTsaurusSettings(const YTsaurusSettings & settings) : impl(std::make_unique<YTsaurusSettingsImpl>(*settings.impl))
{
}

YTsaurusSettings::YTsaurusSettings(YTsaurusSettings && settings) noexcept = default;

YTsaurusSettings::~YTsaurusSettings() = default;

YTSAURUS_SETTINGS_SUPPORTED_TYPES(YTsaurusSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR);

void YTsaurusSettings::loadFromQuery(const ASTSetQuery & settings_def)
{
    /// Reject the setting whenever its name is present in the `SETTINGS` clause, even if the value equals the default:
    /// `isChanged` would only tell whether the final value differs from the default.
    for (const auto & change : settings_def.changes)
    {
        const std::string_view resolved_name = YTsaurusSettingsTraits::resolveName(change.name);
        if (std::ranges::find(dictionary_only_setting_names, resolved_name) != dictionary_only_setting_names.end())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `{}` is only applicable to YTsaurus dictionary sources; "
                "it has no effect on the YTsaurus table engine or the `ytsaurus` table function",
                change.name);
    }

    impl->applyChanges(settings_def.changes);
}

YTsaurusSettings YTsaurusSettings::createFromQuery(const ASTSetQuery & settings_def) {
    YTsaurusSettings settings;
    settings.loadFromQuery(settings_def);
    return settings;
}

void YTsaurusSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (storage_def.settings)
    {
        try
        {
            loadFromQuery(*storage_def.settings);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for storage " + storage_def.engine->name);
            throw;
        }
    }
}

YTsaurusSettings YTsaurusSettings::createFromQuery(ASTStorage & storage_def) {
    YTsaurusSettings settings;
    settings.loadFromQuery(storage_def);
    return settings;
}

VectorWithMemoryTracking<std::string_view> YTsaurusSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> all_settings;
    for (const auto & setting_field : impl->all())
        all_settings.push_back(setting_field.getName());
    return all_settings;
}

void YTsaurusSettings::loadFromNamedCollection(const NamedCollection & named_collection)
{
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        if (named_collection.has(setting_name))
            impl->set(setting_name, named_collection.get<String>(setting_name));
    }
}

void YTsaurusSettings::set(const std::string & name, const std::string & value)
{
    impl->set(name, value);
}

bool YTsaurusSettings::hasBuiltin(std::string_view name)
{
    return YTsaurusSettingsImpl::hasBuiltin(name);
}


}
