#include "config.h"

#if USE_YTSAURUS

#include <Storages/YTsaurus/ReadFromYTsaurusStep.h>

#include <Core/Field.h>
#include <Core/Range.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/YTsaurusSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

#include <fmt/ranges.h>

#include <limits>
#include <optional>
#include <vector>

namespace DB
{

namespace
{

bool isYTsaurusKeyRangeType(const DataTypePtr & type)
{
    if (type->isNullable())
        return false;
    WhichDataType which(removeLowCardinality(type));
    return which.isNativeInt() || which.isNativeUInt() || which.isString() || which.isFloat();
}

String buildColumnsAttribute(const Names & column_names)
{
    if (column_names.empty())
        return "";
    String out = "columns=[";
    for (size_t i = 0; i < column_names.size(); ++i)
    {
        if (i)
            out += ";";
        out += ysonQuote(column_names[i]);
    }
    out += "]";
    return out;
}

std::optional<String> ysonKeyValue(const Field & field, const DataTypePtr & type)
{
    if (isBool(type))
    {
        if (field.getType() == Field::Types::Bool)
            return field.safeGet<bool>() ? "%true" : "%false";
        if (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() <= 1)
            return field.safeGet<UInt64>() ? "%true" : "%false";
        return std::nullopt;
    }
    WhichDataType which(removeLowCardinality(type));
    if (which.isString())
    {
        if (field.getType() != Field::Types::String)
            return std::nullopt;
        return ysonQuote(field.safeGet<String>());
    }
    if (which.isNativeUInt())
    {
        if (field.getType() == Field::Types::UInt64)
            return std::to_string(field.safeGet<UInt64>()) + "u";
        if (field.getType() == Field::Types::Int64 && field.safeGet<Int64>() >= 0)
            return std::to_string(static_cast<UInt64>(field.safeGet<Int64>())) + "u";
        return std::nullopt;
    }
    if (which.isNativeInt())
    {
        if (field.getType() == Field::Types::Int64)
            return std::to_string(field.safeGet<Int64>());
        if (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            return std::to_string(static_cast<Int64>(field.safeGet<UInt64>()));
        return std::nullopt;
    }
    if (which.isFloat())
    {
        if (field.getType() == Field::Types::Float64)
            return fmt::format("{}", field.safeGet<Float64>());
        return std::nullopt;
    }
    return std::nullopt;
}

std::optional<String> buildKeyBound(
    const Field & value, bool included, const DataTypePtr & type, const Strings & key_prefix,
    const char * inclusive_relation, const char * exclusive_relation)
{
    Strings key = key_prefix;
    const char * relation = inclusive_relation;
    if (!value.isNegativeInfinity() && !value.isPositiveInfinity())
    {
        if (std::optional<String> yson_value = ysonKeyValue(value, type))
        {
            key.push_back(*yson_value);
            relation = included ? inclusive_relation : exclusive_relation;
        }
    }
    if (key.empty())
        return std::nullopt;
    return fmt::format("key_bound=[\"{}\";[{}]]", relation, fmt::join(key, ";"));
}

std::optional<String> buildKeyRangesAttribute(const Strings & key_prefix, const Ranges & ranges, const DataTypePtr & type)
{
    if (ranges.empty())
        return String("ranges=[{lower_limit={row_index=0};upper_limit={row_index=0}}]");

    Strings range_objects;
    for (const Range & range : ranges)
    {
        Strings limits;
        if (std::optional<String> lower = buildKeyBound(range.left, range.left_included, type, key_prefix, ">=", ">"))
            limits.push_back(fmt::format("lower_limit={{{}}}", *lower));
        if (std::optional<String> upper = buildKeyBound(range.right, range.right_included, type, key_prefix, "<=", "<"))
            limits.push_back(fmt::format("upper_limit={{{}}}", *upper));
        if (limits.empty())
            return std::nullopt;
        range_objects.push_back(fmt::format("{{{}}}", fmt::join(limits, ";")));
    }
    return fmt::format("ranges=[{}]", fmt::join(range_objects, ";"));
}

Ranges extractKeyColumnBounds(
    const ActionsDAGWithInversionPushDown & inverted_dag, const ColumnsDescription & columns, const ContextPtr & context, const String & key_column)
{
    try
    {
        KeyDescription key_description = KeyDescription::parse(key_column, columns, {}, context, /*allow_order=*/ false);
        KeyCondition key_condition(inverted_dag, context, key_description.column_names, key_description.expression);
        return key_condition.extractBounds();
    }
    catch (...)
    {
        return {Range::createWholeUniverseWithoutNull()};
    }
}

std::optional<String> tryBuildStaticKeyRanges(
    const ActionsDAG & filter_dag,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context,
    const std::vector<String> & key_columns)
{
    const ColumnsDescription & columns = storage_snapshot->metadata->getColumns();
    std::optional<ActionsDAGWithInversionPushDown> inverted_dag;
    try
    {
        inverted_dag.emplace(filter_dag.getOutputs().front(), context, /*boolean_context=*/ true);
    }
    catch (...)
    {
        return std::nullopt;
    }

    Strings key_prefix;
    DataTypePtr last_key_type;
    for (const String & key_column : key_columns)
    {
        if (!columns.hasPhysical(key_column))
            break;
        DataTypePtr key_type = columns.getPhysical(key_column).type;
        if (!isYTsaurusKeyRangeType(key_type))
            break;
        last_key_type = key_type;

        Ranges ranges = extractKeyColumnBounds(*inverted_dag, columns, context, key_column);
        if (ranges.size() == 1)
        {
            const Range & range = ranges.front();
            if (range.left_included && range.right_included && range.left == range.right)
            {
                if (std::optional<String> point = ysonKeyValue(range.left, key_type))
                {
                    key_prefix.push_back(*point);
                    continue;
                }
            }
        }
        return buildKeyRangesAttribute(key_prefix, ranges, key_type);
    }

    if (key_prefix.empty())
        return std::nullopt;
    return buildKeyRangesAttribute(key_prefix, {Range::createWholeUniverseWithoutNull()}, last_key_type);
}

}

ReadFromYTsaurusStep::ReadFromYTsaurusStep(
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    SharedHeader sample_block_,
    YTsaurusClient::ConnectionInfo connection_info_,
    String cypress_path_,
    YTsaurusSettings settings_,
    size_t max_block_size_,
    size_t num_streams_)
    : SourceStepWithFilter(sample_block_, column_names_, query_info_, storage_snapshot_, context_)
    , sample_block(std::move(sample_block_))
    , connection_info(std::move(connection_info_))
    , cypress_path(std::move(cypress_path_))
    , settings(std::move(settings_))
    , max_block_size(max_block_size_)
    , num_streams(num_streams_)
    , log(getLogger("ReadFromYTsaurus"))
{
}

void ReadFromYTsaurusStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    ContextPtr query_context = getContext();
    YTsaurusClientPtr client(new YTsaurusClient(query_context, connection_info));

    YTsaurusTableSourceOptions source_options{.settings = settings};
    YTsaurusResolvedTable table = YTsaurusSourceFactory::resolveTable(client, cypress_path, settings);

    if (table.attributes.type == YTsaurusNodeType::STATIC_TABLE)
    {
        source_options.read_table_columns_attr = buildColumnsAttribute(requiredSourceColumns());

        if (filter_actions_dag)
            source_options.read_table_key_ranges_attr = tryBuildStaticKeyRanges(
                *filter_actions_dag, getStorageSnapshot(), query_context, YTsaurusClient::getSortedKeyColumnNames(table.attributes));
    }

    Pipe pipe = YTsaurusSourceFactory::createPipe(
        client, table, cypress_path, std::move(source_options), sample_block, max_block_size, num_streams);
    pipeline.init(std::move(pipe));
}

}

#endif
