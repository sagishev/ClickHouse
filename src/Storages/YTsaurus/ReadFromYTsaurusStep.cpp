#include "config.h"

#if USE_YTSAURUS

#include <Storages/YTsaurus/ReadFromYTsaurusStep.h>

#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/Range.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/YTsaurusSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/YTsaurus/YTsaurusClusterTask.h>

#include <fmt/ranges.h>

#include <limits>
#include <optional>
#include <vector>

namespace DB
{

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
}

namespace YTsaurusSetting
{
    extern const YTsaurusSettingsUInt64 max_streams;
    extern const YTsaurusSettingsBool read_table_arrow_encoding;
}

namespace
{

bool isYTsaurusKeyRangeType(const DataTypePtr & type)
{
    if (type->isNullable())
        return false;
    WhichDataType which(removeLowCardinality(type));
    return which.isNativeInt() || which.isNativeUInt() || which.isString() || which.isFloat();
}

}

String buildYTsaurusColumnsAttribute(const Names & column_names)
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

namespace
{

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

/// `last_key_column`: the ranges are on the last column of the key, so a range that is one value is one key.
std::optional<YTsaurusKeyRanges> buildKeyRanges(const Strings & key_prefix, const Ranges & ranges, const DataTypePtr & type, bool last_key_column)
{
    YTsaurusKeyRanges out;
    /// No rows at all is the smallest read too.
    out.points = last_key_column || ranges.empty();
    for (const Range & range : ranges)
    {
        YTsaurusKeyRanges::Range key_range{
            .lower = buildKeyBound(range.left, range.left_included, type, key_prefix, ">=", ">").value_or(""),
            .upper = buildKeyBound(range.right, range.right_included, type, key_prefix, "<=", "<").value_or(""),
        };
        if (key_range.lower.empty() && key_range.upper.empty())
            return std::nullopt;
        if (!(range.left_included && range.right_included && range.left == range.right))
            out.points = false;
        out.ranges.push_back(std::move(key_range));
    }

    WhichDataType which(removeLowCardinality(type));
    if (ranges.size() != 1 || out.points || isBool(type) || !(which.isNativeInt() || which.isNativeUInt()))
        return out;

    const bool is_unsigned = which.isNativeUInt();
    auto to_integer = [](const Field & value) -> std::optional<Int128>
    {
        if (value.getType() == Field::Types::UInt64)
            return Int128(value.safeGet<UInt64>());
        if (value.getType() == Field::Types::Int64)
            return Int128(value.safeGet<Int64>());
        return std::nullopt;
    };
    const Range & range = ranges.front();
    std::optional<Int128> first;
    std::optional<Int128> last;
    /// An unsigned key has no smaller value than 0, which the filter does not mention then.
    if (range.left.isNegativeInfinity())
        first = is_unsigned ? std::optional<Int128>(0) : std::nullopt;
    else if (std::optional<Int128> value = to_integer(range.left))
        first = range.left_included ? *value : *value + 1;
    if (!range.right.isPositiveInfinity())
        if (std::optional<Int128> value = to_integer(range.right))
            last = range.right_included ? *value : *value - 1;
    if (!first || !last || *first > *last)
        return out;

    out.split_by_key = [lowest = *first, highest = *last, is_unsigned, type, key_prefix](size_t parts)
    {
        const Int128 width = highest - lowest + 1;
        const Int128 count = std::max<Int128>(1, std::min<Int128>(Int128(parts), width));
        auto to_field = [is_unsigned](Int128 value) { return is_unsigned ? Field(static_cast<UInt64>(value)) : Field(static_cast<Int64>(value)); };
        std::vector<YTsaurusKeyRanges::Range> pieces;
        for (Int128 i = 0; i < count; ++i)
            pieces.push_back(YTsaurusKeyRanges::Range{
                .lower = buildKeyBound(to_field(lowest + width * i / count), true, type, key_prefix, ">=", ">").value_or(""),
                .upper = buildKeyBound(to_field(lowest + width * (i + 1) / count - 1), true, type, key_prefix, "<=", "<").value_or(""),
            });
        return pieces;
    };
    return out;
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

}

std::optional<YTsaurusKeyRanges> tryBuildYTsaurusStaticKeyRanges(
    const ActionsDAG & filter_dag,
    const ColumnsDescription & columns,
    const ContextPtr & context,
    const std::vector<String> & key_columns)
{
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
        return buildKeyRanges(key_prefix, ranges, key_type, /*last_key_column=*/ key_prefix.size() + 1 == key_columns.size());
    }

    if (key_prefix.empty())
        return std::nullopt;
    std::optional<YTsaurusKeyRanges> out = buildKeyRanges(key_prefix, {Range::createWholeUniverseWithoutNull()}, last_key_type, false);
    if (out)
        out->points = key_prefix.size() == key_columns.size();
    return out;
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
    size_t num_streams_,
    bool distributed_processing_)
    : SourceStepWithFilter(sample_block_, column_names_, query_info_, storage_snapshot_, context_)
    , sample_block(std::move(sample_block_))
    , connection_info(std::move(connection_info_))
    , cypress_path(std::move(cypress_path_))
    , settings(std::move(settings_))
    , max_block_size(max_block_size_)
    , num_streams(num_streams_)
    , distributed_processing(distributed_processing_)
    , log(getLogger("ReadFromYTsaurus"))
{
}

void ReadFromYTsaurusStep::initializeDistributedPipeline(QueryPipelineBuilder & pipeline)
{
    ContextPtr query_context = getContext();
    YTsaurusClientPtr client(new YTsaurusClient(query_context, connection_info));

    /// The initiator has locked the table, checked its schema and split it into tasks, so nothing is resolved here.
    /// Every stream takes tasks from the initiator until there are none left; the callback is thread safe.
    const auto read_task_callback = query_context->getClusterFunctionReadTaskCallback();
    const String columns_attribute = buildYTsaurusColumnsAttribute(requiredSourceColumns());
    const YTsaurusReadTableFormat format
        = settings[YTsaurusSetting::read_table_arrow_encoding] ? YTsaurusReadTableFormat::Arrow : YTsaurusReadTableFormat::Json;

    YTsaurusTableSourceOptions source_options{.settings = settings};
    source_options.next_read_task = [read_task_callback, columns_attribute, format](String & path, YTsaurusReadTableSettings & read_settings)
    {
        ClusterFunctionReadTaskResponsePtr response = read_task_callback();
        if (!response || response->isEmpty())
            return false;
        YTsaurusClusterTask task = YTsaurusClusterTask::deserialize(response->path);
        path = std::move(task.path);
        read_settings = YTsaurusReadTableSettings{
            .columns_attribute = columns_attribute,
            .ranges_attribute = std::move(task.ranges_attribute),
            .format = format,
            .transaction_id = std::move(task.transaction_id),
        };
        return true;
    };

    /// As many streams as the initiator counts on (see `StorageYTsaurusCluster::getTaskIteratorExtension`): `max_threads`
    /// as set, not lowered to the fair share of the CPU slots as `num_streams` is. The streams mostly wait for YTsaurus,
    /// and they are opened together, so a stream that has no thread yet does not delay the others.
    const size_t streams = std::max<size_t>(
        1, std::min<size_t>(settings[YTsaurusSetting::max_streams], query_context->getSettingsRef()[Setting::max_threads]));
    LOG_DEBUG(log, "Will read ytsaurusCluster tasks of {} with {} streams, columns {} ({} encoding)",
        cypress_path, streams, columns_attribute.empty() ? "*" : columns_attribute, ytsaurusReadTableFormatName(format));

    Pipes pipes;
    auto opener = streams > 1 ? std::make_shared<YTsaurusStreamsOpener>() : nullptr;
    for (size_t i = 0; i < streams; ++i)
    {
        auto source = std::make_shared<YTsaurusTableSourceStaticTable>(
            std::make_shared<YTsaurusClient>(*client), String{}, YTsaurusReadTableSettings{.columns_attribute = {}, .ranges_attribute = {}, .format = format, .transaction_id = {}}, source_options,
            sample_block, max_block_size);
        if (opener)
            source->setOpener(opener);
        pipes.emplace_back(std::move(source));
    }
    Pipe pipe = Pipe::unitePipes(std::move(pipes));
    if (num_streams && num_streams < streams)
        pipe.resize(num_streams);
    pipeline.init(std::move(pipe));
}

void ReadFromYTsaurusStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    if (distributed_processing)
    {
        initializeDistributedPipeline(pipeline);
        return;
    }

    ContextPtr query_context = getContext();
    YTsaurusClientPtr client(new YTsaurusClient(query_context, connection_info));

    YTsaurusTableSourceOptions source_options{.settings = settings};
    YTsaurusResolvedTable table = YTsaurusSourceFactory::resolveTable(client, cypress_path, settings);

    if (table.attributes.type == YTsaurusNodeType::STATIC_TABLE)
    {
        source_options.read_table_columns_attr = buildYTsaurusColumnsAttribute(requiredSourceColumns());

        if (filter_actions_dag)
            source_options.read_table_key_ranges = tryBuildYTsaurusStaticKeyRanges(
                *filter_actions_dag, getStorageSnapshot()->metadata->getColumns(), query_context,
                YTsaurusClient::getSortedKeyColumnNames(table.attributes));
    }

    Pipe pipe = YTsaurusSourceFactory::createPipe(
        client, table, cypress_path, std::move(source_options), sample_block, max_block_size, num_streams);
    pipeline.init(std::move(pipe));
}

}

#endif
