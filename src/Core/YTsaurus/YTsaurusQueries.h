#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <Poco/Net/HTTPRequest.h>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <functional>
#include <optional>
#include <ranges>
#include <string_view>
#include <vector>

namespace DB
{


inline String ysonQuote(std::string_view value)
{
    String out;
    out.reserve(value.size() + 2);
    out += '"';
    for (unsigned char c : value)
    {
        if (c == '"')
            out += "\\\"";
        else if (c == '\\')
            out += "\\\\";
        else if (c < 0x20 || c == 0x7f)
            out += fmt::format("\\x{:02x}", static_cast<unsigned>(c));
        else
            out += static_cast<char>(c);
    }
    out += '"';
    return out;
}

inline String ysonList(const std::vector<String> & values)
{
    String out = "[";
    for (const String & value : values)
        out += ysonQuote(value) + ";";
    out += "]";
    return out;
}

struct QueryParameter
{
    String name;
    String value;
};
using QueryParameters = VectorWithMemoryTracking<QueryParameter>;


enum class YTsaurusReadTableFormat
{
    Json,
    Arrow,
    /// JSON where every scalar is `{"$type": ..., "$value": ...}`, so that it converts back to YSON without losing types
    /// (e.g. `uint64` vs `int64` key values). For structured responses that are passed back to YTsaurus.
    JsonWithTypes,
};


struct IYTsaurusQuery
{
    [[nodiscard]] virtual String getQueryName() const = 0;
    [[nodiscard]] virtual QueryParameters getQueryParameters() const = 0;
    virtual ~IYTsaurusQuery() = default;
    /// Follows: https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#http_method
    [[nodiscard]] virtual String getHTTPMethod() const = 0;
    [[nodiscard]] virtual std::string_view getYsonParameters() const { return {}; }
    [[nodiscard]] virtual std::optional<std::string_view> getApiVersion() const { return std::nullopt; }
    virtual bool isHeavyQuery() { return false; }
    [[nodiscard]] virtual YTsaurusReadTableFormat getOutputFormat() const { return YTsaurusReadTableFormat::Json; }
    [[nodiscard]] virtual String getParametersHeader() const { return {}; }
};

// Follow up: https://ytsaurus.tech/docs/en/api/commands
struct IYTsaurusHeavyQuery : public IYTsaurusQuery
{
    bool isHeavyQuery() override { return true; }
};

String ytsaurusReadTableFormatName(YTsaurusReadTableFormat format);

/// The key ranges of a sorted static table that a filter selects, as YPath read limits.
struct YTsaurusKeyRanges
{
    struct Range
    {
        /// The `key_bound=[...]` of each side, empty for an unbounded side; at least one side is bounded.
        String lower;
        String upper;
    };
    /// No ranges: the filter selects no rows.
    std::vector<Range> ranges;
    /// Every range is a single key, so the read is small: it is not worth splitting by rows.
    bool points = false;
    /// Set when the ranges are one range of an integer key column (after a prefix of fixed key columns), bounded on both
    /// sides. Cuts it by the key into at most `parts` ranges of equal width: they hold about equal numbers of rows if the
    /// keys are spread evenly, unlike the parts of a split by rows, of which a narrow key range falls into one or two.
    std::function<std::vector<Range>(size_t parts)> split_by_key;
};

/// The YPath `ranges=[...]` attribute that reads the key ranges (all the keys without them) within the rows
/// [`row_from`, `row_to`) (unbounded sides without them). A limit with both a key and a row index is their intersection.
/// An empty string reads the whole table.
inline String buildYTsaurusRangesAttribute(
    const YTsaurusKeyRanges * key_ranges, std::optional<UInt64> row_from = {}, std::optional<UInt64> row_to = {})
{
    if (key_ranges && key_ranges->ranges.empty())
        return "ranges=[{lower_limit={row_index=0};upper_limit={row_index=0}}]";

    auto limit = [](const String & key_bound, std::optional<UInt64> row_index)
    {
        String out = key_bound;
        if (row_index)
            out += fmt::format("{}row_index={}", out.empty() ? "" : ";", *row_index);
        return out;
    };
    auto range = [&](const String & lower_key, const String & upper_key)
    {
        String lower = limit(lower_key, row_from);
        String upper = limit(upper_key, row_to);
        String out;
        if (!lower.empty())
            out += fmt::format("lower_limit={{{}}}", lower);
        if (!upper.empty())
            out += fmt::format("{}upper_limit={{{}}}", out.empty() ? "" : ";", upper);
        return out.empty() ? out : "{" + out + "}";
    };

    String ranges;
    if (key_ranges)
    {
        for (const YTsaurusKeyRanges::Range & key_range : key_ranges->ranges)
            ranges += (ranges.empty() ? "" : ";") + range(key_range.lower, key_range.upper);
    }
    else
        ranges = range({}, {});
    return ranges.empty() ? ranges : "ranges=[" + ranges + "]";
}

struct YTsaurusReadTableSettings
{
    // YPath `columns=[...]` attribute.
    String columns_attribute;
    // YPath `ranges=[...]` attribute.
    String ranges_attribute;
    YTsaurusReadTableFormat format = YTsaurusReadTableFormat::Json;
    /// Read under this transaction, e.g. the one that holds the snapshot lock of the table. Empty means none.
    String transaction_id;
};

// https://ytsaurus.tech/docs/en/api/commands#read_table
struct YTsaurusReadTableQuery : public IYTsaurusHeavyQuery
{
    YTsaurusReadTableQuery(const String & cypress_path_, const YTsaurusReadTableSettings & settings_)
        : cypress_path(composePath(cypress_path_, settings_))
        , format(settings_.format)
        , transaction_id(settings_.transaction_id)
        {}

    static String composePath(const String & cypress_path_, const YTsaurusReadTableSettings & settings)
    {
        String attributes = settings.columns_attribute;
        if (!settings.ranges_attribute.empty())
        {
            if (!attributes.empty())
                attributes += ";";
            attributes += settings.ranges_attribute;
        }
        return attributes.empty() ? cypress_path_ : fmt::format("<{}>{}", attributes, cypress_path_);
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "read_table";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        QueryParameters parameters{{.name="path", .value=cypress_path}};
        if (!transaction_id.empty())
            parameters.push_back({.name="transaction_id", .value=transaction_id});
        return parameters;
    }

    [[nodiscard]] YTsaurusReadTableFormat getOutputFormat() const override { return format; }

    String cypress_path;
    YTsaurusReadTableFormat format;
    String transaction_id;
};

// https://ytsaurus.tech/docs/en/api/commands#partition_tables
/// Splits a table (with its `columns` and `ranges` attributes) into ranges of about `data_weight_per_partition` bytes of
/// the selected columns. Read only: it fetches chunk specs from the master and column statistics and slices from data nodes.
struct YTsaurusPartitionTablesQuery : public IYTsaurusQuery
{
    YTsaurusPartitionTablesQuery(String rich_path_, UInt64 data_weight_per_partition_, UInt64 max_partition_count_, String transaction_id_)
        : rich_path(std::move(rich_path_))
        , data_weight_per_partition(data_weight_per_partition_)
        , max_partition_count(max_partition_count_)
        , transaction_id(std::move(transaction_id_))
    {}

    [[nodiscard]] String getQueryName() const override
    {
        return "partition_tables";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {};
    }

    [[nodiscard]] String getParametersHeader() const override
    {
        String out = fmt::format("{{paths=[{}];partition_mode=unordered;data_weight_per_partition={}", rich_path, data_weight_per_partition);
        if (max_partition_count)
            out += fmt::format(";max_partition_count={}", max_partition_count);
        if (!transaction_id.empty())
            out += fmt::format(";transaction_id={}", ysonQuote(transaction_id));
        out += "}";
        return out;
    }

    [[nodiscard]] YTsaurusReadTableFormat getOutputFormat() const override { return YTsaurusReadTableFormat::JsonWithTypes; }

    /// A YSON path with attributes, e.g. `<columns=["a"];ranges=[...]>"#1-2-3-4"`.
    String rich_path;
    UInt64 data_weight_per_partition;
    UInt64 max_partition_count;
    String transaction_id;
};

// https://ytsaurus.tech/docs/en/api/commands#get
struct YTsaurusGetQuery : public IYTsaurusQuery
{
    explicit YTsaurusGetQuery(
        const String & cypress_path_, std::vector<String> attributes_ = {}, const String & transaction_id_ = "", const String & read_from_ = "")
        : cypress_path(cypress_path_), attributes(std::move(attributes_)), transaction_id(transaction_id_), read_from(read_from_) {}

    /// `read_from` is the master peer that serves the read: `leader`, `follower` (the YTsaurus default) or `cache`.
    static String buildParameters(
        const String & path, const std::vector<String> & attributes, const String & transaction_id = "", const String & read_from = "")
    {
        String options = transaction_id.empty() ? String{} : fmt::format(";transaction_id={}", ysonQuote(transaction_id));
        if (!read_from.empty())
            options += fmt::format(";read_from={}", ysonQuote(read_from));
        return fmt::format("{{path={};attributes={}{}}}", ysonQuote(path), ysonList(attributes), options);
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "get";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        if (!attributes.empty())
            return {};
        return {{.name="path", .value=cypress_path}};
    }

    [[nodiscard]] String getParametersHeader() const override
    {
        return attributes.empty() ? String{} : buildParameters(cypress_path, attributes, transaction_id, read_from);
    }

    String cypress_path;
    std::vector<String> attributes;
    String transaction_id;
    String read_from;
};

// https://ytsaurus.tech/docs/en/api/commands#execute_batch
struct YTsaurusExecuteBatchQuery : public IYTsaurusQuery
{
    explicit YTsaurusExecuteBatchQuery(std::vector<String> requests_) : requests(std::move(requests_)) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "execute_batch";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {};
    }

    [[nodiscard]] String getParametersHeader() const override
    {
        String out = "{requests=[";
        for (const String & request : requests)
            out += request + ";";
        out += "]}";
        return out;
    }

    std::vector<String> requests;
};

struct YTsaurusGenerateTimestampQuery : public IYTsaurusQuery
{
    [[nodiscard]] String getQueryName() const override { return "generate_timestamp"; }
    [[nodiscard]] String getHTTPMethod() const override { return Poco::Net::HTTPRequest::HTTP_GET; }
    [[nodiscard]] QueryParameters getQueryParameters() const override { return {}; }
};

struct YTsaurusGetTabletInfosQuery : public YTsaurusGetQuery
{
    YTsaurusGetTabletInfosQuery(const String & path, size_t count)
        : YTsaurusGetQuery(path)
        , parameters(fmt::format("{{tablet_indexes=[{}];}}", fmt::join(std::views::iota(size_t{0}, count), ";")))
    {
    }

    [[nodiscard]] std::optional<std::string_view> getApiVersion() const override { return "v4"; }
    [[nodiscard]] std::string_view getYsonParameters() const override { return parameters; }

    [[nodiscard]] String getQueryName() const override { return "get_tablet_infos"; }
    [[nodiscard]] String getHTTPMethod() const override { return Poco::Net::HTTPRequest::HTTP_POST; }

    String parameters;
};

struct YTsaurusSelectRowsOptions
{
    std::optional<UInt64> input_row_limit;
    std::optional<UInt64> output_row_limit;
    std::optional<UInt64> timestamp = std::nullopt;
    String query_suffix{};
    String yson_parameters{};
};

// https://ytsaurus.tech/docs/en/api/commands#select_rows
struct YTsaurusSelectRowsQuery : public IYTsaurusHeavyQuery
{
    YTsaurusSelectRowsQuery(const String & table_path_, const String & columns_str_, const YTsaurusSelectRowsOptions & options_)
        : table_path(table_path_)
        , column_names_str(columns_str_)
        , options(options_)
    {
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "select_rows";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return options.yson_parameters.empty() ? Poco::Net::HTTPRequest::HTTP_GET : Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] std::string_view getYsonParameters() const override { return options.yson_parameters; }

    [[nodiscard]] String constructQuery() const
    {
        return fmt::format("{} from [{}]{}", column_names_str, table_path, options.query_suffix);
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        QueryParameters parameters{
            {.name = "query", .value = constructQuery()},
            {.name = "fail_on_incomplete_result", .value = "true"},
        };
        if (options.timestamp)
            parameters.push_back({.name = "timestamp", .value = std::to_string(*options.timestamp)});
        if (options.input_row_limit)
            parameters.push_back({.name = "input_row_limit", .value = std::to_string(*options.input_row_limit)});
        if (options.output_row_limit)
            parameters.push_back({.name = "output_row_limit", .value = std::to_string(*options.output_row_limit)});
        return parameters;
    }
    String table_path;
    String column_names_str;
    YTsaurusSelectRowsOptions options;
};

// https://ytsaurus.tech/docs/en/api/commands#lookup_rows
struct YTsaurusLookupRows : public IYTsaurusHeavyQuery
{
    explicit YTsaurusLookupRows(const String & cypress_path_) : cypress_path(cypress_path_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "lookup_rows";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_PUT;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="path", .value=cypress_path}};
    }
    String cypress_path;
};


// https://ytsaurus.tech/docs/en/api/commands#start_transaction
struct YTsaurusStartTxQuery : public IYTsaurusQuery
{
    explicit YTsaurusStartTxQuery(size_t timeout_) : timeout(timeout_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "start_transaction";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="timeout", .value=std::to_string(timeout) }};
    }

    size_t timeout;
};

// https://ytsaurus.tech/docs/en/api/commands#commit_transaction
struct YTsaurusCommitTxQuery : public IYTsaurusQuery
{
    explicit YTsaurusCommitTxQuery(const String& transaction_id_)
        : transaction_id(transaction_id_)
    {
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "commit_transaction";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="transaction_id", .value=transaction_id}};
    }

    String transaction_id;
};

// https://ytsaurus.tech/docs/en/api/commands#lock
inline String buildSnapshotLockRequest(const String & path, const String & transaction_id)
{
    return fmt::format("{{command=lock;parameters={{path={};mode=snapshot;transaction_id={}}}}}", ysonQuote(path), ysonQuote(transaction_id));
}

// https://ytsaurus.tech/docs/en/api/commands#get
inline String buildGetRequest(const String & path, const std::vector<String> & attributes)
{
    return fmt::format("{{command=get;parameters={}}}", YTsaurusGetQuery::buildParameters(path, attributes));
}


using YTsaurusQueryPtr = std::shared_ptr<IYTsaurusQuery>;

}
#endif
