#pragma once

#include "config.h"

#if USE_YTSAURUS

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <Poco/Net/HTTPRequest.h>
#include <fmt/format.h>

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
};


struct IYTsaurusQuery
{
    [[nodiscard]] virtual String getQueryName() const = 0;
    [[nodiscard]] virtual QueryParameters getQueryParameters() const = 0;
    virtual ~IYTsaurusQuery() = default;
    /// Follows: https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#http_method
    [[nodiscard]] virtual String getHTTPMethod() const = 0;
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

struct YTsaurusReadTableSettings
{
    // YPath `columns=[...]` attribute.
    String columns_attribute;
    // YPath `ranges=[...]` attribute.
    String ranges_attribute;
    YTsaurusReadTableFormat format = YTsaurusReadTableFormat::Json;
};

// https://ytsaurus.tech/docs/en/api/commands#read_table
struct YTsaurusReadTableQuery : public IYTsaurusHeavyQuery
{
    YTsaurusReadTableQuery(const String & cypress_path_, const YTsaurusReadTableSettings & settings_)
        : cypress_path(composePath(cypress_path_, settings_))
        , format(settings_.format)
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
        return {{.name="path", .value=cypress_path}};
    }

    [[nodiscard]] YTsaurusReadTableFormat getOutputFormat() const override { return format; }

    String cypress_path;
    YTsaurusReadTableFormat format;
};

// https://ytsaurus.tech/docs/en/api/commands#get
struct YTsaurusGetQuery : public IYTsaurusQuery
{
    explicit YTsaurusGetQuery(const String & cypress_path_, std::vector<String> attributes_ = {}, const String & transaction_id_ = "")
        : cypress_path(cypress_path_), attributes(std::move(attributes_)), transaction_id(transaction_id_) {}

    static String buildParameters(const String & path, const std::vector<String> & attributes, const String & transaction_id = "")
    {
        String transaction = transaction_id.empty() ? String{} : fmt::format(";transaction_id={}", ysonQuote(transaction_id));
        return fmt::format("{{path={};attributes={}{}}}", ysonQuote(path), ysonList(attributes), transaction);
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
        return attributes.empty() ? String{} : buildParameters(cypress_path, attributes, transaction_id);
    }

    String cypress_path;
    std::vector<String> attributes;
    String transaction_id;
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

// https://ytsaurus.tech/docs/en/api/commands#select_rows
struct YTsaurusSelectRowsQuery : public IYTsaurusHeavyQuery
{
    explicit YTsaurusSelectRowsQuery(const String & table_path_, const String & columns_str_)
        : table_path(table_path_) , column_names_str(columns_str_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "select_rows";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] String constructQuery() const
    {
        return fmt::format("{} from [{}]", column_names_str, table_path);
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="query", .value=constructQuery()}};
    }
    String table_path;
    String column_names_str;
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
