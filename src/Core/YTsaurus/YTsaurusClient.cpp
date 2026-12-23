#include "config.h"
#if USE_YTSAURUS
#include <Core/YTsaurus/YTsaurusClient.h>

#include <IO/HTTPCommon.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/ReadHelpers.h>
#include <Formats/formatBlock.h>
#include <Core/Block.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/StringUtils.h>
#include <Core/Settings.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ColumnsDescription.h>
#include <DataTypes/convertYTsaurusDataType.h>

#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Common/ProfileEvents.h>


#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <ranges>
#include <unordered_map>
#include <utility>


namespace ProfileEvents
{
    extern const Event YTsaurusLookupThrottled;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int LOGICAL_ERROR;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

static const std::vector<String> TABLE_ATTRIBUTES_TO_FETCH = {"id", "type", "dynamic", "schema", "row_count", "data_weight", "revision"};
static constexpr size_t MAX_TRACE_PARAMETERS_SIZE = 16384;

namespace Setting
{
    extern const SettingsUInt64 max_http_get_redirects;
}

static String authorizationHeaderValue(std::string_view oauth_token)
{
    return fmt::format("OAuth {}", oauth_token);
}

String ytsaurusReadTableFormatName(YTsaurusReadTableFormat format)
{
    switch (format)
    {
        case YTsaurusReadTableFormat::Json:
            return "json";
        case YTsaurusReadTableFormat::Arrow:
            return "arrow";
        case YTsaurusReadTableFormat::JsonWithTypes:
            return "json_with_types";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected YTsaurus read_table format: {}", static_cast<int>(format));
}

YTsaurusClient::YTsaurusClient(ContextPtr context_, const ConnectionInfo & connection_info_)
    : context(context_), connection_info(connection_info_), log(getLogger("YTsaurusClient"))
{
    checkHeaders(context, connection_info.oauth_token);
}

void YTsaurusClient::checkHeaders(const ContextPtr & context, std::string_view oauth_token)
{
    HTTPHeaderEntries headers{{"Authorization", authorizationHeaderValue(oauth_token)}};
    context->getHTTPHeaderFilter().checkHeaders(headers);
}

YTsaurusClient::YTsaurusClient(const YTsaurusClient & other)
    : context(other.context)
    , connection_info(other.connection_info)
    , log(getLogger("YTsaurusClient"))
{
}

ReadBufferPtr YTsaurusClient::readTable(const String & cypress_path, const YTsaurusReadTableSettings & settings)
{
    YTsaurusQueryPtr read_table_query(new YTsaurusReadTableQuery(cypress_path, settings));
    return executeQuery(read_table_query);
}

String YTsaurusClient::startTx(size_t timeout_ms)
{
    YTsaurusQueryPtr start_tx_query(new YTsaurusStartTxQuery(timeout_ms));
    Poco::JSON::Object::Ptr result = executeStructuredQuery(start_tx_query).extract<Poco::JSON::Object::Ptr>();
    return result->getValue<String>("transaction_id");
}

void YTsaurusClient::commitTx(const String & transaction_id)
{
    YTsaurusQueryPtr commit_tx_query(new YTsaurusCommitTxQuery(transaction_id));
    executeQuery(commit_tx_query);
}

namespace
{

/// Converts a value of the JSON format with `annotate_with_types=%true;stringify=%true` back to YSON text:
/// a scalar is `{"$type": "uint64", "$value": "5"}`, a node with attributes is `{"$attributes": {...}, "$value": ...}`
/// and an entity is `null`.
String typedJsonToYson(const Poco::Dynamic::Var & value)
{
    if (value.isEmpty())
        return "#";

    if (value.type() == typeid(Poco::JSON::Array::Ptr))
    {
        String out = "[";
        for (const Poco::Dynamic::Var & item : *value.extract<Poco::JSON::Array::Ptr>())
            out += typedJsonToYson(item) + ";";
        return out + "]";
    }

    if (value.type() != typeid(Poco::JSON::Object::Ptr))
        return ysonQuote(value.toString());

    const Poco::JSON::Object::Ptr & object = value.extract<Poco::JSON::Object::Ptr>();
    auto map_items = [](const Poco::JSON::Object::Ptr & map)
    {
        String out;
        for (const auto & [key, item] : *map)
            out += fmt::format("{}={};", ysonQuote(key), typedJsonToYson(item));
        return out;
    };

    if (!object->has("$value"))
        return "{" + map_items(object) + "}";

    String attributes;
    if (object->has("$attributes"))
        attributes = "<" + map_items(object->getObject("$attributes")) + ">";

    const Poco::Dynamic::Var & inner = object->get("$value");
    if (!object->has("$type"))
        return attributes + typedJsonToYson(inner);

    const String type = object->getValue<String>("$type");
    const String text = inner.toString();
    if (type == "string")
        return attributes + ysonQuote(text);
    if (type == "int64" || type == "double")
        return attributes + text;
    if (type == "uint64")
        return attributes + text + "u";
    if (type == "boolean")
        return attributes + (text == "true" ? "%true" : "%false");
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected YTsaurus value type `{}` in a typed JSON response", type);
}

}

std::vector<YTsaurusClient::TablePartition> YTsaurusClient::partitionTable(
    const String & rich_path, UInt64 data_weight_per_partition, UInt64 max_partition_count, const String & transaction_id)
{
    YTsaurusQueryPtr query(new YTsaurusPartitionTablesQuery(rich_path, data_weight_per_partition, max_partition_count, transaction_id));
    Poco::JSON::Object::Ptr result = executeStructuredQuery(query).extract<Poco::JSON::Object::Ptr>();
    Poco::JSON::Array::Ptr partitions = result->getArray("partitions");
    if (!partitions)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected YTsaurus partition_tables response for {}", rich_path);

    auto statistic = [](const Poco::JSON::Object::Ptr & statistics, const String & name) -> UInt64
    {
        if (!statistics || !statistics->has(name))
            return 0;
        const Poco::Dynamic::Var & item = statistics->get(name);
        if (item.type() == typeid(Poco::JSON::Object::Ptr))
            return std::stoull(item.extract<Poco::JSON::Object::Ptr>()->getValue<String>("$value"));
        return item.convert<UInt64>();
    };

    std::vector<TablePartition> out;
    out.reserve(partitions->size());
    for (const Poco::Dynamic::Var & partition_var : *partitions)
    {
        const Poco::JSON::Object::Ptr & partition = partition_var.extract<Poco::JSON::Object::Ptr>();
        Poco::JSON::Array::Ptr table_ranges = partition->getArray("table_ranges");
        if (!table_ranges || table_ranges->size() != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected `table_ranges` in a YTsaurus partition_tables response for {}", rich_path);

        Poco::JSON::Object::Ptr table_range = table_ranges->getObject(0);
        Poco::JSON::Object::Ptr attributes = table_range->has("$attributes") ? table_range->getObject("$attributes") : nullptr;
        if (!attributes || !attributes->has("ranges"))
            throw Exception(ErrorCodes::INCORRECT_DATA, "No `ranges` in a YTsaurus partition_tables response for {}", rich_path);

        Poco::JSON::Object::Ptr statistics = partition->has("aggregate_statistics") ? partition->getObject("aggregate_statistics") : nullptr;
        out.push_back({
            .ranges_attribute = "ranges=" + typedJsonToYson(attributes->get("ranges")),
            .data_weight = statistic(statistics, "data_weight"),
            .row_count = statistic(statistics, "row_count"),
        });
    }
    return out;
}

YTsaurusNodeType YTsaurusClient::getNodeType(const String & cypress_path)
{
    return getNodeAttributes(cypress_path).type;
}

YTsaurusNodeAttributes YTsaurusClient::parseNodeAttributes(const Poco::JSON::Object::Ptr & attributes)
{
    if (!attributes->has("type"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect json with yt attributes, no field 'type'.");

    YTsaurusNodeAttributes result;
    const String type = attributes->getValue<String>("type");
    if (type == "table" || type == "replicated_table")
    {
        if (!attributes->has("dynamic"))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect json with yt attributes, no field 'dynamic'.");
        result.type = attributes->getValue<bool>("dynamic") ? YTsaurusNodeType::DYNAMIC_TABLE : YTsaurusNodeType::STATIC_TABLE;
    }
    if (attributes->has("id"))
        result.id = attributes->getValue<String>("id");
    if (attributes->has("revision"))
        result.revision = attributes->getValue<UInt64>("revision");
    if (attributes->has("row_count"))
        result.row_count = attributes->getValue<size_t>("row_count");
    if (attributes->has("data_weight"))
        result.data_weight = attributes->getValue<UInt64>("data_weight");
    if (attributes->has("schema"))
        result.schema = attributes->getObject("schema");
    return result;
}

YTsaurusNodeAttributes YTsaurusClient::getNodeAttributes(const String & cypress_path, const String & transaction_id, const String & read_from)
{
    YTsaurusQueryPtr get_query(new YTsaurusGetQuery(cypress_path, TABLE_ATTRIBUTES_TO_FETCH, transaction_id, read_from));
    Poco::JSON::Object::Ptr result = executeStructuredQuery(get_query).extract<Poco::JSON::Object::Ptr>();
    return parseNodeAttributes(result->getObject("value")->getObject("$attributes"));
}

std::pair<YTsaurusLockResult, YTsaurusNodeAttributes> YTsaurusClient::lockAndGetNodeAttributes(const String & cypress_path, const String & transaction_id)
{
    YTsaurusQueryPtr batch_query(new YTsaurusExecuteBatchQuery({
        buildSnapshotLockRequest(cypress_path, transaction_id),
        buildGetRequest(cypress_path, TABLE_ATTRIBUTES_TO_FETCH),
    }));
    Poco::JSON::Object::Ptr batch = executeStructuredQuery(batch_query).extract<Poco::JSON::Object::Ptr>();
    Poco::JSON::Array::Ptr results = batch->getArray("results");
    if (!results || results->size() != 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected YTsaurus execute_batch response for {}", cypress_path);

    std::vector<Poco::JSON::Object::Ptr> outputs;
    for (size_t index = 0; index < results->size(); ++index)
    {
        Poco::JSON::Object::Ptr result = results->getObject(static_cast<unsigned>(index));
        if (result->has("error"))
        {
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "YTsaurus request for {} failed: {}",
                cypress_path, result->getObject("error")->stringify());
        }
        outputs.push_back(result->getObject("output"));
    }

    YTsaurusLockResult lock_result{
        .lock_id = outputs[0]->getValue<String>("lock_id"),
        .node_id = outputs[0]->getValue<String>("node_id"),
        .revision = outputs[0]->getValue<UInt64>("revision"),
    };
    return {lock_result, parseNodeAttributes(outputs[1]->getObject("value")->getObject("$attributes"))};
}

ReadBufferPtr YTsaurusClient::selectRows(
    const String & cypress_path, const String & column_names_str, const YTsaurusSelectRowsOptions & options)
{
    return executeQuery(std::make_shared<YTsaurusSelectRowsQuery>(cypress_path, column_names_str, options));
}

ReadBufferPtr YTsaurusClient::selectRows(
    const String & cypress_path, const ColumnsWithTypeAndName & columns, const YTsaurusSelectRowsOptions & options)
{
    String columns_names_str;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        columns_names_str += columns[i].name;
        if (i + 1 != columns.size())
            columns_names_str += ", ";
    }
    return selectRows(cypress_path, columns_names_str, options);
}


ReadBufferPtr YTsaurusClient::lookupRows(const String & cypress_path, const Block & lookup_block_input, ThrottlerPtr lookup_throttler)
{
    YTsaurusQueryPtr lookup_rows_query(new YTsaurusLookupRows(cypress_path));
    auto out_callback = [lookup_block_input, this](WriteBuffer & out)
    {
        FormatSettings format_settings;
        format_settings.json.quote_64bit_integers = false;
        auto output_format = context->getOutputFormat("JSONEachRow", out, lookup_block_input.cloneEmpty(), format_settings);
        formatBlock(output_format, lookup_block_input);
    };
    /// The throttler is passed down to `executeQuery` so that every real `lookup_rows` HTTP attempt, including retries
    /// against other http proxies, consumes its own token; otherwise one logical lookup could exceed the limit on failover.
    return executeQuery(lookup_rows_query, std::move(out_callback), lookup_throttler);
}

ReadBufferPtr YTsaurusClient::executeQuery(const YTsaurusQueryPtr & query, const ReadWriteBufferFromHTTP::OutStreamCallback&& out_callback, const ThrottlerPtr & request_throttler)
{
    String last_error = "No HTTP proxies";
    for (size_t num_try = 0; num_try < connection_info.http_proxy_urls.size(); ++num_try)
    {
        size_t url_index = (recently_used_url_index.load(std::memory_order_relaxed) + num_try) % connection_info.http_proxy_urls.size();
        URI host_for_request(connection_info.http_proxy_urls[url_index].c_str());
        OpenTelemetry::SpanHolder span(fmt::format("YTsaurus::{}", query->getQueryName()), OpenTelemetry::SpanKind::CLIENT);
        try
        {
            if (connection_info.enable_heavy_proxy_redirection && query->isHeavyQuery())
                host_for_request = getHeavyProxyURI(host_for_request);
            span.addAttribute("yt.proxy", host_for_request.getHost());

            const auto api_version = query->getApiVersion().value_or(connection_info.api_version);
            host_for_request.setPath(fmt::format("/api/{}/{}", api_version, query->getQueryName()));

            String trace_parameters = query->getParametersHeader();
            for (const auto & query_param : query->getQueryParameters())
            {
                host_for_request.addQueryParameter(query_param.name, query_param.value);
                trace_parameters += fmt::format("{}{}={}", trace_parameters.empty() ? "" : " ", query_param.name, query_param.value);
            }
            if (trace_parameters.size() > MAX_TRACE_PARAMETERS_SIZE)
                trace_parameters = trace_parameters.substr(0, MAX_TRACE_PARAMETERS_SIZE) + "...";
            span.addAttribute("yt.parameters", trace_parameters);
            LOG_TRACE(log, "URI {} , query type {}", host_for_request.toString(), query->getQueryName());

            /// `throttle` returns true only when the request was actually blocked (slept) to conform to the rate limit,
            /// so `YTsaurusLookupThrottled` counts requests that were really throttled rather than every request that passed through.
            if (request_throttler && request_throttler->throttle(1))
                ProfileEvents::increment(ProfileEvents::YTsaurusLookupThrottled);

            auto buf = createQueryRWBuffer(
                host_for_request, out_callback, query->getHTTPMethod(), query->getOutputFormat(), query->getParametersHeader(),
                query->getYsonParameters());
            recently_used_url_index.store(url_index, std::memory_order_relaxed);
            return buf;
        }
        catch (const HTTPException & e)
        {
            /// A 4xx answer (no such node, bad request, access denied) would be the same from any other proxy, so report it as is.
            /// 429 is the proxy's own request queue overflow, another proxy may accept the request.
            span.addAttribute(e);
            const auto status = e.getHTTPStatus();
            if (status >= Poco::Net::HTTPResponse::HTTP_BAD_REQUEST && status < Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR
                && status != Poco::Net::HTTPResponse::HTTP_TOO_MANY_REQUESTS)
                throw;

            last_error = scrubRequestCredentials(e.displayText(), host_for_request.toString(), {String(connection_info.oauth_token)});
            LOG_WARNING(log, "Error while creating connection with {}, will try to use another http proxy if there are any. Exception: {}",
                connection_info.http_proxy_urls[url_index], last_error);
        }
        catch (const Exception & e)
        {
            span.addAttribute(e);
            last_error = scrubRequestCredentials(e.displayText(), host_for_request.toString(), {String(connection_info.oauth_token)});
            LOG_WARNING(log, "Error while creating connection with {}, will try to use another http proxy if there are any. Exception: {}",
                connection_info.http_proxy_urls[url_index], last_error);
        }
    }
    throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "All YTsaurus HTTP proxy attempts failed: {}", last_error);
}

namespace
{

/// The heavy proxies of each `/hosts` URL, shared by all the queries for a few seconds: the streams of the queries take
/// them in turn, so that the heavy reads of a query spread over all the proxies instead of the first of the list.
struct HeavyProxies
{
    std::chrono::steady_clock::time_point updated;
    std::vector<String> hosts;
};

constexpr auto HEAVY_PROXIES_TTL = std::chrono::seconds(5);
std::mutex heavy_proxies_mutex;
std::unordered_map<String, HeavyProxies> heavy_proxies;
std::atomic<size_t> next_heavy_proxy = 0;

}

YTsaurusClient::URI YTsaurusClient::getHeavyProxyURI(const URI& uri)
{
    URI list_of_proxies_uri(uri);
    list_of_proxies_uri.setPath("/hosts");
    const String key = list_of_proxies_uri.toString();

    std::vector<String> hosts;
    {
        std::lock_guard lock(heavy_proxies_mutex);
        auto it = heavy_proxies.find(key);
        if (it != heavy_proxies.end() && std::chrono::steady_clock::now() - it->second.updated < HEAVY_PROXIES_TTL)
            hosts = it->second.hosts;
    }

    if (!hosts.empty())
        LOG_TRACE(log, "Get list of heavy proxies from path {}: cached", key);
    else
    {
        OpenTelemetry::SpanHolder span("YTsaurus::hosts", OpenTelemetry::SpanKind::CLIENT);
        LOG_TRACE(log, "Get list of heavy proxies from path {}", key);
        auto buf = createQueryRWBuffer(list_of_proxies_uri, nullptr, "GET");

        // Make sure that there are no recursive calls
        String json_str;
        readJSONArrayInto(json_str, *buf);

        Poco::JSON::Parser parser;
        auto list_of_proxies = parser.parse(json_str).extract<Poco::JSON::Array::Ptr>();
        if (!list_of_proxies || !list_of_proxies->size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't take the list of heavy proxies.");
        for (size_t i = 0; i < list_of_proxies->size(); ++i)
            hosts.push_back(list_of_proxies->getElement<std::string>(static_cast<unsigned>(i)));

        std::lock_guard lock(heavy_proxies_mutex);
        heavy_proxies[key] = HeavyProxies{.updated = std::chrono::steady_clock::now(), .hosts = hosts};
    }

    URI host;
    host.setScheme(uri.getScheme());
    host.setAuthority(hosts[next_heavy_proxy.fetch_add(1, std::memory_order_relaxed) % hosts.size()]);
    return host;
}


static void appendOutputFormatHeaders(HTTPHeaderEntries & http_headers, YTsaurusReadTableFormat output_format, bool encode_utf8)
{
    switch (output_format)
    {
        case YTsaurusReadTableFormat::Json:
        {
            const std::string output_params = fmt::format("<uuid_mode=text_yql;complex_type_mode=positional;decimal_mode=text;encode_utf8={}>", encode_utf8 ? "true" : "false");
            http_headers.push_back({"Accept", "application/json"});
            http_headers.push_back({"Content-Type", "application/json"});
            http_headers.push_back({"X-YT-Output-Format", fmt::format("{}json", output_params)});
            return;
        }
        case YTsaurusReadTableFormat::Arrow:
            http_headers.push_back({"Accept", "application/octet-stream"});
            http_headers.push_back({"X-YT-Output-Format", "arrow"});
            return;
        case YTsaurusReadTableFormat::JsonWithTypes:
            http_headers.push_back({"Accept", "application/json"});
            http_headers.push_back({"Content-Type", "application/json"});
            http_headers.push_back({"X-YT-Output-Format", "<annotate_with_types=%true;stringify=%true>json"});
            return;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected YTsaurus read_table format: {}", static_cast<int>(output_format));
}

ReadBufferPtr YTsaurusClient::createQueryRWBuffer(
    const URI & uri,
    ReadWriteBufferFromHTTP::OutStreamCallback out_callback,
    const std::string & http_method,
    YTsaurusReadTableFormat output_format,
    const String & parameters_header,
    std::string_view yson_parameters)
{
    HTTPHeaderEntries http_headers{
        {"Authorization", authorizationHeaderValue(connection_info.oauth_token)},
        {"X-YT-Header-Format", "<format=text>yson"},
    };
    appendOutputFormatHeaders(http_headers, output_format, connection_info.encode_utf8);
    if (!parameters_header.empty())
        http_headers.push_back({"X-YT-Parameters", parameters_header});

    /// The proxy continues a sampled trace in its own spans (and those of the masters and data nodes it asks), under the
    /// span of this request. Untraced queries send nothing, so YTsaurus does not trace them either.
    const auto & trace_context = OpenTelemetry::CurrentContext();
    if (trace_context.isTraceEnabled())
    {
        http_headers.push_back({"traceparent", trace_context.composeTraceparentHeader()});
        if (!trace_context.tracestate.empty())
            http_headers.push_back({"tracestate", trace_context.tracestate});
    }
    /// The proxy logs every line of a request with its correlation id: the id of the query (of the initial one on the
    /// nodes of `ytsaurusCluster`) finds all the requests of a query in the logs of YTsaurus.
    const ClientInfo & client_info = context->getClientInfo();
    const String & query_id = client_info.initial_query_id.empty() ? context->getCurrentQueryId() : client_info.initial_query_id;
    /// A query id is any string the client chose: one that does not fit in a header line is not sent.
    if (!query_id.empty() && query_id.size() <= 256
        && std::ranges::all_of(query_id, [](char c) { return c >= 0x20 && c < 0x7f; }))
        http_headers.push_back({"X-YT-Correlation-Id", query_id});

    ReadSettings read_settings = context->getReadSettings();
    read_settings.http_settings.make_head_request = false;

    if (!yson_parameters.empty())
    {
        http_headers.emplace_back("X-YT-Input-Format", "yson");
        out_callback = [body = String(yson_parameters)](WriteBuffer & out) { out.write(body.data(), body.size()); };
    }

    Poco::Net::HTTPBasicCredentials creds;
    auto buf = BuilderRWBufferFromHTTP(uri)
                .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                .withMethod(http_method)
                .withSettings(read_settings)
                .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
                .withHostFilter(&context->getRemoteHostFilter())
                .withRedirects(context->getSettingsRef()[Setting::max_http_get_redirects])
                .withOutCallback(out_callback)
                .withHeaders(http_headers)
                .withDelayInit(false)
                .create(creds);

    return ReadBufferPtr(std::move(buf));
}

Poco::Dynamic::Var YTsaurusClient::executeStructuredQuery(YTsaurusQueryPtr query)
{
    auto buf = executeQuery(query);
    String json_str;
    readStringUntilEOF(json_str, *buf);
    Poco::JSON::Parser parser;
    return parser.parse(json_str);
}

Poco::JSON::Object::Ptr YTsaurusClient::getNodeMetadata(const String & cypress_path)
{
    return executeStructuredQuery(std::make_shared<YTsaurusGetQuery>(cypress_path + "/@")).extract<Poco::JSON::Object::Ptr>();
}

Poco::Dynamic::Var YTsaurusClient::getNodeAttribute(const String & cypress_path, const String & attribute_name)
{
    return executeStructuredQuery(std::make_shared<YTsaurusGetQuery>(cypress_path + "/@" + attribute_name));
}

YTsaurusClient::PaginationInfo YTsaurusClient::getPaginationInfo(const String & path)
{
    const auto node = getNodeMetadata(path);
    PaginationInfo result;
    result.type = parseNodeAttributes(node).type;
    if (result.type != YTsaurusNodeType::DYNAMIC_TABLE)
        return result;

    result.id = node->getValue<String>("id");
    const String node_path = "#" + result.id;
    const bool sorted = node->getValue<bool>("sorted");
    if (sorted)
    {
        auto buf = executeQuery(std::make_shared<YTsaurusGenerateTimestampQuery>());
        readIntText(result.timestamp.emplace(), *buf);
        skipWhitespaceIfAny(*buf);
        assertEOF(*buf);
        if (!*result.timestamp)
            throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus returned a zero read timestamp");
    }

    const auto schema = getNodeAttribute(node_path, "schema").extract<Poco::JSON::Object::Ptr>();
    const auto columns = schema ? schema->getArray("$value") : nullptr;
    if (!columns)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Missing schema for YTsaurus table {}", path);

    for (const auto & item : *columns)
    {
        const auto & column = item.extract<Poco::JSON::Object::Ptr>();
        const auto & name = result.column_names.emplace_back(column->getValue<String>("name"));
        if (!column->has("sort_order"))
            continue;

        if (connection_info.encode_utf8 && !std::ranges::all_of(name, isASCII))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Set `encode_utf8` to 0 for YTsaurus pagination with non-ASCII key names");
        if (column->getValue<String>("sort_order") != "ascending")
            throw Exception(ErrorCodes::INCORRECT_DATA, "YTsaurus pagination requires ascending keys, found column {}", name);
        if (column->getValue<String>("type") == "any")
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "YTsaurus pagination requires scalar key columns, but column {} has type {}",
                name, column->optValue<String>("type_v3", "any"));
        result.key_columns.push_back(name);
    }
    if (sorted != !result.key_columns.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Inconsistent YTsaurus sorting metadata for {}", path);
    if (sorted)
        return result;

    auto tablets = getNodeAttribute(node_path, "tablets").extract<Poco::JSON::Array::Ptr>();
    if (!tablets->size())
        return result;

    auto buf = executeQuery(std::make_shared<YTsaurusGetTabletInfosQuery>(node_path, tablets->size()));
    String json;
    readStringUntilEOF(json, *buf);
    auto ranges = Poco::JSON::Parser().parse(json).extract<Poco::JSON::Object::Ptr>()->getArray("tablets");
    if (!ranges || ranges->size() != tablets->size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected row ranges for {} tablets in YTsaurus table {}", tablets->size(), path);
    result.tablets.reserve(tablets->size());
    for (const auto [info, counts] : std::views::zip(*tablets, *ranges))
    {
        const auto & tablet = info.extract<Poco::JSON::Object::Ptr>();
        if (tablet->getValue<size_t>("index") != result.tablets.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected tablet index in YTsaurus table {}", path);
        const auto & range = counts.extract<Poco::JSON::Object::Ptr>();
        const auto begin = range->getValue<Int64>("trimmed_row_count");
        const auto end = range->getValue<Int64>("total_row_count");
        if (begin < 0 || end < begin)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid YTsaurus tablet row range [{}, {})", begin, end);
        result.tablets.push_back({tablet->getValue<String>("tablet_id"), static_cast<UInt64>(begin), static_cast<UInt64>(end)});
    }
    return result;
}

YTsaurusClient::SchemaDescription YTsaurusClient::getTableSchema(const YTsaurusNodeAttributes & attributes)
{
    const Poco::JSON::Object::Ptr & schema_json = attributes.schema;
    if (!schema_json)
        throw Exception(ErrorCodes::INCORRECT_DATA, "No schema in yt table attributes");

    if (!schema_json->has("$attributes"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "No \"$attributes\" property in yt table schema");

    auto schema_attributes = schema_json->get("$attributes").extract<Poco::JSON::Object::Ptr>();
    if (!schema_attributes->has("strict"))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Broken YtSaurus schema json. Missing `strict` field in attributes.");

    bool is_strict = schema_attributes->getValue<bool>("strict");

    // Doesn't make sense to continue, schema isn't strict.
    if (!is_strict)
        return {is_strict, {}};

    if (!schema_json->has("$value"))
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "No \"$value\" property in yt table schema");
    }

    auto columns_array = schema_json->get("$value").extract<Poco::JSON::Array::Ptr>();
    UnorderedMapWithMemoryTracking<String, DataTypePtr> yt_columns;

    for (const auto& yt_column : *columns_array) {
        const auto & yt_column_json = yt_column.extract<Poco::JSON::Object::Ptr>();
        if (!yt_column_json->has("name"))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Broken YtSaurus schema json. Missing `name` field.");

        auto yt_column_name = yt_column_json->getValue<String>("name");
        auto data_type = convertYTSchema(yt_column_json);

        yt_columns.insert({std::move(yt_column_name), data_type});
    }
    return {true, std::move(yt_columns)};
}

std::vector<String> YTsaurusClient::getSortedKeyColumnNames(const YTsaurusNodeAttributes & attributes)
{
    const Poco::JSON::Object::Ptr & schema_json = attributes.schema;
    if (!schema_json || !schema_json->has("$value"))
        return {};

    Poco::JSON::Array::Ptr columns_array = schema_json->get("$value").extract<Poco::JSON::Array::Ptr>();
    std::vector<String> key_columns;
    for (const Poco::Dynamic::Var & yt_column : *columns_array)
    {
        Poco::JSON::Object::Ptr yt_column_json = yt_column.extract<Poco::JSON::Object::Ptr>();
        if (!yt_column_json->has("sort_order"))
            break;
        if (yt_column_json->getValue<String>("sort_order") != "ascending" || !yt_column_json->has("name"))
            return {};
        key_columns.push_back(yt_column_json->getValue<String>("name"));
    }
    return key_columns;
}

bool YTsaurusClient::checkSchemaCompatibility(const YTsaurusNodeAttributes & attributes, const SharedHeader & sample_block, String & reason, bool allow_nullable)
{
    auto yt_schema = getTableSchema(attributes);
    if (!yt_schema.is_strict)
        return true;

    for (const auto & column_type_with_name : sample_block->getColumnsWithTypeAndName())
    {
        auto iter = yt_schema.columns.find(column_type_with_name.name);
        if (iter == yt_schema.columns.end())
        {
            reason = fmt::format("There are no column with name {} in YtSaurus table", column_type_with_name.name);
            return false;
        }
        auto yt_column_type = iter->second;
        if (!isYTSaurusTypesCompatible(column_type_with_name.type, yt_column_type, allow_nullable))
        {
            reason = fmt::format("Column {} types mismatch. YtSaurus converted type {} table column type {}", column_type_with_name.name, yt_column_type->getName(), column_type_with_name.type->getName());
            return false;
        }
    }
    return true;
}

YTsaurusTableLock::YTsaurusTableLock(YTsaurusClientPtr client_, const String & cypress_path_, size_t transaction_timeout_ms)
    : client(client_)
{
    trace_context = OpenTelemetry::CurrentContext();
    transaction_id = client->startTx(transaction_timeout_ms);
    auto [lock_result, attributes] = client->lockAndGetNodeAttributes(cypress_path_, transaction_id);
    lock_id = lock_result.lock_id;
    node_cypress_path = fmt::format("#{}", lock_result.node_id);
    if (attributes.id == lock_result.node_id && attributes.revision == lock_result.revision)
        node_attributes = std::move(attributes);
    else
        node_attributes = client->getNodeAttributes(node_cypress_path, transaction_id);
}

YTsaurusTableLock::~YTsaurusTableLock()
{
    if (!transaction_id.empty())
    {
        OpenTelemetry::TracingContextGuard trace_guard(trace_context);
        try {
            client->commitTx(transaction_id);
        }
        catch (Exception & e)
        {
            LOG_WARNING(getLogger("YTsaurusTableLock"), "Can't commit transaction {}. Leave it. Exception: {}",
                transaction_id, e.displayText());
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("YTsaurusTableLock"), fmt::format("Can't commit transaction {}. Leave it", transaction_id), LogsLevel::warning);
        }
    }
}

}
#endif
