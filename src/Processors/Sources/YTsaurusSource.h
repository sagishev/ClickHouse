#pragma once

#include "config.h"

#if USE_YTSAURUS
#include <Interpreters/Context_fwd.h>
#include <Processors/ISource.h>
#include <Core/YTsaurus/YTsaurusClient.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/Impl/JSONEachRowRowInputFormat.h>
#include <Storages/YTsaurus/YTsaurusSettings.h>
#include <QueryPipeline/Pipe.h>
#include <algorithm>
#include <cstddef>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <memory>
#include <vector>

namespace DB
{

/// Number of rows of the next `lookup_rows` request payload that starts at row `offset` of a lookup input block with
/// `total_rows` rows. `chunk_size == 0` means unlimited, i.e. all the remaining rows go into a single request.
/// Returns zero when there is nothing left to request, so an empty input never produces a request at all.
inline size_t lookupChunkRows(size_t total_rows, size_t offset, size_t chunk_size)
{
    if (offset >= total_rows)
        return 0;
    const size_t rows_left = total_rows - offset;
    return chunk_size ? std::min(chunk_size, rows_left) : rows_left;
}

struct YTsaurusTableSourceOptions
{
    YTsaurusSettings settings;
    /// The whole payload of a selective load. It is split into `lookup_max_rows_per_query` sized requests lazily by
    /// `YTsaurusTableSourceDynamicTableLookup`, so neither the number of pipeline sources nor the number of
    /// materialized `Block` objects depends on the chunk size.
    std::optional<Block> lookup_input_block = std::nullopt;
    std::optional<String> select_rows_columns = std::nullopt;
    YTsaurusTableLockPtr table_lock = nullptr;
    bool check_types_allow_nullable = false;
    ThrottlerPtr lookup_throttler = nullptr;
    String read_table_columns_attr = "";
    std::optional<YTsaurusKeyRanges> read_table_key_ranges = std::nullopt;
    /// Makes a static table source read a sequence of tasks instead of one range: it fills the path and the settings of
    /// the next `read_table`, or returns false when there are no more tasks. Used on the nodes of `ytsaurusCluster`.
    std::function<bool(String & cypress_path, YTsaurusReadTableSettings & read_table_settings)> next_read_task = nullptr;
};

/// Opens the first `read_table` of every stream of one read at once, in background, on the first `generate` of any of
/// them. Opening a `read_table` waits for the masters of YTsaurus (about 100 ms on a loaded cluster), and the query can
/// have fewer threads than streams (the fair share of the CPU slots): then the streams would wait one after another.
class YTsaurusStreamsOpener
{
public:
    struct Stream
    {
        /// False when the stream got no task of `ytsaurusCluster`.
        bool has_task = false;
        String cypress_path;
        YTsaurusReadTableSettings read_table_settings;
        ReadBufferPtr read_buffer;
        std::unique_ptr<OpenTelemetry::ManualSpan> read_span;
    };
    using Open = std::function<Stream()>;

    /// While the pipeline is built. Returns the index of the stream.
    size_t add(Open open);

    /// Starts opening all the streams if it is the first call, and waits for the stream `index`.
    Stream take(size_t index);

    /// Waits for the streams that are being opened: their jobs use the callbacks of the query.
    ~YTsaurusStreamsOpener();

private:
    std::mutex mutex;
    std::vector<Open> opens;
    std::vector<std::future<Stream>> streams;
};

class YTsaurusTableSourceStaticTable final : public ISource
{
public:
    YTsaurusTableSourceStaticTable(
        YTsaurusClientPtr client_, const String & cypress_path, const YTsaurusReadTableSettings & read_table_settings_, const YTsaurusTableSourceOptions & source_options_, const SharedHeader & sample_block_, const UInt64 & max_block_size_);
    ~YTsaurusTableSourceStaticTable() override = default;

    String getName() const override { return "YTsaurusTableSourceStaticTable"; }

    /// The first `read_table` of this source is opened by `opener` together with the ones of the other sources.
    void setOpener(std::shared_ptr<YTsaurusStreamsOpener> opener_);

private:
    Chunk generate() override;
    Chunk generateJson();
    Chunk generateArrow();
    bool takeReadTask();
    bool takeOpenedStream();

    YTsaurusClientPtr client;
    /// Not const: with `next_read_task` every task replaces them.
    String cypress_path;
    YTsaurusReadTableSettings read_table_settings;
    const YTsaurusTableSourceOptions source_options;
    const SharedHeader sample_block;
    const UInt64 max_block_size;

    std::unique_ptr<JSONEachRowRowInputFormat> json_row_format;
    std::unique_ptr<IInputFormat> arrow_input_format;
    ReadBufferPtr read_buffer;
    std::unique_ptr<OpenTelemetry::ManualSpan> read_span;
    size_t read_rows = 0;
    /// With `next_read_task`: whether a task is being read, and how many were taken.
    bool reading_task = false;
    size_t read_tasks = 0;

    std::shared_ptr<YTsaurusStreamsOpener> opener;
    size_t opener_index = 0;
};

class YTsaurusTableSourceDynamicTableSelect final : public ISource
{
public:
    YTsaurusTableSourceDynamicTableSelect(
        YTsaurusClientPtr client_,
        const String & cypress_path,
        const SharedHeader & sample_block_,
        const UInt64 & max_block_size_,
        bool format_skip_unknown_columns_,
        std::optional<String> select_rows_columns_,
        const YTsaurusSelectRowsOptions & select_rows_options_,
        UInt64 page_size,
        YTsaurusClient::PaginationInfo * pagination_table,
        YTsaurusTableLockPtr table_lock_);
        ~YTsaurusTableSourceDynamicTableSelect() override = default;

    String getName() const override { return "YTsaurusTableSourceDynamicTableSelect"; }

private:
    struct Pagination
    {
        const UInt64 page_size;
        UInt64 rows_left = 0;
        String key;
        String order_by_limit;
        String cursor;
        VectorWithMemoryTracking<YTsaurusClient::PaginationInfo::Tablet> tablets;
        size_t tablet_index = 0;
    };

    Chunk generate() override;
    Chunk readChunk();
    bool preparePage(Pagination & page);

    YTsaurusClientPtr client;
    const String cypress_path;
    SharedHeader sample_block;
    UInt64 max_block_size;
    FormatSettings format_settings;
    std::unique_ptr<Pagination> pagination;
    std::optional<String> select_rows_columns;
    YTsaurusSelectRowsOptions select_rows_options;
    YTsaurusTableLockPtr table_lock;
    ReadBufferPtr read_buffer;
    std::unique_ptr<JSONEachRowRowInputFormat> json_row_format;
};

class YTsaurusTableSourceDynamicTableLookup final : public ISource
{
public:
    YTsaurusTableSourceDynamicTableLookup(
        YTsaurusClientPtr client_,
        const String & cypress_path,
        const SharedHeader & sample_block_,
        const UInt64 & max_block_size_,
        bool format_skip_unknown_columns_,
        Block lookup_input_block_,
        size_t lookup_max_rows_per_query_,
        ThrottlerPtr lookup_throttler_,
        YTsaurusTableLockPtr table_lock_);
    ~YTsaurusTableSourceDynamicTableLookup() override = default;

    String getName() const override { return "YTsaurusTableSourceDynamicTableLookup"; }

private:
    Chunk generate() override;

    YTsaurusClientPtr client;
    const String cypress_path;
    const SharedHeader sample_block;
    UInt64 max_block_size;
    FormatSettings format_settings;
    /// The whole lookup payload. A single source issues the `lookup_rows` requests for its slices of at most
    /// `lookup_max_rows_per_query` rows sequentially, cutting every slice out only right before its request, so that
    /// neither the number of pipeline sources nor the amount of memory held at once depends on the chunk size.
    Block lookup_input_block;
    size_t lookup_max_rows_per_query;
    size_t next_row = 0;
    ThrottlerPtr lookup_throttler;
    YTsaurusTableLockPtr table_lock;
    ReadBufferPtr read_buffer;
    std::unique_ptr<JSONEachRowRowInputFormat> json_row_format;
};

struct YTsaurusResolvedTable
{
    String cypress_path;
    YTsaurusNodeAttributes attributes;
    YTsaurusTableLockPtr table_lock;
};

struct YTsaurusSourceFactory
{
    static YTsaurusResolvedTable resolveTable(YTsaurusClientPtr client, const String & cypress_path, const YTsaurusSettings & settings);

    static Pipe
    createPipe(YTsaurusClientPtr client, const String & cypress_path, YTsaurusTableSourceOptions source_options, const SharedHeader & sample_block, UInt64 max_block_size, UInt64 max_streams);

    static Pipe createPipe(
        YTsaurusClientPtr client,
        const YTsaurusResolvedTable & table,
        const String & table_cypress_path,
        YTsaurusTableSourceOptions source_options,
        const SharedHeader & sample_block,
        UInt64 max_block_size,
        UInt64 max_streams);
};

}
#endif
