/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_CHUNK_CODEC_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_CHUNK_CODEC_HPP

#include <cstddef>
#include <string>
#include <string_view>

#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/tile_view.hpp"

namespace tinylamb {

// Estimates the in-memory footprint (bytes) of `chunk`, including column
// buffers, variable-length string/nested Value payloads, and row positions.
[[nodiscard]] size_t EstimateChunkMemoryBytes(const DataChunk& chunk) noexcept;

// Appends one encoded chunk to `dst`, preserving any existing prefix.
// The payload includes column types and flags, positions, nulls, collation,
// and column data. Fallback values also carry their individual tags.
// When Zstd is enabled, the encoded payload is at least 32 KiB, lightweight
// columnar encoding has not already shrunk it by at least 25%, and it shrinks
// by more than 12.5% (including header), wraps it in a Zstd level-1 frame.
[[nodiscard]] Status EncodeDataChunk(const DataChunk& chunk, std::string* dst);

class QueryMemoryCharge;
struct ChunkDecodeOptions {
  size_t max_decoded_bytes{0};
  // Callers that materialize rows immediately need no pruning statistics.
  bool populate_zone_maps{true};
  // Optional reservation retained by the caller for the chunk's lifetime.
  QueryMemoryCharge* charge{nullptr};
};

// Decodes one DataChunk emitted by `EncodeDataChunk` from `src`. On success,
// replaces `chunk_out` and advances `src`. A malformed payload leaves `src`
// at the original position and clears `chunk_out`. A nonzero limit bounds
// the estimated expanded payload, including compressed strings and nested
// values, before materializing data from an untrusted frame.
[[nodiscard]] Status DecodeDataChunk(std::string_view* src,
                                     DataChunk* chunk_out,
                                     ChunkDecodeOptions options = {});

// Writes one or more framed DataChunks into `SpillSegmentWriter`:
//   [uint32_t frame_bytes][chunk_payload]
// Splits rows into contiguous ranges to fit the codec's row limit and any
// nonzero `max_frame_bytes` limit. A single oversized row can exceed the byte
// limit.
[[nodiscard]] Status WriteDataChunk(SpillSegmentWriter* writer,
                                    const DataChunk& chunk,
                                    std::string* scratch_buffer = nullptr,
                                    size_t max_frame_bytes = 0);

// Reads the next framed DataChunk from `SpillSegmentReader`.
// Returns `false` cleanly when `reader->Eof()` before reading the frame header.
// Defaults `populate_zone_maps` to `false` since sequential spill readers
// rarely prune decoded frames; pass `ChunkDecodeOptions{.populate_zone_maps =
// true}` to rebuild zone maps.
[[nodiscard]] StatusOr<bool> ReadDataChunk(
    SpillSegmentReader* reader, DataChunk* chunk_out,
    std::string* scratch_buffer = nullptr,
    ChunkDecodeOptions options = {.populate_zone_maps = false});

// Estimates the in-memory footprint (bytes) of `tile`, including column
// descriptors, buffers, out-of-line (>12B) StringSlice payloads, boxed Value
// heap payloads, selection vector, and RowPositions (saturating).
[[nodiscard]] size_t EstimateTileMemoryBytes(const TileView& tile) noexcept;

// TileView helpers over the canonical chunk spill wire format (1-bit LSB-first
// NULL bitmap, 1 = SQL NULL, zero-padded trailing bits). `EncodeTile` resolves
// any lazy selection (including `kNullRowIndex`) and rejects unresolved
// `kRowRef` columns.
[[nodiscard]] Status EncodeTile(const TileView& tile, std::string* dst);

// Decodes one frame emitted by `EncodeTile`/`EncodeDataChunk` into `tile_out`
// backed by `arena`. When `options.charge` is non-null, it bounds the decode;
// if `arena.Billing() == TileArenaBilling::kGrantOrGlobal`, the temporary
// decode charge is released once `arena` owns the tile (avoiding
// double-charging), whereas `kExternallyAccounted` retains it for the caller.
[[nodiscard]] Status DecodeTile(std::string_view* src, TileArena& arena,
                                TileView* tile_out,
                                ChunkDecodeOptions options = {});

// Writes one or more framed chunks for `tile` into `writer`, slicing tiles
// larger than `kDefaultVectorSize` before materializing so spill scratch stays
// bounded to one vector batch.
[[nodiscard]] Status WriteTile(SpillSegmentWriter* writer, const TileView& tile,
                               std::string* scratch_buffer = nullptr,
                               size_t max_frame_bytes = 0);

// Reads the next framed chunk from `reader` into `tile_out` backed by `arena`.
// Returns `false` cleanly (and resets `tile_out`) on EOF. Defaults
// `populate_zone_maps` to `false` for sequential spill reads.
[[nodiscard]] StatusOr<bool> ReadTile(SpillSegmentReader* reader,
                                      TileArena& arena, TileView* tile_out,
                                      std::string* scratch_buffer = nullptr,
                                      ChunkDecodeOptions options = {
                                          .populate_zone_maps = false});

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_CHUNK_CODEC_HPP
