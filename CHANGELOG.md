# Hyparquet-writer Changelog

## [0.18.13]
 - Bump dependencies

## [0.18.12]
 - Bump dependencies

## [0.18.11]
 - Bump dependencies

## [0.18.10]
 - Bump dependencies

## [0.18.9]
 - Bump dependencies

## [0.18.8]
 - Add file-level `offsetIndex` and `columnIndex` options as defaults for every column

## [0.18.7]
 - Bump dependencies

## [0.18.6]
 - Flush between data pages, so an async flush can pause inside a row group

## [0.18.5]
 - Bump dependencies

## [0.18.4]
 - Bump dependencies

## [0.18.3]
 - Add `columnIndex: 'always'` option to write column indexes for single-page chunks
 - Write one empty page for empty column chunks

## [0.18.2]
 - Add `offsetIndex: 'always'` option to write offset indexes for single-page chunks

## [0.18.1]
 - Fix INTEGER logical type bitWidth to be written as i8

## [0.18.0]
 - Add ALP encoding for float and double columns
 - Add FILE logical type support

## [0.17.0]
 - Add `createdBy` option
 - Add `statisticsTruncateLength` option
 - Write column orders and NaN counts
 - Write uncompressed sizes and dictionary page encoding in metadata
 - Reject out-of-range INT64 values
 - Fix statistics for number INT64, FLOAT16 and Date values
 - Fix FLOAT16 rounding and underflow
 - Fix JSON statistics to bound the encoded bytes
 - Fix large string statistics truncation

## [0.16.13]
 - Fix string statistics truncation splitting a code point

## [0.16.12]
 - Add per-column `statistics` option
 - Throw when a codec has no compressor
 - Fix delta binary packed overflow by wrapping deltas at the physical type width
 - Cap bloom filters at `maxBytes` instead of dropping them
 - Round bloom filter size up to a power of two

## [0.16.11]
 - Fix string statistics ordering for non-BMP characters
 - Fix truncated max statistics mutating the caller's Buffer

## [0.16.10]
 - Split data pages only at row boundaries
 - Optimize delta binary packing for constant-delta blocks

## [0.16.9]
 - Fix INT32 DECIMAL statistics encoding
 - Improve built-in Snappy compression window

## [0.16.8]
 - Accept bigint for DECIMAL values and statistics

## [0.16.7]
 - Fix ByteWriter buffer capacity checks

## [0.16.6]
 - Keep large dictionaries when dictionary encoding wins, decoupled from pageSize
 - Write bounding box statistics as explicitly typed doubles

## [0.16.5]
 - Faster delta encoding

## [0.16.4]
 - Support byte arrays in column statistics

## [0.16.3]
 - Fix type resolution under typescript 7

## [0.16.2]
 - Faster delta encoding for INT32 columns

## [0.16.1]
 - Support async iterables (DB cursors, streams) as `parquetWriteRows` input

## [0.16.0]
 - Add `parquetWriteRows` for row-oriented and streaming input (#32)

## [0.15.7]
 - Fix min/max statistics truncation for long values

## [0.15.6]
 - Bound auto-detected variant shredding depth and width

## [0.15.5]
 - Variant array shredding

## [0.15.4]
 - Fix dictionary encoding of byte arrays

## [0.15.3]
 - Per-column compression option

## [0.15.2]
 - Bloom filter support (#30)
 - Fix -0/+0 spec behavior in statistics

## [0.15.1]
 - Omit undefined values from variant objects
 - Optimize variant writing performance

## [0.15.0]
 - Variant logical type with shredding support (#29)

## [0.14.0]
 - Async-capable `Writer` with `finish()` and `flush()` (#28)

## [0.13.1]
 - Fix geospatial bounding box on partial coordinates

## [0.12.3]
 - `Writer.getBytes` for zero copy
 - Dictionary improvements

## [0.12.2]
 - Fix `boundary_order` in column index
 - Fix `first_row_index` on repeated values (#27)
 - Fix invalid parquet on falsy geometry
 - Export `geojsonToWkb`
 - One-pass encode nested values
 - Simplify dremel normalization

## [0.12.1]
 - Fix date conversion to int (#26)
 - Fix crash when timestamp/date values aren't `Date` objects (#24)
 - Parquet default parameters (#22)

## [0.12.0]
 - Nested struct encoding (#21)
 - Default `rowGroupSize = [100, 1000, 10000]`
 - Skip page indexes when there is only one page

## [0.11.2]
 - Fix hyparquet dependency

## [0.11.1]
 - Write indexes at footer
 - Split options for `columnIndex` and `offsetIndex`
 - Fix column / page index alignment

## [0.11.0]
 - Page indexes (column index and offset index)
 - Custom compressors (#19)
 - Limit page size
 - Move `hyparquet` to dev dependencies

## [0.10.1]
 - Fix RLE encoding length (#18)

## [0.10.0]
 - `DELTA_BINARY_PACKED` encoding
 - `BYTE_STREAM_SPLIT` encoding
 - User-controllable encoding options
 - Rename `PageData`
 - Return `ColumnChunk` from `writeColumn`

## [0.9.1]
 - Geospatial stats (#13)
 - Fix JSON serialization of bigints

## [0.9.0]
 - Geospatial logical type (`GEOMETRY` / `GEOGRAPHY`) (#12)
 - `schemaOverrides` supports nested column types
 - Fix thrift encoding when delta > 15

## [0.8.0]
 - Dremel list encoding for repeated types
 - Refactor `ColumnEncoder` to pass around column info

## [0.7.0]
 - Default-only exports (#10)
 - Enable exports for default imports (#9)

## [0.6.1]
 - Handle optional JSON columns

## [0.6.0]
 - `rowGroupSize` can be an array
 - Update hyparquet internals

## [0.5.1]
 - `sideEffects: false` for better tree-shaking
 - Allow null columns to be auto-typed

## [0.5.0]
 - Export node entry by default for better Next.js support
 - Export types
 - Rename `ColumnData` to `ColumnSource`

## [0.4.0]
 - Refactor api to support arbitrary parquet schemas (#3)

## [0.3.5]
 - Float16 support
 - UUID and improved fixed-length byte array support
 - Throw for repeated types (not yet supported)

## [0.3.4]
 - RLE encoding for booleans
 - Check for safe integers
 - Pass `bitWidth` to `writeRleBitPackedHybrid` to avoid re-scanning
 - Round-trip tests

## [0.3.3]
 - Set dictionary threshold to 2

## [0.3.2]
 - Fix statistics writing for dates and decimals

## [0.3.1]
 - Don't write `file_path` (duckdb compatibility)

## [0.3.0]
 - Split out node.js exports

## [0.2.5]
 - Find bitwidth faster for large arrays
 - TPCH benchmark

## [0.2.4]
 - Fix offset handling for `fileWriter`

## [0.2.3]
 - Split out `writeDataPageV2`
 - Move helpers to `datapage.js`

## [0.2.2]
 - Fix `DATE` converted type
 - Fixed-length byte array decimals

## [0.2.1]
 - Support more `SchemaElement` options
 - Unconvert decimal type
 - Fix metadata thrift encoding

## [0.2.0]
 - `FileWriter`
 - Float support

## [0.1.7]
 - BYO `Writer`
 - Streaming writer

## [0.1.6]
 - `rowGroupSize` option
 - Write statistics
 - Type thrift
 - Move `convert` to `unconvert` and test it

## [0.1.5]
 - Use constants from hyparquet

## [0.1.4]
 - `key_value_metadata` option

## [0.1.3]
 - Allow specifying column type

## [0.1.2]
 - Dictionary encoding
 - Optional compression flag

## [0.1.1]
 - Snappy compression
 - Nullable columns
 - Choose best of RLE or bit-packed for hybrid encoding
 - Handle byte array vs string
 - Date and JSON types

## [0.1.0]
 - Initial release
