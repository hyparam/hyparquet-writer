import { writeBlooms } from './bloom.js'
import { writeColumnPages } from './column.js'
import { encodeNestedValues } from './dremel.js'
import { writeIndexes } from './indexes.js'
import { writeMetadata } from './metadata.js'
import { schemaPathResolver } from './schema.js'
import { snappyCompress } from './snappy.js'
import { encodeVariantColumn } from './variant.js'

/**
 * @import {ColumnChunk, CompressionCodec, FileMetaData, KeyValue, RowGroup, SchemaElement, SchemaTree} from 'hyparquet'
 * @import {ColumnEncoder, ColumnSource, Compressors, PageIndexes, Writer} from '../src/types.js'
 */

/**
 * ParquetWriter class allows incremental writing of parquet files.
 */
export class ParquetWriter {
  /**
   * @param {object} options
   * @param {Writer} options.writer
   * @param {SchemaElement[]} options.schema
   * @param {CompressionCodec} [options.codec]
   * @param {Compressors} [options.compressors]
   * @param {boolean} [options.statistics]
   * @param {number} [options.statisticsTruncateLength]
   * @param {boolean | 'always'} [options.columnIndex]
   * @param {boolean | 'always'} [options.offsetIndex]
   * @param {1 | 2} [options.dataPageVersion]
   * @param {KeyValue[]} [options.kvMetadata]
   * @param {string} [options.createdBy]
   */
  constructor({ writer, schema, codec = 'SNAPPY', compressors, statistics = true, statisticsTruncateLength, columnIndex = false, offsetIndex = true, dataPageVersion = 2, kvMetadata, createdBy = 'hyparquet' }) {
    if (statisticsTruncateLength !== undefined && statisticsTruncateLength !== Infinity &&
      !(Number.isInteger(statisticsTruncateLength) && statisticsTruncateLength > 0)) {
      throw new Error('statisticsTruncateLength must be a positive integer or Infinity')
    }
    if (dataPageVersion !== 1 && dataPageVersion !== 2) {
      throw new Error('dataPageVersion must be 1 or 2')
    }
    this.writer = writer
    /** @type {SchemaElement[]} */
    this.schema = schema
    /** @type {CompressionCodec} */
    this.codec = codec
    // Include built-in snappy as fallback
    this.compressors = { SNAPPY: snappyCompress, ...compressors }
    this.statistics = statistics
    this.statisticsTruncateLength = statisticsTruncateLength
    /** @type {boolean | 'always'} */
    this.columnIndex = columnIndex
    /** @type {boolean | 'always'} */
    this.offsetIndex = offsetIndex
    /** @type {1 | 2} */
    this.dataPageVersion = dataPageVersion
    /** @type {KeyValue[] | undefined} */
    this.kvMetadata = kvMetadata
    this.createdBy = createdBy

    /** @type {RowGroup[]} */
    this.row_groups = []
    this.num_rows = 0n

    /** @type {PageIndexes[]} */
    this.pendingIndexes = []

    // write header PAR1
    this.writer.appendUint32(0x31524150)
  }

  /**
   * Write data to the file.
   * Will split data into row groups of the specified size.
   * Calls writer.flush() (if defined) after each row group, and between the
   * data pages inside one; if it returns a Promise, encoding waits for it
   * before going on.
   *
   * @param {object} options
   * @param {ColumnSource[]} options.columnData
   * @param {number | number[]} [options.rowGroupSize]
   * @param {number} [options.pageSize]
   * @param {number} [options.dictionarySize]
   * @returns {void | Promise<void>}
   */
  write(options) {
    const steps = this.writeSteps(options)
    while (!steps.next().done) {
      const flushed = this.writer.flush?.()
      if (flushed) {
        return Promise.resolve(flushed).then(async () => {
          while (!steps.next().done) {
            const pending = this.writer.flush?.()
            if (pending) await pending
          }
        })
      }
    }
  }

  /**
   * Encode the row groups, yielding wherever the writer may be flushed:
   * between data pages, between leaf columns, and after each row group.
   *
   * @param {object} options
   * @param {ColumnSource[]} options.columnData
   * @param {number | number[]} [options.rowGroupSize]
   * @param {number} [options.pageSize]
   * @param {number} [options.dictionarySize]
   * @returns {Generator<void, void>}
   */
  *writeSteps({ columnData, rowGroupSize = [1000, 100000], pageSize = 1048576, dictionarySize }) {
    for (const { codec = this.codec } of columnData) {
      if (codec !== 'UNCOMPRESSED' && !this.compressors[codec]) {
        throw new Error(`parquet no compressor for codec ${codec}`)
      }
    }
    const columnDataRows = columnData[0]?.data?.length || 0
    const resolveSchemaPath = schemaPathResolver(this.schema)
    for (const { groupStartIndex, groupSize } of groupIterator({ columnDataRows, rowGroupSize })) {
      const groupStartOffset = this.writer.offset
      /** @type {ColumnChunk[]} */
      const columns = []

      // write columns
      for (let j = 0; j < columnData.length; j++) {
        if (j > 0) yield
        const { name, data, encoding, codec = this.codec, columnIndex = this.columnIndex, offsetIndex = this.offsetIndex, shredding, bloomFilter, statistics = this.statistics } = columnData[j]

        // Spec: if ColumnIndex is present, OffsetIndex must also be present
        if (columnIndex && !offsetIndex) {
          throw new Error('parquet ColumnIndex cannot be present without OffsetIndex')
        }
        if (data.length !== columnDataRows) {
          throw new Error('parquet columns must have the same length')
        }

        const groupData = data.slice(groupStartIndex, groupStartIndex + groupSize)
        const columnPath = resolveSchemaPath([name])
        const leafPaths = getLeafSchemaPaths(columnPath)

        // For VARIANT logical type, encode JS values into {metadata, value} structs
        const columnElement = columnPath.at(-1)?.element
        const shreddingConfig = shredding && shredding !== true ? shredding : undefined
        const isVariant = columnElement?.logical_type?.type === 'VARIANT'
        const isRequired = columnElement?.repetition_type === 'REQUIRED'
        const rows = isVariant
          ? encodeVariantColumn(Array.from(groupData), shreddingConfig, { name, required: isRequired })
          : groupData

        for (const [leafIndex, leafPath] of leafPaths.entries()) {
          if (leafIndex > 0) yield
          const schemaPath = leafPath.map(node => node.element)

          /** @type {ColumnEncoder} */
          const column = {
            columnName: schemaPath.slice(1).map(s => s.name).join('.'),
            element: schemaPath[schemaPath.length - 1],
            schemaPath,
            codec,
            compressors: this.compressors,
            stats: statistics,
            statisticsTruncateLength: this.statisticsTruncateLength,
            pageSize,
            dictionarySize,
            columnIndex,
            offsetIndex,
            encoding,
            dataPageVersion: this.dataPageVersion,
            bloomFilter,
          }

          const pageData = encodeNestedValues(leafPath, rows)
          const result = yield* writeColumnPages({
            writer: this.writer,
            column,
            pageData,
          })

          columns.push(result.chunk)
          this.pendingIndexes.push(result)
        }
      }

      let total_byte_size = 0n
      for (const { meta_data } of columns) total_byte_size += meta_data?.total_uncompressed_size ?? 0n
      this.num_rows += BigInt(groupSize)
      this.row_groups.push({
        columns,
        total_byte_size,
        num_rows: BigInt(groupSize),
        total_compressed_size: BigInt(this.writer.offset - groupStartOffset),
      })
      yield
    }
  }

  /**
   * Finish writing the file.
   *
   * @returns {void | Promise<void>}
   */
  finish() {
    // Write all indexes at end of file
    writeIndexes(this.writer, this.pendingIndexes)
    // Bloom filters cluster after indexes so pushdown readers fetch them in one range
    writeBlooms(this.writer, this.pendingIndexes)

    // write metadata
    /** @type {FileMetaData} */
    const metadata = {
      version: 2,
      created_by: this.createdBy,
      schema: this.schema,
      num_rows: this.num_rows,
      row_groups: this.row_groups,
      metadata_length: 0,
      key_value_metadata: this.kvMetadata,
    }
    // @ts-ignore don't want to actually serialize metadata_length
    delete metadata.metadata_length
    writeMetadata(this.writer, metadata, this.statisticsTruncateLength)

    // write footer PAR1
    this.writer.appendUint32(0x31524150)
    return this.writer.finish()
  }
}

/**
 * Target row count for the i-th row group. When rowGroupSize is an array, the
 * last entry repeats once the array is exhausted.
 *
 * @param {number | number[]} rowGroupSize - Size of each row group or an array of sizes
 * @param {number} i - zero-based group index
 * @returns {number}
 */
export function groupSize(rowGroupSize, i) {
  return Array.isArray(rowGroupSize)
    ? rowGroupSize[Math.min(i, rowGroupSize.length - 1)]
    : rowGroupSize
}

/**
 * Create an iterator for row groups based on the specified row group size.
 * If rowGroupSize is an array, it will return groups based on the sizes in the array.
 * When the array runs out, it will continue with the last size.
 *
 * @param {object} options
 * @param {number} options.columnDataRows - Total number of rows in the column data
 * @param {number | number[]} options.rowGroupSize - Size of each row group or an array of sizes
 * @returns {Array<{groupStartIndex: number, groupSize: number}>}
 */
function groupIterator({ columnDataRows, rowGroupSize }) {
  if (Array.isArray(rowGroupSize) && !rowGroupSize.length) {
    throw new Error('rowGroupSize array cannot be empty')
  }
  const groups = []
  let groupIndex = 0
  let groupStartIndex = 0
  while (groupStartIndex < columnDataRows) {
    const size = groupSize(rowGroupSize, groupIndex)
    groups.push({ groupStartIndex, groupSize: Math.min(size, columnDataRows - groupStartIndex) })
    groupStartIndex += size
    groupIndex++
  }
  return groups
}

/**
 * Expand a schema path to all primitive leaf nodes under the column.
 *
 * @param {SchemaTree[]} schemaPath
 * @returns {SchemaTree[][]}
 */
function getLeafSchemaPaths(schemaPath) {
  /** @type {SchemaTree[][]} */
  const leaves = []
  dfs(schemaPath)
  return leaves

  /**
   * @param {SchemaTree[]} path
   */
  function dfs(path) {
    const node = path[path.length - 1]
    if (!node.children.length) {
      leaves.push(path)
      return
    }
    for (const child of node.children) {
      dfs([...path, child])
    }
  }
}
