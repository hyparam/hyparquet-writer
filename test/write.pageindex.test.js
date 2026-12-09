import { parquetMetadata, parquetReadObjects } from 'hyparquet'
import { readColumnIndex, readOffsetIndex } from 'hyparquet/src/indexes.js'
import { describe, expect, it } from 'vitest'
import { ByteWriter, parquetWriteBuffer, parquetWriteRows } from '../src/index.js'

/**
 * @import {DataReader} from 'hyparquet'
 * @import {ColumnSource} from '../src/types.js'
 */

const numRows = 100

/**
 * @param {ArrayBuffer} buffer
 * @param {bigint} [offset]
 * @param {number} [length]
 * @returns {DataReader}
 */
function indexReader(buffer, offset, length) {
  return { view: new DataView(buffer, Number(offset), length), offset: 0 }
}

describe('parquetWrite columnIndex and offsetIndex', () => {
  it('truncates large string bounds in column indexes', () => {
    const value = 'a'.repeat(200_001)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'value', data: [value, value], type: 'STRING', columnIndex: true }],
      statistics: false,
      statisticsTruncateLength: 200_000,
      pageSize: 1,
    })
    const metadata = parquetMetadata(buffer)
    const column = metadata.row_groups[0].columns[0]
    const reader = indexReader(buffer, column.column_index_offset, column.column_index_length)
    const columnIndex = readColumnIndex(reader, metadata.schema[1])
    expect(columnIndex.min_values).toEqual(Array(2).fill('a'.repeat(200_000)))
    expect(columnIndex.max_values).toEqual(Array(2).fill('a'.repeat(199_999) + 'b'))
  })

  it('writes byte-array UTF-8 values with the same statistics and pages as strings', () => {
    const strings = ['alpha', 'alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot']
    const encoder = new TextEncoder()
    const bytes = strings.map(value => encoder.encode(value))
    /**
     * @param {any[]} data
     * @returns {Omit<import('../src/types.js').ParquetWriteOptions, 'writer'>}
     */
    function options(data) {
      return {
        columnData: [{
          name: 'value',
          data,
          type: 'STRING',
          encoding: 'DELTA_BYTE_ARRAY',
          columnIndex: true,
        }],
        pageSize: 12,
      }
    }
    const stringBuffer = parquetWriteBuffer(options(strings))
    const byteBuffer = parquetWriteBuffer(options(bytes))

    expect(new Uint8Array(byteBuffer)).toEqual(new Uint8Array(stringBuffer))
    const metadata = parquetMetadata(byteBuffer)
    const column = metadata.row_groups[0].columns[0]
    const reader = indexReader(byteBuffer, column.column_index_offset, column.column_index_length)
    const columnIndex = readColumnIndex(reader, metadata.schema[1])
    expect(columnIndex.min_values).toEqual(['alpha', 'bravo', 'charlie', 'delta', 'foxtrot'])
    expect(columnIndex.max_values).toEqual(['alpha', 'bravo', 'charlie', 'echo', 'foxtrot'])
    expect(columnIndex.boundary_order).toBe('ASCENDING')
  })

  it('truncates column index bounds to statisticsTruncateLength', () => {
    const data = Array.from({ length: 6 }, (_, i) => `${i}${'x'.repeat(19)}€`) // 23 bytes each
    /**
     * @param {number} [statisticsTruncateLength]
     * @returns {{ min_values: any[], max_values: any[] }}
     */
    function columnIndexFor(statisticsTruncateLength) {
      const buffer = parquetWriteBuffer({
        columnData: [{ name: 'value', data, type: 'STRING', columnIndex: true }],
        pageSize: 1,
        statisticsTruncateLength,
      })
      const metadata = parquetMetadata(buffer)
      const column = metadata.row_groups[0].columns[0]
      const reader = indexReader(buffer, column.column_index_offset, column.column_index_length)
      return readColumnIndex(reader, metadata.schema[1])
    }
    const byDefault = columnIndexFor()
    expect(byDefault.min_values).toEqual(data.map((_, i) => `${i}${'x'.repeat(15)}`))
    expect(byDefault.max_values).toEqual(data.map((_, i) => `${i}${'x'.repeat(14)}y`))

    const short = columnIndexFor(21)
    expect(short.min_values).toEqual(data.map((_, i) => `${i}${'x'.repeat(19)}`))
    expect(short.max_values).toEqual(data.map((_, i) => `${i}${'x'.repeat(18)}y`))

    const whole = columnIndexFor(23)
    expect(whole.min_values).toEqual(data)
    expect(whole.max_values).toEqual(data)
  })

  it('writes column index and offset index when both are true', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [
        {
          name: 'value',
          data: Array.from({ length: numRows }, (_, i) => (i - 50) ** 2), // non-monotonic
          type: 'INT32',
          columnIndex: true,
          offsetIndex: true,
        },
      ],
      pageSize: 100, // Small pageSize to create multiple pages
    })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    // Verify index offsets are populated
    expect(column0.column_index_offset).toBeDefined()
    expect(column0.column_index_length).toBeDefined()
    expect(column0.offset_index_offset).toBeDefined()
    expect(column0.offset_index_length).toBeDefined()

    // Read back the column index
    const columnIndexReader = indexReader(buffer, column0.column_index_offset, column0.column_index_length)
    const columnIndex = readColumnIndex(columnIndexReader, metadata.schema[1])
    expect(columnIndex.null_pages).toEqual([false, false, false, false, false])
    expect(columnIndex.min_values).toEqual([729, 9, 0, 484, 2116])
    expect(columnIndex.max_values).toEqual([2500, 676, 441, 2025, 2401])
    expect(columnIndex.boundary_order).toBe('UNORDERED')
    expect(columnIndex.null_counts).toEqual([0n, 0n, 0n, 0n, 0n])

    // Read back the offset index
    const offsetIndexReader = indexReader(buffer, column0.offset_index_offset, column0.offset_index_length)
    const offsetIndex = readOffsetIndex(offsetIndexReader)
    // First row indexes should be ascending
    const firstRowIndexes = offsetIndex.page_locations.map(pl => pl.first_row_index)
    expect(firstRowIndexes).toEqual([0n, 24n, 48n, 72n, 96n])

    // Data should still be readable
    const rows = await parquetReadObjects({ file: buffer })
    expect(rows.length).toBe(numRows)
    expect(rows[0]).toEqual({ value: 2500 })
    expect(rows[50]).toEqual({ value: 0 })
    expect(rows[99]).toEqual({ value: 2401 })
  })

  it('handles per-column opt-out', () => {
    const buffer = parquetWriteBuffer({
      columnData: [
        {
          name: 'indexed',
          data: Array.from({ length: numRows }, (_, i) => i),
          type: 'INT32',
          columnIndex: true,
        },
        {
          name: 'not_indexed',
          data: Array.from({ length: numRows }, (_, i) => i * 2),
          type: 'INT32',
          offsetIndex: false,
        },
      ],
      pageSize: 100,
    })
    const metadata = parquetMetadata(buffer)
    const indexedColumn = metadata.row_groups[0].columns[0]
    const notIndexedColumn = metadata.row_groups[0].columns[1]

    // Indexed column should have indexes
    expect(indexedColumn.column_index_offset).toBeDefined()
    expect(indexedColumn.offset_index_offset).toBeDefined()

    // Non-indexed column should not
    expect(notIndexedColumn.column_index_offset).toBeUndefined()
    expect(notIndexedColumn.offset_index_offset).toBeUndefined()
  })

  it('handles nulls in page index', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [
        {
          name: 'nullable',
          data: Array.from({ length: numRows }, (_, i) => i % 5 === 0 ? null : i),
          type: 'INT32',
          nullable: true,
          columnIndex: true,
        },
      ],
      pageSize: 100,
    })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    // Read column index
    const columnIndexReader = indexReader(buffer, column0.column_index_offset, column0.column_index_length)
    const columnIndex = readColumnIndex(columnIndexReader, metadata.schema[1])

    // Should have null counts
    expect(columnIndex.null_pages).toEqual([false, false, false, false])
    expect(columnIndex.min_values).toEqual([1, 31, 61, 91])
    expect(columnIndex.max_values).toEqual([29, 59, 89, 99])
    expect(columnIndex.boundary_order).toBe('ASCENDING')
    expect(columnIndex.null_counts).toEqual([7n, 6n, 6n, 1n])

    // Data should still be readable
    const rows = await parquetReadObjects({ file: buffer })
    expect(rows.length).toBe(numRows)
    expect(rows[0].nullable).toBe(null) // 0 % 5 === 0
    expect(rows[1].nullable).toBe(1)
  })

  it('writes only offset index by default', () => {
    const data = Array.from({ length: 100 }, (_, i) => i)
    const buffer = parquetWriteBuffer({
      columnData: [
        { name: 'id', data, type: 'INT32' },
      ],
      pageSize: 100,
    })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    // Column index should NOT be present
    expect(column0.column_index_offset).toBeUndefined()
    expect(column0.column_index_length).toBeUndefined()

    // Offset index should be present
    expect(column0.offset_index_offset).toBeDefined()
    expect(column0.offset_index_length).toBeDefined()

    // Read back the offset index
    const offsetIndexReader = indexReader(buffer, column0.offset_index_offset, column0.offset_index_length)
    const offsetIndex = readOffsetIndex(offsetIndexReader)
    expect(offsetIndex.page_locations.length).toBe(5)
  })

  it('does not write indexes for single-page columns', () => {
    const data = Array.from({ length: 10 }, (_, i) => i)
    const buffer = parquetWriteBuffer({ columnData: [
      { name: 'id', data, type: 'INT32', columnIndex: true },
    ] })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    // Even though columnIndex and offsetIndex were requested, they should not be written
    // for a single-page column since they provide no benefit
    expect(column0.column_index_offset).toBeUndefined()
    expect(column0.column_index_length).toBeUndefined()
    expect(column0.offset_index_offset).toBeUndefined()
    expect(column0.offset_index_length).toBeUndefined()
  })

  it('writes offset indexes for single-page chunks in always mode', async () => {
    const buffer = parquetWriteBuffer({ columnData: [
      { name: 'id', data: [1], type: 'INT32', offsetIndex: 'always' },
      { name: 'value', data: [null], type: 'STRING', offsetIndex: 'always' },
    ] })
    const { columns } = parquetMetadata(buffer).row_groups[0]
    for (const column of columns) {
      expect(column.offset_index_offset).toBeDefined()
      expect(column.offset_index_length).toBeGreaterThan(0)
      const reader = indexReader(buffer, column.offset_index_offset, column.offset_index_length)
      const { page_locations } = readOffsetIndex(reader)
      expect(page_locations).toHaveLength(1)
      expect(page_locations[0].first_row_index).toBe(0n)
    }
    expect(await parquetReadObjects({ file: buffer })).toEqual([{ id: 1, value: null }])
  })

  it('writes both indexes for single-page chunks when columnIndex is always', async () => {
    const buffer = parquetWriteBuffer({ columnData: [
      { name: 'id', data: [1, 3], type: 'INT32', columnIndex: 'always' },
      { name: 'value', data: [null, null], type: 'STRING', columnIndex: 'always' },
    ] })
    const metadata = parquetMetadata(buffer)
    const { columns } = metadata.row_groups[0]
    const expected = [
      { min_values: [1], max_values: [3], null_pages: [false], null_counts: [0n] },
      { min_values: [''], max_values: [''], null_pages: [true], null_counts: [2n] },
    ]
    for (const [i, column] of columns.entries()) {
      expect(column.column_index_offset).toBeDefined()
      expect(column.column_index_length).toBeGreaterThan(0)
      const columnReader = indexReader(buffer, column.column_index_offset, column.column_index_length)
      const { min_values, max_values, null_pages, null_counts } = readColumnIndex(columnReader, metadata.schema[i + 1])
      expect({ min_values, max_values, null_pages, null_counts }).toEqual(expected[i])

      expect(column.offset_index_offset).toBeDefined()
      expect(column.offset_index_length).toBeGreaterThan(0)
      const reader = indexReader(buffer, column.offset_index_offset, column.offset_index_length)
      const { page_locations } = readOffsetIndex(reader)
      expect(page_locations).toHaveLength(1)
      expect(page_locations[0].first_row_index).toBe(0n)
    }
    expect(await parquetReadObjects({ file: buffer })).toEqual([{ id: 1, value: null }, { id: 3, value: null }])
  })

  it('correctly reports ASCENDING boundary order for overlapping page ranges', () => {
    // Data where each page has overlapping ranges but min/max are ascending
    // Pages: [1,10], [2,11], [3,12], [4,13]
    // min_values: [1, 2, 3, 4] ascending
    // max_values: [10, 11, 12, 13] ascending
    const buffer = parquetWriteBuffer({
      columnData: [{
        name: 'x',
        data: [1, 10, 2, 11, 3, 12, 4, 13],
        type: 'INT32',
        columnIndex: true,
      }],
      pageSize: 9, // 2 values per page
    })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    // Read back the column index
    const columnIndexReader = indexReader(buffer, column0.column_index_offset, column0.column_index_length)
    const columnIndex = readColumnIndex(columnIndexReader, metadata.schema[1])
    expect(columnIndex.min_values).toEqual([1, 2, 3, 4])
    expect(columnIndex.max_values).toEqual([10, 11, 12, 13])
    expect(columnIndex.boundary_order).toBe('ASCENDING')
  })

  it('keeps a repeated row in one page and counts first_row_index by rows', () => {
    const buffer = parquetWriteBuffer({
      columnData: [{
        name: 'vals',
        data: [
          Array.from({ length: 10 }, (_, i) => i + 1),
          [11],
          [12],
        ],
      }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'vals', repetition_type: 'OPTIONAL', num_children: 1, converted_type: 'LIST' },
        { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
        { name: 'element', repetition_type: 'OPTIONAL', type: 'INT32' },
      ],
      pageSize: 16, // the first list alone exceeds a page but must not be split
    })
    const metadata = parquetMetadata(buffer)
    const column0 = metadata.row_groups[0].columns[0]

    const offsetIndexReader = indexReader(buffer, column0.offset_index_offset, column0.offset_index_length)
    const offsetIndex = readOffsetIndex(offsetIndexReader)

    // Row 0 fills the first page on its own; rows 1 and 2 share the second.
    const firstRowIndexes = offsetIndex.page_locations.map(pl => pl.first_row_index)
    expect(firstRowIndexes).toEqual([0n, 1n])
  })

  it('applies file-level offsetIndex and columnIndex to every column', () => {
    /** @type {ColumnSource[]} */
    const columnData = [
      { name: 'id', data: Array.from({ length: numRows }, (_, i) => i), type: 'INT32' },
      { name: 'text', data: Array.from({ length: numRows }, (_, i) => `row ${i} `.repeat(20)), type: 'STRING' },
    ]
    /**
     * @param {ArrayBuffer} buffer
     * @returns {boolean[][]} [hasOffsetIndex, hasColumnIndex] per column
     */
    function indexed(buffer) {
      return parquetMetadata(buffer).row_groups[0].columns.map(c => [Boolean(c.offset_index_length), Boolean(c.column_index_length)])
    }
    // Default: only the multi-page text column gets an offset index
    expect(indexed(parquetWriteBuffer({ columnData, pageSize: 1000 }))).toEqual([[false, false], [true, false]])
    expect(indexed(parquetWriteBuffer({ columnData, pageSize: 1000, offsetIndex: 'always' }))).toEqual([[true, false], [true, false]])
    expect(indexed(parquetWriteBuffer({ columnData, pageSize: 1000, offsetIndex: false }))).toEqual([[false, false], [false, false]])
    expect(indexed(parquetWriteBuffer({ columnData, pageSize: 1000, columnIndex: 'always' }))).toEqual([[true, true], [true, true]])
  })

  it('lets column options override file-level index options', () => {
    const buffer = parquetWriteBuffer({
      columnData: [
        { name: 'a', data: Array.from({ length: numRows }, (_, i) => i), type: 'INT32' },
        { name: 'b', data: Array.from({ length: numRows }, (_, i) => i), type: 'INT32', offsetIndex: true },
      ],
      offsetIndex: 'always',
    })
    const columns = parquetMetadata(buffer).row_groups[0].columns
    expect(columns.map(c => Boolean(c.offset_index_length))).toEqual([true, false])
  })

  it('applies file-level index options when writing rows', async () => {
    const writer = new ByteWriter()
    await parquetWriteRows({
      writer,
      rows: Array.from({ length: numRows }, (_, i) => ({ id: i })),
      columns: [{ name: 'id', type: 'INT32' }],
      offsetIndex: 'always',
    })
    expect(parquetMetadata(writer.getBuffer()).row_groups[0].columns[0].offset_index_length).toBeGreaterThan(0)
  })
})
