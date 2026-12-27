import { parquetMetadataAsync, parquetQuery, parquetReadObjects } from 'hyparquet'
import { readColumnIndex } from 'hyparquet/src/indexes.js'
import { deserializeTCompactProtocol } from 'hyparquet/src/thrift.js'
import { describe, expect, it } from 'vitest'
import { ByteWriter, parquetWriteBuffer, parquetWriteRows } from '../src/index.js'

/**
 * @import {BasicType, ColumnSource, ParquetWriteOptions} from '../src/types.js'
 * @import {Encoding, Statistics} from 'hyparquet'
 */

// A value longer than the 16-byte statistics truncation threshold.
const LONG = 'this-is-a-very-long-string-value-exceeding-sixteen-bytes' // 56 bytes
const UUID = '8ad1f570-bb0c-4ad0-9b57-4ad7d2d0f32b' // 36 bytes

/**
 * @param {any[]} data
 * @param {BasicType} [type]
 * @param {Partial<ColumnSource>} [extra]
 * @param {Partial<ParquetWriteOptions>} [options]
 * @returns {ArrayBuffer}
 */
function writeCol(data, type = 'STRING', extra = {}, options = {}) {
  return parquetWriteBuffer({
    columnData: [{ name: 'col', data, type, ...extra }],
    statistics: true,
    ...options,
  })
}

/**
 * @param {ArrayBuffer} buffer
 * @returns {Promise<Statistics>}
 */
async function readStats(buffer) {
  const meta = await parquetMetadataAsync(buffer)
  const stats = meta.row_groups[0].columns[0].meta_data?.statistics
  if (!stats) throw new Error('expected statistics')
  return stats
}

/**
 * Decode the footer without hyparquet's parsing, for fields it does not read.
 *
 * @param {ArrayBuffer} buffer
 * @returns {any}
 */
function readRawFooter(buffer) {
  const view = new DataView(buffer)
  const metadataLength = view.getUint32(buffer.byteLength - 8, true)
  return deserializeTCompactProtocol({ view, offset: buffer.byteLength - 8 - metadataLength })
}

/**
 * @param {ArrayBuffer} buffer
 * @returns {Promise<any>}
 */
async function readRawColumnIndex(buffer) {
  const meta = await parquetMetadataAsync(buffer)
  const column = meta.row_groups[0].columns[0]
  if (column.column_index_offset === undefined) return undefined
  const view = new DataView(buffer, Number(column.column_index_offset), column.column_index_length)
  return deserializeTCompactProtocol({ view, offset: 0 })
}

describe('statistics truncation of long string values', () => {
  it('min_value is a valid lower bound and max_value a valid upper bound', async () => {
    const stats = await readStats(writeCol([LONG]))
    // The core invariant the reader relies on for predicate pushdown:
    // every value in the row group must satisfy min <= value <= max.
    expect(String(stats.min_value) <= LONG).toBe(true)
    expect(String(stats.max_value) >= LONG).toBe(true)
  })

  it('finds a single long value with an exact-match query', async () => {
    const buffer = writeCol([LONG])
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: LONG } } })
    expect(rows.map(r => r.col)).toEqual([LONG])
  })

  it('finds a long max value in a multi-value column via $eq', async () => {
    const buffer = writeCol(['apple', 'banana', LONG])
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: LONG } } })
    expect(rows.map(r => r.col)).toEqual([LONG])
  })

  it('finds a long max value via a $gte range query', async () => {
    const buffer = writeCol(['apple', 'banana', LONG])
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gte: LONG } } })
    expect(rows.map(r => r.col)).toEqual([LONG])
  })

  it('marks truncated bounds as inexact', async () => {
    const stats = await readStats(writeCol([LONG]))
    expect(stats.is_min_value_exact).toBe(false)
    expect(stats.is_max_value_exact).toBe(false)
  })

  it('leaves short values untruncated and exact', async () => {
    const stats = await readStats(writeCol(['hello']))
    expect(stats.min_value).toBe('hello')
    expect(stats.max_value).toBe('hello')
    // not flagged inexact (true or omitted are both acceptable, false is not)
    expect(stats.is_min_value_exact).not.toBe(false)
    expect(stats.is_max_value_exact).not.toBe(false)
  })

  it('finds a long value even with page-level column index enabled', async () => {
    // Multiple pages; the long value lives in a later page so a wrong
    // page-level max would cause the page to be skipped.
    const data = Array.from({ length: 50 }, (_, i) => `row-${i}`)
    data.push(LONG)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'STRING', columnIndex: true }],
      statistics: true,
      pageSize: 100, // force multiple pages
    })
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: LONG } } })
    expect(rows.map(r => r.col)).toEqual([LONG])
  })
})

describe('statistics truncation inside a multi-byte code point', () => {
  const value = 'a'.repeat(15) + '€' // 18 bytes, '€' spans bytes 15..17

  it('cuts string bounds on a code point boundary', async () => {
    const stats = await readStats(writeCol([value]))
    expect(stats.min_value).toBe('a'.repeat(15))
    expect(stats.max_value).toBe('a'.repeat(14) + 'b')
  })

  it('finds the value with an exact-match query', async () => {
    const rows = await parquetQuery({ file: writeCol([value]), filter: { col: { $eq: value } } })
    expect(rows.map(r => r.col)).toEqual([value])
  })

  it('finds the value with page-level column index enabled', async () => {
    const data = Array.from({ length: 50 }, (_, i) => `row-${i}`)
    data.push(value)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'STRING', columnIndex: true }],
      statistics: true,
      pageSize: 100,
    })
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: value } } })
    expect(rows.map(r => r.col)).toEqual([value])
  })

  it('keeps a max whole when it cannot be rounded up', async () => {
    const top = '\u{10ffff}'.repeat(5)
    const data = Array.from({ length: 50 }, (_, i) => `row-${i}`)
    data.push(top)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'STRING', columnIndex: true }],
      statistics: true,
      pageSize: 100,
    })
    const stats = await readStats(buffer)
    expect(stats.max_value).toBe(top)
    expect(stats.is_max_value_exact).not.toBe(false)
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: top } } })
    expect(rows.map(r => r.col)).toEqual([top])
  })
})

describe('statisticsTruncateLength', () => {
  it('truncates large string bounds without exceeding the argument limit', async () => {
    const prefix = 'a'.repeat(200_000)
    for (const suffix of ['a', '€', '\u{10ffff}']) {
      const value = prefix + suffix + 'z'
      const length = new TextEncoder().encode(prefix + suffix).length
      const stats = await readStats(writeCol([value], 'STRING', {}, { statisticsTruncateLength: length }))
      expect(stats.min_value).toBe(prefix + suffix)
      expect(stats.max_value).toBe(suffix === 'a' ? prefix + 'b'
        : suffix === '€' ? prefix + '\u20ad' : 'a'.repeat(199_999) + 'b')
      expect(stats.is_min_value_exact).toBe(false)
      expect(stats.is_max_value_exact).toBe(false)
    }
  })

  it('truncates bounds to the configured length', async () => {
    const stats = await readStats(writeCol([LONG], 'STRING', {}, { statisticsTruncateLength: 4 }))
    expect(stats.min_value).toBe('this')
    expect(stats.max_value).toBe('thit')
    expect(stats.is_min_value_exact).toBe(false)
    expect(stats.is_max_value_exact).toBe(false)
  })

  it('keeps bounds up to the configured length whole', async () => {
    const stats = await readStats(writeCol([LONG], 'STRING', {}, { statisticsTruncateLength: 64 }))
    expect(stats.min_value).toBe(LONG)
    expect(stats.max_value).toBe(LONG)
    expect(stats.is_min_value_exact).not.toBe(false)
    expect(stats.is_max_value_exact).not.toBe(false)
  })

  it('keeps bounds whole with Infinity', async () => {
    const value = 'x'.repeat(10_000)
    const stats = await readStats(writeCol([value], 'STRING', {}, { statisticsTruncateLength: Infinity }))
    expect(stats.min_value).toBe(value)
    expect(stats.max_value).toBe(value)
  })

  it('cuts on a code point boundary at the configured length', async () => {
    const value = 'ab€' // 5 bytes, '€' spans bytes 2..4
    const buffer = writeCol([value], 'STRING', {}, { statisticsTruncateLength: 3 })
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe('ab')
    expect(stats.max_value).toBe('ac')
    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: value } } })
    expect(rows.map(r => r.col)).toEqual([value])
  })

  it('applies to parquetWriteRows', async () => {
    const writer = new ByteWriter()
    parquetWriteRows({
      writer,
      rows: [{ col: LONG }],
      columns: [{ name: 'col', type: 'STRING' }],
      statisticsTruncateLength: 4,
    })
    const stats = await readStats(writer.getBuffer())
    expect(stats.min_value).toBe('this')
  })

  it('rejects a length that is not a positive integer', () => {
    for (const statisticsTruncateLength of [0, -1, 1.5, NaN]) {
      expect(() => writeCol(['a'], 'STRING', {}, { statisticsTruncateLength }))
        .toThrow('statisticsTruncateLength must be a positive integer or Infinity')
    }
  })
})

describe('statistics for UUID columns', () => {
  it('encodes UUID min/max as the raw 16 bytes, not ASCII text', async () => {
    // hyparquet now decodes UUID statistics back to a string. Asserting the
    // decoded min/max equal the true UUIDs proves the writer stored the value's
    // genuine 16-byte big-endian form (an ASCII encoding would decode to junk).
    const stats = await readStats(writeCol(['00000000-0000-0000-0000-000000000000', UUID], 'UUID'))
    expect(stats.min_value).toBe('00000000-0000-0000-0000-000000000000')
    expect(stats.max_value).toBe(UUID)
  })

  it('round-trips UUID column data', async () => {
    const buffer = writeCol([UUID], 'UUID')
    const rows = await parquetReadObjects({ file: buffer })
    expect(rows[0].col).toBe(UUID)
  })
})

describe('statistics for DECIMAL columns', () => {
  /** @type {import('hyparquet').SchemaElement[]} */
  const schema = [
    { name: 'root', num_children: 1 },
    { name: 'col', type: 'INT64', converted_type: 'DECIMAL', precision: 18, scale: 2 },
  ]

  it('normalizes mixed number and bigint representations before comparison', async () => {
    // 200n is the unscaled representation of 2.00; 10 is the logical value 10.00.
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data: [200n, 10] }],
      schema,
      statistics: true,
    })
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe(2)
    expect(stats.max_value).toBe(10)

    const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: 2 } } })
    expect(rows).toEqual([{ col: 2 }])
  })

  it('normalizes mixed representations in page indexes', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data: [200n, 10, 300n], columnIndex: true }],
      schema,
      statistics: false, // isolate page-index pruning from row-group statistics
      pageSize: 24,
    })
    const rows = await parquetQuery({
      file: buffer,
      filter: { col: { $eq: 2 } },
      usePageIndex: true,
    })
    expect(rows).toEqual([{ col: 2 }])
  })

  it('writes INT32 decimal statistics as int32, not float32', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'price', data: [123.45, -0.5] }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'price', type: 'INT32', repetition_type: 'OPTIONAL', converted_type: 'DECIMAL', precision: 6, scale: 2 },
      ],
      statistics: true,
    })
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe(-0.5)
    expect(stats.max_value).toBe(123.45)
  })

  it('applies the scale of a logical_type', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'price', data: [5, 12] }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'price', type: 'INT32', logical_type: { type: 'DECIMAL', precision: 6, scale: 2 } },
      ],
      statistics: true,
    })
    expect(await parquetReadObjects({ file: buffer })).toEqual([{ price: 5 }, { price: 12 }])
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe(5)
    expect(stats.max_value).toBe(12)
  })
})
describe('statistics for non-BMP strings', () => {
  // UTF-8 byte order (code point order) puts U+E000 before U+10000, but
  // JavaScript UTF-16 comparison puts the surrogate pair for U+10000 first.
  const BMP = ''
  const ASTRAL = '\u{10000}'

  it('uses UTF-8 byte order for min/max with plain encoding', async () => {
    const stats = await readStats(writeCol([ASTRAL, BMP], 'STRING', { encoding: 'PLAIN' }))
    expect(stats.min_value).toBe(BMP)
    expect(stats.max_value).toBe(ASTRAL)
  })

  it('uses UTF-8 byte order for min/max with dictionary encoding', async () => {
    const buffer = writeCol([ASTRAL, BMP, ASTRAL, BMP], 'STRING', { encoding: 'RLE_DICTIONARY' })
    const meta = await parquetMetadataAsync(buffer)
    expect(meta.row_groups[0].columns[0].meta_data?.encodings).toContain('RLE_DICTIONARY')
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe(BMP)
    expect(stats.max_value).toBe(ASTRAL)
  })

  it('ignores nulls when computing min/max', async () => {
    const stats = await readStats(writeCol([null, ASTRAL, null, BMP, null]))
    expect(stats.min_value).toBe(BMP)
    expect(stats.max_value).toBe(ASTRAL)
    expect(stats.null_count).toBe(3n)
  })

  it('orders strings sharing a prefix and lone surrogates like their UTF-8 bytes', async () => {
    const data = ['a\u{10000}', 'az', 'a\uD800', 'a�', 'a']
    const stats = await readStats(writeCol(data))
    expect(stats.min_value).toBe('a')
    expect(stats.max_value).toBe('a\u{10000}')
  })

  /** @type {Encoding[]} */
  const encodings = ['PLAIN', 'RLE_DICTIONARY']
  for (const encoding of encodings) {
    it(`finds rows with $eq and $in using ${encoding} encoding`, async () => {
      const buffer = writeCol([ASTRAL, null, BMP], 'STRING', { encoding })
      const eqBmp = await parquetQuery({ file: buffer, filter: { col: { $eq: BMP } } })
      expect(eqBmp.map(r => r.col)).toEqual([BMP])
      const eqAstral = await parquetQuery({ file: buffer, filter: { col: { $eq: ASTRAL } } })
      expect(eqAstral.map(r => r.col)).toEqual([ASTRAL])
      const inRows = await parquetQuery({ file: buffer, filter: { col: { $in: [BMP, ASTRAL] } } })
      expect(inRows.map(r => r.col).sort()).toEqual([ASTRAL, BMP].sort())
    })
  }

  it('writes page index bounds and boundary order in UTF-8 byte order', async () => {
    // Pages ascend in code point order but descend in UTF-16 order
    const data = [
      ...Array(20).fill(BMP),
      ...Array(20).fill(ASTRAL),
      ...Array(20).fill(null),
    ]
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'STRING', encoding: 'PLAIN', columnIndex: true }],
      statistics: true,
      pageSize: 40,
    })
    const meta = await parquetMetadataAsync(buffer)
    const column = meta.row_groups[0].columns[0]
    const reader = {
      view: new DataView(buffer, Number(column.column_index_offset), column.column_index_length),
      offset: 0,
    }
    const columnIndex = readColumnIndex(reader, meta.schema[1])
    expect(columnIndex.null_pages).toEqual([false, false, false, false])
    expect(columnIndex.min_values).toEqual([BMP, BMP, ASTRAL, ASTRAL])
    expect(columnIndex.max_values).toEqual([BMP, ASTRAL, ASTRAL, ASTRAL])
    expect(columnIndex.boundary_order).toBe('ASCENDING')

    for (const value of [BMP, ASTRAL]) {
      const rows = await parquetQuery({ file: buffer, filter: { col: { $eq: value } } })
      expect(rows.length).toBe(20)
      expect(rows.every(r => r.col === value)).toBe(true)
    }
  })
})

describe('per-column statistics option', () => {
  it('overrides the writer-wide statistics switch', async () => {
    const data = [3, 1, 2]
    const on = parquetWriteBuffer({
      columnData: [
        { name: 'a', data, type: 'INT32', statistics: false },
        { name: 'b', data, type: 'INT32' },
      ],
    })
    const [a, b] = (await parquetMetadataAsync(on)).row_groups[0].columns
    expect(a.meta_data?.statistics).toBeUndefined()
    expect(a.meta_data?.encoding_stats).toBeUndefined()
    expect(b.meta_data?.statistics).toMatchObject({ min_value: 1, max_value: 3 })
    expect(b.meta_data?.encoding_stats).toBeDefined()

    const off = parquetWriteBuffer({
      columnData: [
        { name: 'a', data, type: 'INT32', statistics: true },
        { name: 'b', data, type: 'INT32' },
      ],
      statistics: false,
    })
    const [c, d] = (await parquetMetadataAsync(off)).row_groups[0].columns
    expect(c.meta_data?.statistics).toMatchObject({ min_value: 1, max_value: 3 })
    expect(d.meta_data?.statistics).toBeUndefined()
  })

  it('gates geospatial statistics', async () => {
    const point = { type: 'Point', coordinates: [1, 2] }
    const buffer = parquetWriteBuffer({
      columnData: [
        { name: 'a', data: [point], type: 'GEOMETRY', statistics: false },
        { name: 'b', data: [point], type: 'GEOMETRY' },
      ],
    })
    const [a, b] = (await parquetMetadataAsync(buffer)).row_groups[0].columns
    expect(a.meta_data?.geospatial_statistics).toBeUndefined()
    expect(b.meta_data?.geospatial_statistics?.bbox).toBeDefined()
  })
})

describe('statistics for number INT64 values', () => {
  it('encodes number bounds of a DELTA_BINARY_PACKED INT64 column as int64', async () => {
    const stats = await readStats(writeCol([3, -5, 2 ** 40], 'INT64', { encoding: 'DELTA_BINARY_PACKED' }))
    expect(stats.min_value).toBe(-5n)
    expect(stats.max_value).toBe(2n ** 40n)
  })

  it('encodes number bounds of a TIMESTAMP column as int64', async () => {
    const buffer = writeCol([1000, 3000, 2000], 'TIMESTAMP')
    const stats = await readStats(buffer)
    expect(stats.min_value).toEqual(new Date(1000))
    expect(stats.max_value).toEqual(new Date(3000))
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: new Date(2500) } } })
    expect(rows).toEqual([{ col: new Date(3000) }])
  })
})

describe('statistics for FLOAT16 columns', () => {
  it('keeps underflowed values in filtered reads with chunk and page statistics', async () => {
    for (const statistics of [true, false]) {
      const buffer = parquetWriteBuffer({
        columnData: [{
          name: 'col', type: 'FLOAT16', encoding: 'PLAIN', columnIndex: true,
          data: [1e-20, 1e-10, 1e-8, 2 ** -24, 1],
        }],
        statistics,
        pageSize: 4,
      })
      expect(await parquetReadObjects({ file: buffer }))
        .toEqual([0, 0, 0, 2 ** -24, 1].map(col => ({ col })))
      expect(await parquetQuery({ file: buffer, filter: { col: { $eq: 0 } }, usePageIndex: true }))
        .toEqual([{ col: 0 }, { col: 0 }, { col: 0 }])
    }
  })

  it('encodes bounds as float16, not text', async () => {
    const buffer = writeCol([1.5, -2, NaN, null], 'FLOAT16')
    const stats = await readStats(buffer)
    expect(stats.min_value).toBe(-2)
    expect(stats.max_value).toBe(1.5)
    expect(stats.is_min_value_exact).toBeUndefined()
    expect(stats.is_max_value_exact).toBeUndefined()
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: 1 } } })
    expect(rows).toEqual([{ col: 1.5 }])
  })

  it('encodes page index bounds as float16', async () => {
    const data = Array.from({ length: 40 }, (_, i) => i / 4)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'FLOAT16', columnIndex: true }],
      statistics: false,
      pageSize: 20,
    })
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gte: 9.5 } }, usePageIndex: true })
    expect(rows.map(r => r.col)).toEqual([9.5, 9.75])
  })
})

describe('statistics for Date values', () => {
  it('writes bounds for a column of Dates', async () => {
    const buffer = writeCol([new Date(5000), new Date(1000), null], 'TIMESTAMP')
    const stats = await readStats(buffer)
    expect(stats.min_value).toEqual(new Date(1000))
    expect(stats.max_value).toEqual(new Date(5000))
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: new Date(2000) } } })
    expect(rows).toEqual([{ col: new Date(5000) }])
  })

  it('compares Dates and bigints in the column unit', async () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data: [new Date(20), 1000n, 9000n] }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'col', type: 'INT64', converted_type: 'TIMESTAMP_MICROS', repetition_type: 'OPTIONAL' },
      ],
      statistics: true,
    })
    const stats = await readStats(buffer)
    expect(stats.min_value).toEqual(new Date(1))
    expect(stats.max_value).toEqual(new Date(20))
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: new Date(10) } } })
    expect(rows).toEqual([{ col: new Date(20) }])
  })

  it('writes DATE bounds in days', async () => {
    const day = 86400000
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data: [new Date(3 * day), 1, new Date(2 * day)] }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'col', type: 'INT32', converted_type: 'DATE', repetition_type: 'OPTIONAL' },
      ],
      statistics: true,
    })
    const stats = await readStats(buffer)
    expect(stats.min_value).toEqual(new Date(day))
    expect(stats.max_value).toEqual(new Date(3 * day))
  })
})

describe('NaN statistics', () => {
  it('writes nan_count for floating point columns, even when zero', () => {
    /** @type {[BasicType, any[], bigint][]} */
    const cases = [
      ['DOUBLE', [1, NaN, null, 3, NaN], 2n],
      ['FLOAT', [1, NaN, 2], 1n],
      ['FLOAT16', [NaN, 0.5], 1n],
      ['DOUBLE', [1, 2], 0n],
    ]
    for (const [type, data, nanCount] of cases) {
      const stats = readRawFooter(writeCol(data, type)).field_4[0].field_1[0].field_3.field_12
      expect(stats.field_9).toBe(nanCount)
    }
  })

  it('omits nan_count for other columns', () => {
    const stats = readRawFooter(writeCol([1, 2], 'INT32')).field_4[0].field_1[0].field_3.field_12
    expect(stats.field_9).toBeUndefined()
  })

  it('omits min and max when every non-null value is NaN', () => {
    const stats = readRawFooter(writeCol([NaN, null, NaN], 'DOUBLE')).field_4[0].field_1[0].field_3.field_12
    expect(stats.field_5).toBeUndefined()
    expect(stats.field_6).toBeUndefined()
    expect(stats.field_9).toBe(2n)
  })

  it('writes nan_counts in the column index', async () => {
    const data = [1, NaN, 2, 3, 4, NaN, NaN, 6]
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'DOUBLE', encoding: 'PLAIN', columnIndex: true }],
      pageSize: 24, // two values per page
    })
    const columnIndex = await readRawColumnIndex(buffer)
    expect(columnIndex.field_8).toEqual([1n, 0n, 1n, 1n])
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: 5 } }, usePageIndex: true })
    expect(rows).toEqual([{ col: 6 }])
  })

  it('writes no column index when a page is all NaN', async () => {
    const data = [1, 2, NaN, NaN, 4, 5]
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'DOUBLE', encoding: 'PLAIN', columnIndex: true }],
      pageSize: 24, // two values per page
    })
    const meta = await parquetMetadataAsync(buffer)
    const column = meta.row_groups[0].columns[0]
    expect(column.column_index_offset).toBeUndefined()
    expect(column.offset_index_offset).toBeDefined()
    const rows = await parquetQuery({ file: buffer, filter: { col: { $gt: 4 } }, usePageIndex: true })
    expect(rows).toEqual([{ col: 5 }])
  })
})

describe('statistics for JSON columns', () => {
  it('orders numbers by their encoded bytes', async () => {
    const stats = await readStats(writeCol([9, 10], 'JSON'))
    expect(stats.min_value).toBe('10')
    expect(stats.max_value).toBe('9')
  })

  it('keeps the quotes of string values', async () => {
    const stats = await readStats(writeCol(['b', 'a'], 'JSON'))
    expect(stats.min_value).toBe('"a"')
    expect(stats.max_value).toBe('"b"')
  })

  it('includes object and array values in the bounds', async () => {
    const stats = await readStats(writeCol([[1, 2], 5, { a: 1 }, 'x', null], 'JSON'))
    expect(stats.min_value).toBe('"x"')
    expect(stats.max_value).toBe('{"a":1}')
    expect(stats.null_count).toBe(1n)
  })

  it('writes page index bounds in encoded byte order', async () => {
    const data = [...Array(20).fill(9), ...Array(20).fill(10)]
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'col', data, type: 'JSON', encoding: 'PLAIN', columnIndex: true }],
      pageSize: 40,
    })
    const meta = await parquetMetadataAsync(buffer)
    const column = meta.row_groups[0].columns[0]
    const reader = {
      view: new DataView(buffer, Number(column.column_index_offset), column.column_index_length),
      offset: 0,
    }
    const columnIndex = readColumnIndex(reader, meta.schema[1])
    expect(columnIndex.min_values).toEqual(['10', '10'])
    expect(columnIndex.max_values).toEqual(['9', '10'])
    expect(columnIndex.boundary_order).toBe('DESCENDING')
  })
})
