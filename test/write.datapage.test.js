import { parquetMetadata, parquetReadObjects } from 'hyparquet'
import { parquetHeader } from 'hyparquet/src/column.js'
import { describe, expect, it } from 'vitest'
import { ByteWriter, parquetWriteBuffer, parquetWriteRows } from '../src/index.js'

/**
 * @import {CompressionCodec, PageHeader} from 'hyparquet'
 * @import {ColumnSource} from '../src/types.js'
 */

/**
 * Read every page header of every column chunk.
 *
 * @param {ArrayBuffer} buffer
 * @returns {PageHeader[][]} page headers per column chunk
 */
function pageHeaders(buffer) {
  const chunks = []
  for (const rowGroup of parquetMetadata(buffer).row_groups) {
    for (const { meta_data } of rowGroup.columns) {
      if (!meta_data) throw new Error('missing column metadata')
      const start = Number(meta_data.dictionary_page_offset ?? meta_data.data_page_offset)
      const end = start + Number(meta_data.total_compressed_size)
      const reader = { view: new DataView(buffer), offset: start }
      const headers = []
      while (reader.offset < end) {
        const header = parquetHeader(reader)
        reader.offset += header.compressed_page_size
        headers.push(header)
      }
      chunks.push(headers)
    }
  }
  return chunks
}

const numRows = 500
/** @type {ColumnSource[]} */
const columnData = [
  { name: 'bool', data: Array.from({ length: numRows }, (_, i) => i % 7 === 0 ? null : i % 3 === 0) },
  { name: 'boolRequired', data: Array.from({ length: numRows }, (_, i) => i % 5 === 0), type: 'BOOLEAN', nullable: false },
  { name: 'int32', data: Array.from({ length: numRows }, (_, i) => i % 11 === 0 ? null : i - 250), type: 'INT32' },
  { name: 'int32Required', data: Array.from({ length: numRows }, (_, i) => i * 3), type: 'INT32', nullable: false },
  { name: 'int64', data: Array.from({ length: numRows }, (_, i) => i % 13 === 0 ? null : BigInt(i) * 1000000000n), type: 'INT64' },
  { name: 'float', data: Array.from({ length: numRows }, (_, i) => i % 17 === 0 ? null : i + 0.5), type: 'FLOAT' },
  { name: 'double', data: Array.from({ length: numRows }, (_, i) => i % 19 === 0 ? null : i / 4), type: 'DOUBLE' },
  { name: 'string', data: Array.from({ length: numRows }, (_, i) => i % 9 === 0 ? null : `value ${i}`), type: 'STRING' },
  { name: 'dict', data: Array.from({ length: numRows }, (_, i) => i % 10 === 0 ? null : ['red', 'green', 'blue'][i % 3]), type: 'STRING' },
  { name: 'bytes', data: Array.from({ length: numRows }, (_, i) => i % 8 === 0 ? null : new Uint8Array([i % 256, 1, 2])), type: 'BYTE_ARRAY' },
  { name: 'timestamp', data: Array.from({ length: numRows }, (_, i) => i % 6 === 0 ? null : new Date(1700000000000 + i * 1000)), type: 'TIMESTAMP' },
  { name: 'uuid', data: Array.from({ length: numRows }, (_, i) => i % 4 === 0 ? null : `00000000-0000-0000-0000-${String(i).padStart(12, '0')}`), type: 'UUID' },
]

describe('parquetWrite dataPageVersion', () => {
  it('writes data page v2 by default', () => {
    const buffer = parquetWriteBuffer({ columnData: [{ name: 'int', data: [1, 2, 3] }] })
    const [[page]] = pageHeaders(buffer)
    expect(page.type).toBe('DATA_PAGE_V2')
    expect(page.data_page_header_v2).toBeDefined()
    expect(page.data_page_header).toBeUndefined()
    const { encoding_stats } = parquetMetadata(buffer).row_groups[0].columns[0].meta_data ?? {}
    expect(encoding_stats).toEqual([{ page_type: 'DATA_PAGE_V2', encoding: 'PLAIN', count: 1 }])
    expect(parquetMetadata(buffer).row_groups[0].columns[0].meta_data?.encodings).toEqual(['PLAIN'])
  })

  it('writes data page v1 headers and encoding stats', () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'int', data: [1, null, 3, 4, 5] }, { name: 'dict', data: ['a', 'a', 'a', 'a', 'b'] }],
      dataPageVersion: 1,
    })
    const [[intPage], [dictPage, dataPage]] = pageHeaders(buffer)
    expect(intPage).toMatchObject({
      type: 'DATA_PAGE',
      data_page_header: {
        num_values: 5,
        encoding: 'PLAIN',
        definition_level_encoding: 'RLE',
        repetition_level_encoding: 'RLE',
      },
    })
    expect(intPage.data_page_header_v2).toBeUndefined()
    expect(dictPage.type).toBe('DICTIONARY_PAGE')
    expect(dataPage.type).toBe('DATA_PAGE')
    expect(dataPage.data_page_header?.encoding).toBe('RLE_DICTIONARY')
    const [intColumn, dictColumn] = parquetMetadata(buffer).row_groups[0].columns
    expect(intColumn.meta_data?.encoding_stats).toEqual([{ page_type: 'DATA_PAGE', encoding: 'PLAIN', count: 1 }])
    expect(intColumn.meta_data?.encodings).toEqual(['PLAIN', 'RLE'])
    expect(dictColumn.meta_data?.encodings).toEqual(['PLAIN', 'RLE_DICTIONARY'])
    expect(dictColumn.meta_data?.encoding_stats).toEqual([
      { page_type: 'DICTIONARY_PAGE', encoding: 'PLAIN', count: 1 },
      { page_type: 'DATA_PAGE', encoding: 'RLE_DICTIONARY', count: 1 },
    ])
  })

  /** @type {CompressionCodec[]} */
  const codecs = ['UNCOMPRESSED', 'SNAPPY']
  for (const codec of codecs) {
    it(`round-trips every type with v1 pages and ${codec}`, async () => {
      const buffer = parquetWriteBuffer({ columnData, codec, dataPageVersion: 1, pageSize: 200, rowGroupSize: 200 })
      const metadata = parquetMetadata(buffer)
      expect(metadata.row_groups.length).toBe(3)
      const chunks = pageHeaders(buffer)
      for (const headers of chunks) {
        for (const header of headers) expect(header.type).not.toBe('DATA_PAGE_V2')
      }
      // multiple data pages per chunk
      expect(chunks[2].filter(header => header.type === 'DATA_PAGE').length).toBeGreaterThan(1)
      // dictionary encoded strings
      expect(chunks[8][0].type).toBe('DICTIONARY_PAGE')

      const rows = await parquetReadObjects({ file: buffer, utf8: false })
      expect(rows.length).toBe(numRows)
      const expected = Array.from({ length: numRows }, (_, i) => Object.fromEntries(columnData.map(({ name, data }) => [name, data[i]])))
      expect(rows).toEqual(expected)
    })
  }

  it('compresses levels together with values in v1 pages', async () => {
    const data = Array.from({ length: 1000 }, (_, i) => i % 2 ? null : i)
    const buffer = parquetWriteBuffer({ columnData: [{ name: 'int', data, type: 'INT32' }], dataPageVersion: 1 })
    const [[page]] = pageHeaders(buffer)
    // 4-byte definition level length + levels + 500 plain INT32 values
    expect(page.uncompressed_page_size).toBeGreaterThan(2000)
    expect(page.compressed_page_size).toBeLessThan(page.uncompressed_page_size)
    expect((await parquetReadObjects({ file: buffer })).map(row => row.int)).toEqual(data)
  })

  it('round-trips list columns across v1 pages', async () => {
    const items = Array.from({ length: 200 }, (_, i) =>
      i % 10 === 0 ? null : Array.from({ length: i % 5 }, (_, j) => j === 2 ? null : i * 7 + j))
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'items', data: items }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'items', repetition_type: 'OPTIONAL', num_children: 1, converted_type: 'LIST' },
        { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
        { name: 'element', repetition_type: 'OPTIONAL', type: 'INT32' },
      ],
      dataPageVersion: 1,
      pageSize: 100,
      rowGroupSize: 120,
    })
    const chunks = pageHeaders(buffer)
    expect(chunks.length).toBe(2)
    expect(chunks[0].length).toBeGreaterThan(1)
    for (const headers of chunks) {
      for (const header of headers) expect(header.type).toBe('DATA_PAGE')
    }
    expect((await parquetReadObjects({ file: buffer })).map(row => row.items)).toEqual(items)
    expect(parquetMetadata(buffer).row_groups[0].columns[0].meta_data?.encodings).toEqual(['PLAIN', 'RLE'])
  })

  it('lists RLE in v1 encodings only for columns with levels', () => {
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'required', data: [1, 2, 3] }],
      schema: [
        { name: 'root', num_children: 1 },
        { name: 'required', repetition_type: 'REQUIRED', type: 'INT32' },
      ],
      dataPageVersion: 1,
    })
    expect(parquetMetadata(buffer).row_groups[0].columns[0].meta_data?.encodings).toEqual(['PLAIN'])
  })

  it('defaults BOOLEAN to PLAIN in v1 unless RLE is requested', async () => {
    const data = Array.from({ length: 100 }, (_, i) => i % 3 === 0)
    const plain = parquetWriteBuffer({ columnData: [{ name: 'bool', data }], dataPageVersion: 1 })
    expect(pageHeaders(plain)[0][0].data_page_header?.encoding).toBe('PLAIN')
    expect((await parquetReadObjects({ file: plain })).map(row => row.bool)).toEqual(data)
    const rle = parquetWriteBuffer({ columnData: [{ name: 'bool', data, encoding: 'RLE' }], dataPageVersion: 1 })
    expect(pageHeaders(rle)[0][0].data_page_header?.encoding).toBe('RLE')
    expect((await parquetReadObjects({ file: rle })).map(row => row.bool)).toEqual(data)
    const v2 = parquetWriteBuffer({ columnData: [{ name: 'bool', data }] })
    expect(pageHeaders(v2)[0][0].data_page_header_v2?.encoding).toBe('RLE')
  })

  it('round-trips explicit encodings with v1 pages', async () => {
    const ints = Array.from({ length: 300 }, (_, i) => i % 9 === 0 ? null : i * 5)
    const doubles = Array.from({ length: 300 }, (_, i) => i % 9 === 0 ? null : i / 8)
    const strings = Array.from({ length: 300 }, (_, i) => i % 9 === 0 ? null : `prefix-${i}`)
    const buffer = parquetWriteBuffer({
      columnData: [
        { name: 'delta', data: ints, type: 'INT32', encoding: 'DELTA_BINARY_PACKED' },
        { name: 'split', data: doubles, type: 'DOUBLE', encoding: 'BYTE_STREAM_SPLIT' },
        { name: 'deltaLength', data: strings, type: 'STRING', encoding: 'DELTA_LENGTH_BYTE_ARRAY' },
        { name: 'deltaBytes', data: strings, type: 'STRING', encoding: 'DELTA_BYTE_ARRAY' },
      ],
      dataPageVersion: 1,
      pageSize: 200,
    })
    for (const headers of pageHeaders(buffer)) {
      expect(headers.length).toBeGreaterThan(1)
      for (const header of headers) expect(header.type).toBe('DATA_PAGE')
    }
    const rows = await parquetReadObjects({ file: buffer })
    expect(rows.map(row => row.delta)).toEqual(ints)
    expect(rows.map(row => row.split)).toEqual(doubles)
    expect(rows.map(row => row.deltaLength)).toEqual(strings)
    expect(rows.map(row => row.deltaBytes)).toEqual(strings)
  })

  it('writes v1 pages from parquetWriteRows', async () => {
    const writer = new ByteWriter()
    const rows = [{ id: 1, name: 'a' }, { id: 2, name: null }]
    parquetWriteRows({ writer, rows, columns: [{ name: 'id' }, { name: 'name' }], dataPageVersion: 1 })
    const buffer = writer.getBuffer()
    for (const [header] of pageHeaders(buffer)) expect(header.type).toBe('DATA_PAGE')
    expect(await parquetReadObjects({ file: buffer })).toEqual(rows)
  })

  it('rejects an unknown dataPageVersion', () => {
    // @ts-expect-error invalid version
    expect(() => parquetWriteBuffer({ columnData: [{ name: 'int', data: [1] }], dataPageVersion: 3 }))
      .toThrow('dataPageVersion must be 1 or 2')
  })
})

describe('parquetWrite PLAIN_DICTIONARY', () => {
  /** @type {(1 | 2)[]} */
  const versions = [1, 2]
  for (const dataPageVersion of versions) {
    it(`writes legacy dictionary pages with data page v${dataPageVersion}`, async () => {
      const strings = Array.from({ length: 500 }, (_, i) => i % 7 === 0 ? null : `value ${i % 5}`)
      const ints = Array.from({ length: 500 }, (_, i) => 1000 + i % 3)
      const buffer = parquetWriteBuffer({
        columnData: [
          { name: 'string', data: strings, type: 'STRING', encoding: 'PLAIN_DICTIONARY' },
          { name: 'int', data: ints, type: 'INT32', nullable: false, encoding: 'PLAIN_DICTIONARY' },
        ],
        dataPageVersion,
        pageSize: 200,
      })
      const dataPageType = dataPageVersion === 1 ? 'DATA_PAGE' : 'DATA_PAGE_V2'
      const metadata = parquetMetadata(buffer)
      for (const [i, headers] of pageHeaders(buffer).entries()) {
        const [dictionaryPage, ...dataPages] = headers
        expect(dictionaryPage.type).toBe('DICTIONARY_PAGE')
        expect(dictionaryPage.dictionary_page_header?.encoding).toBe('PLAIN_DICTIONARY')
        expect(dataPages.length).toBeGreaterThan(1)
        for (const page of dataPages) {
          expect(page.type).toBe(dataPageType)
          const header = page.data_page_header ?? page.data_page_header_v2
          expect(header?.encoding).toBe('PLAIN_DICTIONARY')
        }
        const meta = metadata.row_groups[0].columns[i].meta_data
        // v1 pages also list RLE for the levels of the optional column
        expect(meta?.encodings).toEqual(dataPageVersion === 1 && i === 0 ? ['PLAIN_DICTIONARY', 'RLE'] : ['PLAIN_DICTIONARY'])
        expect(meta?.encoding_stats).toEqual([
          { page_type: 'DICTIONARY_PAGE', encoding: 'PLAIN_DICTIONARY', count: 1 },
          { page_type: dataPageType, encoding: 'PLAIN_DICTIONARY', count: dataPages.length },
        ])
      }
      const rows = await parquetReadObjects({ file: buffer })
      expect(rows.map(row => row.string)).toEqual(strings)
      expect(rows.map(row => row.int)).toEqual(ints)
    })
  }

  it('writes PLAIN booleans when PLAIN_DICTIONARY is requested', async () => {
    const bools = Array.from({ length: 40 }, (_, i) => i % 3 === 0)
    const buffer = parquetWriteBuffer({
      columnData: [{ name: 'bool', data: bools, type: 'BOOLEAN', encoding: 'PLAIN_DICTIONARY' }],
      dataPageVersion: 1,
    })
    const [[page]] = pageHeaders(buffer)
    expect(page.type).toBe('DATA_PAGE')
    expect(page.data_page_header?.encoding).toBe('PLAIN')
    expect((await parquetReadObjects({ file: buffer })).map(row => row.bool)).toEqual(bools)
  })
})
