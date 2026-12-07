import { parquetReadObjects } from 'hyparquet'
import { describe, expect, it } from 'vitest'
import { ByteWriter, parquetWrite } from '../src/index.js'
import { exampleData } from './example.js'

/**
 * @import {Writer} from '../src/types.js'
 */

describe('parquetWrite async finish', () => {
  it('awaits a writer whose finish() returns a Promise', async () => {
    const writer = new ByteWriter()
    let finished = false
    writer.finish = async () => {
      await Promise.resolve()
      finished = true
    }

    const result = parquetWrite({ writer, columnData: exampleData })
    expect(result).toBeInstanceOf(Promise)
    expect(finished).toBe(false)
    await result
    expect(finished).toBe(true)

    const output = await parquetReadObjects({ file: writer.getBuffer() })
    expect(output).toHaveLength(4)
  })

  it('stays synchronous when writer.finish() is sync', () => {
    const writer = new ByteWriter()
    const result = parquetWrite({ writer, columnData: exampleData })
    expect(result).toBeUndefined()
  })

  it('calls flush() between row groups and awaits returned promises', async () => {
    /** @type {Writer} */
    const writer = new ByteWriter()
    /** @type {number[]} */
    const flushOffsets = []
    let resolved = 0
    writer.flush = async () => {
      flushOffsets.push(writer.offset)
      await Promise.resolve()
      resolved++
    }

    const columnData = [{ name: 'n', data: Array.from({ length: 2500 }, (_, i) => i) }]
    // rowGroupSize=1000 → 3 row groups → 3 flush calls
    const result = parquetWrite({ writer, columnData, rowGroupSize: 1000 })
    expect(result).toBeInstanceOf(Promise)
    await result

    expect(flushOffsets).toHaveLength(3)
    expect(resolved).toBe(3)
    // each flush sees a strictly larger offset (data accumulated between groups)
    expect(flushOffsets[0]).toBeLessThan(flushOffsets[1])
    expect(flushOffsets[1]).toBeLessThan(flushOffsets[2])

    const output = await parquetReadObjects({ file: writer.getBuffer() })
    expect(output).toHaveLength(2500)
  })

  it('calls flush() between the data pages of a row group', async () => {
    /** @type {Writer} */
    const writer = new ByteWriter()
    /** @type {number[]} */
    const flushOffsets = []
    writer.flush = async () => {
      flushOffsets.push(writer.offset)
      await Promise.resolve()
    }

    const columnData = [{ name: 'n', data: Array.from({ length: 2500 }, (_, i) => i) }]
    // 2500 int32 values at 4000 bytes a page: 3 pages in the one row group
    const result = parquetWrite({ writer, columnData, rowGroupSize: 100000, pageSize: 4000 })
    expect(result).toBeInstanceOf(Promise)
    await result

    expect(flushOffsets).toHaveLength(3)
    expect(flushOffsets[0]).toBeLessThan(flushOffsets[1])
    expect(flushOffsets[1]).toBeLessThan(flushOffsets[2])

    const output = await parquetReadObjects({ file: writer.getBuffer() })
    expect(output).toHaveLength(2500)

    // the same bytes as a write that never flushes
    const plain = new ByteWriter()
    parquetWrite({ writer: plain, columnData, rowGroupSize: 100000, pageSize: 4000 })
    expect(new Uint8Array(writer.getBuffer())).toEqual(new Uint8Array(plain.getBuffer()))
  })

  it('waits between two single-page columns', async () => {
    /** @type {Writer} */
    const writer = new ByteWriter()
    /** @type {number[]} */
    const offsets = []
    /** @type {(() => void) | undefined} */
    let resume
    writer.flush = () => {
      offsets.push(writer.offset)
      if (offsets.length === 1) return new Promise(resolve => { resume = () => resolve() })
    }

    const columnData = [{ name: 'a', data: [1] }, { name: 'b', data: [2] }]
    const result = parquetWrite({ writer, columnData })
    await Promise.resolve()
    expect(offsets).toEqual([writer.offset])
    if (!resume) throw new Error('expected the first flush to be pending')
    resume()
    await result

    expect(offsets).toHaveLength(2)
    expect(offsets[1]).toBeGreaterThan(offsets[0])
    expect(await parquetReadObjects({ file: writer.getBuffer() })).toEqual([{ a: 1, b: 2 }])
  })

  it('stays synchronous when flush() is sync', () => {
    /** @type {Writer} */
    const writer = new ByteWriter()
    let flushes = 0
    writer.flush = () => { flushes++ }
    const columnData = [{ name: 'n', data: Array.from({ length: 2500 }, (_, i) => i) }]
    const result = parquetWrite({ writer, columnData, rowGroupSize: 100000, pageSize: 4000 })
    expect(result).toBeUndefined()
    expect(flushes).toBe(3)
  })
})
