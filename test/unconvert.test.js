import { Buffer } from 'node:buffer'
import { describe, expect, it } from 'vitest'
import {
  unconvert,
  unconvertDecimal,
  unconvertFloat16,
  unconvertMinMax,
  unconvertStatistics,
} from '../src/unconvert.js'
import { convertMetadata } from 'hyparquet/src/metadata.js'
import { DEFAULT_PARSERS, parseFloat16 } from 'hyparquet/src/convert.js'

/**
 * @import {SchemaElement, TimeUnit} from 'hyparquet'
 */

/**
 * Unsigned byte-wise comparison (parquet BYTE_ARRAY sort order).
 * @param {Uint8Array | undefined} a
 * @param {Uint8Array} b
 * @returns {number} negative if a < b, 0 if equal, positive if a > b
 */
function compareBytes(a, b) {
  if (!a) throw new Error('expected a Uint8Array')
  const len = Math.min(a.length, b.length)
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i] - b[i]
  }
  return a.length - b.length
}

describe('unconvert', () => {
  it('should return Date objects when converted_type = DATE', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'DATE' }
    const input = [new Date('2020-01-01T00:00:00Z'), new Date('2021-01-01T00:00:00Z')]
    const result = unconvert(schema, input)
    expect(result).toEqual([18262, 18628])
  })

  it('should floor non-midnight Date objects when converted_type = DATE', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'DATE' }
    const input = [new Date(1000000), new Date(2000000), new Date(3000000)]
    const result = unconvert(schema, input)
    expect(result).toEqual([0, 0, 0])
  })

  it('should convert JSON objects to strings when converted_type = JSON', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'JSON' }
    const input = [{ foo: 'bar' }, { hello: 'world' }]
    const result = unconvert(schema, input)

    // We check that result is an array of Uint8Arrays containing the JSON-encoded bytes
    expect(result).toHaveLength(2)
    expect(result[0]).toBeInstanceOf(Uint8Array)
    expect(new TextDecoder().decode(result[0])).toEqual(JSON.stringify({ foo: 'bar' }))
    expect(new TextDecoder().decode(result[1])).toEqual(JSON.stringify({ hello: 'world' }))
  })

  it('should reuse converted bytes for repeated JSON object references', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'JSON' }
    const values = [
      { kind: 'request', payload: 'x'.repeat(10_000) },
      { kind: 'response', payload: 'y'.repeat(10_000) },
    ]
    const result = unconvert(schema, Array.from({ length: 1000 }, (_, i) => values[i % 2]))

    expect(result).toHaveLength(1000)
    expect(result[0]).toBeInstanceOf(Uint8Array)
    expect(result[0]).not.toBe(result[1])
    expect(result.every((item, i) => item === result[i % 2])).toBe(true)
  })

  it('should handle undefined values in JSON arrays', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'JSON' }
    const input = [{ foo: 'bar' }, undefined, { hello: 'world' }]
    const result = unconvert(schema, input)

    expect(result).toHaveLength(3)
    expect(result[0]).toBeInstanceOf(Uint8Array)
    expect(result[1]).toBeUndefined()
    expect(result[2]).toBeInstanceOf(Uint8Array)
    expect(new TextDecoder().decode(result[0])).toEqual(JSON.stringify({ foo: 'bar' }))
    expect(new TextDecoder().decode(result[2])).toEqual(JSON.stringify({ hello: 'world' }))
  })

  it('should convert string array to Uint8Array when converted_type = UTF8', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'UTF8' }
    const input = ['hello', 'world']
    const result = unconvert(schema, input)

    expect(result).toHaveLength(2)
    expect(result[0]).toBeInstanceOf(Uint8Array)
    expect(new TextDecoder().decode(result[0])).toBe('hello')
    expect(new TextDecoder().decode(result[1])).toBe('world')
  })

  it('should throw an error when converted_type = UTF8 and values is not an array', () => {
    expect(() => unconvert(
      { name: 'test', converted_type: 'UTF8' },
      new Uint8Array([1, 2, 3]))
    ).toThrow('strings must be an array')
  })

  it('should throw an error when converted_type = JSON and values is not an array', () => {
    expect(() => unconvert(
      { name: 'test', converted_type: 'JSON' },
      new Uint8Array([1, 2, 3]))
    ).toThrow('JSON must be an array')
  })

  it('should throw on falsy non-null values for GEOMETRY logical type', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'geom', logical_type: { type: 'GEOMETRY' } }
    expect(() => unconvert(schema, [''])).toThrow('GeoJSON')
  })

  /** @type {Array<{name: string, schema: SchemaElement, input: any[], expected: any[]}>} */
  const convertedTypeConversionCases = [
    {
      name: 'DATE passthrough',
      schema: { name: 'test', converted_type: 'DATE' },
      input: [20503, 20504],
      expected: [20503, 20504],
    },
    {
      name: 'TIMESTAMP_MILLIS passthrough',
      schema: { name: 'test', converted_type: 'TIMESTAMP_MILLIS' },
      input: [1771544750000n, 1771631150000n],
      expected: [1771544750000n, 1771631150000n],
    },
    {
      name: 'TIMESTAMP_MILLIS from Date',
      schema: { name: 'test', converted_type: 'TIMESTAMP_MILLIS' },
      input: [new Date('2026-02-19T23:45:50Z')],
      expected: [1771544750000n],
    },
    {
      name: 'TIMESTAMP_MICROS passthrough',
      schema: { name: 'test', converted_type: 'TIMESTAMP_MICROS' },
      input: [1771544750000000n, 1771631150000000n],
      expected: [1771544750000000n, 1771631150000000n],
    },
    {
      name: 'TIMESTAMP_MICROS from Date',
      schema: { name: 'test', converted_type: 'TIMESTAMP_MICROS' },
      input: [new Date('2026-02-19T23:45:50Z')],
      expected: [1771544750000000n],
    },
  ]
  it.for(convertedTypeConversionCases)('should convert $name via converted_type', ({ schema, input, expected }) => {
    const result = unconvert(schema, input)
    expect(result).toEqual(expected)
  })

  it('should handle null values when converted_type = DATE', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', converted_type: 'DATE' }
    const input = [null, new Date('2026-02-19T00:00:00Z'), undefined]
    const result = unconvert(schema, input)
    expect(result).toEqual([null, 20503, undefined])
  })

  /** @type {Array<{unit: TimeUnit, expected: bigint[]}>} */
  const dateToTimestampCases = [
    {
      unit: 'MILLIS',
      expected: [1771544750000n],
    },
    {
      unit: 'MICROS',
      expected: [1771544750000000n],
    },
    {
      unit: 'NANOS',
      expected: [1771544750000000000n],
    },
  ]
  it.for(dateToTimestampCases)('should convert Date to bigint for logical_type TIMESTAMP $unit', ({ unit, expected }) => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit } }
    const input = [new Date('2026-02-19T23:45:50Z')]
    const result = unconvert(schema, input)
    expect(result).toEqual(expected)
  })

  /** @type {Array<{unit: TimeUnit, input: bigint[], expected: bigint[]}>} */
  const bigintPassthroughCases = [
    {
      unit: 'MILLIS',
      input: [1771544750000n],
      expected: [1771544750000n],
    },
    {
      unit: 'MICROS',
      input: [1771544750000000n],
      expected: [1771544750000000n],
    },
    {
      unit: 'NANOS',
      input: [1771544750000000000n],
      expected: [1771544750000000000n],
    },
  ]
  it.for(bigintPassthroughCases)('should pass through bigint values for logical_type TIMESTAMP $unit', ({ unit, input, expected }) => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit } }
    const result = unconvert(schema, input)
    expect(result).toEqual(expected)
  })

  /** @type {Array<{unit: TimeUnit, input: any[], expected: any[]}>} */
  const nullTimestampCases = [
    {
      unit: 'MILLIS',
      input: [null, 1771544750000n, undefined],
      expected: [null, 1771544750000n, undefined],
    },
    {
      unit: 'MICROS',
      input: [null, 1771544750000000n, undefined],
      expected: [null, 1771544750000000n, undefined],
    },
    {
      unit: 'NANOS',
      input: [null, 1771544750000000000n, undefined],
      expected: [null, 1771544750000000000n, undefined],
    },
  ]
  it.for(nullTimestampCases)('should handle null values in logical_type TIMESTAMP $unit', ({ unit, input, expected }) => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit } }
    const result = unconvert(schema, input)
    expect(result).toEqual(expected)
  })

  it('should return original values if there is no recognized converted_type', () => {
    const input = [1, 2, 3]
    const result = unconvert({ name: 'test' }, input)
    expect(result).toEqual(input)
  })
})

describe('unconvert DECIMAL from bigint', () => {
  /** @type {SchemaElement} */
  const int64Schema = { name: 'test', type: 'INT64', converted_type: 'DECIMAL', precision: 18, scale: 2 }

  it('should write a bigint as the unscaled value, without scaling it again', () => {
    // The bigint IS the unscaled value, so 12345n at scale 2 means 123.45.
    expect(unconvert(int64Schema, [12345n])).toEqual([12345n])
  })

  it('should keep a bigint exact past Number.MAX_SAFE_INTEGER', () => {
    // This is the whole point: scaling through float64 cannot represent this.
    const unscaled = 123456789012345678n
    expect(unconvert(int64Schema, [unscaled])).toEqual([unscaled])
    // What the number path would have produced instead, for contrast.
    const viaNumber = BigInt(Math.round(Number(unscaled) / 100 * 100))
    expect(viaNumber).not.toBe(unscaled)
  })

  it('should agree with the number path wherever float64 is exact', () => {
    // Equivalence where both paths are defined, so this is a widening and not a
    // second behaviour: 123.45 as a number and 12345n as a bigint are one value.
    expect(unconvert(int64Schema, [12345n])).toEqual(unconvert(int64Schema, [123.45]))
  })

  it('should accept a bigint for FIXED_LEN_BYTE_ARRAY decimals', () => {
    /** @type {SchemaElement} */
    const flba = {
      name: 'test', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16,
      converted_type: 'DECIMAL', precision: 38, scale: 0,
    }
    const [bytes] = unconvert(flba, [1n])
    expect(bytes).toBeInstanceOf(Uint8Array)
    expect(bytes).toEqual(new Uint8Array([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]))
  })

  it('should materialize bigint typed arrays when the physical type changes', () => {
    /** @type {SchemaElement[]} */
    const schemas = [
      { name: 'int32', type: 'INT32', converted_type: 'DECIMAL', precision: 9, scale: 0 },
      { name: 'bytes', type: 'BYTE_ARRAY', converted_type: 'DECIMAL', precision: 9, scale: 0 },
      {
        name: 'fixed', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 4,
        converted_type: 'DECIMAL', precision: 9, scale: 0,
      },
    ]
    for (const schema of schemas) {
      const result = unconvert(schema, new BigInt64Array([1n, 2n]))
      expect(Array.isArray(result)).toBe(true)
      expect(result).toHaveLength(2)
    }
    expect(unconvert(schemas[1], new BigUint64Array([1n])))
      .toEqual([new Uint8Array([1])])
  })

  it('should still pass through null and undefined', () => {
    expect(unconvert(int64Schema, [null, undefined, 1n])).toEqual([null, undefined, 1n])
  })

  it('should still reject a value that is neither a number nor a bigint', () => {
    expect(() => unconvert(int64Schema, ['123.45']))
      .toThrow('DECIMAL must be a number or bigint')
  })
})

describe('unconvertMinMax', () => {
  it('should return undefined if value is undefined or null', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT32' }
    expect(unconvertMinMax(undefined, schema, false)).toBeUndefined()
  })

  it('should handle BOOLEAN type', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'BOOLEAN' }
    expect(unconvertMinMax(true, schema, false)).toEqual(new Uint8Array([1]))
    expect(unconvertMinMax(false, schema, false)).toEqual(new Uint8Array([0]))
  })

  it('should truncate BYTE_ARRAY to 16 bytes', () => {
    const longStr = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
    const longStrUint8 = new TextEncoder().encode(longStr)

    // value is a Uint8Array
    const result1 = unconvertMinMax(longStrUint8, { name: 'test', type: 'BYTE_ARRAY' }, false)
    expect(result1).toBeInstanceOf(Uint8Array)
    expect(result1?.length).toBe(16)

    // value is a string
    const result2 = unconvertMinMax(longStr, { name: 'test', type: 'BYTE_ARRAY' }, false)
    expect(result2).toBeInstanceOf(Uint8Array)
    expect(result2?.length).toBe(16)
  })

  it('should not truncate FIXED_LEN_BYTE_ARRAY', () => {
    const value = new Uint8Array(20).fill(7)
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 20 }
    expect(unconvertMinMax(value, schema, false)).toEqual(value)
    expect(unconvertMinMax(value, schema, true)).toEqual(value)
    const thrift = unconvertStatistics({ min_value: value, max_value: value }, schema)
    expect(thrift.field_7).toBeUndefined()
    expect(thrift.field_8).toBeUndefined()
  })

  it('should truncate a min value to a plain 16-byte prefix', () => {
    const longStr = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
    // min (isMax = false): a prefix is a valid lower bound, no rounding
    const min = unconvertMinMax(longStr, { name: 'test', type: 'BYTE_ARRAY' }, false)
    expect(min).toEqual(new TextEncoder().encode('ABCDEFGHIJKLMNOP'))
  })

  it('should round a truncated max value up so it stays a valid upper bound', () => {
    const longStr = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
    const full = new TextEncoder().encode(longStr)
    // max (isMax = true): prefix with the last byte incremented ('P' -> 'Q')
    const max = unconvertMinMax(longStr, { name: 'test', type: 'BYTE_ARRAY' }, true)
    expect(max).toEqual(new TextEncoder().encode('ABCDEFGHIJKLMNOQ'))
    // invariant: the stored max must be >= the real value, byte-for-byte
    expect(compareBytes(max, full)).toBeGreaterThanOrEqual(0)
  })

  it('should drop trailing 0xFF bytes when rounding a max up', () => {
    // 16-byte prefix ends in 0xFF, 0xFF which cannot be incremented, so they are
    // dropped and the preceding byte (index 13, 0x4e) is incremented to 0x4f.
    // Input must exceed 16 bytes so that truncation actually occurs.
    const prefix = new Uint8Array(16)
    for (let i = 0; i < 14; i++) prefix[i] = 0x41 + i // 0x41..0x4e
    prefix[14] = 0xff
    prefix[15] = 0xff
    const value = new Uint8Array(20)
    value.set(prefix)
    const max = unconvertMinMax(value, { name: 'test', type: 'BYTE_ARRAY' }, true)
    const expected = prefix.slice(0, 14)
    expected[13] = 0x4f
    expect(max).toEqual(expected)
    expect(compareBytes(max, value)).toBeGreaterThanOrEqual(0)
  })

  it('should not mutate a Buffer input when rounding a max up', () => {
    const value = Buffer.from(Array.from({ length: 32 }, (_, i) => i))
    const original = Buffer.from(value)
    const max = unconvertMinMax(value, { name: 'test', type: 'BYTE_ARRAY' }, true)
    expect(max?.[15]).toBe(0x10)
    expect(value).toEqual(original)
  })

  it('should keep a max whole when every prefix byte is 0xFF', () => {
    const value = new Uint8Array(20).fill(0xff)
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'BYTE_ARRAY' }
    // no shorter byte string is >= all-0xFF, so the max stays exact
    expect(unconvertMinMax(value, schema, true)).toEqual(value)
    const thrift = unconvertStatistics({ min_value: value, max_value: value }, schema)
    expect(thrift.field_7).toBeUndefined()
    expect(thrift.field_8).toBe(false)
  })

  it('should encode a UUID as 16 raw bytes, not ASCII text', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16, logical_type: { type: 'UUID' } }
    const uuid = '8ad1f570-bb0c-4ad0-9b57-4ad7d2d0f32b'
    const expected = new Uint8Array([
      0x8a, 0xd1, 0xf5, 0x70, 0xbb, 0x0c, 0x4a, 0xd0,
      0x9b, 0x57, 0x4a, 0xd7, 0xd2, 0xd0, 0xf3, 0x2b,
    ])
    // exactly 16 bytes -> no truncation, min and max are identical raw bytes
    expect(unconvertMinMax(uuid, schema, false)).toEqual(expected)
    expect(unconvertMinMax(uuid, schema, true)).toEqual(expected)
  })

  it('should correctly encode FLOAT values in little-endian', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'FLOAT' }
    const value = 1.5
    const result = unconvertMinMax(value, schema, false)
    expect(result).toBeInstanceOf(Uint8Array)
    const roundtrip = convertMetadata(result, schema, DEFAULT_PARSERS)
    expect(roundtrip).toEqual(1.5)
  })

  it('should correctly encode DOUBLE values in little-endian', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'DOUBLE' }
    const value = 1.123456789
    const result = unconvertMinMax(value, schema, false)
    expect(result).toBeInstanceOf(Uint8Array)
    const roundtrip = convertMetadata(result, schema, DEFAULT_PARSERS)
    expect(roundtrip).toEqual(1.123456789)
  })

  it('should correctly encode INT32 values in little-endian', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT32' }
    const value = 123456
    const result = unconvertMinMax(value, schema, false)
    const roundtrip = convertMetadata(result, schema, DEFAULT_PARSERS)
    expect(roundtrip).toEqual(123456)
  })

  it('should correctly encode INT64 values when given a bigint', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT64' }
    const value = 1234567890123456789n
    const result = unconvertMinMax(value, schema, false)
    const roundtrip = convertMetadata(result, schema, DEFAULT_PARSERS)
    expect(roundtrip).toEqual(1234567890123456789n)
  })

  it('should correctly encode a Date as TIMESTAMP_MILLIS for INT64', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT64', converted_type: 'TIMESTAMP_MILLIS' }
    const date = new Date('2023-01-01T00:00:00Z')
    const result = unconvertMinMax(date, schema, false)
    const roundtrip = convertMetadata(result, schema, DEFAULT_PARSERS)
    expect(roundtrip).toEqual(date)
  })

  it('should throw an error for unsupported types', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT96' }
    expect(() => unconvertMinMax(123, schema, false))
      .toThrow('unsupported type for statistics: INT96 with value 123')
  })

  it('should encode a safe integer number as INT64', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT64' }
    const result = unconvertMinMax(-123, schema, false)
    expect(result).toEqual(new Uint8Array([0x85, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]))
    expect(convertMetadata(result, schema, DEFAULT_PARSERS)).toBe(-123n)
  })

  it('should throw for INT64 if a number is not an integer', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT64' }
    expect(() => unconvertMinMax(1.5, schema, false))
      .toThrow('unsupported type for statistics: INT64 with value 1.5')
  })

  it('should encode an integer number above 2^53 as INT64', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'INT64' }
    const expected = new Uint8Array(8)
    new DataView(expected.buffer).setBigInt64(0, 2n ** 53n, true)
    expect(unconvertMinMax(2 ** 53, schema, false)).toEqual(expected)
  })

  it('should encode FLOAT16 bounds as float16 bytes', () => {
    /** @type {SchemaElement} */
    const schema = { name: 'test', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2, logical_type: { type: 'FLOAT16' } }
    expect(unconvertMinMax(1.5, schema, false)).toEqual(new Uint8Array([0x00, 0x3e]))
    expect(unconvertMinMax(-2, schema, true)).toEqual(new Uint8Array([0x00, 0xc0]))
    expect(convertMetadata(unconvertMinMax(0.1, schema, true), schema, DEFAULT_PARSERS))
      .toBe(parseFloat16(unconvertFloat16(0.1)))
    expect(unconvertStatistics({ min_value: 0.30000001192092896, max_value: 0.30000001192092896 }, schema))
      .toMatchObject({ field_7: undefined, field_8: undefined })
  })

  /** @type {Array<{name: string, schema: SchemaElement, value: bigint | Date, expected: bigint}>} */
  const int64EncodeCases = [
    {
      name: 'bigint TIMESTAMP_MILLIS',
      schema: { name: 'test', type: 'INT64', converted_type: 'TIMESTAMP_MILLIS' },
      value: 1771544750000n,
      expected: 1771544750000n,
    },
    {
      name: 'Date TIMESTAMP_MICROS',
      schema: { name: 'test', type: 'INT64', converted_type: 'TIMESTAMP_MICROS' },
      value: new Date('2026-02-19T23:45:50Z'),
      expected: 1771544750000000n,
    },
    {
      name: 'bigint TIMESTAMP_MICROS',
      schema: { name: 'test', type: 'INT64', converted_type: 'TIMESTAMP_MICROS' },
      value: 1771544750000000n,
      expected: 1771544750000000n,
    },
    {
      name: 'Date logical_type TIMESTAMP MILLIS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MILLIS' } },
      value: new Date('2026-02-19T23:45:50Z'),
      expected: 1771544750000n,
    },
    {
      name: 'bigint logical_type TIMESTAMP MILLIS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MILLIS' } },
      value: 1771544750000n,
      expected: 1771544750000n,
    },
    {
      name: 'Date logical_type TIMESTAMP MICROS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MICROS' } },
      value: new Date('2026-02-19T23:45:50Z'),
      expected: 1771544750000000n,
    },
    {
      name: 'bigint logical_type TIMESTAMP MICROS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MICROS' } },
      value: 1771544750000000n,
      expected: 1771544750000000n,
    },
    {
      name: 'Date logical_type TIMESTAMP NANOS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'NANOS' } },
      value: new Date('2026-02-19T23:45:50Z'),
      expected: 1771544750000000000n,
    },
    {
      name: 'bigint logical_type TIMESTAMP NANOS',
      schema: { name: 'test', type: 'INT64', logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'NANOS' } },
      value: 1771544750000000000n,
      expected: 1771544750000000000n,
    },
  ]
  it.for(int64EncodeCases)('should encode $name for INT64', ({ schema, value, expected }) => {
    const result = unconvertMinMax(value, schema, false)
    if (!result) throw new Error('expected result')
    const view = new DataView(result.buffer)
    expect(view.getBigInt64(0, true)).toEqual(expected)
  })
})

describe('unconvertMinMax UTF-8 truncation', () => {
  const encoder = new TextEncoder()
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
  /** @type {SchemaElement} */
  const string = { name: 'test', type: 'BYTE_ARRAY', converted_type: 'UTF8' }
  /** @type {SchemaElement} */
  const logicalString = { name: 'test', type: 'BYTE_ARRAY', logical_type: { type: 'STRING' } }
  /** @type {SchemaElement} */
  const enumType = { name: 'test', type: 'BYTE_ARRAY', converted_type: 'ENUM' }

  /**
   * @param {string} value
   * @param {SchemaElement} schema
   * @returns {{ min: string, max: string }}
   */
  function bounds(value, schema) {
    const min = unconvertMinMax(value, schema, false)
    const max = unconvertMinMax(value, schema, true)
    if (!min || !max) throw new Error('expected bounds')
    const full = encoder.encode(value)
    expect(compareBytes(min, full)).toBeLessThanOrEqual(0)
    expect(compareBytes(max, full)).toBeGreaterThanOrEqual(0)
    expect(min.length).toBeLessThanOrEqual(16)
    expect(max.length).toBeLessThanOrEqual(16)
    return { min: decoder.decode(min), max: decoder.decode(max) }
  }

  it('should cut before a multi-byte code point', () => {
    const value = 'a'.repeat(15) + '€'
    for (const schema of [string, logicalString, enumType]) {
      expect(bounds(value, schema)).toEqual({ min: 'a'.repeat(15), max: 'a'.repeat(14) + 'b' })
    }
  })

  it('should round up the last code point of a max', () => {
    expect(bounds('a'.repeat(13) + '€zz', string).max).toBe('a'.repeat(13) + '\u20ad')
  })

  it('should skip surrogates when rounding up a max', () => {
    expect(bounds('a'.repeat(13) + '\ud7ffzz', string).max).toBe('a'.repeat(13) + '\ue000')
  })

  it('should carry when the next code point needs more bytes', () => {
    expect(bounds('a'.repeat(15) + '\x7fz', string).max).toBe('a'.repeat(14) + 'b')
  })

  it('should carry past U+10FFFF', () => {
    expect(bounds('a' + '\u{10ffff}'.repeat(4), string)).toEqual({ min: 'a\u{10ffff}\u{10ffff}\u{10ffff}', max: 'b' })
  })

  it('should keep a max whole when no code point can be rounded up', () => {
    const value = '\u{10ffff}'.repeat(5)
    expect(unconvertMinMax(value, string, true)).toEqual(encoder.encode(value))
    const thrift = unconvertStatistics({ min_value: value, max_value: value }, string)
    expect(thrift.field_7).toBeUndefined()
    expect(thrift.field_8).toBe(false)
  })

  it('should keep a byte order mark', () => {
    const value = '\ufeff' + 'a'.repeat(14)
    expect(bounds(value, string)).toEqual({ min: '\ufeff' + 'a'.repeat(13), max: '\ufeff' + 'a'.repeat(12) + 'b' })
  })

  it('should fall back to bytes for invalid UTF-8', () => {
    const value = new Uint8Array([...encoder.encode('a'.repeat(15)), 0xf5, 0x61, 0x61])
    const max = unconvertMinMax(value, string, true)
    expect(max).toEqual(new Uint8Array([...encoder.encode('a'.repeat(15)), 0xf6]))
    expect(compareBytes(max, value)).toBeGreaterThan(0)
  })

  it('should mark truncated string bounds inexact', () => {
    const value = 'a'.repeat(15) + '€'
    const thrift = unconvertStatistics({ min_value: value, max_value: value }, string)
    expect(thrift.field_7).toBe(false)
    expect(thrift.field_8).toBe(false)
  })

  it('should not truncate JSON or BSON', () => {
    const value = JSON.stringify({ key: 'a'.repeat(30) })
    /** @type {SchemaElement[]} */
    const schemas = [
      { name: 'test', type: 'BYTE_ARRAY', converted_type: 'JSON' },
      { name: 'test', type: 'BYTE_ARRAY', logical_type: { type: 'JSON' } },
      { name: 'test', type: 'BYTE_ARRAY', converted_type: 'BSON' },
    ]
    for (const schema of schemas) {
      expect(unconvertMinMax(value, schema, false)).toEqual(encoder.encode(value))
      expect(unconvertMinMax(value, schema, true)).toEqual(encoder.encode(value))
      const thrift = unconvertStatistics({ min_value: value, max_value: value }, schema)
      expect(thrift.field_7).toBeUndefined()
      expect(thrift.field_8).toBeUndefined()
    }
  })
})

describe('unconvertMinMax DECIMAL from bigint', () => {
  /** @type {SchemaElement} */
  const int64Schema = { name: 'test', type: 'INT64', converted_type: 'DECIMAL', precision: 18, scale: 2 }

  it('should accept a bigint, so statistics match the values they describe', () => {
    // A column whose values are exact while its min/max were scaled through
    // float64 would prune on bounds that do not match its own data.
    const stat = unconvertMinMax(12345n, int64Schema, false)
    expect(stat).toEqual(unconvertMinMax(123.45, int64Schema, false))
  })

  it('should keep a bigint statistic exact past Number.MAX_SAFE_INTEGER', () => {
    const unscaled = 123456789012345678n
    const stat = unconvertMinMax(unscaled, int64Schema, true)
    expect(stat).toBeInstanceOf(Uint8Array)
    if (!stat) throw new Error('expected statistic')
    const view = new DataView(stat.buffer, stat.byteOffset, stat.byteLength)
    expect(view.getBigInt64(0, true)).toBe(unscaled)
  })

  it('should keep exact byte-array bounds marked exact', () => {
    const value = 12345678901234567n // more than 16 ASCII digits but only 7 physical bytes
    /** @type {SchemaElement[]} */
    const schemas = [
      { name: 'bytes', type: 'BYTE_ARRAY', converted_type: 'DECIMAL', precision: 38, scale: 0 },
      {
        name: 'fixed', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16,
        converted_type: 'DECIMAL', precision: 38, scale: 0,
      },
    ]
    for (const schema of schemas) {
      const thrift = unconvertStatistics({ min_value: value, max_value: value, null_count: 0n }, schema)
      expect(thrift.field_7).toBeUndefined()
      expect(thrift.field_8).toBeUndefined()
    }
  })

  it('should still reject a value that is neither a number nor a bigint', () => {
    expect(() => unconvertMinMax('123.45', int64Schema, false))
      .toThrow('DECIMAL must be a number or bigint')
  })
})

describe('unconvertDecimal', () => {
  const examples = [
    { input: 0n, expected: new Uint8Array([]) },
    { input: 1n, expected: new Uint8Array([0x01]) },
    { input: -1n, expected: new Uint8Array([0xff]) },
    { input: 1234n, expected: new Uint8Array([0x04, 0xd2]) },
    { input: -1234n, expected: new Uint8Array([0xfb, 0x2e]) },
    { input: 1234567890123456789n, expected: new Uint8Array([0x11, 0x22, 0x10, 0xf4, 0x7d, 0xe9, 0x81, 0x15]) },
    { input: -1234567890123456789n, expected: new Uint8Array([0xee, 0xdd, 0xef, 0x0b, 0x82, 0x16, 0x7e, 0xeb]) },
  ]
  /** @type {SchemaElement} */
  const element = {
    name: 'col',
    type: 'BYTE_ARRAY',
  }

  it.for(examples)('should convert %p', ({ input, expected }) => {
    expect(parseDecimal(expected)).toEqual(input)
  })

  it.for(examples)('should unconvert %p', ({ input, expected }) => {
    expect(unconvertDecimal(element, input)).toEqual(expected)
  })

  it.for(examples)('should roundtrip %p', ({ input }) => {
    const byteArray = unconvertDecimal(element, input)
    if (!(byteArray instanceof Uint8Array)) throw new Error('expected Uint8Array')
    expect(parseDecimal(byteArray)).toEqual(input)
  })

  it.for(examples)('should reverse roundtrip %p', ({ expected }) => {
    expect(unconvertDecimal(element, parseDecimal(expected))).toEqual(expected)
  })

  it('convert to INT32', () => {
    expect(unconvertDecimal({ name: 'col', type: 'INT32' }, 1234n)).toEqual(1234)
  })

  it('convert to INT64', () => {
    expect(unconvertDecimal({ name: 'col', type: 'INT64' }, 1234n)).toEqual(1234n)
  })

  it('throws if fixed length is not specified', () => {
    expect(() => unconvertDecimal({ name: 'col', type: 'FIXED_LEN_BYTE_ARRAY' }, 1234n))
      .toThrow('fixed length byte array type_length is required')
  })
})

describe('unconvertFloat16', () => {
  it('should convert number to Float16 array', () => {
    expect(unconvertFloat16(undefined)).toBeUndefined()
    expect(unconvertFloat16(0)).toEqual(new Uint8Array([0x00, 0x00]))
    expect(unconvertFloat16(-0)).toEqual(new Uint8Array([0x00, 0x80]))
    expect(unconvertFloat16(NaN)).toEqual(new Uint8Array([0x00, 0x7e]))
    expect(unconvertFloat16(Infinity)).toEqual(new Uint8Array([0x00, 0x7c]))
    expect(unconvertFloat16(-Infinity)).toEqual(new Uint8Array([0x00, 0xfc]))
    expect(unconvertFloat16(0.5)).toEqual(new Uint8Array([0x00, 0x38]))
    expect(unconvertFloat16(-0.5)).toEqual(new Uint8Array([0x00, 0xb8]))
    expect(unconvertFloat16(1)).toEqual(new Uint8Array([0x00, 0x3c]))
    expect(unconvertFloat16(-1)).toEqual(new Uint8Array([0x00, 0xbc]))
    expect(unconvertFloat16(0.000244140625)).toEqual(new Uint8Array([0x00, 0x0c]))
    // largest normal
    expect(unconvertFloat16(65504)).toEqual(new Uint8Array([0xff, 0x7b]))
    expect(unconvertFloat16(65505)).toEqual(new Uint8Array([0xff, 0x7b]))
    // subnormal
    expect(unconvertFloat16(2 ** -24)).toEqual(new Uint8Array([0x01, 0x00]))
    // mantissa overflow
    expect(unconvertFloat16(2047.9999)).toEqual(new Uint8Array([0x00, 0x68]))
  })

  it('rounds tiny values, ties, and overflow directly from float64', () => {
    const cases = [
      [Number.MIN_VALUE, 0], [1e-20, 0], [1e-10, 0], [1e-8, 0],
      [2 ** -25, 0], [2 ** -25 + 2 ** -55, 1],
      [3 * 2 ** -25, 2], [5 * 2 ** -25, 2],
      [2 ** -14 - 2 ** -25, 0x400],
      [1 + 2 ** -11, 0x3c00], [1 + 3 * 2 ** -11, 0x3c02],
      [1 + 2 ** -11 - 2 ** -30, 0x3c00],
      [1 + 2 ** -11 + 2 ** -30, 0x3c01],
      [65520 - 2 ** -20, 0x7bff], [65520, 0x7c00],
      [Number.MAX_VALUE, 0x7c00],
    ]
    for (const [value, bits] of cases) {
      expect(unconvertFloat16(value)).toEqual(new Uint8Array([bits & 255, bits >> 8]))
      expect(unconvertFloat16(-value)).toEqual(new Uint8Array([bits & 255, bits >> 8 | 0x80]))
    }
  })

  it('preserves every finite float16 bit pattern', () => {
    for (let bits = 0; bits <= 0xffff; bits++) {
      if ((bits & 0x7c00) === 0x7c00) continue
      const bytes = new Uint8Array([bits & 255, bits >> 8])
      expect(unconvertFloat16(parseFloat16(bytes))).toEqual(bytes)
    }
  })

  it('should round-trip Float16', () => {
    expect(parseFloat16(unconvertFloat16(0))).toEqual(0)
    expect(parseFloat16(unconvertFloat16(-0))).toEqual(-0)
    expect(parseFloat16(unconvertFloat16(NaN))).toEqual(NaN)
    expect(parseFloat16(unconvertFloat16(Infinity))).toEqual(Infinity)
    expect(parseFloat16(unconvertFloat16(-Infinity))).toEqual(-Infinity)
    expect(parseFloat16(unconvertFloat16(0.5))).toEqual(0.5)
    expect(parseFloat16(unconvertFloat16(-0.5))).toEqual(-0.5)
    expect(parseFloat16(unconvertFloat16(1))).toEqual(1)
    expect(parseFloat16(unconvertFloat16(-1))).toEqual(-1)
    expect(parseFloat16(unconvertFloat16(65504))).toEqual(65504)
    expect(parseFloat16(unconvertFloat16(0.000244140625))).toEqual(0.000244140625)
  })
})

describe('columns with only a logical_type', () => {
  const DECIMAL = { type: 'DECIMAL', precision: 9, scale: 2 }

  it.each([
    [{ type: 'INT32' }, 500],
    [{ type: 'INT64' }, 500n],
    [{ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 4 }, new Uint8Array([0, 0, 1, 0xf4])],
    [{ type: 'BYTE_ARRAY' }, new Uint8Array([1, 0xf4])],
  ])('applies the scale of a DECIMAL to %j', (physical, stored) => {
    /** @type {any} */
    const element = { name: 'col', ...physical, logical_type: DECIMAL }
    expect(unconvert(element, [5])).toEqual([stored])
  })

  it('converts DATE', () => {
    /** @type {SchemaElement} */
    const element = { name: 'col', type: 'INT32', logical_type: { type: 'DATE' } }
    const date = new Date('2024-01-01T00:00:00Z')
    expect(unconvert(element, [date])).toEqual([19723])
    expect(unconvertMinMax(date, element, false)).toEqual(new Uint8Array([0x0b, 0x4d, 0, 0]))
  })
})

/**
 * BigInt parseDecimal
 * @param {Uint8Array} bytes
 * @returns {bigint}
 */
function parseDecimal(bytes) {
  let value = 0n
  for (const byte of bytes) {
    value = value * 256n + BigInt(byte)
  }

  // handle signed
  const bits = BigInt(bytes.length) * 8n
  if (bits && value >= 2n ** (bits - 1n)) {
    value -= 2n ** bits
  }

  return value
}
