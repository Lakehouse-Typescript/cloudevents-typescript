import { Buffer } from 'node:buffer'
import {
  check,
  cloudEvent,
  CloudEventError,
  extension,
  record,
  standard,
  type CloudEvent,
  type EventInput,
  type Extension,
  type ExtensionTypes,
} from './event.js'

export const bytes = (text: string): Uint8Array<ArrayBuffer> => new TextEncoder().encode(text)
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
export function text(input: string | Uint8Array): string {
  if (typeof input === 'string') return input
  try {
    return decoder.decode(input)
  } catch {
    throw new CloudEventError('data', 'requires valid UTF-8')
  }
}

export function base64(value: Uint8Array) {
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64')
}
export function unbase64(value: unknown, name: string) {
  check(typeof value === 'string', name, 'requires a base64 string')
  const decoded = Buffer.from(value, 'base64')
  check(decoded.toString('base64') === value, name, 'requires canonical base64')
  return new Uint8Array(decoded.buffer, decoded.byteOffset, decoded.length)
}

export function parse(text: string): unknown {
  try {
    return JSON.parse(text, (_key: string, value: unknown, ctx?: { source?: string }) => {
      if (typeof value === 'number' && !Number.isSafeInteger(value)) {
        if (ctx?.source && /^-?\d+$/.test(ctx.source)) return BigInt(ctx.source)
        check(Number.isFinite(value), 'data', 'contains an out-of-range number')
      }
      return value
    })
  } catch (error) {
    if (error instanceof CloudEventError) throw error
    throw new CloudEventError('data', 'requires valid JSON')
  }
}
export function stringify(value: unknown) {
  // Raw tokens retain wide integer IDs as JSON integers on the wire.
  return JSON.stringify(value, function (this: Record<string, unknown>, key, item) {
    if (typeof item === 'bigint')
      return (JSON as unknown as { rawJSON(s: string): unknown }).rawJSON(String(item))
    const original = this[key]
    check(
      !(original instanceof Uint8Array) && !(original instanceof Map) && !(original instanceof Set),
      'data',
      'requires a JSON value or a top-level byte array',
    )
    check(
      item !== undefined && typeof item !== 'function' && typeof item !== 'symbol',
      'data',
      'contains a value JSON cannot encode',
    )
    if (typeof item === 'number')
      check(
        Number.isFinite(item) && (!Number.isInteger(item) || Number.isSafeInteger(item)),
        'data',
        'requires a finite number or an exact bigint',
      )
    return item
  })
}

export interface DecodeOptions {
  /** Binary bindings have textual attributes. Declare types to recover boolean, integer or binary extensions. */
  extensionTypes?: ExtensionTypes
  /** Keep the original binary-mode data bytes even when they contain JSON or text. */
  rawData?: boolean
}

export function toStructuredObject(event: EventInput): Record<string, unknown> {
  const { extensions, data, ...attributes } = cloudEvent(event)
  const fields: Record<string, unknown> = { ...attributes }
  for (const [name, v] of Object.entries(extensions ?? {}))
    fields[name] = v instanceof Uint8Array ? base64(v) : v
  if (data instanceof Uint8Array) fields.data_base64 = base64(data)
  else if (data !== undefined) fields.data = data
  return fields
}

export function decodeEnvelope(input: unknown, options: DecodeOptions = {}, binary = false): CloudEvent {
  check(record(input), 'event', 'requires an object')
  for (const name of ['specversion', 'id', 'source', 'type'])
    check(Object.hasOwn(input, name) && typeof input[name] === 'string', name, 'is required')
  check(
    !(Object.hasOwn(input, 'data') && Object.hasOwn(input, 'data_base64')),
    'data',
    'conflicts with data_base64',
  )
  const attrs: Record<string, unknown> = {}
  const extensions: Record<string, Extension> = {}
  for (const [name, v] of Object.entries(input)) {
    if (name === 'data') {
      attrs.data = v
      continue
    }
    if (name === 'data_base64') {
      attrs.data = unbase64(v, name)
      continue
    }
    if (v === null) continue
    if (standard.has(name)) {
      attrs[name] = v
      continue
    }
    const type =
      options.extensionTypes && Object.hasOwn(options.extensionTypes, name)
        ? options.extensionTypes[name]
        : undefined
    let value = v
    if (type === 'binary') value = unbase64(v, name)
    else if (binary && type === 'integer') {
      check(typeof v === 'string' && /^-?(?:0|[1-9]\d*)$/.test(v), name, 'requires a decimal integer')
      value = Number(v)
    } else if (binary && type === 'boolean') {
      check(v === 'true' || v === 'false', name, 'requires true or false')
      value = v === 'true'
    }
    extensions[name] = extension(name, value, type)
  }
  return cloudEvent({ ...attrs, extensions } as unknown as EventInput)
}

export function fromStructuredObject(input: unknown, options?: DecodeOptions) {
  return decodeEnvelope(input, options)
}
export function encodeStructured(event: EventInput) {
  return bytes(stringify(toStructuredObject(event)))
}
export function decodeStructured(input: Uint8Array | string, options?: DecodeOptions) {
  return decodeEnvelope(parse(text(input)), options)
}
export function encodeBatch(events: readonly EventInput[]) {
  return bytes(stringify(events.map(toStructuredObject)))
}
export function decodeBatch(input: Uint8Array | string, options?: DecodeOptions) {
  const values = parse(text(input))
  check(Array.isArray(values), 'batch', 'requires an array')
  return values.map((event) => decodeEnvelope(event, options))
}
