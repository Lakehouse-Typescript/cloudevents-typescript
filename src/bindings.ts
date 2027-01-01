import { Buffer } from 'node:buffer'
import {
  applicationHeaders,
  delivery,
  kafkaOptions,
  readEvent,
  type EventMessage,
  type KafkaBindingOptions,
  type NatsBindingOptions,
  type NatsHeaders,
} from './routing.js'
import { check, cloudEvent, CloudEventError, isJson, type EventInput } from './event.js'
import {
  base64,
  bytes,
  decodeBatch,
  decodeEnvelope,
  decodeStructured,
  encodeBatch,
  encodeStructured,
  parse,
  stringify,
  text,
  type DecodeOptions,
} from './json.js'

export const structuredType = 'application/cloudevents+json'
export const batchType = 'application/cloudevents-batch+json'
export type Mode = 'binary' | 'structured'
export interface EncodeOptions {
  mode?: Mode
}
export interface KafkaOptions extends EncodeOptions {
  key?: string | Uint8Array | null
  /** Use the partitionkey extension as a default. An explicit key wins. */
  partitionKey?: boolean
}
export interface KafkaHeader {
  readonly key: string
  readonly value: Uint8Array | string | null
}
export interface KafkaMessage {
  readonly headers: readonly KafkaHeader[]
  readonly value: Uint8Array | string | null
}
export type KafkaHeaderValue = KafkaHeader['value']
export type KafkaHeaderGroup = KafkaHeaderValue | readonly KafkaHeaderValue[] | undefined
/** KafkaJS groups repeated header values under one key. */
export interface KafkaJSMessage {
  readonly headers?: Readonly<Record<string, KafkaHeaderGroup>> | undefined
  readonly value: Uint8Array | string | null
}
// Keep the standalone declarations usable in projects without global Node types.
type KafkaBuffer = typeof globalThis extends {
  Buffer: { isBuffer(value: unknown): value is infer B extends Uint8Array }
}
  ? B
  : Uint8Array
export type HeaderEntry = string | readonly string[] | undefined
export type HeadersLike =
  Readonly<Record<string, HeaderEntry>> | Iterable<readonly [string, HeaderEntry]>
export interface HttpMessage {
  readonly headers: HeadersLike
  readonly body?: Uint8Array | string | null
}
export interface NatsMessage {
  readonly headers?: HeadersLike | undefined
  readonly data: Uint8Array
}
type Protocol = 'http' | 'nats' | 'kafka'
type Header = readonly [string, string | Uint8Array | null]

// Escape only the characters reserved by the HTTP and NATS bindings.
const quoted = /[ "%]|[^\x21-\x7e]/gu
function escapeHeader(value: string) {
  return value.replace(quoted, (c) => encodeURIComponent(c))
}
function unescapeHeader(value: string, name: string) {
  if (value.includes('"')) {
    check(/^"(?:[^"\\]|\\.)*"$/.test(value), name, 'has invalid quoting')
    value = value.slice(1, -1).replace(/\\(.)/g, '$1')
  }
  try {
    return decodeURIComponent(value)
  } catch {
    throw new CloudEventError(name, 'has invalid UTF-8 percent encoding')
  }
}
function pack(input: EventInput, protocol: Protocol, options: EncodeOptions) {
  const headers: Record<string, string> = {}
  if (options.mode === 'structured') {
    headers['content-type'] = structuredType
    return { headers, body: encodeStructured(input) }
  }
  check(!options.mode || options.mode === 'binary', 'mode', 'must be binary or structured')
  const { extensions, data, ...attributes } = cloudEvent(input)
  const kafka = protocol === 'kafka'
  for (const [key, value] of Object.entries<unknown>({ ...attributes, ...extensions })) {
    if (key === 'datacontenttype' && protocol !== 'nats') {
      check(
        !isEventFormat(media(value)),
        'datacontenttype',
        'requires structured mode for a nested event',
      )
      headers['content-type'] = String(value)
    } else {
      const canonical = value instanceof Uint8Array ? base64(value) : String(value)
      headers[(kafka ? 'ce_' : 'ce-') + key] = kafka ? canonical : escapeHeader(canonical)
    }
  }
  if (typeof data === 'string' && !isJson(attributes.datacontenttype))
    check(data.isWellFormed(), 'data', 'requires well-formed UTF-8 text')
  const body =
    data === undefined
      ? new Uint8Array(0)
      : data instanceof Uint8Array
        ? data
        : bytes(isJson(attributes.datacontenttype) ? stringify(data) : String(data))
  return { headers, body }
}

function* entries(headers: HeadersLike): Generator<Header> {
  const iterable = Symbol.iterator in headers ? headers : Object.entries(headers)
  for (const [key, value] of iterable) {
    if (typeof value === 'string') yield [key, value]
    else if (value !== undefined) for (const v of value) yield [key, v]
  }
}
function* kafkaEntries(
  headers: NonNullable<(KafkaMessage | KafkaJSMessage)['headers']>,
): Generator<Header> {
  if (Symbol.iterator in headers) {
    for (const { key, value } of headers) {
      yield [key, value]
    }
    return
  }
  for (const [key, value] of Object.entries(headers)) {
    if (value === null || typeof value === 'string' || value instanceof Uint8Array) {
      yield [key, value]
    } else if (value !== undefined) {
      for (const item of value) {
        yield [key, item]
      }
    }
  }
}
function media(header: unknown) {
  return typeof header === 'string' ? header.split(';', 1)[0]!.trim().toLowerCase() : undefined
}
function isEventFormat(format: string | undefined) {
  return format !== undefined && /^application\/cloudevents(?:-batch)?(?:\+|$)/.test(format)
}
function usesUtf8(contentType: string) {
  if (!contentType.includes(';')) { return true }
  // Consume quoted values whole so embedded semicolons never start a parameter.
  const parameters = /;\s*([^=;\s]+)\s*=\s*("(?:[^"\\]|\\.)*"|[^;\s]+)/g
  for (const [, name, value] of contentType.matchAll(parameters)) {
    if (name!.toLowerCase() !== 'charset') { continue }
    const charset = value!.startsWith('"') ? value!.slice(1, -1).replace(/\\(.)/g, '$1') : value!
    if (!/^utf-?8$/i.test(charset)) { return false }
  }
  return true
}
type Collect = (key: string, value: KafkaHeader['value']) => void
function readHeaders(input: Iterable<Header>, protocol: Protocol, collect?: Collect) {
  const headers = new Map<string, string>()
  const kafka = protocol === 'kafka'
  const prefix = kafka ? 'ce_' : 'ce-'
  for (const [original, value] of input) {
    const key = kafka ? original : original.toLowerCase()
    if (key !== 'content-type' && !key.startsWith(prefix)) {
      collect?.(original, value)
      continue
    }
    check(value !== null, key, 'has a null header')
    check(!headers.has(key), key, 'has duplicate headers')
    headers.set(key, text(value))
  }
  return headers
}
function unpack(
  input: Iterable<Header>,
  body: Uint8Array | string | null | undefined,
  protocol: Protocol,
  options: DecodeOptions,
  collect?: Collect,
) {
  const headers = readHeaders(input, protocol, collect)
  const content = headers.get('content-type')
  const format = media(content)
  if (format === structuredType) {
    check(body != null, 'data', 'requires a structured event')
    return decodeStructured(body, options)
  }
  check(
    !isEventFormat(format),
    'content-type',
    'requires a supported single-event format',
  )
  const attrs: Record<string, unknown> = Object.create(null)
  for (const [key, v] of headers) {
    if (key === 'content-type') continue
    const name = key.slice(3)
    check(name !== 'data' && name !== 'data_base64', key, 'is reserved for the payload')
    if (name === 'datacontenttype' && protocol !== 'nats') {
      // Some Kafka clients repeat the content type as an attribute.
      check(protocol === 'kafka' && content === v, key, 'belongs in content-type')
      continue
    }
    attrs[name] = protocol === 'kafka' ? v : unescapeHeader(v, key)
  }
  if (protocol !== 'nats' && content !== undefined) attrs.datacontenttype = content
  const mime = media(attrs.datacontenttype)
  if (body != null && (body.length !== 0 || mime !== undefined)) {
    const raw = typeof body === 'string' ? bytes(body) : body
    if (!options.rawData && mime && isJson(mime)) {
      if (raw.length) attrs.data = parse(text(raw))
    } else if (
      !options.rawData &&
      mime?.startsWith('text/') &&
      usesUtf8(String(attrs.datacontenttype))
    ) {
      attrs.data = text(raw)
    } else attrs.data = raw
  }
  return decodeEnvelope(attrs, options, true)
}

export function toHttp(event: EventInput, options: EncodeOptions = {}) {
  const { headers, body } = pack(event, 'http', options)
  // Fetch accepts non-shared byte views. Preserve ordinary views without copying.
  return {
    headers,
    body: body.buffer instanceof ArrayBuffer ? (body as Uint8Array<ArrayBuffer>) : new Uint8Array(body),
  }
}
export function fromHttp(message: HttpMessage, options: DecodeOptions = {}) {
  return unpack(entries(message.headers), message.body, 'http', options)
}
export function toHttpBatch(events: readonly EventInput[]) {
  return { headers: { 'content-type': batchType }, body: encodeBatch(events) }
}
export function fromHttpBatch(message: HttpMessage, options: DecodeOptions = {}) {
  check(
    media(readHeaders(entries(message.headers), 'http').get('content-type')) === batchType,
    'content-type',
    'requires a JSON CloudEvents batch',
  )
  check(message.body != null, 'body', 'requires a batch')
  return decodeBatch(message.body, options)
}
function kafkaKey(event: EventInput, options: KafkaOptions) {
  const partition = event.extensions?.partitionkey
  if (options.key !== undefined || !options.partitionKey || partition === undefined) {
    return options.key
  }
  check(typeof partition === 'string', 'partitionkey', 'requires a string')
  return partition
}
export function toKafka(event: EventInput, options: KafkaOptions = {}) {
  const { headers, body } = pack(event, 'kafka', options)
  const key = kafkaKey(event, options)
  return {
    ...(key !== undefined && { key }),
    value: body,
    headers: Object.entries(headers).map(([key, value]) => ({ key, value: bytes(value) })),
  }
}
function bufferView(value: Uint8Array): KafkaBuffer {
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
}
/** Produce a KafkaJS message with a header map and Buffer views over byte payloads and keys. */
export function toKafkaJS(event: EventInput, options: KafkaOptions = {}): {
  key?: string | KafkaBuffer | null
  value: KafkaBuffer
  headers: Record<string, string>
} {
  const { headers, body } = pack(event, 'kafka', options)
  const key = kafkaKey(event, options)
  return {
    ...(key !== undefined && { key: key instanceof Uint8Array ? bufferView(key) : key }),
    value: bufferView(body),
    headers,
  }
}
function readKafka(message: KafkaMessage | KafkaJSMessage, options: DecodeOptions, collect?: Collect) {
  check(message.value != null, 'value', 'is a Kafka tombstone')
  if (message.headers === undefined) {
    // Kafka before 0.11 carries structured JSON without message headers.
    return decodeStructured(message.value, options)
  }
  return unpack(kafkaEntries(message.headers), message.value, 'kafka', options, collect)
}
export function fromKafka(message: KafkaMessage | KafkaJSMessage, options: DecodeOptions = {}) {
  return readKafka(message, options)
}
export function toNats(event: EventInput, options: EncodeOptions = {}) {
  const { headers, body } = pack(event, 'nats', options)
  return { headers, data: body }
}
/** Populate a native NATS header collection without depending on its client package. */
export function natsHeaders<T extends { set(key: string, value: string): void }>(
  target: T,
  headers: Readonly<Record<string, string>>,
): T {
  for (const [k, v] of Object.entries(headers)) target.set(k, v)
  return target
}
function readNats(message: NatsMessage, options: DecodeOptions, collect?: Collect) {
  if (!message.headers) return decodeStructured(message.data, options)
  return unpack(entries(message.headers), message.data, 'nats', options, collect)
}
export function fromNats(message: NatsMessage, options: DecodeOptions = {}) {
  return readNats(message, options)
}

export type KafkaDelivery = { readonly topic: string } & (
  | KafkaMessage
  | KafkaJSMessage
  | { readonly message: KafkaJSMessage }
)
export type NatsDelivery = NatsMessage & { readonly subject: string }

/** Bind routed structured envelopes to Kafka records in either CloudEvents mode. */
export function kafkaBinding(options: KafkaBindingOptions = {}) {
  const binary = new Set(options.binaryHeaders)
  const arrays = new Set(options.arrayHeaders)
  return {
    encode(message: EventMessage) {
      const event = readEvent(message, options, structuredType)
      const packet = toKafka(event, kafkaOptions(options, event))
      const headers: KafkaHeader[] = packet.headers
      for (const entry of applicationHeaders(message, true, binary)) {
        headers.push(entry)
      }
      return { topic: message.address, ...packet, headers }
    },
    decode(record: KafkaDelivery) {
      const output = delivery(record.topic, arrays, binary)
      const message = 'value' in record ? record : record.message
      return output.message(readKafka(message, options, output.collect), structuredType)
    },
  }
}

/** Keep the NATS routing subject independent of the CloudEvent subject. */
export function natsBinding<T extends NatsHeaders>(options: NatsBindingOptions<T>) {
  const arrays = new Set(options.arrayHeaders)
  return {
    encode(message: EventMessage) {
      const packet = toNats(readEvent(message, options, structuredType), options)
      const headers = options.headers()
      for (const [key, value] of Object.entries(packet.headers)) {
        headers.append(key, value)
      }
      for (const { key, value } of applicationHeaders(message, false)) {
        headers.append(key, value)
      }
      return { subject: message.address, data: packet.data, headers }
    },
    decode(packet: NatsDelivery) {
      const output = delivery(packet.subject, arrays)
      return output.message(readNats(packet, options, output.collect), structuredType)
    },
  }
}
