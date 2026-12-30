import { check, record, type CloudEvent } from './event.js'
import {
  bytes,
  fromStructuredObject,
  text,
  toStructuredObject,
  type DecodeOptions,
} from './json.js'
import type { EncodeOptions, HeadersLike, KafkaHeader, KafkaOptions } from './bindings.js'

/** A logical structured event. Application headers travel separately from event attributes. */
export interface EventMessage {
  readonly address: string
  readonly payload: unknown
  readonly headers?: Readonly<Record<string, unknown>>
  readonly contentType?: string
}

interface BindingOptions extends EncodeOptions, DecodeOptions {
  /** Keep listed application headers as arrays even for a single value. */
  arrayHeaders?: readonly string[]
}

export interface KafkaBindingOptions extends BindingOptions {
  key?: string | Uint8Array | null | ((event: CloudEvent) => string | Uint8Array | null)
  partitionKey?: boolean
  /** Names of application headers carried as bytes instead of UTF-8 text. */
  binaryHeaders?: readonly string[]
}

export type NatsHeaders = HeadersLike & { append(name: string, value: string): void }
export interface NatsBindingOptions<T extends NatsHeaders> extends BindingOptions {
  /** Create a fresh header collection, e.g. the NATS client's headers function. */
  headers: () => T
}

export function kafkaOptions(options: KafkaBindingOptions, event: CloudEvent): KafkaOptions {
  const { key, mode, partitionKey } = options
  return {
    ...(key !== undefined && { key: typeof key === 'function' ? key(event) : key }),
    ...(mode !== undefined && { mode }),
    ...(partitionKey !== undefined && { partitionKey }),
  }
}

export function readEvent(message: EventMessage, options: DecodeOptions, type: string) {
  check(record(message), 'message', 'requires a routed event')
  check(
    message.headers === undefined || record(message.headers),
    'headers',
    'requires a header map',
  )
  check(
    typeof message.address === 'string' && message.address.length,
    'address',
    'requires a destination',
  )
  if (message.contentType !== undefined) {
    check(
      typeof message.contentType === 'string' &&
        message.contentType.split(';', 1)[0]!.trim().toLowerCase() === type,
      'contentType',
      'requires ' + type,
    )
  }
  return fromStructuredObject(message.payload, options)
}

export function applicationHeaders(
  message: EventMessage,
  kafka: false,
): Generator<{ key: string; value: string }>
export function applicationHeaders(
  message: EventMessage,
  kafka: true,
  binary: Set<string>,
): Generator<KafkaHeader>
export function* applicationHeaders(message: EventMessage, kafka: boolean, binary?: Set<string>) {
  for (const [key, input] of Object.entries(message.headers ?? {})) {
    const name = kafka ? key : key.toLowerCase()
    check(
      name !== 'content-type' && !name.startsWith(kafka ? 'ce_' : 'ce-'),
      key,
      'is a binding header',
    )
    check(key.length && key.isWellFormed(), 'headers', 'requires valid header names')
    if (!kafka) {
      check(/^[!-9;-~]+$/.test(key), key, 'requires a printable NATS header name')
    }
    const values = Array.isArray(input) ? input : [input]
    check(values.length, key, 'requires at least one header value')
    for (const value of values) {
      if (kafka && value === null) {
        yield { key, value: null }
      } else if (binary?.has(key)) {
        check(value instanceof Uint8Array, key, 'requires a byte header')
        yield { key, value }
      } else {
        check(typeof value === 'string' && value.isWellFormed(), key, 'requires UTF-8 text')
        if (!kafka) {
          check(
            !/[\r\n]/.test(value) && value === value.trim(),
            key,
            'requires a single trimmed line',
          )
        }
        yield { key, value: kafka ? bytes(value) : value }
      }
    }
  }
}

export function delivery(address: string, arrays: Set<string>, binary?: Set<string>) {
  check(typeof address === 'string' && address.length, 'address', 'requires a source')
  type Value = KafkaHeader['value']
  const groups = new Map<string, [Value, ...Value[]]>()
  return {
    collect(key: string, value: KafkaHeader['value']) {
      if (value !== null) {
        if (binary?.has(key)) {
          if (typeof value === 'string') {
            value = bytes(value)
          }
        } else {
          value = text(value)
        }
      }
      const values = groups.get(key)
      if (values) {
        values.push(value)
      } else {
        groups.set(key, [value])
      }
    },
    message(event: CloudEvent, contentType: string) {
      const headers = Object.fromEntries(
        Array.from(groups, ([key, values]) => [
          key,
          values.length === 1 && !arrays.has(key) ? values[0] : values,
        ]),
      )
      return { address, headers, payload: toStructuredObject(event), contentType }
    },
  }
}
