import { check } from './event.js'
import { text } from './json.js'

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

export type HeaderEntry = string | readonly string[] | undefined

export type HeadersLike =
  Readonly<Record<string, HeaderEntry>> | Iterable<readonly [string, HeaderEntry]>

export type Protocol = 'http' | 'nats' | 'kafka'

export type Header = readonly [string, string | Uint8Array | null]

export function* entries(headers: HeadersLike): Generator<Header> {
  const iterable = Symbol.iterator in headers ? headers : Object.entries(headers)
  for (const [key, value] of iterable) {
    if (typeof value === 'string') yield [key, value]
    else if (value !== undefined) for (const v of value) yield [key, v]
  }
}

export function* kafkaEntries(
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

export type Collect = (key: string, value: KafkaHeader['value']) => void

export function readHeaders(input: Iterable<Header>, protocol: Protocol, collect?: Collect) {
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
