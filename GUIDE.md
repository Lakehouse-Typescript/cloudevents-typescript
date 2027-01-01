# Bindings and formats

[Project overview](README.md) · [Quick start](README.md#try-it-locally)

[Validate an event](#validate-an-event) · [Preserve values](#preserve-values) · [HTTP and Kafka](#http-and-kafka) · [NATS](#nats) · [Route a structured envelope](#route-a-structured-envelope) · [Reference coverage](#reference-coverage)

## Validate an event

`cloudEvent(input)` selects version 1.0 and checks the ID, source URI reference, type, optional absolute schema URI, RFC 3339 time and media type. It accepts named extensions under `extensions`. For context and extension strings use Unicode text free of control characters, unpaired surrogates and noncharacters. Extension names use lowercase ASCII letters and digits. Choose names up to 20 characters for interoperability.

The constructor creates a new envelope. Treat payloads and byte views as shared references. Encoding checks the context again and checks the JSON representation. `CloudEventError` contains an `attribute` field for actionable diagnostics.

## Preserve values

| Input | Structured JSON | Binary binding |
| --- | --- | --- |
| JSON object, array, primitive or null | Native `data` member | JSON text in UTF-8 |
| `Uint8Array` | Canonical `data_base64` | Original bytes |
| String with `text/plain` | String in `data` | UTF-8 bytes |
| Omitted payload | Envelope only | Empty body |

JSON data defaults to `application/json` and bytes to `application/octet-stream`. The JSON reader recognizes media types with subtype `json` or a `+json` suffix. Whole integer tokens outside JavaScript's safe range map to `bigint`. The encoder writes bigint values as unquoted integer tokens. Safe integers read as numbers. For clients using ordinary JavaScript JSON parsers, use decimal strings for wide IDs. Use `encodeStructured` to serialize exact integers. `toStructuredObject` preserves in-memory values for direct handoffs.

Pass `{ rawData: true }` to a binary reader to keep the exact body bytes, including JSON formatting. Structured JSON preserves the distinction between an absent payload and zero bytes. In binary mode the application content type guides interpretation of empty bodies. Text media types default to UTF-8. Other charsets remain bytes when declared. Use a byte payload for encodings such as Avro or Protobuf. A CloudEvents JSON batch travels through the explicit batch APIs after sender and receiver agree on batching.

Extension types include string, boolean, signed 32-bit integer, binary, URI, URI reference and timestamp. HTTP, Kafka and NATS encode attributes as text. The reader keeps strings by default. Supply `{ extensionTypes: { count: 'integer', retry: 'boolean', token: 'binary' } }` when decoding to recover those types. JSON preserves boolean and integer extensions directly. Declare binary extensions in JSON to recover base64 as bytes.

## HTTP and Kafka

```ts
const message = toHttp(event, { mode: 'structured' })
await fetch(endpoint, { method: 'POST', ...message })

const response = await fetch(source)
const received = fromHttp({
  headers: response.headers,
  body: new Uint8Array(await response.arrayBuffer()),
})
```

HTTP binary mode emits `ce-` metadata and maps the payload type to `content-type`. Attribute strings escape non-ASCII text, spaces, percent characters and quotes. Decoding accepts quoted strings and decodes percent escapes once.

```ts
await client.send({
  topic: 'orders',
  messages: [toKafka(event, { key: 'eu' })],
})
for (const record of await consumer.poll()) {
  await store(fromKafka(record))
}
await consumer.commit()
```

Kafka uses UTF-8 `ce_` byte headers. Set `partitionKey: true` to derive the record key from a string `partitionkey` extension. An explicit key, including null, takes precedence. The Kafka binding accepts a repeated `ce_datacontenttype` when its value matches `content-type`. The message body always uses a byte array, including an empty array for an absent payload. Handle Kafka tombstones separately in your consumer.

With [KafkaJS](https://kafka.js.org/docs/producing), pass the message directly to the producer and read the consumer's header map with the same decoder.

```ts
import { fromKafka, toKafkaJS } from 'cloudevents-typescript'

await producer.send({
  topic: 'orders',
  messages: [toKafkaJS(event, { partitionKey: true })],
})
await consumer.run({
  eachMessage: async ({ message }) => {
    if (message.value !== null) await store(fromKafka(message))
  },
})
```

`toKafkaJS` uses UTF-8 string headers and shares byte views with the original payload and key. Keep those bytes stable through the send. The reader accepts strings and Buffers, checks arrays for repeated CloudEvents headers, and reads records with omitted headers as structured JSON for older Kafka versions.

## NATS

```ts
import { headers } from '@nats-io/transport-node'
import { fromNats, natsHeaders, toNats } from 'cloudevents-typescript'

const packet = toNats(event)
nc.publish('orders.eu.created', packet.data, {
  headers: natsHeaders(headers(), packet.headers),
})
for await (const incoming of subscription) {
  await store(fromNats(incoming))
}
```

The NATS binary mapping uses `ce-datacontenttype`. For a server with payload-only messaging choose structured JSON and publish `packet.data`. The reader treats a message with omitted headers as structured JSON.

## Route a structured envelope

Use `kafkaBinding` or `natsBinding` for messages shaped like `{ address, payload, headers }`. The payload is a structured CloudEvents object. Each binding translates between that logical message and either binary or structured wire mode. The Kafka topic or NATS subject carries the address. The event's own `subject` stays in the envelope.

```ts
import { headers } from '@nats-io/transport-node'
import { kafkaBinding, natsBinding } from 'cloudevents-typescript'

const options = { extensionTypes: { priority: 'integer' }, arrayHeaders: ['via'] } as const
const nats = natsBinding({ ...options, headers })
const kafka = kafkaBinding({ ...options, mode: 'structured', key: event => event.id })
const packet = nats.encode({
  address: 'orders.eu.created',
  headers: { trace: 'a1', via: ['checkout'] },
  payload: { specversion: '1.0', source: '/shop', type: 'order', id: '42', priority: 2 },
})
const record = kafka.encode(nats.decode(packet))
console.log(record.topic, record.key, kafka.decode(record).headers.via)
```

Pass `record` to Kafka Platform in `{ topic: record.topic, messages: [record] }`. The decoder accepts a consumed record or KafkaJS's `{ topic, message }`. Handle Kafka tombstones (`value: null`) before decoding. An event with an absent payload still has a byte value.

Application headers use UTF-8 strings or lists of strings. Repeated values retain their order. `arrayHeaders` keeps a single value in a list. Kafka also accepts null header values and `binaryHeaders` names for raw bytes. NATS uses trimmed, single-line values. The binding manages `content-type` and its own context prefix (`ce_` on Kafka and `ce-` on NATS). Pass `extensionTypes` to recover typed event attributes from binary-mode headers.

## Reference coverage

The implementation targets [CloudEvents 1.0.2](https://github.com/cloudevents/spec/tree/v1.0.2/cloudevents), its [JSON](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md), [HTTP](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md) and [Kafka](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md) mappings, and the [NATS 1.0.3 draft](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md). The package handles message translation. Your transport client owns connections, acknowledgements, retries and subscriptions. With sibling builds of AsyncAPI TypeScript, NATS TypeScript and Kafka Platform, run `npm run test:brokers` from the AsyncAPI checkout for the generated-client integration.
