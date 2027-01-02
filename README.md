# CloudEvents TypeScript - Send events over HTTP, Kafka and NATS

Send the same [CloudEvents 1.0](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) event over HTTP, Kafka and NATS. Use structured JSON for a complete envelope or binary mode to send the original payload bytes. The library keeps integer IDs exact and supports typed extensions.

Node.js 22.15+ · ESM · Zero runtime dependencies · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [Check an event across transports](#check-an-event-across-transports) · [Bindings and formats](https://github.com/Lakehouse-Typescript/cloudevents-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Try it locally

Run these commands from the repository root.

```sh
npm ci
npm run demo
```

The [example](examples/orders.mjs) carries order ID `9007199254740993` through all three bindings and verifies the received event.

```ts
import { cloudEvent, toHttp, fromHttp, toKafka, fromKafka } from 'cloudevents-typescript'

const order = cloudEvent({
  id: 'order-42',
  source: '/checkout',
  type: 'com.example.order.created',
  data: { orderId: 9007199254740993n, totalCents: 2499 },
  extensions: { partitionkey: 'eu', priority: 2 },
})

const request = toHttp(order)
const extensions = { extensionTypes: { priority: 'integer' } } as const
const received = fromHttp(request, extensions)
const record = toKafka(received, { partitionKey: true })

console.log(record.key) // eu
console.log(fromKafka(record, extensions).extensions?.priority) // 2
```

Supply a distinct `id` for each occurrence at a given `source`. Reuse that pair on retries. Your application chooses the source, type and event time.

## Pick a binding

| Transport | Write | Read |
| --- | --- | --- |
| HTTP | `toHttp(event)` returns headers and a byte body for Fetch | `fromHttp({ headers, body })` |
| Kafka | `toKafka(event)` produces a Kafka Platform record with byte headers | `fromKafka(record)` |
| KafkaJS | `toKafkaJS(event)` produces a Buffer value and a header map | `fromKafka(message)` |
| NATS | `toNats(event)` returns data and a header map. Use `natsHeaders(headers(), map)` for the native JS client | `fromNats(message)` |
| JSON | `encodeStructured(event)` returns UTF-8 bytes, `toStructuredObject(event)` gives the fields for schema validation | `decodeStructured(bytes)`, `fromStructuredObject(payload)` |
| Batch | `encodeBatch(events)` and `toHttpBatch(events)` | `decodeBatch(bytes)` and `fromHttpBatch(message)` |

Use `{ mode: 'structured' }` with any transport to carry a complete JSON envelope. `npm test` checks each mapping, the upstream [CloudEvents SDK](https://github.com/cloudevents/sdk-javascript) and loopback HTTP. `npm run test:package` installs a local tarball and runs a strict TypeScript consumer.

Use [`kafkaBinding()` and `natsBinding()`](GUIDE.md#route-a-structured-envelope) to route a structured envelope together with its address and application headers. Both work directly with [generated AsyncAPI clients](https://github.com/Lakehouse-Typescript/asyncapi-typescript).

## Check an event across transports

Keep the event’s `source` and `id` fixed when retrying delivery. Compare the decoded values from each binding with the original envelope. The [AsyncAPI example](https://github.com/Lakehouse-Typescript/asyncapi-typescript) shows how to describe the order channel and validate its payload.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `cloudEvent`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { cloudEvent } from 'cloudevents-typescript'; console.log(cloudEvent.name)")
```
