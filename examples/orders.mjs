// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict'
import {
  cloudEvent,
  fromHttp,
  fromKafka,
  fromNats,
  toHttp,
  toKafka,
  toNats,
} from 'cloudevents-typescript'

const event = cloudEvent({
  id: 'order-42',
  source: '/checkout',
  type: 'com.example.order.created',
  time: '2026-12-29T15:00:00.000001Z',
  subject: 'Checkout €',
  data: { orderId: 9007199254740993n, totalCents: 2499 },
  extensions: { partitionkey: 'eu', priority: 2 },
})
const decode = { extensionTypes: { priority: 'integer' } }
const request = toHttp(event)
const record = toKafka(fromHttp(request, decode), { partitionKey: true })
const notification = toNats(fromKafka(record, decode), { mode: 'structured' })
const delivered = fromNats(notification)
assert.deepEqual(delivered, event)
console.log(delivered.id, record.key, delivered.data.orderId.toString(), delivered.extensions.priority)
