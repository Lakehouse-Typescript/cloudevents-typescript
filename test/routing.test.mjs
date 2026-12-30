import test from 'node:test'
import assert from 'node:assert/strict'
import { headers } from '@nats-io/transport-node'
import {
  cloudEvent,
  CloudEventError,
  fromKafka,
  kafkaBinding,
  natsBinding,
  structuredType,
  toKafka,
  toKafkaJS,
  toStructuredObject,
} from 'cloudevents-typescript'

const event = cloudEvent({
  id: '18446744073709551615',
  source: '/orders',
  type: 'order.created',
  subject: 'order € 7',
  extensions: { attempt: 2, prepaid: false, token: Uint8Array.of(0, 255), partitionkey: 'eu' },
  data: { id: 9007199254740993n },
})
const extensionTypes = { attempt: 'integer', prepaid: 'boolean', token: 'binary' }
const message = {
  address: 'orders.eu.created',
  headers: { Trace: 'A', trace: 'B', via: ['first', 'second'], ['__proto__']: 'user' },
  payload: toStructuredObject(event),
  contentType: structuredType,
}

test('round trips application headers and CloudEvents context through both bindings and modes', () => {
  for (const mode of ['structured', 'binary']) {
    const kafka = kafkaBinding({
      mode,
      extensionTypes,
      key: (event) => event.id,
      partitionKey: true,
    })
    const nats = natsBinding({ mode, extensionTypes, headers })
    const record = kafka.encode(message)
    assert.equal(record.topic, message.address)
    assert.equal(record.key, event.id)
    assert.deepEqual(kafka.decode(record), message)
    const packet = nats.encode(kafka.decode(record))
    assert.equal(packet.subject, message.address)
    assert.notEqual(packet.subject, event.subject)
    assert.deepEqual(nats.decode(packet), message)
    assert.deepEqual(kafka.decode(kafka.encode(nats.decode(packet))), message)
    assert.equal(kafkaBinding({ partitionKey: true }).encode(message).key, 'eu')
    assert.equal(kafkaBinding({ key: null, partitionKey: true }).encode(message).key, null)
  }
})

test('keeps Kafka binary views, repeated nullable headers and KafkaJS grouped headers', () => {
  const opaque = Uint8Array.of(1, 255, 0, 1).subarray(1, 3)
  const binding = kafkaBinding({ binaryHeaders: ['opaque'], extensionTypes })
  const input = { ...message, headers: { opaque, nullable: [null, 'two'], text: 'hello' } }
  const sent = binding.encode(input)
  assert.equal(sent.headers.find(({ key }) => key === 'opaque').value, opaque)
  assert.deepEqual(binding.decode(sent), input)
  const js = toKafkaJS(event)
  const grouped = {
    ...js,
    headers: {
      ...js.headers,
      opaque,
      nullable: [null, Buffer.from('two')],
      text: Buffer.from('hello'),
    },
  }
  assert.deepEqual(binding.decode({ topic: input.address, ...grouped }), input)
  assert.deepEqual(binding.decode({ topic: input.address, message: grouped }), input)
  assert.throws(() => kafkaBinding().decode(sent), /UTF-8/)
  assert.throws(() => binding.encode({ ...input, headers: { opaque: 'plain' } }), /byte header/)
})

test('a Kafka tombstone stays distinct from an empty event even with valid context headers', () => {
  const empty = cloudEvent({ id: '1', source: '/', type: 'empty' })
  const record = toKafka(empty)
  assert.deepEqual(fromKafka(record), empty)
  const tombstone = { ...record, value: null, topic: 'events' }
  assert.throws(() => fromKafka(tombstone), /tombstone/)
  assert.throws(() => kafkaBinding().decode(tombstone), /tombstone/)
})

test('a one-shot NATS header iterator is consumed once, including application headers', () => {
  const binding = natsBinding({ headers, extensionTypes })
  const packet = binding.encode(message)
  const singleUse = packet.headers[Symbol.iterator]()
  assert.deepEqual(binding.decode({ ...packet, headers: singleUse }), message)
})

test('rejects protocol collisions and lossy header conversions before sending', () => {
  const kafka = kafkaBinding()
  const nats = natsBinding({ headers })
  for (const codec of [kafka, nats]) {
    for (const headers of [{ 'content-type': 'A' }, { x: 1 }, { x: [] }, { x: '\ud800' }]) {
      assert.throws(() => codec.encode({ ...message, headers }), CloudEventError)
    }
    assert.throws(() => codec.encode({ ...message, contentType: 'text/html' }), /contentType/)
    assert.throws(() => codec.encode({ ...message, address: '' }), /address/)
  }
  assert.throws(() => kafka.encode({ ...message, headers: { ce_id: 'bad' } }), /binding header/)
  for (const headers of [
    { 'Ce-Type': 'bad' },
    { 'two:parts': 'bad' },
    { x: ' a ' },
    { x: 'a\nb' },
  ]) {
    assert.throws(() => nats.encode({ ...message, headers }), CloudEventError)
  }
})

test('declared array headers keep their shape when a single value crosses both transports', () => {
  const options = { extensionTypes, arrayHeaders: ['via'] }
  const nats = natsBinding({ ...options, headers })
  const kafka = kafkaBinding(options)
  const one = { ...message, headers: { ...message.headers, via: ['checkout'] } }
  assert.deepEqual(nats.decode(nats.encode(one)), one)
  assert.deepEqual(kafka.decode(kafka.encode(one)), one)
})
