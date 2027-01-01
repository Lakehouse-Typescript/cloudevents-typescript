import assert from 'node:assert/strict'
import test from 'node:test'
import {
  cloudEvent,
  CloudEventError,
  encodeStructured,
  decodeStructured,
  decodeBatch,
  encodeBatch,
  toHttp,
  fromHttp,
  toHttpBatch,
  fromHttpBatch,
  toNats,
  fromNats,
  toKafka,
  toKafkaJS,
  fromKafka,
} from 'cloudevents-typescript'

const base = { id: 'reading:7', source: '/warehouse/B', type: 'io.example.reading' }
const meta = {
  ...base,
  subject: 'Euro € 😀 "100%"',
  time: '2024-02-29T00:00:00.984321-05:30',
  dataschema: 'urn:example:reading',
  extensions: {
    priority: -2147483648,
    retry: false,
    salt: Uint8Array.of(0, 255),
    token: '0001',
    partitionkey: 'east',
  },
}
const opts = { extensionTypes: { priority: 'integer', retry: 'boolean', salt: 'binary' } }
const codecs = [
  [toHttp, fromHttp],
  [toKafka, fromKafka],
  [toNats, fromNats],
]
const utf8 = new TextDecoder()

for (const [encode, decode] of codecs)
  for (const mode of ['structured', 'binary']) {
    test(encode.name + ' ' + mode + ' preserves primitive, absent, nested and binary data', () => {
      const values = [
        {},
        { data: null },
        { data: false },
        { data: 0 },
        { data: '' },
        { data: '🧊' },
        { data: { id: 9223372036854775807n, rows: [null, { min: -9223372036854775808n }] } },
        { data: '\ufeffline one\nline two', datacontenttype: 'text/plain; charset=utf-8' },
        { data: Uint8Array.of(1, 2, 0, 255).subarray(1) },
        { data: new Uint8Array() },
      ]
      for (const extra of values) {
        const expected = cloudEvent({ ...meta, ...extra })
        assert.deepEqual(decode(encode(expected, { mode }), opts), expected)
      }
    })
  }
test('CloudEvents validation rejects ambiguous and unsupported envelopes', () => {
  for (const bad of [
    { id: '' },
    { type: '' },
    { specversion: '0.3' },
    { source: 'http://[' },
    { source: 'bad%xx' },
    { source: 'bad path' },
    { time: '2025-02-29T11:30:00Z' },
    { time: '2024-01-01T12:00:00' },
    { subject: '' },
    { dataschema: 'path/name' },
    { datacontenttype: 'plain' },
    { datacontenttype: 'text/plain', data: 5 },
    { id: '\u0000' },
    { id: '\ud800' },
    { type: '\u{10ffff}' },
    { subject: '\ufdd0' },
    ...['source', 'data', 'A', 'my-id', ''].map((k) => ({ extensions: { [k]: 'x' } })),
    ...[1.5, Infinity, 2147483648, -2147483649, null, {}].map((value) => ({
      extensions: { count: value },
    })),
  ]) {
    assert.throws(() => cloudEvent({ ...base, ...bad }), CloudEventError)
  }
  assert.throws(() => decodeStructured(JSON.stringify(base)), /specversion/)
  const raw = { ...base, specversion: '1.0' }
  assert.deepEqual(
    decodeStructured(JSON.stringify({ ...raw, subject: null, time: null, foo: null })),
    cloudEvent(base),
  )
  for (const extra of [
    { data: null, data_base64: '' },
    { data_base64: 'xyz' },
    { data_base64: 'YQ=Z' },
    { data_base64: 'YQ== ' },
    { data_base64: 'YR==' },
  ])
    assert.throws(() => decodeStructured(JSON.stringify({ ...raw, ...extra })), CloudEventError)
  for (const data of [NaN, Number.MAX_SAFE_INTEGER + 1, new Map(), [undefined], [Uint8Array.of(2)]])
    assert.throws(() => encodeStructured({ ...base, data }), CloudEventError)
  assert.throws(() => decodeStructured(Uint8Array.of(255)), /UTF-8/)
  assert.throws(() => toHttp({ ...base, datacontenttype: 'text/plain', data: '\ud800' }), /UTF-8/)
})
test('JSON encodes a sliced binary view and keeps absent, null and empty payloads distinct', () => {
  const events = [
    base,
    { ...base, data: null },
    { ...base, data: Uint8Array.of(4, 1, 2, 3, 4).subarray(1, 4) },
  ]
  const json = JSON.parse(utf8.decode(encodeBatch(events)))
  assert(!('data' in json[0]))
  assert.equal(json[1].data, null)
  assert.equal(json[2].data_base64, 'AQID')
  assert.deepEqual(
    decodeBatch(encodeBatch(events)),
    events.map((e) => cloudEvent(e)),
  )
  assert.deepEqual(
    fromHttpBatch(toHttpBatch(events)),
    events.map((e) => cloudEvent(e)),
  )
  assert.throws(() => fromHttp(toHttpBatch(events)), /single-event/)
  assert.throws(() => fromHttpBatch(toHttp(events[0])), /batch/)
  assert.throws(() => decodeBatch('{}'), /array/)
})
test('HTTP accepts legacy quotes, normalizes header names and decodes exactly once', () => {
  const { headers } = toHttp(meta)
  assert.equal(headers['ce-subject'], 'Euro%20%E2%82%AC%20%F0%9F%98%80%20%22100%25%22')
  const mixed = new Headers(headers)
  mixed.set('CE-ID', '%2520')
  mixed.set('Ce-Subject', String.raw`"a\"b%20%3a"`)
  const received = fromHttp({ headers: mixed })
  assert.equal(received.id, '%20')
  assert.equal(received.subject, 'a"b :')
  for (const id of ['%C0%A0', '%ff', 'bad%', '%0A', '"missing'])
    assert.throws(() => fromHttp({ headers: { ...headers, 'ce-id': id } }), CloudEventError)
  assert.throws(() => fromHttp({ headers: { ...headers, 'CE-ID': 'two' } }), /duplicate/)
  assert.throws(
    () => fromHttp({ headers: { ...headers, 'ce-datacontenttype': 'text/plain' } }),
    /content-type/,
  )
})
test('protocol-specific metadata and opted-in partition keys', () => {
  const event = cloudEvent({
    ...meta,
    data: 'value',
    datacontenttype: 'application/vnd.order+json; charset=utf-8',
  })
  const record = toKafka(event, { partitionKey: true })
  const headers = Object.fromEntries(record.headers.map((h) => [h.key, utf8.decode(h.value)]))
  assert.equal(record.key, 'east')
  assert.equal(headers.ce_partitionkey, 'east')
  assert.equal(headers.ce_subject, meta.subject)
  assert.equal(headers['content-type'], event.datacontenttype)
  assert.equal(toKafka(event, { key: null, partitionKey: true }).key, null)
  assert.equal(toKafka(event).key, undefined)
  assert.deepEqual(
    fromKafka(
      {
        ...record,
        headers: [
          ...record.headers,
          { key: 'x', value: Uint8Array.of(255) },
          { key: 'ce_datacontenttype', value: event.datacontenttype },
        ],
      },
      opts,
    ),
    event,
  )
  assert.throws(
    () => fromKafka({ ...record, headers: [...record.headers, { key: 'ce_id', value: 'duplicate' }] }),
    /duplicate/,
  )
  const nats = toNats(event)
  assert.equal(nats.headers['ce-datacontenttype'], 'application/vnd.order+json;%20charset=utf-8')
  assert.equal(nats.headers['content-type'], undefined)
  assert.deepEqual(fromNats({ data: encodeStructured(event) }, opts), event)
})
test('explicit extension types and binary payload access', () => {
  const binary = toHttp({ ...base, data: { id: 1 }, extensions: { ok: true, count: 3 } })
  assert.deepEqual(fromHttp(binary).extensions, { ok: 'true', count: '3' })
  assert.deepEqual(
    fromHttp(binary, { extensionTypes: { ok: 'boolean', count: 'integer' } }).extensions,
    { ok: true, count: 3 },
  )
  assert.deepEqual(fromHttp(binary, { rawData: true }).data, binary.body)
  for (const [name, value, kind] of [
    ['ok', '1', 'boolean'],
    ['count', '01', 'integer'],
    ['count', '2147483648', 'integer'],
    ['ok', '?', 'binary'],
    ['ok', 'relative', 'uri'],
    ['ok', 'today', 'timestamp'],
  ]) {
    assert.throws(
      () =>
        fromHttp(
          { ...binary, headers: { ...binary.headers, ['ce-' + name]: value } },
          { extensionTypes: { [name]: kind } },
        ),
      CloudEventError,
    )
  }
})

test('attribute and payload conversion through structured objects preserves typed extensions', async () => {
  const { toStructuredObject, fromStructuredObject } = await import('cloudevents-typescript')
  const event = cloudEvent({ ...meta, data: Uint8Array.of(0, 1, 2, 255) })
  const object = toStructuredObject(event)
  assert.equal(object.priority, -2147483648)
  assert.equal(object.salt, 'AP8=')
  assert.equal(object.data_base64, 'AAEC/w==')
  assert.deepEqual(fromStructuredObject(object, opts), event)
  const shared = new Uint8Array(new SharedArrayBuffer(4))
  shared.set([1, 2, 3, 4])
  const body = toHttp({ ...base, data: shared }).body
  assert.ok(body.buffer instanceof ArrayBuffer)
  assert.deepEqual([...body], [1, 2, 3, 4])
})

test('KafkaJS reads byte headers and keeps repeated CloudEvents attributes visible', () => {
  const event = cloudEvent({ ...meta, data: { id: '9223372036854775807', note: null } })
  for (const mode of ['structured', 'binary']) {
    const message = toKafkaJS(event, { mode, partitionKey: true })
    assert.equal(message.key, 'east')
    assert.ok(Buffer.isBuffer(message.value))
    const headers = Object.fromEntries(
      Object.entries(message.headers).map(([key, value]) => [key, Buffer.from(value)]),
    )
    headers.trace = [Buffer.of(255), Buffer.of(255)]
    headers.ce_unused = undefined
    assert.deepEqual(fromKafka({ headers, value: message.value }, opts), event)
    const key = mode === 'binary' ? 'ce_id' : 'content-type'
    headers[key] = [headers[key]]
    assert.deepEqual(fromKafka({ headers, value: message.value }, opts), event)
    headers[key].push('duplicate')
    assert.throws(() => fromKafka({ ...message, headers }), /duplicate/)
    headers[key] = null
    assert.throws(() => fromKafka({ ...message, headers }), /null header/)
    headers[key] = Buffer.of(255)
    assert.throws(() => fromKafka({ ...message, headers }), /UTF-8/)
  }
  assert.deepEqual(fromKafka({ value: encodeStructured(event) }, opts), event)
  assert.throws(() => fromKafka({ value: null }), CloudEventError)
})

test('KafkaJS uses the exact key and payload byte views and honors explicit null keys', () => {
  const data = Uint8Array.of(9, 0, 255, 10).subarray(1, 3)
  const key = Uint8Array.of(8, 17, 7).subarray(1, 2)
  const event = cloudEvent({ ...meta, data })
  const message = toKafkaJS(event, { key, partitionKey: true })
  assert.ok(Buffer.isBuffer(message.key) && Buffer.isBuffer(message.value))
  assert.deepEqual(message.key, Buffer.of(17))
  assert.deepEqual(message.value, Buffer.of(0, 255))
  assert.equal(message.key.buffer, key.buffer)
  assert.equal(message.value.buffer, data.buffer)
  assert.equal(fromKafka(message, opts).data, message.value)
  assert.equal(toKafkaJS(event, { key: null, partitionKey: true }).key, null)
  assert.ok(!Object.hasOwn(toKafkaJS(event), 'key'))
})

for (const [encode, decode] of codecs) {
  test(encode.name + ' distinguishes charset parameters from quoted text', () => {
    const data = 'café'
    for (const datacontenttype of [
      'text/plain; note="x;charset=latin1"; charset=utf-8',
      'text/plain; note="x\\";charset=latin1"; CHARSET="UTF8"',
    ]) {
      assert.equal(decode(encode({ ...base, data, datacontenttype })).data, data)
    }
    const raw = Uint8Array.of(255)
    for (const charset of ['utf-8-extra', '"utf-8-extra"', 'iso-8859-1']) {
      const datacontenttype = 'text/plain; charset=' + charset
      assert.deepEqual(decode(encode({ ...base, data: raw, datacontenttype })).data, raw)
    }
  })
}

for (const [encode, decode] of codecs) {
  test(encode.name + ' distinguishes event formats from similarly named payload types', () => {
    for (const datacontenttype of [
      'application/cloudeventsfoo+json',
      'application/cloudevents-audit+json; profile="v1"',
      'application/cloudevents-batchlog+json',
    ]) {
      const input = { ...base, data: { ready: true }, datacontenttype }
      assert.deepEqual(decode(encode(input)), cloudEvent(input))
    }
    if (encode !== toNats) {
      for (const datacontenttype of [
        'Application/CloudEvents ; profile=v1',
        'application/cloudevents+avro',
        'application/cloudevents-batch+json',
      ]) {
        assert.throws(() => encode({ ...base, datacontenttype }), /nested event/)
      }
    }
  })
}
