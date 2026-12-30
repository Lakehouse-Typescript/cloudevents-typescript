import assert from 'node:assert/strict'
import test from 'node:test'
import { createServer } from 'node:http'
import { once } from 'node:events'
import sdk from 'cloudevents'
import { cloudEvent, toHttp, fromHttp, toKafkaJS, fromKafka } from 'cloudevents-typescript'
const event = cloudEvent({
  id: 'batch-42',
  source: '/warehouse/B',
  type: 'io.example.reading',
  time: '2025-01-04T00:00:00.000Z',
  datacontenttype: 'application/json',
  data: { id: '9223372036854775807', label: 'Zürich 🚲', note: null },
})
for (const mode of ['binary', 'structured'])
  test('CNCF SDK HTTP and Kafka in both directions, ' + mode, () => {
    const upstream = new sdk.CloudEvent(event)
    const request = toHttp(event, { mode })
    const decoded = sdk.HTTP.toEvent({ ...request, body: new TextDecoder().decode(request.body) })
    for (const key of Object.keys(event)) assert.deepEqual(decoded[key], event[key])
    assert.deepEqual(fromHttp(sdk.HTTP[mode](upstream)), event)
    const kafka = sdk.Kafka[mode](upstream)
    const wire = {
      value: typeof kafka.value === 'string' ? kafka.value : JSON.stringify(kafka.value),
      headers: kafka.headers,
    }
    assert.deepEqual(fromKafka(wire), event)
    const received = sdk.Kafka.toEvent(toKafkaJS(event, { mode }))
    for (const key of Object.keys(event)) {
      assert.deepEqual(received[key], event[key])
    }
  })
test('loopback HTTP converts binary to structured without rounding large IDs', async (t) => {
  const server = createServer(async (req, res) => {
    try {
      const chunks = []
      for await (const ch of req) chunks.push(ch)
      const incoming = fromHttp({ headers: req.headers, body: Buffer.concat(chunks) })
      const reply = toHttp(incoming, { mode: 'structured' })
      res.writeHead(200, reply.headers).end(reply.body)
    } catch (e) {
      res.writeHead(400).end(String(e))
    }
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => new Promise((resolve) => server.close(resolve)))
  const expected = cloudEvent({ ...event, subject: '€ 🧊 %', data: { id: 9007199254740993n } })
  const result = await fetch('http://127.0.0.1:' + server.address().port, {
    method: 'POST',
    ...toHttp(expected),
  })
  assert.equal(result.status, 200)
  assert.deepEqual(fromHttp({ headers: result.headers, body: await result.text() }), expected)
})
