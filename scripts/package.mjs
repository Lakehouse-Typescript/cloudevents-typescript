import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const dir = await mkdtemp(join(tmpdir(), 'event-package-'))
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm'
const run = (command, args, cwd = dir) =>
  execFileSync(command, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] })
try {
  const [{ filename, files }] = JSON.parse(
    run(npm, ['pack', '--json', '--ignore-scripts', '--pack-destination', dir], process.cwd()),
  )
  for (const name of [
    'dist/index.js',
    'dist/index.d.ts',
    'LICENSE',
    'NOTICE',
    'README.md',
    'GUIDE.md',
    'examples/orders.mjs',
  ])
    assert.ok(
      files.some((f) => f.path === name),
      name,
    )
  await writeFile(join(dir, 'package.json'), '{"private":true,"type":"module"}')
  run(npm, [
    'install',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    './' + filename,
  ])
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2023',
        module: 'NodeNext',
        strict: true,
        noUncheckedIndexedAccess: true,
        exactOptionalPropertyTypes: true,
        types: [],
      },
      include: ['*.mts'],
    }),
  )
  await writeFile(
    join(dir, 'consumer.mts'),
    [
      "import {cloudEvent,toHttp,fromHttp,toKafka,fromKafka,toNats,fromNats} from 'cloudevents-typescript'",
      "const event=cloudEvent({id:'order-42',type:'com.example.order.created',source:'/checkout',data:{orderId:9007199254740993n}})",
      "const request=new Request('https://example.org/orders',{method:'POST',...toHttp(event)})",
      'const incoming=fromHttp({headers:request.headers,body:new Uint8Array(await request.arrayBuffer())})',
      'const decoded=fromNats(toNats(fromKafka(toKafka(incoming))))',
      "if((decoded.data as {orderId:bigint}).orderId!==event.data!.orderId)throw Error('Unexpected order')",
      "console.log('Verified packed HTTP, Kafka and NATS bindings')",
    ].join('\n'),
  )
  run(process.execPath, [resolve('node_modules/typescript/bin/tsc'), '-p', dir])
  console.log(run(process.execPath, ['consumer.mjs']).trim())
} finally {
  await rm(dir, { recursive: true, force: true })
}
