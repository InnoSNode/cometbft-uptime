import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { after, before, test } from 'node:test'
import { fakeNode, timeOf, validator } from './fake-chain.mjs'

/**
 * Five validators:
 *   steady   signs everything
 *   blip     misses 50-54 (too short for an outage), votes nil at 60 (counts as signed), misses 300-311 alone
 *   quick    misses 100-119   \
 *   slow     misses 100-149    } an upgrade: three of five stop at the same block
 *   gone     misses 100-199   /  and is dropped from the set at 200
 *   slow is down again from 380 to 404
 */
const [steady, blip, quick, slow, gone] = ['steady', 'blip', 'quick', '=slow', 'gone'].map(validator)
const within = (h, a, b) => h >= a && h <= b
const MISSED = {
  steady: () => false,
  blip: (h) => within(h, 50, 54) || within(h, 300, 311),
  quick: (h) => within(h, 100, 119),
  '=slow': (h) => within(h, 100, 149) || within(h, 380, 404),
  gone: (h) => within(h, 100, 199),
}
let tip = 400
const chain = {
  vals: [steady, blip, quick, slow, gone],
  inSet: (name, h) => name !== 'gone' || h < 200,
  flag: (name, h) => (MISSED[name](h) ? 1 : name === 'blip' && h === 60 ? 3 : 2),
  latest: () => tip,
}

const running = new Set()
let port = 20000 + Math.floor(Math.random() * 20000)
async function start(env) {
  const at = ++port
  const child = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', new URL('../indexer.mjs', import.meta.url).pathname], {
    env: { PATH: process.env.PATH, PORT: String(at), MAX_RPS: '500', ...env },
    stdio: ['ignore', 'ignore', 'inherit'],
  })
  running.add(child)
  const get = async (path, headers = {}) => {
    const r = await fetch(`http://127.0.0.1:${at}${path}`, { headers })
    return { status: r.status, headers: r.headers, body: r.headers.get('content-type')?.includes('json') ? await r.json() : await r.text() }
  }
  /** until the chain is stored up to height h */
  const reach = async (h) => {
    for (let i = 0; i < 300; i++) {
      const s = await get('/health').catch(() => null)
      if (s?.body.chains[0].height >= h) return
      await new Promise((ok) => setTimeout(ok, 100))
    }
    throw new Error(`never reached block ${h}`)
  }
  const stop = () => new Promise((ok) => (running.delete(child), child.once('exit', ok), child.kill('SIGTERM')))
  return { get, reach, stop }
}

const dirs = []
const dir = () => (dirs.push(mkdtempSync(join(tmpdir(), 'uptime-'))), dirs.at(-1))
let node
let app
const data = dir()
before(async () => {
  node = await fakeNode(chain)
  app = await start({ CHAINS: `test=${node.url}`, REST: `test=${node.url}`, DATA_DIR: data })
  // blocks are read ten at a time and never the last one, whose commit is not final yet: 400 blocks give 390
  await app.reach(390)
})
after(async () => {
  for (const c of running) c.kill()
  node.close()
  for (const d of dirs) rmSync(d, { recursive: true, force: true })
})
const by = (list, v) => list.find((x) => x.address === v.address)
const one = async (v, days = 0) => (await app.get(`/v1/test/validator/${v.address}?days=${days}`)).body

test('counts the blocks each validator had to sign and the ones it missed', async () => {
  const { validators } = (await app.get('/v1/test/validators')).body
  assert.equal(validators.length, 5)
  const got = Object.fromEntries(chain.vals.map((v) => [v.name, [by(validators, v).expected, by(validators, v).missed, by(validators, v).outages, by(validators, v).longest]]))
  assert.deepEqual(got, {
    steady: [390, 0, 0, 0],
    blip: [390, 17, 1, 12],
    quick: [390, 20, 1, 20],
    '=slow': [390, 61, 2, 50],
    gone: [199, 100, 1, 100],
  })
  assert.equal(validators[0].address, steady.address) // best first
  assert.equal(by(validators, gone).active, false)
  assert.equal(by(validators, slow).active, true)
})

test('an outage says when it started and ended, and what the validator did next', async () => {
  const [now, upgrade] = (await one(slow)).outages
  assert.deepEqual([now.from, now.to, now.blocks, now.ongoing], [380, 390, 11, true])
  assert.deepEqual([upgrade.from, upgrade.to, upgrade.fromTs, upgrade.toTs], [100, 149, timeOf(100), timeOf(149)])
  const [left] = (await one(gone)).outages
  assert.deepEqual([left.from, left.to, left.left], [100, 199, true])
})

test('an outage many validators had at once is marked as shared, with the order they came back in', async () => {
  assert.deepEqual((await one(quick)).outages[0].shared, { stopped: 3, of: 5, back: 1 })
  assert.deepEqual((await one(slow)).outages[1].shared, { stopped: 3, of: 5, back: 2 })
  assert.deepEqual((await one(gone)).outages[0].shared, { stopped: 3, of: 5, back: null })
  assert.equal((await one(blip)).outages[0].shared, undefined) // down alone
})

test('days: counts only the last n days', async () => {
  const all = await one(blip)
  assert.equal(all.daily.length, 3)
  assert.deepEqual(all.daily.map((d) => d[1]).reduce((a, b) => a + b), 390)
  const last = await one(blip, 1)
  assert.deepEqual(last.daily, all.daily.slice(-1))
  assert.equal(by((await app.get('/v1/test/validators?days=1')).body.validators, gone), undefined) // not in the set by then
})

test('names come from the staking module, and a validator is found by any of its addresses', async () => {
  const { validators } = (await app.get('/v1/test/validators')).body
  assert.equal(by(validators, quick).moniker, 'quick')
  assert.equal((await app.get(`/v1/test/validator/${quick.operator}`)).body.outages.length, 1)
  assert.equal((await app.get('/v1/test/validator/testvaloper1nobodynobodynobodynobodynobody')).status, 404)
  // Kiichain's InnoS validator, hex and bech32 of the same key
  assert.equal((await app.get('/v1/test/validator/kiivalcons1yurqq9tkkud2v0wnmrnh7ty649cfr8xa0mcafn')).body.known, false)
})

test('csv: one line per validator, and a name cannot run as a formula', async () => {
  const r = await app.get('/v1/test/validators?format=csv')
  assert.match(r.headers.get('content-type'), /text\/csv/)
  const lines = r.body.trim().split('\n')
  assert.equal(lines.length, 6)
  assert.ok(lines.some((l) => l.startsWith(`'=slow,`)))
})

test('stopped and started again, it goes on where it was and ends up with the same figures', async () => {
  await app.stop()
  const read = node.count.commit
  tip = 500
  app = await start({ CHAINS: `test=${node.url}`, REST: `test=${node.url}`, DATA_DIR: data })
  await app.reach(490)
  assert.equal(node.count.commit - read, 100) // 391-490 only
  const fresh = await start({ CHAINS: `test=${node.url}`, DATA_DIR: dir() })
  await fresh.reach(490)
  for (const v of chain.vals) {
    const path = `/v1/test/validator/${v.address}`
    const [a, b] = [(await app.get(path)).body, (await fresh.get(path)).body]
    assert.deepEqual([a.daily, a.outages], [b.daily, b.outages], v.name)
  }
  assert.deepEqual((await one(slow)).outages[0], { from: 380, to: 404, fromTs: timeOf(380), toTs: timeOf(404), blocks: 25 })
  await fresh.stop()
})

test('your own node is read first, the archive only for what yours has pruned', async () => {
  const own = await fakeNode({ ...chain, latest: () => 500, earliest: 251 })
  const archive = await fakeNode({ ...chain, latest: () => 500 })
  const it = await start({ CHAINS: `test=${own.url}|${archive.url}`, DATA_DIR: dir() })
  await it.reach(490)
  // one more than 250: it first checks that the archive really has block 1
  assert.deepEqual([archive.count.commit, own.count.commit], [251, 240])
  await it.stop()
  own.close()
  archive.close()
})

test('a block the node leaves out once is asked for again, never skipped', async () => {
  const missed = new Set([123])
  const flaky = await fakeNode({ ...chain, latest: () => 200, forget: (h) => missed.delete(h) })
  const it = await start({ CHAINS: `test=${flaky.url}`, DATA_DIR: dir() })
  await it.reach(190)
  assert.equal(by((await it.get('/v1/test/validators')).body.validators, steady).expected, 190)
  await it.stop()
  flaky.close()
})

test('with an API key set, only /health answers without it', async () => {
  const key = 'a-key-of-at-least-24-characters'
  const it = await start({ CHAINS: `test=${node.url}`, DATA_DIR: dir(), API_KEY: key })
  await it.reach(10)
  assert.equal((await it.get('/v1/test/status')).status, 401)
  const ok = await it.get('/v1/test/status', { 'x-api-key': key })
  assert.equal(ok.status, 200)
  assert.equal(ok.headers.get('access-control-allow-origin'), null)
  assert.equal((await app.get('/v1/test/status')).headers.get('access-control-allow-origin'), '*') // open without a key
  await it.stop()
})
