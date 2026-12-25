/**
 * cometbft-uptime: who signed every block of a CometBFT chain, since the first block a node still keeps.
 *
 * One process, one SQLite file per chain in DATA_DIR. It reads each block's commit (10 blocks per JSON-RPC
 * batch), oldest first from the last block it stored, from the first RPC that still has the block, then keeps
 * following the chain's tip. Stopped or restarted, it picks up where it left off: nothing is lost while it is down.
 *
 * Stored per chain:
 *   blocks   one row a block: time, validator set, who did not sign (a bitmap, empty when all signed)
 *   day      per validator and UTC day: blocks it was expected to sign, blocks it missed
 *   outages  runs of OUTAGE_MIN or more missed blocks in a row: first and last block, their times
 *
 * Served on PORT:
 *   GET /health                                    progress of every chain (never needs a key)
 *   GET /v1/<chain>/status                         progress of one chain
 *   GET /v1/<chain>/validators?days=90             every validator: blocks to sign, blocks missed, outages (&format=csv)
 *   GET /v1/<chain>/validator/<address>?days=90    one validator: uptime day by day, every outage; the address is the
 *                                                  consensus one (hex or …valcons1…), or …valoper1… when REST is set
 *
 * Environment:
 *   CHAINS       hub=https://rpc.example.com|https://archive.example.com   (";" between chains, "|" between RPCs:
 *                yours first, an archive node last; "hub@22650000=..." starts that chain at a block)
 *   REST         hub=https://api.example.com   (optional, ";" between chains: adds names to /validators)
 *   API_KEY      optional, at least 24 characters: requests must then send it as x-api-key
 *   DATA_DIR     ./data   PORT 8080   OUTAGE_MIN 10   PARALLEL 2 (batches in flight per chain)
 *   MAX_RPS      8 (requests a second per chain: public nodes are someone else's)
 *   START_HEIGHT first block to store on an empty database (default: the oldest any node keeps; a node
 *                that prunes in steps may claim older blocks than it has, so the real oldest is searched for)
 */
import { DatabaseSync } from 'node:sqlite'
import http from 'node:http'
import { createHash, timingSafeEqual } from 'node:crypto'
import { mkdirSync } from 'node:fs'

const DATA_DIR = process.env.DATA_DIR || './data'
const PORT = Number(process.env.PORT || 8080)
const KEY = process.env.API_KEY || process.env.BACKEND_KEY || ''
const OUTAGE_MIN = Number(process.env.OUTAGE_MIN || 10)
const PARALLEL = Math.max(1, Number(process.env.PARALLEL || 2))
const BATCH = 10 // most public nodes refuse JSON-RPC batches of more than 10
const MAX_RPS = Math.max(1, Number(process.env.MAX_RPS || 8))
const START_HEIGHT = Number(process.env.START_HEIGHT || 0)
const UA = 'cometbft-uptime/1 (+https://github.com/InnoSNode/cometbft-uptime)'
const DAY = 86400000
const NEAR = 10 // outages starting within this many blocks of each other have the same cause: an upgrade, a halt

if (KEY && KEY.length < 24) {
  console.error('API_KEY is too short (24+ characters, or leave it out for an open API)')
  process.exit(1)
}
const CHAINS = (process.env.CHAINS || '')
  .split(';')
  .map((s) => s.trim())
  .filter(Boolean)
  .map((s) => {
    const i = s.indexOf('=')
    const [id, start] = s.slice(0, i).split('@')
    const urls = s.slice(i + 1)
    return { id: id.trim(), start: Number(start) || 0, rpcs: (urls || '').split('|').map((u) => u.trim().replace(/\/+$/, '')).filter(Boolean) }
  })
  .filter((c) => /^[a-z0-9-]{1,40}$/.test(c.id) && c.rpcs.length)
if (!CHAINS.length) {
  console.error('CHAINS is empty, e.g. CHAINS=kiichain=https://kiichain-rpc.innos.one|https://rpc.kiivalidator.com')
  process.exit(1)
}
const RESTS = new Map(
  (process.env.REST || '')
    .split(';')
    .map((s) => [s.slice(0, s.indexOf('=')).trim(), s.slice(s.indexOf('=') + 1).trim().replace(/\/+$/, '')])
    .filter(([id, url]) => id && /^https?:\/\//.test(url)),
)
mkdirSync(DATA_DIR, { recursive: true })

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const log = (...a) => console.log(new Date().toISOString().slice(0, 19), ...a)

// ---- RPC -------------------------------------------------------------------------------------
async function post(url, body, timeout = 60000) {
  const r = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'user-agent': UA },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(timeout),
  })
  if (!r.ok) throw Object.assign(new Error(`${new URL(url).host} HTTP ${r.status}`), { status: r.status })
  return r.json()
}
async function call(url, method, params) {
  const j = await post(url, { jsonrpc: '2.0', id: 1, method, params })
  if (j.error) throw new Error(`${method}: ${j.error.data || j.error.message}`)
  return j.result
}

class Chain {
  constructor(cfg) {
    this.id = cfg.id
    this.start = cfg.start || START_HEIGHT
    this.rpcs = cfg.rpcs.map((url) => ({ url, earliest: Infinity, latest: 0 }))
    this.db = new DatabaseSync(`${DATA_DIR}/${cfg.id}.db`)
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
      CREATE TABLE IF NOT EXISTS vals (id INTEGER PRIMARY KEY, addr TEXT UNIQUE NOT NULL);
      CREATE TABLE IF NOT EXISTS sets (id INTEGER PRIMARY KEY, hash TEXT UNIQUE NOT NULL, members TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS blocks (h INTEGER PRIMARY KEY, ts INTEGER NOT NULL, set_id INTEGER NOT NULL, miss BLOB);
      CREATE TABLE IF NOT EXISTS day (val INTEGER NOT NULL, d INTEGER NOT NULL, expected INTEGER NOT NULL, missed INTEGER NOT NULL, PRIMARY KEY (val, d)) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS outages (val INTEGER NOT NULL, from_h INTEGER NOT NULL, to_h INTEGER NOT NULL, from_ts INTEGER NOT NULL, to_ts INTEGER NOT NULL, PRIMARY KEY (val, from_h)) WITHOUT ROWID;
    `)
    // left: the outage ended with the validator dropping out of the active set (a downtime jail, as a rule)
    if (!this.db.prepare('PRAGMA table_info(outages)').all().some((c) => c.name === 'left')) this.db.exec('ALTER TABLE outages ADD COLUMN left INTEGER NOT NULL DEFAULT 0')
    this.db.exec('CREATE INDEX IF NOT EXISTS outages_from ON outages (from_h)') // who else stopped at a block
    this.q = {
      meta: this.db.prepare('SELECT v FROM meta WHERE k = ?'),
      setMeta: this.db.prepare('INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v'),
      valId: this.db.prepare('SELECT id FROM vals WHERE addr = ?'),
      addVal: this.db.prepare('INSERT INTO vals (addr) VALUES (?)'),
      setByHash: this.db.prepare('SELECT id, members FROM sets WHERE hash = ?'),
      addSet: this.db.prepare('INSERT INTO sets (hash, members) VALUES (?, ?)'),
      block: this.db.prepare('INSERT OR REPLACE INTO blocks (h, ts, set_id, miss) VALUES (?, ?, ?, ?)'),
      day: this.db.prepare('INSERT INTO day (val, d, expected, missed) VALUES (?, ?, 1, ?) ON CONFLICT(val, d) DO UPDATE SET expected = expected + 1, missed = missed + excluded.missed'),
      outage: this.db.prepare('INSERT OR REPLACE INTO outages (val, from_h, to_h, from_ts, to_ts, left) VALUES (?, ?, ?, ?, ?, ?)'),
      near: this.db.prepare('SELECT val, MAX(to_h) AS to_h, MAX(left) AS left FROM outages WHERE from_h BETWEEN ? AND ? GROUP BY val'),
      setAt: this.db.prepare('SELECT s.members FROM blocks b JOIN sets s ON s.id = b.set_id WHERE b.h = ?'),
    }
    this.names = new Map() // consensus address → { moniker, operator }, from the REST API when one is set
    this.sets = new Map() // validators_hash → { id, members: [val ids] }
    /** runs of missed blocks still open: val id → { from, fromTs, to, toTs } */
    this.runs = new Map(JSON.parse(this.get('runs') || '[]'))
    this.height = Number(this.get('height') || 0)
    this.ts = Number(this.get('ts') || 0)
    const first = this.db.prepare('SELECT h, ts FROM blocks ORDER BY h LIMIT 1').get()
    this.first = first ? { height: first.h, time: new Date(first.ts).toISOString() } : null
    this.tip = 0
    this.rate = 0
    this.error = null
  }
  get(k) {
    return this.q.meta.get(k)?.v ?? null
  }

  async refreshNodes() {
    await Promise.all(
      this.rpcs.map(async (n) => {
        try {
          const s = await call(n.url, 'status', {})
          n.earliest = Number(s.sync_info.earliest_block_height)
          n.latest = Number(s.sync_info.latest_block_height)
        } catch (e) {
          // unreachable for now: not used until it answers again
          n.latest = 0
          n.earliest = Infinity
        }
      }),
    )
    // the last block's commit only exists once the next block is made: stay one behind
    this.tip = Math.max(0, ...this.rpcs.map((n) => n.latest - 1))
  }
  /** the first node that keeps every block of [from, to] (ours before the archive) */
  nodeFor(from, to) {
    return this.rpcs.find((n) => n.earliest <= from && n.latest - 1 >= to) ?? null
  }

  valId(addr) {
    const row = this.q.valId.get(addr)
    if (row) return row.id
    return Number(this.q.addVal.run(addr).lastInsertRowid)
  }
  /** the validator set signing at height h, in commit order (by power, then address: CometBFT's order) */
  async setFor(hash, h, node) {
    const hit = this.sets.get(hash)
    if (hit) return hit
    const row = this.q.setByHash.get(hash)
    if (row) {
      const s = { id: row.id, members: JSON.parse(row.members) }
      this.sets.set(hash, s)
      return s
    }
    // the batch's node first; a pruned node can keep a block but not the validator set it was signed by
    // A public node behind a load balancer can have a backend that briefly misses a height: a few tries each.
    let addrs = null
    const errs = []
    for (const n of [node, ...this.rpcs.filter((x) => x !== node && x.latest > 0)]) {
      for (let attempt = 0; attempt < 4 && !addrs; attempt++) {
        try {
          const got = []
          for (let page = 1; page < 50; page++) {
            await this.turn()
            const r = await call(n.url, 'validators', { height: String(h), page: String(page), per_page: '100' })
            for (const v of r.validators) got.push(v.address.toUpperCase())
            if (got.length >= Number(r.total)) break
          }
          addrs = got
        } catch (e) {
          if (attempt === 3) errs.push(`${new URL(n.url).host}: ${e?.message || e}`)
          else await sleep(1500 * (attempt + 1))
        }
      }
      if (addrs) break
    }
    if (!addrs) throw new Error(`validator set at ${h}: ${errs.join('; ')}`)
    const members = addrs.map((a) => this.valId(a))
    const id = Number(this.q.addSet.run(hash, JSON.stringify(members)).lastInsertRowid)
    const s = { id, members }
    this.sets.set(hash, s)
    return s
  }

  async fetchBatch(from) {
    const to = from + BATCH - 1
    const node = this.nodeFor(from, to)
    if (!node) throw new Error(`no node keeps blocks ${from}-${to}`)
    const body = Array.from({ length: BATCH }, (_, i) => ({ jsonrpc: '2.0', id: i, method: 'commit', params: { height: String(from + i) } }))
    for (let attempt = 0; ; attempt++) {
      try {
        await this.turn()
        const res = await post(node.url, body)
        if (!Array.isArray(res)) throw new Error(res?.error?.data || res?.error?.message || 'not a batch answer')
        const byId = new Map(res.map((r) => [r.id, r]))
        const commits = body.map((b) => byId.get(b.id)?.result?.signed_header ?? null)
        // a backend that missed some of them: ask again before giving up on the batch
        if (commits.some((c) => !c) && attempt < 5) throw new Error(`${new URL(node.url).host} left out blocks of ${from}-${to}`)
        return { node, commits }
      } catch (e) {
        if (attempt >= 5) throw e
        await sleep(2000 * (attempt + 1) * (e.status === 429 ? 3 : 1))
      }
    }
  }

  /** at most MAX_RPS requests a second */
  async turn() {
    const now = Date.now()
    const at = Math.max(now, this.nextAt || 0)
    this.nextAt = at + 1000 / MAX_RPS
    if (at > now) await sleep(at - now)
  }

  /** store one block; runs in order, inside the batch's transaction */
  async apply(sh, node) {
    const h = Number(sh.header.height)
    const ts = Date.parse(sh.header.time)
    const set = await this.setFor(sh.header.validators_hash, h, node)
    const sigs = sh.commit.signatures
    const miss = new Uint8Array(Math.ceil(set.members.length / 8))
    let any = false
    const d = Math.floor(ts / DAY)
    set.members.forEach((val, i) => {
      // absent (flag 1) is a missed block; a nil vote (3) was signed, as the slashing module counts it
      const flag = sigs[i]?.block_id_flag
      const missed = flag === 1 || flag === 'BLOCK_ID_FLAG_ABSENT' || !sigs[i]
      if (missed) {
        miss[i >> 3] |= 1 << (i & 7)
        any = true
        const run = this.runs.get(val)
        if (run && run.to === h - 1) Object.assign(run, { to: h, toTs: ts })
        else {
          if (run) this.closeRun(val, run)
          this.runs.set(val, { from: h, fromTs: ts, to: h, toTs: ts })
        }
      } else {
        const run = this.runs.get(val)
        if (run) {
          this.closeRun(val, run)
          this.runs.delete(val)
        }
      }
      this.q.day.run(val, d, missed ? 1 : 0)
    })
    // a validator that left the set (jailed, unbonded) ends its run where it left
    if (this.runs.size) {
      const inSet = new Set(set.members)
      for (const [val, run] of this.runs)
        if (!inSet.has(val)) {
          this.closeRun(val, run, true)
          this.runs.delete(val)
        }
    }
    this.q.block.run(h, ts, set.id, any ? miss : null)
    this.height = h
    this.ts = ts
  }
  closeRun(val, run, left = false) {
    if (run.to - run.from + 1 >= OUTAGE_MIN) this.q.outage.run(val, run.from, run.to, run.fromTs, run.toTs, left ? 1 : 0)
  }

  /** does this node give the commit of block h? */
  async hasCommit(node, h) {
    try {
      return !!(await call(node.url, 'commit', { height: String(h) }))?.signed_header
    } catch {
      return false
    }
  }
  /**
   * The oldest block worth starting from: what the nodes claim, checked, since a node that prunes in steps
   * can claim blocks it no longer has. A margin keeps the start ahead of a pruner that is still going.
   */
  async findStart(oldest) {
    const from = Math.max(1, oldest)
    const node = this.nodeFor(from, from)
    if (!node || (await this.hasCommit(node, from))) return from
    let lo = from
    let hi = node.latest - 1
    while (hi - lo > 100) {
      const mid = Math.floor((lo + hi) / 2)
      if (await this.hasCommit(node, mid)) hi = mid
      else lo = mid
    }
    const start = Math.min(hi + 5000, node.latest - 1)
    log(`${this.id}: ${new URL(node.url).host} keeps blocks from about ${hi.toLocaleString('en')}: starting at ${start.toLocaleString('en')}`)
    return start
  }

  /** one pass: read and store up to the tip, PARALLEL batches in flight */
  async step() {
    await this.refreshNodes()
    // first run: from the oldest block any node keeps (block 1 with an archive node)
    if (!this.height) {
      const oldest = Math.min(...this.rpcs.filter((n) => n.latest > 0).map((n) => n.earliest))
      if (!Number.isFinite(oldest)) throw new Error('no RPC answers')
      this.height = this.start ? this.start - 1 : (await this.findStart(oldest)) - 1
    }
    let next = this.height + 1
    const last = this.tip - BATCH + 1
    if (next > last) return false
    const t0 = Date.now()
    let done = 0
    // a window of PARALLEL batches always in flight: a new one goes out as soon as the oldest is stored,
    // instead of waiting for the slowest of a round. Blocks are still stored strictly in order.
    const queue = []
    const fill = () => {
      while (queue.length < PARALLEL && next <= last && Date.now() - t0 < 60000) {
        const p = this.fetchBatch(next)
        p.catch(() => {}) // handled when its turn comes
        queue.push(p)
        next += BATCH
      }
    }
    fill()
    while (queue.length) {
      const { node, commits } = await queue.shift()
      this.db.exec('BEGIN')
      try {
        for (const sh of commits) {
          if (!sh) throw new Error(`missing commit after ${this.height}`)
          await this.apply(sh, node)
          if (!this.first) this.first = { height: this.height, time: new Date(this.ts).toISOString() }
        }
        this.q.setMeta.run('height', String(this.height))
        this.q.setMeta.run('ts', String(this.ts))
        // open runs are kept, so a restart continues them; long ones show as ongoing outages
        this.q.setMeta.run('runs', JSON.stringify([...this.runs]))
        this.db.exec('COMMIT')
      } catch (e) {
        this.db.exec('ROLLBACK')
        this.height = Number(this.get('height') || 0)
        this.runs = new Map(JSON.parse(this.get('runs') || '[]'))
        if (!this.height) this.first = null
        throw e
      }
      done += BATCH
      fill()
    }
    this.rate = done / ((Date.now() - t0) / 1000)
    return true
  }

  /**
   * Validator names from the chain's staking module. A name is a bonus: whatever goes wrong here, the count goes on.
   * Only ed25519 consensus keys are matched, which is what CometBFT chains use: the address is the hash of the key.
   */
  async loadNames() {
    const rest = RESTS.get(this.id)
    if (!rest) return
    try {
      let key = ''
      for (let page = 0; page < 20; page++) {
        const r = await fetch(`${rest}/cosmos/staking/v1beta1/validators?pagination.limit=500${key && `&pagination.key=${encodeURIComponent(key)}`}`, {
          headers: { 'user-agent': UA },
          signal: AbortSignal.timeout(30000),
        })
        if (!r.ok) throw new Error(`HTTP ${r.status}`)
        const d = await r.json()
        for (const v of d.validators ?? []) {
          const pk = v.consensus_pubkey
          if (!pk?.key || !String(pk['@type']).includes('ed25519')) continue
          const addr = createHash('sha256').update(Buffer.from(pk.key, 'base64')).digest('hex').slice(0, 40).toUpperCase()
          this.names.set(addr, { moniker: v.description?.moniker ?? '', operator: v.operator_address })
        }
        key = d.pagination?.next_key
        if (!key) break
      }
    } catch (e) {
      log(`${this.id}: names not read (${e?.message || e})`)
    }
  }

  async run() {
    let lastLog = 0
    if (RESTS.has(this.id)) {
      this.loadNames()
      setInterval(() => this.loadNames(), 1800000).unref()
    }
    for (;;) {
      try {
        const busy = await this.step()
        this.error = null
        if (Date.now() - lastLog > 60000) {
          lastLog = Date.now()
          log(`${this.id}: block ${this.height.toLocaleString('en')} of ${this.tip.toLocaleString('en')}${busy ? `, ${Math.round(this.rate)} blocks/s` : ''}`)
        }
        if (!busy) await sleep(3000)
      } catch (e) {
        this.error = String(e?.message || e)
        log(`${this.id}: ${this.error}`)
        await sleep(15000)
      }
    }
  }

  status() {
    return {
      chain: this.id,
      height: this.height,
      time: this.ts ? new Date(this.ts).toISOString() : null,
      tip: this.tip,
      first: this.first,
      behind: Math.max(0, this.tip - this.height),
      blocksPerSec: Math.round(this.rate),
      error: this.error,
    }
  }

  /** a validator's daily uptime and outages (cons: hex consensus address) */
  validator(cons, days) {
    const row = this.q.valId.get(cons)
    const st = this.status()
    if (!row) return { ...st, known: false, daily: [], outages: [] }
    const id = row.id
    const fromD = days ? Math.floor((this.ts || Date.now()) / DAY) - days + 1 : 0
    const daily = this.db.prepare('SELECT d, expected, missed FROM day WHERE val = ? AND d >= ? ORDER BY d').all(id, fromD).map((r) => [r.d, r.expected, r.missed])
    const outages = this.db
      .prepare('SELECT from_h, to_h, from_ts, to_ts, left FROM outages WHERE val = ? AND to_ts >= ? ORDER BY from_h DESC LIMIT 500')
      .all(id, fromD * DAY)
      .map((r) => ({ from: r.from_h, to: r.to_h, fromTs: r.from_ts, toTs: r.to_ts, blocks: r.to_h - r.from_h + 1, ...(r.left ? { left: true } : {}) }))
    const open = this.runs.get(id)
    if (open && open.to - open.from + 1 >= OUTAGE_MIN) outages.unshift({ from: open.from, to: open.to, fromTs: open.fromTs, toTs: open.toTs, blocks: open.to - open.from + 1, ongoing: true })
    for (const o of outages) {
      const shared = this.shared(o)
      if (shared) o.shared = shared
    }
    return { ...st, known: true, outageMin: OUTAGE_MIN, daily, outages }
  }

  /**
   * An outage that a good part of the network had at the same block says something about that block (an upgrade,
   * a halt), not about one operator: how many of the active set stopped there, and in which place this one came
   * back (none when it dropped out of the set, or is still down). Fewer than 3 validators, or 10%, is nothing shared.
   */
  shared(o) {
    const [lo, hi] = [o.from - NEAR, o.from + NEAR]
    const ended = this.q.near.all(lo, hi)
    const seen = new Set(ended.map((r) => r.val))
    for (const [val, r] of this.runs) if (r.from >= lo && r.from <= hi && r.to - r.from + 1 >= OUTAGE_MIN) seen.add(val)
    if (seen.size < 3) return null
    const row = this.q.setAt.get(o.from)
    const of = row ? JSON.parse(row.members).length : 0
    if (!of || seen.size < of / 10) return null
    const back = o.left || o.ongoing ? null : 1 + ended.filter((r) => !r.left && !this.runs.has(r.val) && r.to_h < o.to).length
    return { stopped: seen.size, of, back }
  }

  /** every validator that was in the active set during the last `days` days (0: ever), best uptime first */
  validators(days) {
    const st = this.status()
    const fromD = days ? Math.floor((this.ts || Date.now()) / DAY) - days + 1 : 0
    const out = new Map()
    for (const r of this.db.prepare('SELECT val, SUM(expected) AS e, SUM(missed) AS m, COUNT(*) AS n, MIN(d) AS d FROM day WHERE d >= ? GROUP BY val').all(fromD))
      out.set(r.val, { expected: r.e, missed: r.m, uptime: r.e ? 1 - r.m / r.e : null, outages: 0, longest: 0, activeDays: r.n, since: new Date(r.d * DAY).toISOString().slice(0, 10) })
    const count = (val, n, longest) => {
      const v = out.get(val)
      if (!v) return
      v.outages += n
      v.longest = Math.max(v.longest, longest)
    }
    for (const r of this.db.prepare('SELECT val, COUNT(*) AS n, MAX(to_h - from_h + 1) AS longest FROM outages WHERE to_ts >= ? GROUP BY val').all(fromD * DAY)) count(r.val, r.n, r.longest)
    for (const [val, r] of this.runs) if (r.to - r.from + 1 >= OUTAGE_MIN) count(val, 1, r.to - r.from + 1)
    const set = this.q.setAt.get(this.height)
    const active = new Set(set ? JSON.parse(set.members) : [])
    const rows = []
    for (const { id, addr } of this.db.prepare('SELECT id, addr FROM vals').all()) {
      const v = out.get(id)
      if (v) rows.push({ address: addr, ...(this.names.get(addr) ?? {}), active: active.has(id), ...v })
    }
    rows.sort((a, b) => b.uptime - a.uptime || b.expected - a.expected)
    return { ...st, days, outageMin: OUTAGE_MIN, validators: rows }
  }
}

/** hex consensus address from what people have at hand: hex, …valcons1…, or …valoper1… (known from REST); null: none */
const B32 = 'qpzry9x8gf2tvdw0s3jn54khce6mua7l'
function consOf(s, names) {
  if (/^[0-9a-f]{40}$/i.test(s)) return s.toUpperCase()
  const cut = s.lastIndexOf('1')
  const hrp = s.slice(0, cut)
  if (hrp.endsWith('valoper')) return [...names].find(([, v]) => v.operator === s)?.[0] ?? null
  if (!hrp.endsWith('valcons')) return null
  let bits = 0
  let acc = 0
  let hex = ''
  for (const c of s.slice(cut + 1, -6)) {
    const w = B32.indexOf(c)
    if (w < 0) return null
    acc = ((acc << 5) | w) & 0xfff
    bits += 5
    if (bits >= 8) {
      bits -= 8
      hex += ((acc >> bits) & 255).toString(16).padStart(2, '0')
    }
  }
  return hex.length === 40 ? hex.toUpperCase() : null
}

/** a spreadsheet of validators(); a name that a spreadsheet would run as a formula is kept as plain text */
function csv(rows) {
  const cols = ['moniker', 'operator', 'address', 'active', 'uptime', 'expected', 'missed', 'outages', 'longest', 'activeDays', 'since']
  const cell = (v) => {
    let s = String(v ?? '')
    if (typeof v === 'string' && /^[=+\-@\t\r]/.test(s)) s = `'${s}`
    return /[",\r\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s
  }
  return [cols.join(','), ...rows.map((r) => cols.map((c) => cell(r[c])).join(','))].join('\n') + '\n'
}

// ---- HTTP ------------------------------------------------------------------------------------
const chains = new Map(CHAINS.map((c) => [c.id, new Chain(c)]))
const keyBuf = Buffer.from(KEY)
const authed = (req) => {
  if (!KEY) return true
  const k = Buffer.from(String(req.headers['x-api-key'] || req.headers['x-innos-key'] || ''))
  return k.length === keyBuf.length && timingSafeEqual(k, keyBuf)
}
const send = (res, code, body, type = 'application/json') => {
  // without a key the figures are public: any web page may read them
  res.writeHead(code, { 'content-type': type, 'cache-control': 'no-store', ...(KEY ? {} : { 'access-control-allow-origin': '*' }) })
  res.end(type === 'application/json' ? JSON.stringify(body) : body)
}
http
  .createServer((req, res) => {
    try {
      const url = new URL(req.url, 'http://x')
      if (url.pathname === '/health') return send(res, 200, { ok: true, chains: [...chains.values()].map((c) => c.status()) })
      if (!authed(req)) return send(res, 401, { error: 'unauthorized' })
      const m = url.pathname.match(/^\/v1\/([a-z0-9-]+)\/(status|validators|validator\/([0-9A-Za-z]{20,100}))$/)
      const chain = m && chains.get(m[1])
      if (!chain) return send(res, 404, { error: 'not found' })
      if (m[2] === 'status') return send(res, 200, chain.status())
      const days = Math.min(Math.max(Math.floor(Number(url.searchParams.get('days')) || 0), 0), 100000)
      if (m[2] === 'validators') {
        const all = chain.validators(days)
        return url.searchParams.get('format') === 'csv' ? send(res, 200, csv(all.validators), 'text/csv; charset=utf-8') : send(res, 200, all)
      }
      const cons = consOf(m[3], chain.names)
      return cons ? send(res, 200, chain.validator(cons, days)) : send(res, 404, { error: 'no such validator' })
    } catch (e) {
      return send(res, 500, { error: String(e?.message || e) })
    }
  })
  .listen(PORT, () => log(`listening on ${PORT}; chains: ${[...chains.keys()].join(', ')}; data in ${DATA_DIR}`))

for (const c of chains.values()) c.run()
for (const sig of ['SIGTERM', 'SIGINT'])
  process.on(sig, () => {
    // a pass is one transaction: stopping between two loses nothing
    for (const c of chains.values()) c.db.close()
    process.exit(0)
  })
