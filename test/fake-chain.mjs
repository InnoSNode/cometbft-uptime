/**
 * A small made-up CometBFT chain behind a real HTTP server: just the three RPC methods the indexer reads, plus the
 * staking endpoint for names. Who misses what is decided by the test.
 */
import http from 'node:http'
import { createHash } from 'node:crypto'

const START = Date.UTC(2026, 0, 1)
const STEP = 600000 // ten minutes a block: 144 blocks a day

const sha = (x) => createHash('sha256').update(x).digest()
export const validator = (name) => {
  const pub = sha(`key of ${name}`)
  return { name, pub: pub.toString('base64'), address: sha(pub).toString('hex').slice(0, 40).toUpperCase(), operator: `testvaloper1${sha(name).toString('hex').replace(/[1bio]/g, 'q').slice(0, 38)}` }
}
export const timeOf = (h) => START + h * STEP

/**
 * @param vals    validators, in commit order
 * @param inSet   (validator name, height) → in the active set
 * @param flag    (validator name, height) → 2 signed, 1 absent, 3 voted nil
 * @param latest  () → the chain's height now
 */
export function fakeNode({ vals, inSet, flag, latest, earliest = 1, forget = () => false }) {
  const count = { commit: 0, validators: 0 }
  const setAt = (h) => vals.filter((v) => inSet(v.name, h))
  const answer = ({ id, method, params }) => {
    const h = Number(params?.height)
    const out = (result) => ({ jsonrpc: '2.0', id, result })
    if (method === 'status') return out({ sync_info: { earliest_block_height: String(earliest), latest_block_height: String(latest()) } })
    if (h < earliest || h > latest()) return { jsonrpc: '2.0', id, error: { message: 'height is not available' } }
    if (method === 'validators') {
      count.validators++
      const set = setAt(h)
      return out({ total: String(set.length), validators: set.map((v) => ({ address: v.address })) })
    }
    if (method === 'commit') {
      count.commit++
      if (forget(h)) return { jsonrpc: '2.0', id, error: { message: 'try again' } }
      const set = setAt(h)
      return out({
        signed_header: {
          header: { height: String(h), time: new Date(timeOf(h)).toISOString(), validators_hash: sha(set.map((v) => v.address).join()).toString('hex') },
          commit: { signatures: set.map((v) => ({ block_id_flag: flag(v.name, h) })) },
        },
      })
    }
    return { jsonrpc: '2.0', id, error: { message: 'unknown method' } }
  }
  const server = http.createServer(async (req, res) => {
    res.setHeader('content-type', 'application/json')
    if (req.url.startsWith('/cosmos/staking/')) {
      return res.end(
        JSON.stringify({
          validators: vals.map((v) => ({ operator_address: v.operator, description: { moniker: v.name }, consensus_pubkey: { '@type': '/cosmos.crypto.ed25519.PubKey', key: v.pub } })),
          pagination: { next_key: null },
        }),
      )
    }
    let body = ''
    for await (const c of req) body += c
    const q = JSON.parse(body)
    res.end(JSON.stringify(Array.isArray(q) ? q.map(answer) : answer(q)))
  })
  return new Promise((ok) => server.listen(0, '127.0.0.1', () => ok({ url: `http://127.0.0.1:${server.address().port}`, count, close: () => server.close() })))
}
