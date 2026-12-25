# cometbft-uptime

Who signed every block of a CometBFT chain, kept for good.

A chain's slashing module only remembers its last few thousand blocks. On Kiichain that is 20,000 blocks, about 15 hours: a validator that was down for half of last week shows 100% today. This tool reads every commit once and remembers who missed it, so you can ask how each validator did over the last 7, 30 or 90 days, or since the oldest block your node still has: blocks missed, every outage with its start and length, and whether others went down at the same moment.

One file, no dependencies, one SQLite database per chain. It is what counts the uptime on [InnoS Explorer](https://explorer.innos.one/kiichain/staking) for Kiichain and Terra.

## Try it

Node.js 22.13 or newer:

```sh
CHAINS="kiichain=https://kiichain-rpc.innos.one" \
REST="kiichain=https://kiichain-api.innos.one" \
npm start
```

It starts at the oldest block the node keeps, catches up, then follows the tip. In another terminal:

```sh
curl "localhost:8080/v1/kiichain/validators?days=7"
curl "localhost:8080/v1/kiichain/validators?days=7&format=csv" > uptime.csv
curl "localhost:8080/v1/kiichain/validator/kiivaloper1pm8as7l3azcnt6q4wlmvhex4pws0tpngclee8g"
```

Or with Docker: put your chains in `docker-compose.yml` and run `docker compose up -d`.

## What it answers

| Request | Answer |
| --- | --- |
| `/health` | how far each chain has been read |
| `/v1/<chain>/status` | the same for one chain |
| `/v1/<chain>/validators?days=90` | every validator that was in the active set in that time: blocks to sign, blocks missed, uptime, outages, best first. `&format=csv` for a spreadsheet |
| `/v1/<chain>/validator/<address>?days=90` | one validator, day by day, with every outage |

Leave `days` out for the whole history. The address is the consensus address, in hex or as `…valcons1…`; with `REST` set, `…valoper1…` works too.

An outage looks like this:

```json
{
  "from": 12632671, "to": 12636213, "blocks": 3543,
  "fromTs": 1796413525288, "toTs": 1796424225300,
  "shared": { "stopped": 15, "of": 21, "back": 5 }
}
```

`shared` appears when at least three validators, and at least a tenth of the active set, stopped within 10 blocks of each other: an upgrade or a halt rather than one operator's problem. Here 15 of 21 stopped, and this validator was the 5th to sign again. `left: true` means the validator dropped out of the active set at the end of the outage, usually jailed; `ongoing: true` means it is still down.

## How blocks are counted

- A validator in the active set at height H is expected to sign H. It missed H when its entry in the commit for H is absent.
- A vote for nil counts as signed, as in the Cosmos SDK's slashing module.
- Blocks outside the active set count neither way. `activeDays` says how many days a validator was in it.
- `OUTAGE_MIN` missed blocks in a row (10 by default) make an outage.
- The newest blocks appear a few seconds late: a commit is only final once the next block exists, and blocks are read ten at a time.

## Settings

| Variable | Default | |
| --- | --- | --- |
| `CHAINS` | | `hub=https://rpc.example.com\|https://archive.example.com`. `;` between chains, `\|` between RPCs: your own node first, an archive node last. `hub@22650000=…` starts at a block |
| `REST` | | `hub=https://api.example.com`, `;` between chains. Adds names and operator addresses |
| `API_KEY` | none | with a key (24 characters or more), requests must send it as `x-api-key`. Without one, anybody who can reach the port can read the figures |
| `DATA_DIR` | `./data` | where the databases go |
| `PORT` | `8080` | |
| `MAX_RPS` | `8` | requests a second per chain. Public nodes belong to someone else, so be gentle |
| `PARALLEL` | `2` | batches in flight per chain |
| `OUTAGE_MIN` | `10` | missed blocks in a row that make an outage |

It can be stopped at any time. Each batch is one database transaction, so it goes on from the last block it stored.

## What to expect

- **Speed:** about 80 blocks a second at the default 8 requests a second. Ten million blocks take about a day and a half.
- **Disk:** about 25 bytes a block with a set of 21 validators, so 250 MB for ten million blocks. Larger sets take a little more.
- **History:** it can only go back as far as the nodes you give it. For everything since genesis, add an archive node.
- **RPC:** the node has to accept JSON-RPC batches of ten and serve `/commit` and `/validators`.

Run so far against Kiichain, Terra (phoenix-1) and the AtomOne testnet, all on CometBFT 0.38. If it doesn't work on your chain, please open an issue with the chain ID.

## Tests

`npm test` runs it against a small made-up chain: outages, an upgrade that stops most of the set, a validator that gets dropped, restarts, a pruned node next to an archive, a node that leaves blocks out.

## License

MIT. Made by [InnoS](https://innos.one), which runs validators on Espresso, Kiichain and Terra.
