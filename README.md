# 30-day token-transfer index on Solana (Helius reference implementation)

Companion code for the Helius Solutions Engineer take-home. It streams finalized
transfers for an allowlist of token mints with LaserStream gRPC, backfills the
previous 30 days from archival RPC, and writes both through one decoder into Postgres.

```
src/
  decode.ts     one transfer decoder (SPL Token + Token-2022) shared by both paths
  adapters.ts   LaserStream protobuf -> TxView, getBlock JSON -> TxView
  live.ts       subscription (matchMints, FINALIZED), LiveWriter, startup/recovery
  backfill.ts   fetch blocks in parallel, commit in slot order, resumable cursor
  db.ts         rows + checkpoint in one transaction; idempotent inserts
  rpc.ts        getBlocks / getBlock / getBlockTime, retry, slot-at-time search
  schema.sql
test/
  decode.test.ts    plain Transfer without the mint key, two transfers in one tx,
                    swap with inner transfers + lookup tables, failed tx, Token-2022 fee,
                    and gRPC vs getBlock producing identical rows
  pipeline.test.ts  idempotent writes, crash mid-slot, retry/backoff, a block that
                    keeps failing, live/backfill overlap at the handoff slot
```

## Run the tests

```bash
npm install
npm test          # uses an in-process Postgres (PGlite); no API key or network needed
npm run typecheck
```

The gRPC fixtures are encoded with the LaserStream protobuf schema and decoded with
the SDK's own `decodeSubscribeUpdate`, so the live adapter is tested against the
exact object shape the stream delivers.

## Run against mainnet

Requires a Helius plan with mainnet LaserStream gRPC (Business or Professional).

```bash
export HELIUS_API_KEY=...
export DATABASE_URL=postgres://...
export MINTS=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v   # comma-separated mint addresses
npm start
```

On first start the worker records the handoff slot H, streams from H, and backfills
from 30 days before H up to H. On restart it resumes the stream from its checkpoint
minus a short rewind, and resumes any unfinished backfill or repair range.

## Not yet measured

Throughput, bandwidth and credit numbers need a benchmark against mainnet with the
customer's real allowlist (see "Before quoting numbers" in the write-up).
