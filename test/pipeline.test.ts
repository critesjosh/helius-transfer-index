import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { PGlite } from '@electric-sql/pglite';
import { runBackfill } from '../src/backfill';
import { commitBatch, migrate, readCheckpoint, type Db } from '../src/db';
import { LiveWriter, REWIND_SLOTS } from '../src/live';
import { fromLaserStream, fromRpcBlockTx } from '../src/adapters';
import { decodeTransfers } from '../src/decode';
import type { ArchiveRpc, RpcBlock } from '../src/rpc';
import { all, asLaserStreamUpdate, blockMetaUpdate, USDC, PYUSD } from './fixtures';

const MINTS = new Set([USDC, PYUSD]);

async function freshDb(): Promise<Db> {
  const db = new PGlite();
  await migrate(db);
  return db;
}

const snapshot = async (db: Db) =>
  (await db.query(
    `SELECT signature, outer_ix, inner_ix, mint, amount::text, slot::text, block_time
       FROM token_transfers ORDER BY slot, signature, outer_ix, inner_ix`,
  )).rows;

// ---------- database write ----------

test('commitBatch is idempotent: re-delivering the same rows changes nothing', async () => {
  const db = await freshDb();
  const rows = decodeTransfers(fromRpcBlockTx(all.twoTransfers, 10), MINTS)
    .map((r) => ({ ...r, blockTime: 1_700_000_000 }));
  await commitBatch(db, rows, { name: 'live', slot: 10 });
  await commitBatch(db, rows, { name: 'live', slot: 10 });
  assert.equal((await snapshot(db)).length, 2);
});

test('checkpoint never moves backwards when an older slot is replayed', async () => {
  const db = await freshDb();
  await commitBatch(db, [], { name: 'live', slot: 900 });
  await commitBatch(db, [], { name: 'live', slot: 700 });
  assert.equal(await readCheckpoint(db, 'live'), 900);
});

test('rows and checkpoint roll back together on a failed write', async () => {
  const db = await freshDb();
  const bad = [{ ...(null as any), slot: 1 }]; // forces the insert to throw
  await assert.rejects(commitBatch(db, bad, { name: 'live', slot: 1 }));
  assert.equal(await readCheckpoint(db, 'live'), null);
  assert.equal((await snapshot(db)).length, 0);
});

// ---------- live writer: crash in the middle of a busy slot ----------

async function liveUpdates() {
  // Slot 1000 has two transfer-bearing transactions; slot 1001 has one.
  return [
    await asLaserStreamUpdate(all.plainTransfer, 1000),
    await asLaserStreamUpdate(all.twoTransfers, 1000),
    blockMetaUpdate(1000, 1_765_000_000),
    await asLaserStreamUpdate(all.withFee, 1001),
    blockMetaUpdate(1001, 1_765_000_000),
  ];
}

test('a crash mid-slot loses nothing when restarting from checkpoint - rewind', async () => {
  const updates = await liveUpdates();

  // Reference: uninterrupted run.
  const clean = await freshDb();
  const w = new LiveWriter(clean, MINTS);
  updates.forEach((u) => w.handle(u));
  await w.flush();

  // Interrupted run: block meta for 1000 arrives early, the first transaction is
  // committed, then the process dies before the second transaction of the same slot.
  const db = await freshDb();
  const first = new LiveWriter(db, MINTS);
  first.handle(updates[2]); // blockMeta 1000
  first.handle(updates[0]); // first tx of slot 1000
  await first.flush();
  assert.equal(await readCheckpoint(db, 'live'), 1000);
  // ...crash. A restart from checkpoint + 1 would skip the rest of slot 1000.

  // Restart: stream replays from checkpoint - REWIND_SLOTS, so slot 1000 is delivered again.
  const resumeFrom = (await readCheckpoint(db, 'live'))! - REWIND_SLOTS;
  const second = new LiveWriter(db, MINTS);
  updates.filter((u) => Number(u.transaction?.slot ?? u.blockMeta.slot) >= resumeFrom).forEach((u) => second.handle(u));
  await second.flush();

  assert.deepEqual(await snapshot(db), await snapshot(clean));
  assert.equal((await snapshot(db)).length, 4);
  assert.equal(await readCheckpoint(db, 'live'), 1001);
});

test('rows wait for their block time instead of being written without one', async () => {
  const db = await freshDb();
  const w = new LiveWriter(db, MINTS);
  w.handle(await asLaserStreamUpdate(all.plainTransfer, 2000));
  await w.flush();
  assert.equal((await snapshot(db)).length, 0);
  w.handle(blockMetaUpdate(2000, 1_765_000_123));
  await w.flush();
  const rows = await snapshot(db);
  assert.equal(rows.length, 1);
  assert.equal(new Date(rows[0].block_time).getTime(), 1_765_000_123_000);
});

// ---------- backfill: fetch in parallel, commit in order ----------

function fakeRpc(blocks: Map<number, RpcBlock>, failures: Map<number, number> = new Map()): ArchiveRpc & { calls: number } {
  const rpc = {
    calls: 0,
    async getBlocks(start: number, end: number) {
      return [...blocks.keys()].filter((s) => s >= start && s <= end).sort((a, b) => a - b);
    },
    async getBlock(slot: number) {
      rpc.calls++;
      const left = failures.get(slot) ?? 0;
      if (left > 0) {
        failures.set(slot, left - 1);
        throw new Error(`simulated 429 for ${slot}`);
      }
      await new Promise((r) => setTimeout(r, Math.random() * 5)); // out-of-order completion
      return blocks.get(slot) ?? null;
    },
    async getBlockTime(slot: number) {
      return blocks.get(slot)?.blockTime ?? null;
    },
  };
  return rpc;
}

function chain(): Map<number, RpcBlock> {
  // Produced slots 100..160 with some skipped slots; transfers in a few of them.
  const m = new Map<number, RpcBlock>();
  for (let s = 100; s <= 160; s++) {
    if (s % 7 === 3) continue; // skipped slot: getBlocks never lists it
    const txs = s === 105 ? [all.plainTransfer] : s === 131 ? [all.twoTransfers, all.failed]
      : s === 160 ? [all.swap] : [];
    m.set(s, { blockTime: 1_764_000_000 + s, transactions: txs });
  }
  return m;
}

const opts = { mints: MINTS, name: 'backfill', fromSlot: 100, toSlot: 160, concurrency: 8, rangeSize: 20, commitEvery: 5, retries: 3 };

test('backfill retries transient failures and reaches the handoff slot', async () => {
  const db = await freshDb();
  const rpc = fakeRpc(chain(), new Map([[105, 2], [131, 1]]));
  await runBackfill({ ...opts, db, rpc });
  assert.equal(await readCheckpoint(db, 'backfill'), 160);
  assert.equal((await snapshot(db)).length, 4); // 1 + 2 + 1 (failed tx excluded)
});

test('a block that keeps failing stops the cursor before it; a rerun completes with no gaps', async () => {
  const reference = await freshDb();
  await runBackfill({ ...opts, db: reference, rpc: fakeRpc(chain()) });

  const db = await freshDb();
  await assert.rejects(runBackfill({ ...opts, db, rpc: fakeRpc(chain(), new Map([[131, 99]])) }));
  const cursor = (await readCheckpoint(db, 'backfill')) ?? 99;
  assert.ok(cursor < 131, `cursor ${cursor} must not pass the failed block`);
  const written = await snapshot(db);
  assert.ok(written.every((r) => Number(r.slot) <= cursor), 'nothing past the cursor is written');

  await runBackfill({ ...opts, db, rpc: fakeRpc(chain()) });
  assert.deepEqual(await snapshot(db), await snapshot(reference));
});

test('backfill and live overlap at the handoff slot without duplicates', async () => {
  const db = await freshDb();
  await runBackfill({ ...opts, db, rpc: fakeRpc(chain()) }); // includes slot 160 (H)
  const w = new LiveWriter(db, MINTS);
  w.handle(blockMetaUpdate(160, 1_764_000_160));
  w.handle(await asLaserStreamUpdate(all.swap, 160));   // same transaction, via the stream
  await w.flush();
  assert.equal((await snapshot(db)).length, 4);
});
