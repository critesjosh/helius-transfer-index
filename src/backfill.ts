import { fromRpcBlockTx } from './adapters';
import { commitBatch, readCheckpoint, type Db, type TimedRow } from './db';
import { decodeTransfers } from './decode';
import { withRetry, type ArchiveRpc, type RpcBlock } from './rpc';

export interface BackfillOptions {
  db: Db;
  rpc: ArchiveRpc;
  mints: ReadonlySet<string>;
  name: string;          // checkpoint name: "backfill", or "repair:<from>:<to>" for gap repair
  fromSlot: number;      // inclusive
  toSlot: number;        // inclusive (the live handoff slot H)
  concurrency?: number;  // blocks fetched in parallel
  rangeSize?: number;    // slots per getBlocks call
  commitEvery?: number;  // blocks per database transaction
  retries?: number;
}

/**
 * Fetch in parallel, commit in order. The checkpoint only ever moves past an
 * unbroken run of committed blocks (blocks with zero matches included), so a
 * failed fetch can never be skipped. A crash resumes from checkpoint + 1:
 * blocks are committed whole, so nothing is half-written.
 */
export async function runBackfill(o: BackfillOptions): Promise<void> {
  const { db, rpc, mints, name, fromSlot, toSlot } = o;
  const concurrency = o.concurrency ?? 16;
  const rangeSize = o.rangeSize ?? 5_000;
  const commitEvery = o.commitEvery ?? 50;

  let cursor = (await readCheckpoint(db, name)) ?? fromSlot - 1;
  while (cursor < toSlot) {
    const rangeEnd = Math.min(cursor + rangeSize, toSlot);
    // getBlocks returns produced slots only
    const slots = await withRetry(() => rpc.getBlocks(cursor + 1, rangeEnd), o.retries);

    const fetchBlock = (slot: number) => {
      const p = withRetry(async () => {
        const block = await rpc.getBlock(slot);
        if (!block) throw new Error(`getBlock(${slot}) returned null for a produced slot`);
        return block;
      }, o.retries).then((block): [number, RpcBlock] => [slot, block]);
      p.catch(() => {}); // surfaced when awaited in order below
      return p;
    };

    const inflight: Promise<[number, RpcBlock]>[] = [];
    let next = 0;
    while (next < slots.length && inflight.length < concurrency) {
      inflight.push(fetchBlock(slots[next++]));
    }

    let rows: TimedRow[] = [];
    let blocksInBatch = 0;
    while (inflight.length) {
      // Oldest first, so commits stay in slot order; throws once retries run out.
      const [slot, block] = await inflight.shift()!;
      if (next < slots.length) inflight.push(fetchBlock(slots[next++]));
      if (block.blockTime === null) throw new Error(`block ${slot} has no blockTime`);
      for (const tx of block.transactions)
        for (const r of decodeTransfers(fromRpcBlockTx(tx, slot), mints))
          rows.push({ ...r, blockTime: block.blockTime });
      if (++blocksInBatch >= commitEvery) {
        await commitBatch(db, rows, { name, slot }); // rows + cursor, one transaction
        rows = [];
        blocksInBatch = 0;
      }
    }
    await commitBatch(db, rows, { name, slot: rangeEnd }); // trailing skipped slots
    cursor = rangeEnd;
  }
}
