import { CommitmentLevel, LaserstreamClient, subscribe, type SubscribeRequest } from 'helius-laserstream';
import { Client } from 'pg';
import { fromLaserStream } from './adapters';
import { runBackfill } from './backfill';
import { commitBatch, migrate, readCheckpoint, type Db, type TimedRow } from './db';
import { decodeTransfers, type TransferRow } from './decode';
import { findSlotAtTime, heliusRpc } from './rpc';

// Restart this many slots before the checkpoint (~1 minute at 200ms slots).
// Re-delivered transfers hit the primary key and are skipped, so the rewind is free,
// and correctness doesn't depend on the order transactions arrive within the stream.
export const REWIND_SLOTS = 300;

// Pad the historical timestamp boundary (~2 minutes at 200ms slots), independently of replay.
const HISTORICAL_LOOKBACK_SLOTS = 600;

export function buildRequest(mints: string[], fromSlot?: number): SubscribeRequest {
  return {
    transactions: {
      allowlist: {
        accountInclude: mints,          // mint addresses
        accountExclude: [],
        accountRequired: [],
        matchMints: true,               // also match mints in pre/post token balances
        vote: false,
        failed: false,
      },
    },
    blocksMeta: { blockTimes: {} },     // slot -> blockTime, one message per block
    commitment: CommitmentLevel.FINALIZED,
    ...(fromSlot !== undefined ? { fromSlot } : {}),
  };
}

/**
 * Buffers decoded rows until their block's blockTime is known, then commits
 * rows + checkpoint together. The checkpoint is the highest slot whose block
 * metadata has been committed.
 */
export class LiveWriter {
  private blockTimes = new Map<number, number>();
  private waiting = new Map<number, TransferRow[]>();
  private ready: TimedRow[] = [];
  private highestBlock = 0;
  private committedBlock = 0;
  private chain: Promise<void> = Promise.resolve();

  constructor(private db: Db, private mints: ReadonlySet<string>, private name = 'live') {}

  onTransaction(rows: TransferRow[]): void {
    for (const r of rows) {
      const t = this.blockTimes.get(r.slot);
      if (t !== undefined) this.ready.push({ ...r, blockTime: t });
      else this.waiting.set(r.slot, [...(this.waiting.get(r.slot) ?? []), r]);
    }
  }

  onBlockMeta(slot: number, blockTime: number): void {
    this.blockTimes.set(slot, blockTime);
    for (const r of this.waiting.get(slot) ?? []) this.ready.push({ ...r, blockTime });
    this.waiting.delete(slot);
    this.highestBlock = Math.max(this.highestBlock, slot);
    for (const s of this.blockTimes.keys()) if (s < slot - 2 * REWIND_SLOTS) this.blockTimes.delete(s);
  }

  /** Serialized so only one database transaction is open at a time. */
  flush(): Promise<void> {
    this.chain = this.chain.then(async () => {
      if (!this.ready.length && this.highestBlock === this.committedBlock) return;
      const rows = this.ready.splice(0);
      const slot = this.highestBlock;
      await commitBatch(this.db, rows, { name: this.name, slot });
      this.committedBlock = slot;
    });
    return this.chain;
  }

  handle(update: any): void {
    if (update.transaction) {
      this.onTransaction(decodeTransfers(fromLaserStream(update.transaction), this.mints));
    } else if (update.blockMeta?.blockTime) {
      this.onBlockMeta(Number(update.blockMeta.slot), Number(update.blockMeta.blockTime.timestamp));
    }
  }
}

async function main() {
  const apiKey = required('HELIUS_API_KEY');
  const endpoint = process.env.LASERSTREAM_ENDPOINT ?? 'https://laserstream-mainnet-ewr.helius-rpc.com';
  const mints = required('MINTS').split(',');
  const db = new Client({ connectionString: required('DATABASE_URL') });
  await db.connect();
  await migrate(db);

  const rpc = heliusRpc(`https://mainnet.helius-rpc.com/?api-key=${apiKey}`);
  const client = new LaserstreamClient({ apiKey, endpoint });
  const mintSet = new Set(mints);

  // First run: record the handoff slot H. The backfill fills [H - 30 days, H].
  const saved = await readCheckpoint(db, 'live');
  let fromSlot: number;
  if (saved === null) {
    const h = Number((await client.getSlot(CommitmentLevel.FINALIZED)).slot);
    await commitBatch(db, [], { name: 'handoff', slot: h });
    await commitBatch(db, [], { name: 'live', slot: h });
    fromSlot = h;
  } else {
    fromSlot = saved - REWIND_SLOTS;
    // Long outage: if the replay window no longer reaches our checkpoint,
    // record the gap as a repair range for the archival worker and resume at the window's edge.
    const { firstAvailable } = await client.subscribeReplayInfo();
    if (firstAvailable !== undefined && fromSlot < Number(firstAvailable)) {
      const to = Number(firstAvailable) - 1;
      await commitBatch(db, [], { name: `repair:${fromSlot}:${to}`, slot: fromSlot - 1 });
      fromSlot = Number(firstAvailable);
    }
  }

  const writer = new LiveWriter(db, mintSet);
  setInterval(() => writer.flush().catch(crash), 500);
  await subscribe({ apiKey, endpoint }, buildRequest(mints, fromSlot), (u) => writer.handle(u), crash);
  console.log(`streaming ${mints.length} mints from slot ${fromSlot}`);

  // Archival work runs in the same process here for brevity; any open range is resumed.
  const h = (await readCheckpoint(db, 'handoff'))!;
  const backfillStart = await historicalStart(rpc, h);
  await runBackfill({ db: await otherConnection(), rpc, mints: mintSet, name: 'backfill', fromSlot: backfillStart, toSlot: h });
  const { rows } = await db.query(`SELECT name, slot FROM checkpoints WHERE name LIKE 'repair:%'`);
  for (const r of rows) {
    const [, from, to] = r.name.split(':').map(Number);
    if (Number(r.slot) < to) {
      await runBackfill({ db: await otherConnection(), rpc, mints: mintSet, name: r.name, fromSlot: from, toSlot: to });
    }
  }
}

// 30 days before H by block timestamp, padded because blockTime is an estimate.
async function historicalStart(rpc: ReturnType<typeof heliusRpc>, h: number): Promise<number> {
  const hTime = await rpc.getBlockTime(h);
  if (hTime === null) throw new Error(`no blockTime for handoff slot ${h}`);
  const target = hTime - 30 * 24 * 3600;
  const guess = h - Math.ceil((30 * 24 * 3600) / 0.15); // generous lower bound for the search
  return Math.max(0, (await findSlotAtTime(rpc, target, guess, h)) - HISTORICAL_LOOKBACK_SLOTS);
}

async function otherConnection(): Promise<Db> {
  const c = new Client({ connectionString: required('DATABASE_URL') });
  await c.connect();
  return c;
}

function required(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`${name} is required`);
  return v;
}

// Any write or stream failure exits; the supervisor restarts us and we resume from checkpoints.
function crash(err: unknown): never {
  console.error(err);
  process.exit(1);
}

if (require.main === module) main().catch(crash);
