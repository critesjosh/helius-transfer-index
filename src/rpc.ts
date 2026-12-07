import type { RpcBlockTx } from './adapters';

export interface RpcBlock {
  blockTime: number | null;
  transactions: RpcBlockTx[];
}

// The two archival calls the backfill needs. Kept as an interface so tests can inject failures.
export interface ArchiveRpc {
  getBlocks(start: number, end: number): Promise<number[]>;
  getBlock(slot: number): Promise<RpcBlock | null>;
  getBlockTime(slot: number): Promise<number | null>;
}

export class RpcError extends Error {
  constructor(readonly code: number, message: string) {
    super(message);
  }
}

export function heliusRpc(url: string): ArchiveRpc {
  let id = 0;
  const call = async <T>(method: string, params: unknown[]): Promise<T> => {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: ++id, method, params }),
    });
    if (!res.ok) throw new RpcError(res.status, `${method}: HTTP ${res.status}`);
    const body = (await res.json()) as { result?: T; error?: { code: number; message: string } };
    if (body.error) throw new RpcError(body.error.code, `${method}: ${body.error.message}`);
    return body.result as T;
  };
  return {
    getBlocks: (start, end) => call('getBlocks', [start, end, { commitment: 'finalized' }]),
    getBlock: (slot) =>
      call('getBlock', [slot, {
        commitment: 'finalized',
        encoding: 'json',              // raw instructions, same shape the decoder gets from gRPC
        transactionDetails: 'full',
        rewards: false,
        maxSupportedTransactionVersion: 1, // required since transaction v1; 0 fails the whole block
      }]),
    getBlockTime: (slot) => call('getBlockTime', [slot]),
  };
}

export async function withRetry<T>(fn: () => Promise<T>, attempts = 6, baseMs = 250): Promise<T> {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i >= attempts) throw err;
      const jitter = Math.random() * baseMs;
      await new Promise((r) => setTimeout(r, baseMs * 2 ** (i - 1) + jitter));
    }
  }
}

/** First produced slot in [start, end]. Page so each RPC returns at most 200 slots. */
async function firstBlockInRange(rpc: ArchiveRpc, start: number, end: number): Promise<number | undefined> {
  for (let slot = start; slot <= end; slot += 200) {
    const blocks = await withRetry(() => rpc.getBlocks(slot, Math.min(slot + 199, end)));
    if (blocks.length) return blocks[0];
  }
  return undefined;
}

/**
 * Lowest produced slot in [lo, hi] whose blockTime >= unixSeconds, assuming
 * nondecreasing block times. Throws if there is no match or a needed time is missing.
 * Block times are estimates, so callers should start a little earlier than the result.
 */
export async function findSlotAtTime(rpc: ArchiveRpc, unixSeconds: number, lo: number, hi: number): Promise<number> {
  let left = lo;
  let right = hi;
  let match: number | undefined;
  while (left <= right) {
    const mid = left + Math.floor((right - left) / 2);
    const block = await firstBlockInRange(rpc, mid, right);
    if (block === undefined) {
      right = mid - 1;
      continue;
    }
    const t = await withRetry(() => rpc.getBlockTime(block));
    if (t === null) throw new Error(`no blockTime for slot ${block}`);
    if (t >= unixSeconds) {
      match = block;
      // No produced slots between mid and block: an earlier match must be below mid.
      right = mid - 1;
    } else {
      left = block + 1;
    }
  }
  if (match === undefined) throw new Error(`no produced block at or after timestamp ${unixSeconds} in [${lo}, ${hi}]`);
  return match;
}
