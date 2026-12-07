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

/** First produced slot at or after `slot`, searching up to `limit` slots ahead. */
async function firstBlockFrom(rpc: ArchiveRpc, slot: number, limit = 200): Promise<number> {
  const blocks = await withRetry(() => rpc.getBlocks(slot, slot + limit));
  if (!blocks.length) throw new Error(`no produced block in [${slot}, ${slot + limit}]`);
  return blocks[0];
}

/**
 * Lowest produced slot in [lo, hi] whose blockTime >= unixSeconds (binary search).
 * blockTime is an estimate, so callers should start a little earlier than this.
 */
export async function findSlotAtTime(rpc: ArchiveRpc, unixSeconds: number, lo: number, hi: number): Promise<number> {
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    const block = await firstBlockFrom(rpc, mid);
    const t = await withRetry(() => rpc.getBlockTime(block));
    if (t !== null && t >= unixSeconds) hi = Math.min(block, mid);
    else lo = Math.max(block, mid) + 1;
  }
  return lo;
}
