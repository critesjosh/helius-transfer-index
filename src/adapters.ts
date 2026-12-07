// Thin adapters that turn each source's wire format into the decoder's TxView.
import bs58 from 'bs58';
import type { SubscribeUpdateTransaction } from 'helius-laserstream';
import type { Ix, TokenBalance, TxView } from './decode';

// ---- LaserStream gRPC (protobuf decoded by the SDK: Buffers, uint64 as strings)

type Bytes = Uint8Array | null | undefined;
const b58 = (b: Bytes) => bs58.encode(b ?? new Uint8Array());

function grpcBalances(list: any[] | null | undefined): TokenBalance[] {
  return (list ?? []).map((b) => ({
    accountIndex: b.accountIndex,
    mint: b.mint,
    owner: b.owner,
    decimals: b.uiTokenAmount?.decimals ?? 0,
  }));
}

const grpcIx = (ix: any): Ix => ({
  programIdIndex: ix.programIdIndex,
  accounts: Array.from(ix.accounts ?? []),
  data: ix.data ?? new Uint8Array(),
});

export function fromLaserStream(update: SubscribeUpdateTransaction): TxView {
  const info = update.transaction;
  const msg = info?.transaction?.message;
  const meta = info?.meta;
  if (!info || !msg || !meta) throw new Error('transaction update missing message or meta');
  return {
    slot: Number(update.slot),
    signature: b58(info.signature),
    failed: meta.err != null,
    accountKeys: [
      ...(msg.accountKeys ?? []).map(b58),
      ...(meta.loadedWritableAddresses ?? []).map(b58),
      ...(meta.loadedReadonlyAddresses ?? []).map(b58),
    ],
    instructions: (msg.instructions ?? []).map(grpcIx),
    innerInstructions: (meta.innerInstructions ?? []).map((g: any) => ({
      index: g.index,
      instructions: (g.instructions ?? []).map(grpcIx),
    })),
    preTokenBalances: grpcBalances(meta.preTokenBalances),
    postTokenBalances: grpcBalances(meta.postTokenBalances),
  };
}

// ---- getBlock with encoding "json" (instruction data is base58)

export interface RpcBlockTx {
  transaction: {
    signatures: string[];
    message: {
      accountKeys: string[];
      instructions: { programIdIndex: number; accounts: number[]; data: string }[];
    };
  };
  meta: {
    err: unknown;
    loadedAddresses?: { writable: string[]; readonly: string[] };
    innerInstructions?: {
      index: number;
      instructions: { programIdIndex: number; accounts: number[]; data: string }[];
    }[];
    preTokenBalances?: RpcTokenBalance[];
    postTokenBalances?: RpcTokenBalance[];
  } | null;
}

interface RpcTokenBalance {
  accountIndex: number;
  mint: string;
  owner?: string;
  uiTokenAmount: { decimals: number };
}

const rpcIx = (ix: { programIdIndex: number; accounts: number[]; data: string }): Ix => ({
  programIdIndex: ix.programIdIndex,
  accounts: ix.accounts,
  data: bs58.decode(ix.data),
});

const rpcBalances = (list: RpcTokenBalance[] = []): TokenBalance[] =>
  list.map((b) => ({
    accountIndex: b.accountIndex,
    mint: b.mint,
    owner: b.owner ?? '',
    decimals: b.uiTokenAmount.decimals,
  }));

export function fromRpcBlockTx(tx: RpcBlockTx, slot: number): TxView {
  const meta = tx.meta;
  if (!meta) throw new Error(`transaction ${tx.transaction.signatures[0]} has no meta`);
  return {
    slot,
    signature: tx.transaction.signatures[0],
    failed: meta.err != null,
    accountKeys: [
      ...tx.transaction.message.accountKeys,
      ...(meta.loadedAddresses?.writable ?? []),
      ...(meta.loadedAddresses?.readonly ?? []),
    ],
    instructions: tx.transaction.message.instructions.map(rpcIx),
    innerInstructions: (meta.innerInstructions ?? []).map((g) => ({
      index: g.index,
      instructions: g.instructions.map(rpcIx),
    })),
    preTokenBalances: rpcBalances(meta.preTokenBalances),
    postTokenBalances: rpcBalances(meta.postTokenBalances),
  };
}
