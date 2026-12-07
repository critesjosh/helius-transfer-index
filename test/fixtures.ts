// Hand-built transactions in getBlock "json" shape, plus a converter to the
// LaserStream protobuf shape so both adapters can be fed the same transaction.
import bs58 from 'bs58';
import { geyser } from 'laserstream-core-proto-js/generated';
import { decodeSubscribeUpdate, initProtobuf } from 'helius-laserstream';
import type { RpcBlockTx } from '../src/adapters';
import { TOKEN_2022_PROGRAM, TOKEN_PROGRAM } from '../src/decode';

export const USDC = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
export const PYUSD = '2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo';
export const OTHER = 'So11111111111111111111111111111111111111112';

// Deterministic fake 32-byte keys.
export const key = (n: number) => bs58.encode(new Uint8Array(32).fill(n));
const ALICE = key(1), BOB = key(2), CAROL = key(3);
const ALICE_USDC = key(11), BOB_USDC = key(12), CAROL_USDC = key(13);
const POOL_USDC = key(21), POOL_OTHER = key(22), ALICE_OTHER = key(23), AMM = key(30), POOL_AUTH = key(31);
const ALICE_PY = key(41), BOB_PY = key(42);

const u64le = (v: bigint) => {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigUint64(0, v, true);
  return [...b];
};
const transfer = (amount: bigint) => bs58.encode(Uint8Array.from([3, ...u64le(amount)]));
const transferChecked = (amount: bigint, decimals: number) =>
  bs58.encode(Uint8Array.from([12, ...u64le(amount), decimals]));
const transferCheckedWithFee = (amount: bigint, decimals: number, fee: bigint) =>
  bs58.encode(Uint8Array.from([26, 1, ...u64le(amount), decimals, ...u64le(fee)]));

const bal = (accountIndex: number, mint: string, owner: string, decimals = 6) => ({
  accountIndex, mint, owner, programId: TOKEN_PROGRAM,
  uiTokenAmount: { amount: '0', decimals, uiAmount: 0, uiAmountString: '0' },
});

let sigN = 100;
const sig = () => bs58.encode(new Uint8Array(64).fill(sigN++));

function tx(p: {
  keys: string[];
  ixs: RpcBlockTx['transaction']['message']['instructions'];
  inner?: NonNullable<RpcBlockTx['meta']>['innerInstructions'];
  loaded?: { writable: string[]; readonly: string[] };
  balances: ReturnType<typeof bal>[];
  err?: unknown;
}): RpcBlockTx {
  return {
    transaction: { signatures: [sig()], message: { accountKeys: p.keys, instructions: p.ixs } },
    meta: {
      err: p.err ?? null,
      loadedAddresses: p.loaded ?? { writable: [], readonly: [] },
      innerInstructions: p.inner ?? [],
      preTokenBalances: p.balances,
      postTokenBalances: p.balances,
    },
  };
}

// 1. Plain Transfer: the USDC mint is nowhere in the account keys.
export const plainTransfer = tx({
  keys: [ALICE, ALICE_USDC, BOB_USDC, TOKEN_PROGRAM],
  ixs: [{ programIdIndex: 3, accounts: [1, 2, 0], data: transfer(5_000_000n) }],
  balances: [bal(1, USDC, ALICE), bal(2, USDC, BOB)],
});

// 2. One transaction, two transfers: signature alone can't be the key.
export const twoTransfers = tx({
  keys: [ALICE, ALICE_USDC, BOB_USDC, CAROL_USDC, TOKEN_PROGRAM],
  ixs: [
    { programIdIndex: 4, accounts: [1, 2, 0], data: transfer(1_000_000n) },
    { programIdIndex: 4, accounts: [1, 3, 0], data: transfer(2_000_000n) },
  ],
  balances: [bal(1, USDC, ALICE), bal(2, USDC, BOB), bal(3, USDC, CAROL)],
});

// 3. Swap: transfers happen as inner instructions, pool vaults come from a lookup table.
//    Static keys: 0 ALICE, 1 ALICE_USDC, 2 ALICE_OTHER, 3 AMM, 4 TOKEN_PROGRAM
//    Loaded writable: 5 POOL_USDC, 6 POOL_OTHER; loaded readonly: 7 POOL_AUTH, 8 USDC mint
export const swap = tx({
  keys: [ALICE, ALICE_USDC, ALICE_OTHER, AMM, TOKEN_PROGRAM],
  loaded: { writable: [POOL_USDC, POOL_OTHER], readonly: [POOL_AUTH, USDC] },
  ixs: [{ programIdIndex: 3, accounts: [0, 1, 2, 5, 6, 7], data: bs58.encode(Uint8Array.from([9])) }],
  inner: [{
    index: 0,
    instructions: [
      { programIdIndex: 4, accounts: [1, 8, 5, 0], data: transferChecked(10_000_000n, 6) },
      { programIdIndex: 4, accounts: [6, 2, 7], data: transfer(42n) },
    ],
  }],
  balances: [bal(1, USDC, ALICE), bal(2, OTHER, ALICE, 9), bal(5, USDC, POOL_AUTH), bal(6, OTHER, POOL_AUTH, 9)],
});

// 4. Failed transaction: must produce nothing.
export const failed = tx({
  keys: [ALICE, ALICE_USDC, BOB_USDC, TOKEN_PROGRAM],
  ixs: [{ programIdIndex: 3, accounts: [1, 2, 0], data: transfer(7n) }],
  balances: [bal(1, USDC, ALICE), bal(2, USDC, BOB)],
  err: { InstructionError: [0, { Custom: 1 }] },
});

// 5. Token-2022 TransferCheckedWithFee: gross amount and fee stored separately.
export const withFee = tx({
  keys: [ALICE, ALICE_PY, BOB_PY, PYUSD, TOKEN_2022_PROGRAM],
  ixs: [{ programIdIndex: 4, accounts: [1, 3, 2, 0], data: transferCheckedWithFee(1_000_000n, 6, 2_500n) }],
  balances: [
    { ...bal(1, PYUSD, ALICE), programId: TOKEN_2022_PROGRAM },
    { ...bal(2, PYUSD, BOB), programId: TOKEN_2022_PROGRAM },
  ],
});

export const all = { plainTransfer, twoTransfers, swap, failed, withFee };

/** Encode a fixture as a LaserStream SubscribeUpdate and decode it with the SDK's own decoder. */
export async function asLaserStreamUpdate(t: RpcBlockTx, slot: number): Promise<any> {
  await initProtobuf();
  const raw = bs58.decode;
  const ix = (i: { programIdIndex: number; accounts: number[]; data: string }) => ({
    programIdIndex: i.programIdIndex,
    accounts: Uint8Array.from(i.accounts),
    data: raw(i.data),
  });
  const tb = (b: any) => ({ accountIndex: b.accountIndex, mint: b.mint, owner: b.owner, programId: b.programId,
    uiTokenAmount: { amount: b.uiTokenAmount.amount, decimals: b.uiTokenAmount.decimals,
      uiAmount: 0, uiAmountString: '0' } });
  const m = t.meta!;
  const msg = geyser.SubscribeUpdate.fromObject({
    filters: ['allowlist'],
    transaction: {
      slot: String(slot),
      transaction: {
        signature: raw(t.transaction.signatures[0]),
        isVote: false,
        index: '0',
        transaction: {
          signatures: [raw(t.transaction.signatures[0])],
          message: {
            header: { numRequiredSignatures: 1 },
            accountKeys: t.transaction.message.accountKeys.map(raw),
            recentBlockhash: new Uint8Array(32),
            instructions: t.transaction.message.instructions.map(ix),
            versioned: true,
          },
        },
        meta: {
          err: m.err ? { err: new Uint8Array([1]) } : null,
          innerInstructions: (m.innerInstructions ?? []).map((g) => ({
            index: g.index, instructions: g.instructions.map(ix),
          })),
          preTokenBalances: (m.preTokenBalances ?? []).map(tb),
          postTokenBalances: (m.postTokenBalances ?? []).map(tb),
          loadedWritableAddresses: (m.loadedAddresses?.writable ?? []).map(raw),
          loadedReadonlyAddresses: (m.loadedAddresses?.readonly ?? []).map(raw),
        },
      },
    },
  });
  return decodeSubscribeUpdate(geyser.SubscribeUpdate.encode(msg).finish());
}

export function blockMetaUpdate(slot: number, blockTime: number) {
  return { blockMeta: { slot: String(slot), blockTime: { timestamp: String(blockTime) } } };
}
