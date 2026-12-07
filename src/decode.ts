// One transfer decoder shared by the live stream and the backfill.
// Both sources are first normalized to TxView (see adapters.ts), so a
// transfer means exactly the same thing no matter how it arrived.

export const TOKEN_PROGRAM = 'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA';
export const TOKEN_2022_PROGRAM = 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb';

export interface Ix {
  programIdIndex: number;
  accounts: number[]; // indexes into TxView.accountKeys
  data: Uint8Array;
}

export interface TokenBalance {
  accountIndex: number;
  mint: string;
  owner: string; // wallet that owns the token account
  decimals: number;
}

export interface TxView {
  slot: number;
  signature: string;
  failed: boolean;
  accountKeys: string[]; // static keys, then loaded writable, then loaded readonly
  instructions: Ix[];
  innerInstructions: { index: number; instructions: Ix[] }[];
  preTokenBalances: TokenBalance[];
  postTokenBalances: TokenBalance[];
}

export type TransferKind = 'transfer' | 'transferChecked' | 'transferCheckedWithFee';

export interface TransferRow {
  slot: number;
  signature: string;
  outerIx: number;
  innerIx: number; // -1 for a top-level instruction
  kind: TransferKind;
  mint: string;
  sourceAccount: string;
  destinationAccount: string;
  sourceOwner: string | null;
  destinationOwner: string | null;
  authority: string; // signer: the owner, or a delegate
  amount: bigint; // raw integer amount, never a float
  decimals: number;
  fee: bigint | null; // only when the instruction states it (Token-2022 transfer fees)
}

interface Parsed {
  kind: TransferKind;
  amount: bigint;
  decimals: number | null;
  fee: bigint | null;
  source: number;
  mint: number | null;
  destination: number;
  authority: number;
}

const u64 = (d: Uint8Array, at: number) =>
  new DataView(d.buffer, d.byteOffset, d.byteLength).getBigUint64(at, true);

// SPL Token and Token-2022 share instruction layouts for these three.
function parseTokenIx(ix: Ix, isToken2022: boolean): Parsed | null {
  const d = ix.data;
  const a = ix.accounts;
  if (d[0] === 3 && d.length >= 9 && a.length >= 3) {
    // Transfer { amount }: [source, destination, authority]. No mint account.
    return { kind: 'transfer', amount: u64(d, 1), decimals: null, fee: null,
             source: a[0], mint: null, destination: a[1], authority: a[2] };
  }
  if (d[0] === 12 && d.length >= 10 && a.length >= 4) {
    // TransferChecked { amount, decimals }: [source, mint, destination, authority]
    return { kind: 'transferChecked', amount: u64(d, 1), decimals: d[9], fee: null,
             source: a[0], mint: a[1], destination: a[2], authority: a[3] };
  }
  if (isToken2022 && d[0] === 26 && d[1] === 1 && d.length >= 19 && a.length >= 4) {
    // TransferFeeExtension::TransferCheckedWithFee { amount, decimals, fee }
    return { kind: 'transferCheckedWithFee', amount: u64(d, 2), decimals: d[10], fee: u64(d, 11),
             source: a[0], mint: a[1], destination: a[2], authority: a[3] };
  }
  return null;
}

export function decodeTransfers(tx: TxView, mints: ReadonlySet<string>): TransferRow[] {
  if (tx.failed) return [];

  // Token account -> {mint, owner}. Post balances win; pre balances cover
  // accounts closed in this transaction.
  const balances = new Map<number, TokenBalance>();
  for (const b of tx.preTokenBalances) balances.set(b.accountIndex, b);
  for (const b of tx.postTokenBalances) balances.set(b.accountIndex, b);

  const rows: TransferRow[] = [];
  const visit = (ix: Ix, outerIx: number, innerIx: number) => {
    const program = tx.accountKeys[ix.programIdIndex];
    if (program !== TOKEN_PROGRAM && program !== TOKEN_2022_PROGRAM) return;
    const p = parseTokenIx(ix, program === TOKEN_2022_PROGRAM);
    if (!p) return;

    const src = balances.get(p.source);
    const dst = balances.get(p.destination);
    // A plain Transfer has no mint account, so the mint comes from the token
    // balance entry of the source (or destination) account.
    const mint = p.mint !== null ? tx.accountKeys[p.mint] : (src?.mint ?? dst?.mint);
    if (!mint || !mints.has(mint)) return;

    const decimals = p.decimals ?? src?.decimals ?? dst?.decimals;
    if (decimals === undefined) {
      throw new Error(`no decimals for ${tx.signature} ix ${outerIx}/${innerIx}`);
    }

    rows.push({
      slot: tx.slot,
      signature: tx.signature,
      outerIx,
      innerIx,
      kind: p.kind,
      mint,
      sourceAccount: tx.accountKeys[p.source],
      destinationAccount: tx.accountKeys[p.destination],
      sourceOwner: src?.owner || null,
      destinationOwner: dst?.owner || null,
      authority: tx.accountKeys[p.authority],
      amount: p.amount,
      decimals,
      fee: p.fee,
    });
  };

  tx.instructions.forEach((ix, i) => visit(ix, i, -1));
  for (const group of tx.innerInstructions) {
    group.instructions.forEach((ix, j) => visit(ix, group.index, j));
  }
  return rows;
}
