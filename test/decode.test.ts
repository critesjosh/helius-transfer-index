import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { fromLaserStream, fromRpcBlockTx } from '../src/adapters';
import { decodeTransfers } from '../src/decode';
import { buildRequest } from '../src/live';
import { all, asLaserStreamUpdate, OTHER, PYUSD, USDC } from './fixtures';

const allow = new Set([USDC, PYUSD]);
const decodeRpc = (t: (typeof all)[keyof typeof all]) => decodeTransfers(fromRpcBlockTx(t, 500), allow);

test('plain Transfer is attributed to its mint even though the mint is not an account key', () => {
  assert.ok(!all.plainTransfer.transaction.message.accountKeys.includes(USDC));
  const [row, ...rest] = decodeRpc(all.plainTransfer);
  assert.equal(rest.length, 0);
  assert.equal(row.mint, USDC);
  assert.equal(row.amount, 5_000_000n);
  assert.equal(row.decimals, 6);
  assert.equal(row.innerIx, -1);
  assert.equal(row.sourceOwner, row.authority);
  assert.notEqual(row.destinationOwner, null);
});

test('two transfers in one transaction become two rows with distinct keys', () => {
  const rows = decodeRpc(all.twoTransfers);
  assert.equal(rows.length, 2);
  assert.equal(rows[0].signature, rows[1].signature);
  assert.deepEqual(rows.map((r) => [r.outerIx, r.innerIx]), [[0, -1], [1, -1]]);
});

test('swap: inner transfers are found, lookup-table accounts resolve, other mints are ignored', () => {
  const rows = decodeRpc(all.swap);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].kind, 'transferChecked');
  assert.deepEqual([rows[0].outerIx, rows[0].innerIx], [0, 0]);
  assert.equal(rows[0].amount, 10_000_000n);
  // With wSOL on the allowlist, the second leg of the swap shows up too.
  const both = decodeTransfers(fromRpcBlockTx(all.swap, 500), new Set([USDC, OTHER]));
  assert.deepEqual(both.map((r) => [r.mint, r.innerIx]), [[USDC, 0], [OTHER, 1]]);
});

test('failed transactions produce no rows', () => {
  assert.deepEqual(decodeRpc(all.failed), []);
});

test('Token-2022 TransferCheckedWithFee keeps gross amount and fee', () => {
  const [row] = decodeRpc(all.withFee);
  assert.equal(row.kind, 'transferCheckedWithFee');
  assert.equal(row.amount, 1_000_000n);
  assert.equal(row.fee, 2_500n);
});

test('the live (gRPC) and backfill (getBlock) paths decode to identical rows', async () => {
  for (const [name, t] of Object.entries(all)) {
    const update = await asLaserStreamUpdate(t, 500);
    const live = decodeTransfers(fromLaserStream(update.transaction), allow);
    assert.deepEqual(live, decodeRpc(t), name);
  }
});

test('subscription uses matchMints at FINALIZED and excludes votes and failures', () => {
  const req = buildRequest([USDC], 123) as any;
  const f = req.transactions.allowlist;
  assert.deepEqual(f.accountInclude, [USDC]);
  assert.equal(f.matchMints, true);
  assert.equal(f.vote, false);
  assert.equal(f.failed, false);
  assert.equal(req.commitment, 2); // FINALIZED
  assert.equal(req.fromSlot, 123);
});
