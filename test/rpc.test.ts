import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { findSlotAtTime, type ArchiveRpc } from '../src/rpc';

function fakeRpc(times: Map<number, number | null>, lo: number, hi: number): ArchiveRpc {
  return {
    async getBlocks(start, end) {
      assert.ok(lo <= start && start <= end && end <= hi, `probe [${start}, ${end}] outside [${lo}, ${hi}]`);
      return [...times.keys()].filter((slot) => start <= slot && slot <= end).sort((a, b) => a - b);
    },
    async getBlock() {
      throw new Error('timestamp search should not fetch full blocks');
    },
    async getBlockTime(slot) {
      assert.ok(lo <= slot && slot <= hi && times.has(slot), `invalid block-time lookup at slot ${slot}`);
      return times.get(slot)!;
    },
  };
}

const times = new Map([[100, 1000], [103, 1003], [105, 1005], [106, 1006]]);

test('findSlotAtTime returns a produced slot when the target falls in a skipped-slot gap', async () => {
  assert.equal(await findSlotAtTime(fakeRpc(times, 100, 105), 1002, 100, 105), 103);
});

test('findSlotAtTime returns the earliest match, including either endpoint', async () => {
  const sameTime = new Map([[100, 1000], [103, 1003], [105, 1003]]);
  const rpc = fakeRpc(sameTime, 100, 105);
  assert.equal(await findSlotAtTime(rpc, 999, 100, 105), 100);
  assert.equal(await findSlotAtTime(rpc, 1003, 100, 105), 103);
  assert.equal(await findSlotAtTime(fakeRpc(times, 100, 105), 1005, 100, 105), 105);
});

test('findSlotAtTime does not use an eligible block beyond the upper bound', async () => {
  await assert.rejects(findSlotAtTime(fakeRpc(times, 100, 105), 1006, 100, 105), /no produced block at or after timestamp/);
});

test('findSlotAtTime handles a gap longer than one probe or an empty range', async () => {
  const rpc = fakeRpc(new Map([[100, 1000], [701, 1003], [1000, 1005]]), 100, 1000);
  assert.equal(await findSlotAtTime(rpc, 1001, 100, 1000), 701);
  await assert.rejects(findSlotAtTime(fakeRpc(times, 101, 102), 1001, 101, 102), /no produced block at or after timestamp/);
});

test('findSlotAtTime fails clearly if a needed block timestamp is unavailable', async () => {
  const rpc = fakeRpc(new Map([[100, 1000], [103, null], [105, 1005]]), 100, 105);
  await assert.rejects(findSlotAtTime(rpc, 1002, 100, 105), /no blockTime for slot 103/);
});
