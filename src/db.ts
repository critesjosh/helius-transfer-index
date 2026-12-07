import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { TransferRow } from './decode';

// Works with a node-postgres Client (one dedicated connection) or PGlite.
export interface Db {
  query(sql: string, params?: unknown[]): Promise<{ rows: any[] }>;
}

export type TimedRow = TransferRow & { blockTime: number }; // unix seconds

export async function migrate(db: Db): Promise<void> {
  const sql = readFileSync(join(__dirname, 'schema.sql'), 'utf8').replace(/--.*$/gm, '');
  for (const stmt of sql.split(';').map((s) => s.trim()).filter(Boolean)) {
    await db.query(stmt);
  }
}

export async function readCheckpoint(db: Db, name: string): Promise<number | null> {
  const { rows } = await db.query('SELECT slot FROM checkpoints WHERE name = $1', [name]);
  return rows.length ? Number(rows[0].slot) : null;
}

const INSERT_TRANSFERS = `
  INSERT INTO token_transfers (slot, block_time, signature, outer_ix, inner_ix, kind, mint,
    source_account, destination_account, source_owner, destination_owner, authority,
    amount, decimals, fee)
  SELECT * FROM unnest($1::bigint[], $2::timestamptz[], $3::text[], $4::smallint[],
    $5::smallint[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[],
    $12::text[], $13::numeric[], $14::smallint[], $15::numeric[])
  ON CONFLICT (signature, outer_ix, inner_ix) DO NOTHING`;

const ADVANCE_CHECKPOINT = `
  INSERT INTO checkpoints (name, slot) VALUES ($1, $2)
  ON CONFLICT (name) DO UPDATE
    SET slot = GREATEST(checkpoints.slot, EXCLUDED.slot), updated_at = now()`;

// One array per column, for INSERT ... SELECT * FROM unnest(...).
function columnsOf(rows: TimedRow[]): unknown[][] {
  const col = <T>(f: (r: TimedRow) => T) => rows.map(f);
  return [
    col((r) => r.slot),
    col((r) => new Date(r.blockTime * 1000).toISOString()),
    col((r) => r.signature),
    col((r) => r.outerIx),
    col((r) => r.innerIx),
    col((r) => r.kind),
    col((r) => r.mint),
    col((r) => r.sourceAccount),
    col((r) => r.destinationAccount),
    col((r) => r.sourceOwner),
    col((r) => r.destinationOwner),
    col((r) => r.authority),
    col((r) => r.amount.toString()),
    col((r) => r.decimals),
    col((r) => (r.fee === null ? null : r.fee.toString())),
  ];
}

/**
 * Insert a batch of transfers and move a checkpoint in ONE transaction.
 * Either both land or neither does, so a crash can never record progress
 * for rows that were not written. Re-delivered rows hit the primary key and
 * are skipped, so replaying an overlap is always safe.
 */
export async function commitBatch(
  db: Db,
  rows: TimedRow[],
  checkpoint: { name: string; slot: number },
): Promise<void> {
  await db.query('BEGIN');
  try {
    if (rows.length) await db.query(INSERT_TRANSFERS, columnsOf(rows));
    await db.query(ADVANCE_CHECKPOINT, [checkpoint.name, checkpoint.slot]);
    await db.query('COMMIT');
  } catch (err) {
    await db.query('ROLLBACK');
    throw err;
  }
}
