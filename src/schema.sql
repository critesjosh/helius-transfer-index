-- One row per transfer instruction, not per transaction.
CREATE TABLE IF NOT EXISTS token_transfers (
  slot                bigint       NOT NULL,
  block_time          timestamptz  NOT NULL,
  signature           text         NOT NULL,
  outer_ix            smallint     NOT NULL,
  inner_ix            smallint     NOT NULL,  -- -1 = top-level instruction
  kind                text         NOT NULL,  -- transfer | transferChecked | transferCheckedWithFee
  mint                text         NOT NULL,
  source_account      text         NOT NULL,  -- token accounts
  destination_account text         NOT NULL,
  source_owner        text,                   -- wallets that own those token accounts
  destination_owner   text,
  authority           text         NOT NULL,  -- signer: owner or delegate
  amount              numeric(20,0) NOT NULL, -- raw u64; divide by 10^decimals for display
  decimals            smallint     NOT NULL,
  fee                 numeric(20,0),          -- Token-2022 transfer fee, when stated
  PRIMARY KEY (signature, outer_ix, inner_ix)
);

CREATE INDEX IF NOT EXISTS token_transfers_mint_time ON token_transfers (mint, block_time);

-- One row per worker ("live", "backfill"); written in the same transaction as the rows.
CREATE TABLE IF NOT EXISTS checkpoints (
  name       text        PRIMARY KEY,
  slot       bigint      NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
