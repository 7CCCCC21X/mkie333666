PRAGMA foreign_keys=ON;
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS provisional(id TEXT PRIMARY KEY,block INTEGER NOT NULL,block_hash TEXT NOT NULL);
-- These two were made WITHOUT ROWID before. Such a table keeps no more than a quarter of a
-- page of a row in the tree, and the rest in pages of its own: a row of 1.1 kB took 4.6 kB,
-- and most rows here are of that size. A ledger from before keeps its form until it is
-- compacted. Both forms are read and written in the same way, also by older versions.
CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raw(
  source TEXT NOT NULL, id TEXT NOT NULL, observed_ms INTEGER NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(source, id)
);
CREATE TABLE IF NOT EXISTS alerts(
  id TEXT PRIMARY KEY, kind TEXT NOT NULL, created_ms INTEGER NOT NULL, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS delivery(
  alert TEXT NOT NULL REFERENCES alerts(id), chat INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0,
  due_ms INTEGER NOT NULL DEFAULT 0, lease_until INTEGER NOT NULL DEFAULT 0,
  last_status TEXT, sent_ms INTEGER,
  PRIMARY KEY(alert, chat)
);
CREATE INDEX IF NOT EXISTS queue ON delivery(state,due_ms,lease_until);
CREATE TABLE IF NOT EXISTS decisions(
  id TEXT PRIMARY KEY, market TEXT NOT NULL, wallet TEXT NOT NULL, side TEXT NOT NULL,
  outcome TEXT NOT NULL, source_ms INTEGER NOT NULL, observed_ms INTEGER NOT NULL,
  decided_ms INTEGER NOT NULL, history INTEGER NOT NULL, reason TEXT NOT NULL,
  decision_us INTEGER NOT NULL, submit_us INTEGER, fill_us INTEGER, intent TEXT
);
CREATE INDEX IF NOT EXISTS decision_time ON decisions(observed_ms);
CREATE TABLE IF NOT EXISTS intents(
  id TEXT PRIMARY KEY, hash TEXT UNIQUE NOT NULL, market TEXT NOT NULL, status TEXT NOT NULL,
  source TEXT NOT NULL, data TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS unresolved ON intents(market) WHERE status IN ('UNKNOWN','PENDING');
CREATE TABLE IF NOT EXISTS totals(
  id TEXT PRIMARY KEY, market TEXT NOT NULL, chain_qty TEXT NOT NULL, rest_qty TEXT NOT NULL,
  due_ms INTEGER, checked INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS reconcile ON totals(due_ms);
CREATE TABLE IF NOT EXISTS books(
  market TEXT NOT NULL,time_ms INTEGER NOT NULL,observed_ms INTEGER NOT NULL,snapshot TEXT NOT NULL,
  PRIMARY KEY(market,time_ms,observed_ms)
);
CREATE TABLE IF NOT EXISTS audit(
  id INTEGER PRIMARY KEY, time_ms INTEGER NOT NULL, kind TEXT NOT NULL,data TEXT NOT NULL
);
-- A day's pauses, resumptions and frozen markets for the review. Older versions ignore them.
CREATE INDEX IF NOT EXISTS alert_kind ON alerts(kind,created_ms);
CREATE INDEX IF NOT EXISTS audit_kind ON audit(kind,time_ms);
-- Additive history for as-of experiments. Older versions leave this table intact.
CREATE TABLE IF NOT EXISTS market_frames(
  market TEXT NOT NULL, observed_ms INTEGER NOT NULL, valid_until INTEGER NOT NULL,
  metadata TEXT NOT NULL, PRIMARY KEY(market,observed_ms)
) WITHOUT ROWID;
-- When each realtime fill reached each stage, for review. Older versions leave it intact.
-- block_ms is the block time to the millisecond, header_ms when its header had been checked,
-- flush_ms when the fill was handed to the decision. Arrival is decisions.observed_ms.
-- A bet on Polymarket has its block time to half a second, and header_ms is its arrival.
-- An order that was made before a block held the fill has a row of its own: block_ms is when
-- a node pushed the transaction, header_ms when it had been read and its signature checked.
CREATE TABLE IF NOT EXISTS timings(
  id TEXT PRIMARY KEY, block_ms INTEGER NOT NULL, header_ms INTEGER NOT NULL,
  flush_ms INTEGER NOT NULL
) WITHOUT ROWID;
-- Saved latency tests, newest last. Older versions leave this table intact.
CREATE TABLE IF NOT EXISTS latency_runs(
  id INTEGER PRIMARY KEY, started_ms INTEGER NOT NULL, report TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS intents_status ON intents(status);
-- Concrete numeric/cause details for skipped and backfilled decisions. Older versions ignore it.
CREATE TABLE IF NOT EXISTS decision_notes(
  id TEXT PRIMARY KEY, detail TEXT NOT NULL
) WITHOUT ROWID;
-- Secondary indexes for hot-path lookups, review/quality queries, and bounded snapshot pruning.
-- Additive only: older binaries ignore extra indexes and keep user_version=1 compatibility.
CREATE INDEX IF NOT EXISTS decisions_intent ON decisions(intent) WHERE intent IS NOT NULL;
CREATE INDEX IF NOT EXISTS decisions_wallet_time ON decisions(wallet, source_ms);
CREATE INDEX IF NOT EXISTS decisions_market ON decisions(market);
CREATE INDEX IF NOT EXISTS intents_market ON intents(market);
CREATE INDEX IF NOT EXISTS totals_market ON totals(market);
CREATE INDEX IF NOT EXISTS provisional_block ON provisional(block);
CREATE INDEX IF NOT EXISTS delivery_sent ON delivery(state, sent_ms);
CREATE INDEX IF NOT EXISTS books_observed ON books(observed_ms);
CREATE INDEX IF NOT EXISTS raw_source_observed ON raw(source, observed_ms);
CREATE INDEX IF NOT EXISTS market_frames_observed ON market_frames(observed_ms);
PRAGMA user_version=1;
COMMIT;
