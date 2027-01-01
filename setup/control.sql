CREATE TABLE IF NOT EXISTS v2.workers(
 role text PRIMARY KEY CHECK(role IN ('producer','consumer')),
 state text NOT NULL DEFAULT 'unknown', desired text NOT NULL DEFAULT 'running',
 beat timestamptz, activity timestamptz, instance uuid, rate int DEFAULT 1 CHECK(rate BETWEEN 1 AND 5),
 error text);
INSERT INTO v2.workers(role) VALUES ('producer'),('consumer') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS v2.commands(
 id bigserial PRIMARY KEY, role text REFERENCES v2.workers, action text NOT NULL
 CHECK(action IN ('start','stop','pause','resume','restart','rate')),
 rate int CHECK(rate BETWEEN 1 AND 5), issued timestamptz DEFAULT now(),
 result text DEFAULT 'pending', finished timestamptz);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON v2.commands(role) WHERE result='pending';
CREATE INDEX IF NOT EXISTS recent_commands ON v2.commands(role,id DESC);
CREATE TABLE IF NOT EXISTS v2.acks(at timestamptz DEFAULT clock_timestamp());
CREATE INDEX IF NOT EXISTS ack_time ON v2.acks(at DESC);
ALTER TABLE v2.batches ADD COLUMN IF NOT EXISTS records int, ADD COLUMN IF NOT EXISTS event_to_commit_ms bigint,
 ADD COLUMN IF NOT EXISTS duration_ms bigint, ADD COLUMN IF NOT EXISTS latency_ms bigint;
CREATE INDEX IF NOT EXISTS batch_time ON v2.batches(committed_at DESC);
CREATE INDEX IF NOT EXISTS quarantine_time ON v2.deliveries(received DESC)
 WHERE outcome NOT IN ('duplicate','accepted');
CREATE INDEX IF NOT EXISTS by_outcome ON v2.deliveries(outcome,received DESC);
CREATE TABLE IF NOT EXISTS v2.totals(key text PRIMARY KEY, n bigint NOT NULL);
DO $$
BEGIN
 IF NOT EXISTS(SELECT FROM v2.totals WHERE key='orders') THEN
  INSERT INTO v2.totals SELECT outcome,count(*) FROM v2.deliveries GROUP BY outcome;
  INSERT INTO v2.totals SELECT 'orders',count(*) FROM v2.orders;
  INSERT INTO v2.totals SELECT 'value',coalesce(sum(amount_paise) FILTER(WHERE status!='cancelled'),0) FROM v2.orders;
  INSERT INTO v2.totals SELECT 'batches',count(*) FROM v2.batches;
 END IF;
END $$;
CREATE OR REPLACE FUNCTION v2.rollup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_TABLE_NAME='orders' THEN
  IF TG_OP='INSERT' THEN
   UPDATE v2.totals SET n=n+1 WHERE key='orders';
   IF NEW.status!='cancelled' THEN UPDATE v2.totals SET n=n+NEW.amount_paise WHERE key='value'; END IF;
  ELSIF NEW.status='cancelled' AND OLD.status!='cancelled' THEN
   UPDATE v2.totals SET n=n-NEW.amount_paise WHERE key='value';
  END IF;
 ELSIF TG_TABLE_NAME='deliveries' THEN
  INSERT INTO v2.totals VALUES(NEW.outcome,1) ON CONFLICT(key) DO UPDATE SET n=v2.totals.n+1;
 ELSE
  UPDATE v2.totals SET n=n+1 WHERE key='batches';
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER totals AFTER INSERT OR UPDATE ON v2.orders FOR EACH ROW EXECUTE FUNCTION v2.rollup();
CREATE OR REPLACE TRIGGER totals AFTER INSERT ON v2.deliveries FOR EACH ROW EXECUTE FUNCTION v2.rollup();
CREATE OR REPLACE TRIGGER totals AFTER INSERT ON v2.batches FOR EACH ROW EXECUTE FUNCTION v2.rollup();
create table if not exists v2.lab(
 id bigserial primary key,kind text not null,expected text not null,config jsonb not null,
 started timestamptz default now(),heartbeat timestamptz default now(),finished timestamptz,
 status text not null,actual jsonb);
alter table v2.workers add column if not exists rss_mib real, add column if not exists cpu_pct real,
 add column if not exists container_mib real;
