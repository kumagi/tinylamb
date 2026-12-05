CREATE TABLE IF NOT EXISTS project (
    id uuid PRIMARY KEY, name text NOT NULL, wal_limit bigint CHECK (wal_limit >= 0),
    history_seconds bigint CHECK (history_seconds >= 0)
);
CREATE TABLE IF NOT EXISTS host (
    id text PRIMARY KEY, slots integer NOT NULL CHECK (slots > 0)
);
CREATE TABLE IF NOT EXISTS point (
    id uuid PRIMARY KEY, project uuid NOT NULL REFERENCES project ON DELETE CASCADE,
    origin uuid NOT NULL, created timestamptz NOT NULL DEFAULT clock_timestamp(),
    manifest text NOT NULL, label text
);
CREATE TABLE IF NOT EXISTS branch (
    id uuid PRIMARY KEY, project uuid NOT NULL REFERENCES project ON DELETE CASCADE,
    name text NOT NULL, parent uuid, fork uuid REFERENCES point,
    head uuid NOT NULL REFERENCES point, host text REFERENCES host,
    readonly boolean NOT NULL DEFAULT false, UNIQUE(project,name)
);
ALTER TABLE branch ADD COLUMN IF NOT EXISTS route uuid;
UPDATE branch SET route=id WHERE route IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS branch_route ON branch(route);
ALTER TABLE host ADD COLUMN IF NOT EXISTS instance_id text;
UPDATE host SET instance_id=id WHERE instance_id IS NULL;
CREATE TABLE IF NOT EXISTS request_result (
    key uuid PRIMARY KEY, fingerprint text NOT NULL, resource uuid, host_id text, status int NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE request_result ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();
CREATE TABLE IF NOT EXISTS pending_gc (project uuid PRIMARY KEY);
ALTER TABLE branch ADD COLUMN IF NOT EXISTS expires_at timestamptz;
ALTER TABLE point ADD COLUMN IF NOT EXISTS previous uuid;
ALTER TABLE point ADD COLUMN IF NOT EXISTS held_until timestamptz;
