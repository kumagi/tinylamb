import math
import os
import subprocess
import tempfile
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path

import psycopg
import store
from engine import Engine
from psycopg.rows import dict_row


def connect():
    return psycopg.connect(os.environ["CONTROL_DSN"], row_factory=dict_row)


def uid():
    return uuid.uuid4()


def lock(db, resource):
    db.execute(
        "select pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(resource),)
    )


def one(db, sql, args=()):
    row = db.execute(sql, args).fetchone()
    if not row:
        raise ValueError("指定したリソースが存在しません")
    return row


def setup():
    with connect() as db:
        db.execute(Path(__file__).with_name("schema.sql").read_text())
    store.setup()
    # Recover the host pool in its own transaction so we never hold the pool
    # lock while acquiring per-project locks (runtime paths lock project -> pool).
    with connect() as db:
        recover_pool(db)
    with connect() as db:
        projects = [
            r["id"] for r in db.execute("select id from project order by id").fetchall()
        ]
    for project_id in projects:
        with connect() as db:
            lock(db, project_id)
            roots = db.execute(
                "select distinct manifest from point where project=%s", (project_id,)
            )
            store.recover(project_id, [r["manifest"] for r in roots])


def launch_host(token):
    ec2 = store.client("ec2")
    ami = ec2.describe_images(Owners=["amazon"], MaxResults=5)["Images"][0]["ImageId"]
    result = ec2.run_instances(
        ImageId=ami,
        InstanceType="t3.small",
        MinCount=1,
        MaxCount=1,
        ClientToken=token,
        TagSpecifications=[
            {
                "ResourceType": "instance",
                "Tags": [{"Key": "Name", "Value": "tinylamb-cloud"}],
            }
        ],
    )
    return result["Instances"][0]["InstanceId"]


def recover_pool(db):
    lock(db, "pool")
    reservations = store.client("ec2").describe_instances()["Reservations"]
    available = {
        i["InstanceId"]
        for r in reservations
        for i in r["Instances"]
        if i["State"]["Name"] in ("pending", "running")
    }
    for h in db.execute("select * from host"):
        if h["instance_id"] not in available:
            physical = launch_host(
                str(uuid.uuid5(uuid.NAMESPACE_URL, "recover/" + h["id"]))
            )
            db.execute(
                "update host set instance_id=%s where id=%s", (physical, h["id"])
            )


def add_host(db):
    lock(db, "pool")
    if one(db, "select count(*) n from host")["n"] >= 8:
        raise ValueError("プール上限は8台です")
    # Reuse this token if the emulator succeeded but the database transaction failed.
    token = str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            "tinylamb-cloud-host/" + str(one(db, "select count(*) n from host")["n"]),
        )
    )
    host = launch_host(token)
    db.execute("insert into host(id,slots,instance_id) values (%s,4,%s)", (host, host))
    return host


def start(db, branch):
    lock(db, "pool")
    host = db.execute("""select h.id from host h left join branch b on b.host=h.id
                         group by h.id,h.slots having count(b.id)<h.slots
                         order by count(b.id),h.id limit 1""").fetchone()
    if not host:
        raise ValueError("空き枠がありません。プールにホストを追加してください")
    db.execute("update branch set host=%s where id=%s", (host["id"], branch))


def name(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 100:
        raise ValueError("名前は1〜100文字です")
    return value.strip()


def limits(data):
    vals = [data.get(k) for k in ("wal_limit", "history_seconds")]
    if any(v is not None and (type(v) is not int or not 0 <= v < 2**63) for v in vals):
        raise ValueError("保持設定には非負整数またはnullを指定してください")
    return vals


def project_create(db, data):
    project, branch, point = uid(), uid(), uid()
    db.execute(
        "insert into project values (%s,%s,%s,%s)",
        (project, name(data["name"]), *limits(data)),
    )
    engine = Engine()
    try:
        engine.freeze()
        manifest = store.upload(engine.path, project)
    finally:
        engine.close()
    db.execute(
        "insert into point(id,project,origin,manifest) values (%s,%s,%s,%s)",
        (point, project, branch, manifest),
    )
    db.execute(
        "insert into branch(id,project,name,head,route) values (%s,%s,'main',%s,%s)",
        (branch, project, point, branch),
    )
    return project


def branch_op(db, branch, action, data):
    b = one(db, "select project from branch where id=%s", (branch,))
    lock(db, b["project"])
    b = one(db, "select * from branch where id=%s", (branch,))
    if action == "start" and not b["host"]:
        start(db, branch)
    elif action == "stop":
        db.execute("update branch set host=null where id=%s", (branch,))
    elif action == "delete":
        db.execute("delete from branch where id=%s", (branch,))
    elif action == "restore":
        p = one(
            db,
            "select * from point where project=%s and id=%s",
            (b["project"], data["point"]),
        )
        if b["readonly"]:
            raise ValueError("preview cannot be restored in place")
        # Retire the old route and publish the new child in one catalog transaction.
        db.execute(
            "update branch set name=%s,route=%s,host=null where id=%s",
            (name(data["preserve_as"]), uid(), branch),
        )
        db.execute(
            """insert into branch(id,project,name,parent,fork,head,host,route)
                      values (%s,%s,%s,%s,%s,%s,%s,%s)""",
            (
                uid(),
                b["project"],
                b["name"],
                p["origin"],
                p["id"],
                p["id"],
                b["host"],
                b["route"],
            ),
        )
    elif action != "start":
        raise ValueError("unknown operation")


def point_op(db, point, action, data):
    p = one(db, "select project from point where id=%s", (point,))
    lock(db, p["project"])
    p = one(db, "select * from point where id=%s", (point,))
    if action == "pin":
        db.execute("update point set label=%s where id=%s", (name(data["name"]), point))
    elif action == "snapshot":
        if not p["label"]:
            raise ValueError("先に復元点として保存してください")
        manifest = checkpoint(p["project"], p["manifest"])
        db.execute("update point set manifest=%s where id=%s", (manifest, point))
        db.execute(
            "insert into pending_gc values (%s) on conflict do nothing", (p["project"],)
        )
    elif action == "unpin":
        db.execute("update point set label=null where id=%s", (point,))
    elif action in ("fork", "preview"):
        branch = uid()
        db.execute(
            "insert into branch(id,project,name,parent,fork,head,readonly,route) values (%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                branch,
                p["project"],
                name(data["name"]),
                p["origin"],
                point,
                point,
                action == "preview",
                branch,
            ),
        )
        if action == "preview":
            ttl = data.get("ttl_seconds", 3600)
            if type(ttl) is not int or not 1 <= ttl <= 86400:
                raise ValueError("プレビューのTTLは1〜86400秒です")
            db.execute(
                "update branch set expires_at=now()+%s*interval '1 second' where id=%s",
                (ttl, branch),
            )
        if data.get("start", True):
            start(db, branch)
        return branch
    else:
        raise ValueError("unknown operation")
    return point


def sweep(project):
    # The main DB transaction has already committed removed roots. Reacquire
    # the same lock as all publishers before marking and deleting objects.
    with connect() as db:
        lock(db, project)
        api = store.client("s3")
        sizes = store.keys(project)
        live = set()
        for p in db.execute(
            "select distinct manifest from point where project=%s", (project,)
        ):
            key = p["manifest"]
            live.add(key)
            for blocks in store.read_manifest(api, key).values():
                live.update(k for _, k in blocks if k)
        for key in sizes.keys() - live:
            api.delete_object(Bucket=store.BUCKET, Key=key)
            try:
                store.mirror_path(key).unlink(missing_ok=True)
            except ValueError:
                pass
        store.invalidate_usage(project)
        db.execute("delete from pending_gc where project=%s", (project,))


def collect(db, project):
    lock(db, project)
    policy = one(db, "select * from project where id=%s", (project,))
    sizes = store.keys(project)
    api = store.client("s3")
    rows = db.execute(
        """select p.*, (p.label is not null or coalesce(p.held_until>now(),false) or exists
        (select 1 from branch b where b.head=p.id or b.fork=p.id)) protected,
        extract(epoch from (now()-p.created)) age from point p where p.project=%s
        order by p.created,p.id""",
        (project,),
    ).fetchall()
    from collections import Counter

    refs = Counter()
    chunks = {}
    for row in rows:
        manifest = row["manifest"]
        if manifest not in chunks:
            chunks[manifest] = {
                k
                for blocks in store.read_manifest(api, manifest).values()
                for _, k in blocks
                if k and "/wal/" in k
            }
        refs.update(chunks[manifest])
    total = sum(sizes[k] for k in refs)
    for row in rows:
        expired = (
            policy["history_seconds"] is not None
            and row["age"] >= policy["history_seconds"]
        )
        over = policy["wal_limit"] is not None and total > policy["wal_limit"]
        if row["protected"] or not (expired or over):
            continue
        db.execute("delete from point where id=%s", (row["id"],))
        for key in chunks[row["manifest"]]:
            refs[key] -= 1
            if not refs[key]:
                total -= sizes[key]

    limit = policy["wal_limit"]
    if limit is None or total <= limit:
        return
    # Head points remain available even when their compute is stopped.
    heads = db.execute(
        """select distinct p.id,p.manifest from point p join branch b
                        on b.head=p.id where p.project=%s order by p.id""",
        (project,),
    ).fetchall()
    for head in heads:
        old = head["manifest"]
        files = store.read_manifest(api, old)
        segments = sorted(
            n
            for n in files
            if n == "data.log" or (n.startswith("data.log.") and n[9:].isdigit())
        )
        removable = {
            key for n in segments[:-1] for _, key in files[n] if key and refs[key] == 1
        }
        if not removable:
            continue
        replacement = checkpoint(project, old)
        new_files = store.read_manifest(api, replacement)
        new_keys = {
            key
            for blocks in new_files.values()
            for _, key in blocks
            if key and "/wal/" in key
        }
        updated_sizes = store.keys(project)
        dropped = sum(updated_sizes[k] for k in chunks[old] - new_keys if refs[k] == 1)
        added = sum(updated_sizes[k] for k in new_keys - chunks[old] if not refs[k])
        if dropped <= added:
            continue
        db.execute(
            "update point set manifest=%s where id=%s", (replacement, head["id"])
        )
        refs.subtract(chunks[old])
        refs.update(new_keys)
        total -= dropped - added
        if total <= limit:
            break


def _checkpoint_timeout_seconds():
    raw = os.environ.get("TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC", "300")
    try:
        timeout = float(raw)
    except ValueError as exc:
        raise ValueError("invalid TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC") from exc
    if not math.isfinite(timeout) or not (0 < timeout <= threading.TIMEOUT_MAX):
        raise ValueError("invalid TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC")
    return timeout


def checkpoint(project, manifest):
    timeout_sec = _checkpoint_timeout_seconds()
    with tempfile.TemporaryDirectory(dir=os.environ["CLOUD_WORK"]) as tmp:
        path = Path(tmp)
        store.restore(path, manifest)
        subprocess.run(
            [Path(os.environ["CLOUD_STATE"]) / "checkpoint", "data"],
            cwd=path,
            check=True,
            timeout=timeout_sec,
        )
        candidate = store.upload(path, project)
    # Verify the new base opens from object storage in an empty working directory.
    check = Engine(candidate)
    check.close()
    return candidate


@contextmanager
def workspace(branch, route):
    with connect() as db:
        row = one(db, "select project from branch where id=%s", (branch,))
        db.execute(
            "select pg_advisory_xact_lock_shared(hashtextextended(%s, 0))",
            (str(row["project"]),),
        )
        lock(db, branch)
        row = one(
            db,
            "select b.*,p.manifest from branch b join point p on p.id=b.head where b.id=%s",
            (branch,),
        )
        if (
            row["expires_at"]
            and db.execute(
                "select clock_timestamp()>=%s as expired", (row["expires_at"],)
            ).fetchone()["expired"]
        ):
            raise ValueError("preview expired")
        if row["route"] != route:
            raise ValueError("endpoint moved; reconnect")
        if not row["host"]:
            raise ValueError("endpoint is stopped")
        engine = Engine(row["manifest"])
        try:
            yield db, row, engine
        finally:
            engine.close()


def publish(db, row, engine):
    engine.freeze()
    manifest = store.upload(engine.path, row["project"])
    if manifest != row["manifest"]:
        point = uid()
        db.execute(
            "insert into point(id,project,origin,manifest,previous) values (%s,%s,%s,%s,%s)",
            (point, row["project"], row["id"], manifest, row["head"]),
        )
        db.execute("update branch set head=%s where id=%s", (point, row["id"]))
