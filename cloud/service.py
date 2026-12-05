import base64
import hashlib
import hmac
import json
import logging
import os
import ssl
import threading
import time
import uuid
from datetime import datetime
from functools import wraps
from pathlib import Path

import control
import psycopg
import store
from flask import Flask, Response, abort, jsonify, render_template, request
from sql_gateway import Gateway, Handler, Session
from werkzeug.serving import make_server

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 1024 * 1024
state = Path(os.environ["CLOUD_STATE"])
password = (state / "password").read_text().strip()
address = os.environ["CLOUD_ADDRESS"]
sql_port = int(os.environ.get("CLOUD_SQL_PORT", "15432"))
idempotency_ttl_seconds = int(os.environ.get("CLOUD_IDEMPOTENCY_TTL_SECONDS", "86400"))


@app.before_request
def authorize():
    expected = "Basic " + base64.b64encode(("cloud:" + password).encode()).decode()
    if not hmac.compare_digest(
        request.headers.get("Authorization", "").encode(), expected.encode()
    ):
        return Response(
            status=401, headers={"WWW-Authenticate": 'Basic realm="Tinylamb Cloud"'}
        )
    if request.method != "GET" and not request.is_json:
        abort(415)


@app.after_request
def headers(response):
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Frame-Options"] = "DENY"
    return response


@app.errorhandler(ValueError)
@app.errorhandler(KeyError)
@app.errorhandler(psycopg.IntegrityError)
def invalid(exc):
    return jsonify(error=str(exc).split("DETAIL:")[0]), 400


@app.get("/")
def dashboard():
    return render_template("index.html")


@app.get("/api/state")
def inventory():
    raw_limit = request.args.get("points_limit")
    if raw_limit is None:
        points_limit = 200
    else:
        try:
            points_limit = max(1, min(2000, int(raw_limit)))
        except ValueError as exc:
            raise ValueError("points_limit must be an integer") from exc
    with control.connect() as db:
        projects = db.execute("select * from project order by name,id").fetchall()
        branches = db.execute("select * from branch order by project,name").fetchall()
        points = db.execute(
            """with ranked as (
                select p.*,
                       row_number() over (partition by p.project order by p.created desc, p.id desc) rn,
                       (p.label is not null or exists (
                           select 1 from branch b where b.head=p.id or b.fork=p.id
                       )) pinned_or_ref
                from point p
            )
            select id, project, origin, created, manifest, label, previous, held_until
            from ranked
            where rn <= %s or pinned_or_ref
            order by created desc, id desc""",
            (points_limit,),
        ).fetchall()
        counts = {
            r["project"]: r["n"]
            for r in db.execute(
                "select project, count(*) n from point group by project"
            ).fetchall()
        }
        hosts = db.execute("""select h.*,count(b.id) used from host h left join branch b on b.host=h.id
                            group by h.id order by h.id""").fetchall()
    for point in points:
        point["created"] = point["created"].isoformat()
    for p in projects:
        p["wal_bytes"], p["snapshot_bytes"] = store.usage(p["id"])
        p["point_count"] = counts.get(p["id"], 0)
    return jsonify(
        projects=projects,
        branches=branches,
        points=points,
        hosts=hosts,
        sql_host=address,
        sql_port=sql_port,
    )


def mutation(fn):
    @wraps(fn)
    def apply(**params):
        key = uuid.UUID(request.headers.get("Idempotency-Key", str(uuid.uuid4())))
        fingerprint = hashlib.sha256(
            json.dumps(
                [request.method, request.path, request.json], sort_keys=True
            ).encode()
        ).hexdigest()
        sweep = None
        with control.connect() as db:
            control.lock(db, key)
            previous = db.execute(
                "select * from request_result where key=%s", (key,)
            ).fetchone()
            if previous:
                if fingerprint != previous["fingerprint"]:
                    return jsonify(error="Idempotency-Key already used"), 409
                return jsonify(
                    id=previous["resource"] or previous["host_id"]
                ), previous["status"]
            identity, status, sweep = fn(db, **params)
            db.execute(
                "insert into request_result(key, fingerprint, resource, host_id, status) values (%s,%s,%s,%s,%s)",
                (
                    key,
                    fingerprint,
                    identity if isinstance(identity, uuid.UUID) else None,
                    identity if isinstance(identity, str) else None,
                    status,
                ),
            )
            if sweep:
                db.execute(
                    "insert into pending_gc values (%s) on conflict do nothing",
                    (sweep,),
                )
        if sweep:
            control.sweep(sweep)
        return jsonify(id=identity), status

    return apply


@app.post("/api/hosts")
@mutation
def hosts(db):
    return control.add_host(db), 201, None


@app.post("/api/projects")
@mutation
def create_project(db):
    return control.project_create(db, request.json), 201, None


@app.route("/api/projects/<uuid:project>", methods=["PATCH", "DELETE"])
@mutation
def edit(db, project):
    control.lock(db, project)
    p = control.one(db, "select * from project where id=%s", (project,))
    if request.method == "DELETE":
        db.execute("delete from branch where project=%s", (project,))
        db.execute("delete from project where id=%s", (project,))
    else:
        data = p | request.json
        db.execute(
            "update project set name=%s,wal_limit=%s,history_seconds=%s where id=%s",
            (control.name(data["name"]), *control.limits(data), project),
        )
        control.collect(db, project)
    return project, 200, project


@app.post("/api/projects/<uuid:project>/gc")
@mutation
def gc(db, project):
    control.collect(db, project)
    return project, 200, project


@app.post("/api/sql/<uuid:route>")
def execute_sql(route):
    query = request.json["sql"]
    if not isinstance(query, str):
        abort(400, description="SQL must be text")
    with control.connect() as db:
        branch = control.one(db, "select id from branch where route=%s", (route,))["id"]

    session = Session(branch, route)
    try:
        result = session.execute_rows(query, limit=200)
        if session.status != b"I":
            raise ValueError("ブラウザは単一文の自動コミットに対応します")
        return jsonify(result)
    finally:
        session.close(RuntimeError("web request finished"))


@app.post("/api/branches/<uuid:branch>/resolve")
def resolve(branch):
    instant = datetime.fromisoformat(request.json["at"])
    if instant.tzinfo is None:
        raise ValueError("時刻にはUTCオフセットが必要です")
    with control.connect() as db:
        b = control.one(db, "select project from branch where id=%s", (branch,))
        control.lock(db, b["project"])
        result = db.execute(
            """with recursive lineage as (
            select p.id, p.previous, p.created, b.fork
            from point p join branch b on b.head=p.id where b.id=%s
            union all
            select p.id, p.previous, p.created, l.fork
            from point p join lineage l on l.previous=p.id
            where l.fork is null or l.id <> l.fork
        ) select id from lineage where created<=%s order by created desc limit 1""",
            (branch, instant),
        ).fetchone()
        if not result:
            return jsonify(error="この時刻は連続して復元できる範囲の外です"), 410
        point = control.one(
            db,
            "update point set held_until=now()+interval '5 minutes' where id=%s returning *",
            (result["id"],),
        )
        point["created"] = point["created"].isoformat()
        return jsonify(point)


@app.post("/api/branches/<uuid:branch>/<action>")
@mutation
def branches(db, branch, action):
    control.branch_op(db, branch, action, request.json)
    return branch, 200, None


@app.post("/api/points/<uuid:point>/<action>")
@mutation
def points(db, point, action):
    result = control.point_op(db, point, action, request.json)
    sweep = None
    if action == "snapshot":
        sweep = control.one(db, "select project from point where id=%s", (point,))[
            "project"
        ]
    return result, 200, sweep


def maintenance_pass():
    log = logging.getLogger(__name__)
    with control.connect() as db:
        projects = db.execute(
            "select id, (wal_limit is not null or history_seconds is not null) has_policy from project"
        ).fetchall()
        pending = db.execute("select project from pending_gc").fetchall()
        expired = db.execute(
            "select id,project from branch where expires_at<=now()"
        ).fetchall()
    for b in expired:
        try:
            with control.connect() as db:
                control.lock(db, b["project"])
                db.execute(
                    "delete from branch where id=%s and expires_at<=now()",
                    (b["id"],),
                )
        except Exception:
            log.exception("expired branch cleanup failed for %s", b["id"])
    swept = set()
    for p in projects:
        pid = p["id"]
        try:
            if p["has_policy"]:
                with control.connect() as db:
                    control.collect(db, pid)
            control.sweep(pid)
            swept.add(pid)
        except Exception:
            log.exception("retention pass failed for project %s", pid)
    for g in pending:
        pid = g["project"]
        if pid in swept:
            continue
        try:
            control.sweep(pid)
        except Exception:
            log.exception("pending gc sweep failed for project %s", pid)
    if idempotency_ttl_seconds > 0:
        try:
            with control.connect() as db:
                db.execute(
                    "delete from request_result where created_at < now() - %s * interval '1 second'",
                    (idempotency_ttl_seconds,),
                )
        except Exception:
            log.exception("idempotency cleanup failed")


def maintenance():
    while True:
        time.sleep(60)
        try:
            maintenance_pass()
        except Exception:
            logging.getLogger(__name__).exception("retention pass failed")


if __name__ == "__main__":
    control.setup()
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(state / "tls.crt", state / "tls.key")
    sql = Gateway((address, sql_port), Handler)
    sql.tls, sql.password = tls, password.encode()
    threading.Thread(target=sql.serve_forever, daemon=True).start()
    threading.Thread(target=maintenance, daemon=True).start()
    web = make_server(
        address,
        int(os.environ.get("CLOUD_WEB_PORT", "9443")),
        app,
        threaded=True,
        ssl_context=tls,
    )
    web.serve_forever()
