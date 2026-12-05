"""Run from a client on the tailnet. Leaves a single emulated pool host available."""

import base64
import json
import os
import ssl
import subprocess
import urllib.error
import urllib.request
import uuid
from pathlib import Path

cert = Path(os.environ["CLOUD_CERT"]).resolve()
base = os.environ["CLOUD_URL"].rstrip("/")
password = Path(os.environ["CLOUD_PASSWORD_FILE"]).read_text().strip()
tls = ssl.create_default_context(cafile=str(cert))


def api(method, path, data=None):
    auth = base64.b64encode(("cloud:" + password).encode()).decode()
    req = urllib.request.Request(
        base + "/api/" + path,
        method=method,
        headers={"Authorization": "Basic " + auth, "Content-Type": "application/json"},
        data=json.dumps(data).encode() if data is not None else None,
    )
    try:
        with urllib.request.urlopen(req, context=tls, timeout=90) as r:
            return json.load(r)
    except urllib.error.HTTPError as err:
        raise RuntimeError(err.read().decode()[:600]) from err


def sql(branch, commands, fail=False):
    args = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"]
    env = dict(
        os.environ,
        PGHOST=state["sql_host"],
        PGPORT=str(state["sql_port"]),
        PGUSER="cloud",
        PGDATABASE=branch,
        PGSSLMODE="verify-full",
        PGSSLROOTCERT=str(cert),
        PGPASSWORD=password,
    )
    for command in commands:
        args.extend(["-c", command])
    result = subprocess.run(
        args, env=env, text=True, capture_output=True, timeout=90, check=False
    )
    if (result.returncode != 0) != fail:
        raise RuntimeError(result.stderr or "unexpected SQL success")
    return result.stdout.strip()


if __name__ == "__main__":
    state = api("GET", "state")
    if not state["hosts"]:
        api("POST", "hosts", {})
    project = api("POST", "projects", {"name": "smoke-" + uuid.uuid4().hex[:8]})["id"]
    try:
        b = next(
            x["id"] for x in api("GET", "state")["branches"] if x["project"] == project
        )
        api("POST", f"branches/{b}/start", {})
        sql(
            b,
            [
                "create table checks (n int64)",
                "begin",
                "insert into checks values (7)",
                "commit",
            ],
        )
        point = next(x["head"] for x in api("GET", "state")["branches"] if x["id"] == b)
        api("POST", f"points/{point}/pin", {"name": "before-edit"})
        rows = api("GET", "state")["points"]
        timestamp = next(x["created"] for x in rows if x["id"] == point)
        assert api("POST", f"branches/{b}/resolve", {"at": timestamp})["id"] == point
        api("POST", f"points/{point}/snapshot", {})
        dev = api("POST", f"points/{point}/fork", {"name": "dev"})["id"]
        ro = api("POST", f"points/{point}/preview", {"name": "preview"})["id"]
        sql(dev, ["insert into checks values (8)"])
        sql(ro, ["delete from checks"], fail=True)
        assert sql(ro, ["select n from checks"]) == "7"
        assert sql(b, ["select n from checks"]) == "7"
        api("POST", f"branches/{dev}/stop", {})
        sql(dev, ["select n from checks"], fail=True)
        api("PATCH", f"projects/{project}", {"wal_limit": 0})
        api("POST", f"branches/{dev}/start", {})
        assert sql(dev, ["select n from checks order by n"]) == "7\n8"
        sql(b, ["insert into checks values (9)"])
        api("POST", f"branches/{b}/restore", {"point": point, "preserve_as": "archive"})
        assert sql(b, ["select n from checks"]) == "7"
        old = next(
            x
            for x in api("GET", "state")["branches"]
            if x["name"] == "archive" and x["project"] == project
        )
        api("POST", f"branches/{old['id']}/start", {})
        assert sql(old["route"], ["select n from checks order by n"]) == "7\n9"
        assert api("POST", f"sql/{b}", {"sql": "select n from checks"})["rows"] == [
            ["7"]
        ]
        print(
            "PASS: EC2 allocation, TLS SQL, COMMIT, pinned preview, independent fork, GC, cold restart"
        )
    finally:
        api("DELETE", f"projects/{project}", {})
