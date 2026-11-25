import json
import os
import shutil
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = os.environ.get("SORTFERRY_URL", "http://127.0.0.1:8090")
OBJECTS = os.environ.get("SORTFERRY_OBJECTS", "http://127.0.0.1:8091")
BINARY = os.environ.get("SORTFERRY_BINARY", shutil.which("sortferry") or "./bin/sortferry")


def http(method, path, value=None, expected=None, base=API):
    headers = {}
    body = None
    if value is not None:
        body = json.dumps(value, ensure_ascii=False).encode()
        headers["Content-Type"] = "application/json"
    request = Request(base + path, data=body, headers=headers, method=method)
    try:
        with urlopen(request, timeout=30) as response:
            status = response.status
            raw = response.read()
    except HTTPError as exc:
        status = exc.code
        raw = exc.read()
    if expected is None:
        assert 200 <= status < 300, (method, path, status, raw)
    else:
        assert status == expected, (method, path, status, raw)
    if not raw:
        return None
    if base == API:
        return json.loads(raw)
    return raw


def eventually(operation, timeout=35):
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = operation()
            if value:
                return value
        except (AssertionError, URLError):
            if time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise TimeoutError("condition did not become true")
        time.sleep(0.06)


def command(*args, code=0, content=None):
    completed = subprocess.run(
        [BINARY, *map(str, args)], text=True, input=content, capture_output=True, timeout=90
    )
    assert completed.returncode == code, (
        args,
        completed.returncode,
        completed.stdout,
        completed.stderr,
    )
    if not completed.stdout:
        return None
    return json.loads(completed.stdout)


def lane(name, page_rows=2):
    return http("POST", "/v1/lanes", {"name": name, "page_rows": page_rows})


def url(name, action=""):
    return f"/v1/lanes/{name}" + (f"/{action}" if action else "")


def row(key, payload=None, quantity=1):
    return {"key": key, "payload": key if payload is None else payload, "quantity": quantity}


def submit(name, worker, rows, request="first", **extras):
    return http(
        "POST",
        url(name, "leaves"),
        {"worker": worker, "request": request, "records": rows, **extras},
    )


def route(name, value):
    return http("PUT", url(name, "route"), {"route": value})


def queue(name):
    return http("POST", url(name, "builds"))


def build_result(build):
    return http("GET", f"/v1/builds/{build}")


def activate(build):
    return http("POST", f"/v1/builds/{build}/publish")


def build(name, owner="client", publish=True):
    job = queue(name)
    ready = command("worker", "--build", job["id"], "--owner", owner)
    assert ready["phase"] == "ready" and ready["id"] == job["id"], ready
    return activate(job["id"]) if publish else ready


def first(name, **query):
    return http("POST", url(name, "pages"), query)


def next_page(name, token, limit=50, expected=None):
    return http("GET", url(name, "pages") + "?" + urlencode({"cursor": token, "limit": limit}),
                expected=expected)


def all_rows(name, **query):
    page = first(name, **query)
    rows = list(page["records"])
    while page.get("next"):
        lately = next_page(name, page["next"], query.get("limit", 50))
        assert page["generation"] == lately["generation"]
        page = lately
        rows.extend(page["records"])
    return rows


def audit(name, generation=0):
    suffix = "" if generation == 0 else f"?generation={generation}"
    return http("GET", url(name, "audit") + suffix)
