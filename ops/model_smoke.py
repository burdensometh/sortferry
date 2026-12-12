"""Run a real route change as a regular user with a supplied PostgreSQL database."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen


def build_binary(path, source):
    env = os.environ.copy()
    env.update(CGO_ENABLED="0", GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off")
    env.setdefault("GOCACHE", str(path.parent / "go-build"))
    subprocess.run(
        ["go", "build", "-mod=readonly", "-trimpath", "-o", str(path), "./cmd/sortferry"],
        check=True,
        cwd=source,
        env=env,
        timeout=300,
    )


@contextmanager
def service(binary, arguments, logfile):
    with logfile.open("wb") as log:
        process = subprocess.Popen([str(binary), *arguments], stdout=log, stderr=log)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def await_ready(process, log):
    deadline = time.monotonic() + 25
    address = None
    while time.monotonic() < deadline:
        status = process.poll()
        if status is not None:
            raise RuntimeError(f"{log.name} process exited with status {status}: {log_tail(log)}")
        if address is None:
            for line in log.read_text(encoding="utf-8").splitlines():
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if record.get("msg") == "listening":
                    address = "http://" + record["address"]
                    break
        if address is not None:
            try:
                with urlopen(address + "/ready", timeout=1) as response:
                    if response.status in (200, 204):
                        return address
            except (URLError, TimeoutError):
                pass
        time.sleep(0.08)
    raise TimeoutError(f"{log.name} did not become ready: {log_tail(log)}")


def log_tail(log):
    tail = log.read_text(encoding="utf-8", errors="replace")[-1200:].strip()
    return tail.replace(os.environ["SORTFERRY_DSN"], "<assigned database>")


def require(condition, details):
    if not condition:
        raise RuntimeError(f"business check failed: {details}")


def equal_key_order():
    """Equal keys follow batch seal order on both routes; pinned tickets keep the old order."""
    from driver import activate, all_rows, audit, build, first, http, lane, next_page, route, row
    from driver import submit, url

    name = "ties-" + secrets.token_hex(6)
    lane(name, 2)
    batches = {
        "writer-a": [row("k", "a1"), row("k", "a2"), row("m", "a3")],
        "writer-b": [row("k", "b1"), row("z", "b2")],
        "writer-c": [row("k", "c1")],
        "writer-d": [row("k", "d1")],
    }
    sealed = {worker: submit(name, worker, rows) for worker, rows in batches.items()}
    old = build(name, owner="legacy-worker")
    old_keys = [r["payload"] for r in all_rows(name, generation=old["id"], limit=2) if r["key"] == "k"]
    require(old_keys == ["a1", "a2", "b1", "c1", "d1"], old_keys)
    # Equal keys span pages; the pinned ticket must finish the original order.
    pinned = first(name, limit=3)
    require([r["payload"] for r in pinned["records"]] == ["a1", "a2", "b1"], pinned["records"])
    # Another batch with the same key arrives after the legacy build.
    late = submit(name, "writer-e", [row("k", "e1")])
    route(name, "segmented")
    prepared = build(name, owner="segmented-worker", publish=False)
    require(late["id"] in prepared["leaves"], prepared["leaves"])
    common = [sealed[worker]["id"] for worker in ("writer-a", "writer-b", "writer-c", "writer-d")]
    # Pre-go-live: the ready candidate must not reorder common members.
    pre = http("GET", url(name, "member-order") + f"?build={prepared['id']}")
    require(pre["matching"] and pre["members"] == 7 and pre["common_leaves"] == common, pre)
    new = activate(prepared["id"])
    new_keys = [r["payload"] for r in all_rows(name, generation=new["id"], limit=2) if r["key"] == "k"]
    require(new_keys == ["a1", "a2", "b1", "c1", "d1", "e1"], new_keys)
    post = http("GET", url(name, "member-order") + f"?left={old['id']}&right={new['id']}")
    require(post["matching"] and post["differing_groups"] == 0, post)
    tail = next_page(name, pinned["next"], limit=10)
    require(tail["generation"] == old["id"], tail)
    require([r["payload"] for r in tail["records"]] == ["c1", "d1", "a3", "b2"], tail["records"])
    report = audit(name, new["id"])
    require(report["healthy"], report)
    return {"lane": name, "legacy_generation": old["id"], "segmented_generation": new["id"],
            "pre_publish_matching": pre["matching"], "post_publish_matching": post["matching"],
            "common_members": pre["members"], "pinned_tail": [r["payload"] for r in tail["records"]]}


def exercise():
    from driver import activate, all_rows, audit, build, first, http, lane, next_page, route, row
    from driver import submit, url

    name = "model-" + secrets.token_hex(6)
    lane(name, 2)
    a = submit(name, "writer-a", [row("e"), row("a"), row("c")])
    b = submit(name, "writer-b", [row("d"), row("b")])
    old = build(name, owner="legacy-worker")
    pinned = first(name, limit=2)
    require(old["route"] == "legacy" and keys(pinned["records"]) == ["a", "b"], (old, pinned))
    old_tail = next_page(name, pinned["next"], limit=3)
    require(keys(old_tail["records"]) == ["c", "d", "e"], old_tail)
    require(pinned["generation"] == old["id"], pinned)

    boundary = pinned["records"][-1]["key"]
    requested = route(name, "segmented")
    require(requested["route"] == "legacy" and requested["desired"] == "segmented", requested)
    new_key = boundary + "b"
    late = submit(name, "writer-c", [row(new_key)])
    prepared = build(name, owner="segmented-worker", publish=False)
    stage_names = [stage["name"] for stage in prepared["stages"]]
    head = http("GET", url(name, "current"))
    require(head["id"] == old["id"] and "segmented-join" in stage_names, (head, stage_names))
    require(set(prepared["leaves"]) == {a["id"], b["id"], late["id"]}, prepared["leaves"])

    new = activate(prepared["id"])
    require(new["parent"] == old["id"] and new["route"] == "segmented", new)
    current_rows = keys(all_rows(name, generation=new["id"], limit=2))
    require(current_rows == ["a", "b", new_key, "c", "d", "e"], current_rows)
    queried = keys(all_rows(name, generation=new["id"], low=new_key, high="e", limit=1))
    require(queried == [new_key, "c", "d"], queried)
    pinned_after = next_page(name, pinned["next"], limit=3)
    require(pinned_after["generation"] == old["id"] and pinned_after["records"] == old_tail["records"],
            pinned_after)
    report = audit(name, new["id"])
    require(report["healthy"] and report["checked_rows"] == 6, report)
    ties = equal_key_order()
    print(json.dumps({
        "marker": "SORTFERRY_MODEL_SMOKE",
        "uid": os.getuid(),
        "lane": name,
        "legacy_generation": old["id"],
        "segmented_generation": new["id"],
        "segmented_build": prepared["id"],
        "observed_boundary": boundary,
        "new_record": new_key,
        "queried_keys": queried,
        "pinned_generation": pinned_after["generation"],
        "pinned_keys": keys(pinned_after["records"]),
        "checked_rows": report["checked_rows"],
        "page_object": new["pages"][0]["id"],
        "equal_key_order": ties,
    }, sort_keys=True), flush=True)


def keys(rows):
    return [entry["key"] for entry in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="use an existing sortferry executable")
    args = parser.parse_args()
    if not os.environ.get("SORTFERRY_DSN"):
        parser.error("set SORTFERRY_DSN to the assigned isolated PostgreSQL database")
    source = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="sortferry-model-") as temp, ExitStack() as running:
        root = Path(temp)
        binary = args.binary.resolve(strict=True) if args.binary else root / "sortferry"
        if not args.binary:
            build_binary(binary, source)

        os.environ["SORTFERRY_BINARY"] = str(binary)
        os.environ["SORTFERRY_SCRATCH"] = str(root / "scratch")
        os.environ["SORTFERRY_CURSOR_KEY"] = secrets.token_hex(24)
        objects_log = root / "objects.log"
        objects = running.enter_context(service(binary, [
            "objects", "--addr", "127.0.0.1:0", "--root", str(root / "blobs"),
        ], objects_log))
        os.environ["SORTFERRY_OBJECTS"] = await_ready(objects, objects_log)

        control_log = root / "control.log"
        control = running.enter_context(service(binary, [
            "serve", "--addr", "127.0.0.1:0", "--chunk", "4",
        ], control_log))
        os.environ["SORTFERRY_URL"] = await_ready(control, control_log)
        exercise()


if __name__ == "__main__":
    main()
