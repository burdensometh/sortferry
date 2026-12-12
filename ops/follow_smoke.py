"""Exercise a consumer that follows a new generation after confirming progress.

A late key inside the confirmed interval and a tail key after it arrive in the
same new batch. The main stream must stay ordered without repeating delivered
records and without losing remaining old records or the new tail; the late
record must be retrievable on its own. Progress is then confirmed again, the
route is changed, and the same boundary must still govern the stream.
"""

import argparse
import json
import os
import secrets
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path


def mark_of(record):
    return {"key": record["key"], "leaf": record["origin"]["leaf"],
            "offset": record["origin"]["offset"]}


def confirm(driver, name, consumer, boundary, base):
    return driver.http("PUT", f"{driver.url(name,'consumers')}/{consumer}",
                       {"boundary": boundary, "base_generation": base})


def keys(rows):
    return [entry["key"] for entry in rows]


def follow(driver, name, consumer, limit=50):
    return driver.http("POST", driver.url(name, "follow"), {"consumer": consumer, "limit": limit})


def follow_next(driver, name, token, limit=50):
    return driver.http("GET", driver.url(name, "follow") + f"?cursor={token}&limit={limit}")


def late(driver, name, consumer, limit=50):
    return driver.http("POST", driver.url(name, "late"), {"consumer": consumer, "limit": limit})


def late_next(driver, name, token, limit=50):
    return driver.http("GET", driver.url(name, "late") + f"?cursor={token}&limit={limit}")


def drain(start, step):
    page = start()
    rows = list(page["records"])
    while page.get("next"):
        page = step(page["next"])
        rows.extend(page["records"])
    return rows


def exercise():
    from driver import activate, build, first, http, lane, next_page, row, submit, url
    import driver

    name = "follow-" + secrets.token_hex(5)
    lane(name, 2)
    submit(name, "writer-a", [row("g"), row("a"), row("c")])
    submit(name, "writer-b", [row("d"), row("b")])
    old = build(name, owner="legacy-worker")
    delivered = drain(lambda: first(name, limit=50),
                      lambda token: next_page(name, token, 50))
    assert keys(delivered) == ["a", "b", "c", "d", "g"], delivered

    # The exporter has consumed through the fourth record ("d") and confirms.
    boundary = mark_of(delivered[3])
    confirmed = confirm(driver, name, "exp1", boundary, old["id"])
    assert confirmed["created"] and confirmed["consumer"]["boundary"] == boundary, confirmed

    # A route change and a new batch carrying late keys inside the delivered
    # interval ("bb", "cc") and tail keys after everything delivered ("h1",
    # "h2"), all in one batch.
    http("PUT", url(name, "route"), {"route": "segmented"})
    submit(name, "writer-c", [row("bb"), row("cc"), row("h1"), row("h2")], request="batch-2")
    new = build(name, owner="segmented-worker")
    assert new["route"] == "segmented" and new["parent"] == old["id"], new

    # The main stream is ordered, omits the delivered prefix, keeps the
    # remaining old record ("g") and the new tail keys, and never returns a late
    # key.
    main = drain(lambda: follow(driver, name, "exp1", 1),
                 lambda token: follow_next(driver, name, token, 1))
    assert keys(main) == ["g", "h1", "h2"], main
    assert keys(main) == sorted(keys(main)), main

    # The late records are retrievable separately, in order and fully.
    separate = drain(lambda: late(driver, name, "exp1", 1),
                     lambda token: late_next(driver, name, token, 1))
    assert keys(separate) == ["bb", "cc"], separate

    # A second consumer confirms by key alone (no leaf/offset), proving a client
    # that only tracks the last delivered key can still follow and get late.
    by_key = driver.http("PUT", f"{driver.url(name,'consumers')}/exp2",
                         {"boundary_key": "d", "base_generation": old["id"]})
    assert by_key["consumer"]["boundary"]["key"] == "d", by_key
    key_main = drain(lambda: follow(driver, name, "exp2", 2),
                     lambda token: follow_next(driver, name, token, 2))
    assert keys(key_main) == ["g", "h1", "h2"], key_main
    key_late = drain(lambda: late(driver, name, "exp2", 1),
                     lambda token: late_next(driver, name, token, 1))
    assert keys(key_late) == ["bb", "cc"], key_late

    print(json.dumps({
        "marker": "SORTFERRY_FOLLOW_SMOKE",
        "lane": name,
        "legacy_generation": old["id"],
        "segmented_generation": new["id"],
        "boundary": boundary,
        "main": keys(main),
        "late": keys(separate),
    }, sort_keys=True), flush=True)
    return name, boundary, old["id"]


def resume(name, boundary, base):
    """Check that the same boundary still governs after a real restart."""
    from driver import http, url
    import driver

    repeat = confirm(driver, name, "exp1", boundary, base)
    assert not repeat["created"] and repeat["consumer"]["boundary"] == boundary, repeat
    # A later confirmation with a different boundary and base is still ignored.
    moved = confirm(driver, name, "exp1", {"key": "h2", "leaf": 99, "offset": 0}, base)
    assert moved["consumer"]["boundary"] == boundary, moved
    http("PUT", url(name, "route"), {"route": "legacy"})

    again = drain(lambda: follow(driver, name, "exp1", 50),
                  lambda token: follow_next(driver, name, token, 50))
    assert keys(again) == ["g", "h1", "h2"], again
    still_late = drain(lambda: late(driver, name, "exp1", 50),
                      lambda token: late_next(driver, name, token, 50))
    assert keys(still_late) == ["bb", "cc"], still_late
    print(json.dumps({
        "marker": "SORTFERRY_FOLLOW_RESUME",
        "lane": name,
        "main": keys(again),
        "late": keys(still_late),
    }, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="use an existing sortferry executable")
    args = parser.parse_args()
    if not os.environ.get("SORTFERRY_DSN"):
        parser.error("set SORTFERRY_DSN to the assigned isolated PostgreSQL database")
    source = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(source / "ops"))
    from model_smoke import await_ready, build_binary, service

    with tempfile.TemporaryDirectory(prefix="sortferry-follow-") as temp, ExitStack() as running:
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
        address = free_address()
        control = start_control(running, binary, control_log, address)
        facts = exercise()

        # Restart the control process on the same address against the same
        # database and object store, then confirm the boundary still governs.
        stop_control(control)
        resume_control = start_control(running, binary, root / "control-restart.log", address)
        assert resume_control.poll() is None
        resume(*facts)


def free_address():
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return "%s:%d" % probe.getsockname()


def start_control(running, binary, logfile, address):
    from model_smoke import await_ready, service

    control = running.enter_context(service(binary, [
        "serve", "--addr", address, "--chunk", "4",
    ], logfile))
    os.environ["SORTFERRY_URL"] = await_ready(control, logfile)
    return control


def stop_control(control):
    if control.poll() is None:
        control.terminate()
        try:
            control.wait(timeout=8)
        except Exception:
            control.kill()


if __name__ == "__main__":
    main()
