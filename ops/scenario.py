import argparse
import concurrent.futures
import os
import shutil
import tempfile

from driver import OBJECTS, activate, all_rows, audit, build, build_result, command, eventually, first
from driver import http, lane, next_page, queue, route, row, submit, url


NAME = "public-scenario"


def restricted():
    assert os.getuid() == 1000, os.getuid()
    assert shutil.which("docker") is None
    assert not os.path.exists("/var/run/docker.sock")
    print("SORTFERRY_UNPRIVILEGED uid=1000 docker=absent", flush=True)


def first_round():
    lane(NAME, 2)
    fixture = {
        "writer-a": [row("g"), row("a"), row("c")],
        "writer-b": [row("d"), row("b")],
        "writer-c": [row("h"), row("f")],
        "writer-d": [row("e")],
        "writer-e": [row("i")],
    }
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as workers:
        calls = [workers.submit(submit, NAME, name, records) for name, records in fixture.items()]
        sealed = [call.result() for call in calls]
    assert len({leaf["id"] for leaf in sealed}) == len(fixture)
    repeated = submit(NAME, "writer-a", fixture["writer-a"])
    assert repeated["replay"] and repeated["id"] == sealed[0]["id"], repeated
    old = build(NAME)
    assert old["route"] == "legacy" and len(old["pages"]) == 5, old
    assert any(stage["name"].startswith("legacy-level-")
               for stage in build_result(old["build"])["stages"])
    page = first(NAME, limit=2)
    assert [r["key"] for r in page["records"]] == ["a","b"], page
    late = submit(NAME, "writer-a", [row("bb")], request="late")
    route(NAME, "segmented")
    waiting = queue(NAME)
    assert waiting["parent"] == old["id"] and late["id"] in waiting["leaves"], waiting
    estimate = http("GET", f"/v1/builds/{waiting['id']}/plan")
    assert estimate["expected"]["page_count"] == 5 and estimate["next"]
    new_build = command("worker", "--build", waiting["id"], "--owner", "other")
    assert any(s["name"] == "segmented-join" for s in new_build["stages"]), new_build
    estimate = http("GET", f"/v1/builds/{waiting['id']}/plan")
    assert not estimate["disagreements"] and estimate["observed_pages"] == 5, estimate
    assert http("GET",url(NAME,"current"))["id"] == old["id"]
    new = activate(waiting["id"])
    assert new["route"] == "segmented" and new["parent"] == old["id"]
    old_page = next_page(NAME,page["next"],2)
    assert [r["key"] for r in old_page["records"]] == ["c","d"], old_page
    after = all_rows(NAME)
    assert [r["key"] for r in after] == ["a","b","bb","c","d","e","f","g","h","i"], after
    result = audit(NAME)
    assert result["healthy"] and result["checked_rows"] == 10, result
    catalog = command("catalog","--lane",NAME,"--action","diff","--parent",old["id"])
    assert catalog["route_changed"] and catalog["added"] == [late["id"]], catalog
    page_object = new["pages"][0]["id"]
    physical = command("inspect","--id",page_object,"--limit",1)
    assert physical["id"] == page_object and physical["example"][0]["key"] == "a"
    timeline = http("GET",url(NAME,"timeline")+"?kind=generation-published&limit=1")
    assert timeline["items"][0]["id"] == new["id"] and timeline["next"]
    with tempfile.TemporaryDirectory() as root:
        file = os.path.join(root,"published.tar")
        archive = command("archive","--action","save","--lane",NAME,"--file",file)
        assert archive == command("archive","--action","verify","--file",file)
        assert archive["generation"] == new["id"] and archive["leaves"] == 6, archive
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as workers:
        independent_a = workers.submit(build, "public-a", "executor-a")
        independent_b = workers.submit(build, "public-b", "executor-b")
        assert independent_a.result()["expected_rows"] == 1
        assert independent_b.result()["expected_rows"] == 1
    print(f"SORTFERRY_BASELINE legacy={old['id']} segmented={new['id']} "
          f"rows={result['checked_rows']} object={page_object}", flush=True)


def reopen():
    active = http("GET",url(NAME,"current"))
    assert active["route"] == "segmented", active
    assert audit(NAME)["checked_rows"] == 10
    assert [row["key"] for row in all_rows(NAME,low="bb",high="g",limit=2)] == ["bb","c","d","e","f"]
    again = activate(active["build"])
    assert active == again
    preview = http("POST","/v1/collect",{"min_age_seconds":0,"apply":False})
    assert preview["scanned"] > 0 and not preview["missing"], preview
    print(f"SORTFERRY_REOPEN generation={active['id']} live={preview['referenced']}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--resume",action="store_true")
    args = parser.parse_args()
    restricted()
    eventually(lambda: http("GET","/ready"))
    eventually(lambda: http("GET","/ready",base=OBJECTS,expected=204) is None)
    if args.resume:
        reopen()
    else:
        for name in ("public-a","public-b"):
            lane(name)
            submit(name,"worker",[row(name)])
        first_round()


if __name__ == "__main__":
    main()
