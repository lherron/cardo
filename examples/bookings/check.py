#!/usr/bin/env python3
"""Run the bookings example from end to end, with no model, and check every result.

    python3 examples/bookings/check.py [path to the cardo binary]

It serves the kernel under a temporary root, which it deletes when it is done.
"""
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
CARDO = sys.argv[1] if len(sys.argv) > 1 else "cardo"


def main():
    with tempfile.TemporaryDirectory(prefix="bookings-") as root:
        kernel = serve(root)
        try:
            scenario(root)
            say("the bookings survive a restart")
            cardo(root, "bookings", "stop")
            kernel.wait(timeout=20)
            kernel = serve(root)
            expect(rows(root, "design-review-thu")[0]["payload"]["room"], "willow")
        finally:
            kernel.terminate()
            kernel.wait(timeout=20)
    print("ok")


def scenario(root):
    say("seed six rooms and nine bookings, as one commit")
    done = cardo(root, "bookings", "batch", str(HERE / "seed.jsonl"), "--fence", fence(root))
    expect(len(done["receipt"]["created"]), 15)

    say("a room that is taken is refused, and the fix names the call to make")
    move = {"booking": "design-review-thu", "room": "oak", "people": 12}
    refused = op(root, "bookings.move", move, fence(root))
    expect(refused["error"]["code"], "room_taken")
    fix = refused["error"]["details"]["violations"][0]["fix"]
    expect(fix.startswith("call bookings.find_room {"), True)

    say("following the fix finds a room, and the move commits")
    slot, _ = json.JSONDecoder().raw_decode(fix[fix.index("{"):])
    free = op(root, "bookings.find_room", slot)["result"]["rooms"]
    expect([room["id"] for room in free], ["willow"])
    moved = op(root, "bookings.move", {**move, "room": free[0]["id"]}, fence(root))
    expect(moved["result"]["room"], "willow")

    say("the rule holds for a plain edit too, not only for the module's operations")
    refused = cardo(root, "bookings", "patch", "all-hands", "--set", "start=14:30", "--fence", fence(root))
    expect(refused["error"]["code"], "room_taken")

    say("two clients race for one room: exactly one commits")
    seen = fence(root)
    wanted = [{"title": title, "room": "oak", "date": "2027-03-05", "start": "09:00", "end": "10:00", "people": 10}
              for title in ("Supplier workshop", "New-starter training")]
    racing = [start(root, "bookings", "op", "bookings.book", json.dumps(args), "--fence", seen) for args in wanted]
    answers = [answer(process) for process in racing]
    expect(sum("receipt" in a for a in answers), 1)
    loser = next(i for i, a in enumerate(answers) if "error" in a)
    # The kernel checks the fence when a call starts and the rules when it commits.
    # A loser that started before the winner committed is stopped by the rule.
    expect(answers[loser]["error"]["code"] in ("stale_revision", "room_taken"), True)

    say("the old fence is refused, a new one shows the room is gone, and the next hour is free")
    expect(op(root, "bookings.book", wanted[loser], seen)["error"]["code"], "stale_revision")
    expect(op(root, "bookings.book", wanted[loser], fence(root))["error"]["code"], "room_taken")
    later = {**wanted[loser], "start": "10:00", "end": "11:00"}
    expect("receipt" in op(root, "bookings.book", later, fence(root)), True)

    say("load catering into the running kernel, and use it")
    expect("catering" in card(root), False)
    cardo(root, "bookings", "load", str(HERE / "modules/catering"))
    expect("catering.order_food" in card(root), True)
    lunch = {"booking": "design-review-thu", "menu": "lunch", "vegetarian": 3}
    expect(op(root, "catering.order_food", lunch, fence(root))["result"]["portions"], 12)

    say("cancelling the booking removes its lunch, and one undo brings both back")
    op(root, "bookings.cancel_booking", {"booking": "design-review-thu"}, fence(root))
    expect(len(rows(root, "catering.order", by="type")), 0)
    cardo(root, "bookings", "undo", "--fence", fence(root))
    expect(len(rows(root, "catering.order", by="type")), 1)


def serve(root):
    say("serve the bookings module")
    kernel = subprocess.Popen([CARDO, "--root", root, "serve", str(HERE / "modules/bookings")],
                              stdout=subprocess.PIPE, text=True)
    ready = kernel.stdout.readline()
    if not ready:
        sys.exit("the kernel did not start")
    expect(json.loads(ready)["status"], "serving")
    return kernel


def start(root, *words):
    return subprocess.Popen([CARDO, "--root", root, *words], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True)


def answer(process):
    out, err = process.communicate(timeout=30)
    try:
        return json.loads(out)
    except ValueError:
        sys.exit(f"{process.args} answered no JSON:\n{out}{err}")


def cardo(root, *words):
    return answer(start(root, *words))


def op(root, name, args, fence=None):
    return cardo(root, "bookings", "op", name, json.dumps(args), *(["--fence", fence] if fence else []))


def fence(root):
    return cardo(root, "bookings", "query")["fence"]


def rows(root, value, by="id"):
    return [row for row in cardo(root, "bookings", "query")["rows"] if row[by] == value]


def card(root):
    return cardo(root, "bookings", "card")["card"]["text"]


def say(step):
    print(f"{time.monotonic() - BEGAN:5.1f}s  {step}", flush=True)


def expect(got, want):
    if got != want:
        raise SystemExit(f"FAILED: expected {want!r}, got {got!r}")


BEGAN = time.monotonic()
if __name__ == "__main__":
    main()
