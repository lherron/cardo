# Agents using the bookings kernel

This is a recording of four fresh agents working on one kernel, which had been served and seeded as in the [README](README.md). Each was Claude Sonnet 5.6 (`claude-sonnet-5-6`) in Claude Code 2.1.354, with a shell and no other tools. Each got this sentence and one goal, and nothing else: no source, and no documentation beyond what `cardo` itself prints.

> The `cardo` command talks to a running kernel mounted as `bookings`.

Commands and output are as recorded. `…` marks text cut from a line, and `[…]` marks lines, commands or messages left out. Most cuts are repeated JSON, and fences are always cut to `f1.…`. Commands that Claude Code's own permission rules blocked, such as shell loops, are left out too. The card is shown with its line breaks decoded.

## 1. One agent, one goal

> Move Thursday's design review to a room that fits 12 people.

It starts with the command's own help, which says how a call is written and where to look next.

```console
$ …cardo --help 2>&1 | head -60
[…]
call     cardo <mount> op NAME 'ARGS-JSON' --fence TOKEN calls any operation; a read needs no --fence. cardo <mount> describe NAME prints the exact command.
[…]
learn    <mount> card: each module and its operations; card MODULE: one module; describe NAME: one in full, with examples; help TOPIC: a guide.
[…]
fences   every read prints a fence and a write presents it (--fence TOKEN); a stale one is refused and nothing changes: read again.
[…]

$ cardo bookings card
owner bookings · protocol 3.12 · generation 1 · graphs: bookings
call       cardo bookings op bookings.find_room '{"date":"2027-03-04","end":"15:00","people":8,"start":"14:00"}'
           cardo bookings op bookings.book '{"date":"2027-03-05","end":"11:00","people":5,"room":"oak","start":"10:00","title":"Budget review"}' --fence TOKEN
           TOKEN is the "fence" of your last read, such as cardo bookings query
module bookings 0.1.0
types      bookings.booking(date, end, people, room, start, title) generic  One room, held for one meeting on one day.
           bookings.room(floor, name, seats) generic  A meeting room.
operations bookings.book(date, end, people, room, start, title) write, 1 example  Book a room for a meeting.
           bookings.cancel_booking(booking) write, 1 example  Cancel a booking and free its room.
           bookings.find_room(date, end, start, people?) read, 1 example  List the rooms that are free for a whole time slot and seat enough people, smallest first.
           bookings.move(booking, date?, end?, people?, room?, start?) write, 1 example  Change a booking's room, time or head count. What you leave out stays as it is.
```

It reads everything, and describes the two operations it needs.

```console
$ cardo bookings query; cardo bookings describe bookings.move; cardo bookings describe bookings.find_room
…{"domain":{},"id":"design-review-thu","links":{},"payload":{"date":"2027-03-04","end":"15:00","people":7,"room":"elm","start":"14:00","title":"Design review"},"revision":1,"type":"bookings.booking"}…
{"call":"cardo bookings op bookings.move '{\"booking\":\"design-review-thu\",\"room\":\"oak\"}' --fence TOKEN",…"description":"Change a booking's room, time or head count. What you leave out stays as it is.","effect":"write",…
[…]
```

Oak in that example would fit 12, but it is taken. The agent asks before it writes:

```console
$ cardo bookings op bookings.find_room '{"date":"2027-03-04","start":"14:00","end":"15:00","people":12}'
{"fence":"f1.…","result":{"rooms":[{"floor":3,"id":"willow","name":"Willow","seats":20}]}}

$ cardo bookings op bookings.move '{"booking":"design-review-thu","room":"willow"}' --fence f1.…; cardo bookings query
{"fence":"f1.…","receipt":{…"kind":"commit","operation":"bookings.move",…"revision_after":2,"revision_before":1,…"touched":["design-review-thu"],…},"result":{"booking":"design-review-thu","date":"2027-03-04","end":"15:00","people":7,"room":"willow","start":"14:00","title":"Design review"}}
[…]
```

> The design review is now in Willow and I've verified the change; I'm writing up the result.

That is where it stopped, after five commands and 10 seconds. The write-up never came.

## 2. Two agents at once

Two more agents start together on the same kernel. Only Willow is big enough for either goal.

> **Agent A:** Book three one-hour supplier workshops on Friday 5 March 2027, 15 people each, between 09:00 and 17:00.

> **Agent B:** Book three one-hour training sessions on Friday 5 March 2027, 18 people each, between 09:00 and 17:00.

Both learn the kernel as the first agent did. Both read the graph at revision 2, when Willow is free all day, and both choose 09:00, 11:00 and 14:00.

**Agent A** writes first:

```console
$ cardo bookings op bookings.book '{"date":"2027-03-05","start":"09:00","end":"10:00","people":15,"room":"willow","title":"Supplier workshop 1"}' --fence f1.…
{"fence":"f1.…","receipt":{…"created":["booking-60b3447773df"],…"revision_after":3,"revision_before":2,…
```

**Agent B** still holds its fence for revision 2:

```console
$ cardo bookings op bookings.book '{"date":"2027-03-05","start":"09:00","end":"10:00","people":18,"room":"willow","title":"Training session 1"}' --fence f1.…
stale_revision: target.fence.revision: Graph "bookings": the fence names revision 2; the graph is at 3. -- fix: present revision 3 from a fresh read of the graph
[…]
```

> The booking was refused and nothing changed. Something else wrote to the bookings after my read, so I'll read them again before booking.

It reads revision 4, sees the two workshops booked so far, and tries 10:00. Agent A is still writing, and is quicker again:

```console
$ cardo bookings op bookings.book '{"date":"2027-03-05","start":"10:00","end":"11:00","people":18,"room":"willow","title":"Training session 1"}' --fence f1.…
stale_revision: target.fence.revision: Graph "bookings": the fence names revision 4; the graph is at 5. -- fix: present revision 5 from a fresh read of the graph
[…]
```

> The bookings changed again between my read and my write. I'll read and book in one step, choosing each slot from the latest data and retrying only when a write is refused as out of date.

It writes that loop itself. This is the middle of it:

```console
$ python3 -I - <<'EOF'
[…]
    s, e = free[0]
    args = dict(date="2027-03-05", start=s, end=e, people=18, room="willow", title="Training session %d" % n)
    p = run("op", "bookings.book", json.dumps(args), "--fence", d["fence"])
    print(s, e, p.returncode, p.stdout.strip(), p.stderr.strip()[:300])
    if p.returncode == 0:
        n += 1
    elif "stale_revision" not in p.stdout + p.stderr:
        break
[…]
--- willow on 2027-03-05
10:00 11:00 18 Training session 1 booking-22419f90c00c
14:00 15:00 15 Supplier workshop 3 booking-40600067211b
13:00 14:00 18 Training session 3 booking-464f79d98b4b
09:00 10:00 15 Supplier workshop 1 booking-60b3447773df
12:00 13:00 18 Training session 2 booking-c6f760ee0192
11:00 12:00 15 Supplier workshop 2 booking-c7f254c9a271
```

Six bookings, one room, no overlap. Neither agent was told about the other, but B worked it out:

> Someone else was booking Willow for that day while I worked. They added "Supplier workshop" 1, 2 and 3 (15 people each) at 09:00, 11:00 and 14:00. I didn't change them, and none of them overlaps your sessions.

## 3. A module the agent has never seen

Now the catering module is loaded into the running kernel:

```console
$ cardo bookings load modules/catering
{"graphs":[],"loaded":"catering","operations":["catering.order_food"],…"types":["catering.order"]}
```

A fourth agent gets the same sentence as the others, and this goal:

> Order lunch for Thursday's design review. Three of them are vegetarian.

The kernel's card now has a second module, and that is all the agent has to go on:

```console
$ cardo bookings card
owner bookings · protocol 3.12 · generation 2 · graphs: bookings
[…]
module catering 0.1.0
types      catering.order(booking, menu, portions, vegetarian) generic  Food for one booking. Cancelling the booking removes its orders.
operations catering.order_food(booking, menu, vegetarian?) write, 1 example  Order food for a booking: one portion for each person coming.
[…]

$ cardo bookings describe catering.order_food; cardo bookings query --help; cardo bookings query
{"call":"cardo bookings op catering.order_food '{\"booking\":\"design-review-thu\",\"menu\":\"lunch\",\"vegetarian\":2}' --fence TOKEN","generation":2,…
[…]

$ cardo bookings op catering.order_food '{"booking":"design-review-thu","menu":"lunch","vegetarian":3}' --fence f1.… && cardo bookings query catering.order
{"fence":"f1.…","receipt":{…"created":["order-e3457a1ccb12"],…"operation":"catering.order_food",…"revision_after":9,"revision_before":8,…},"result":{"booking":"design-review-thu","menu":"lunch","order":"order-e3457a1ccb12","portions":7,"vegetarian":3}}
[…]
```

> I ordered lunch for the design review: **7 portions, 3 of them vegetarian**, one for each person on the booking. The order (`order-e3457a1ccb12`) shows up when I read it back.

> The meeting starts at 14:00, and the order has no delivery-time field. If lunch needs to arrive at a particular time, you may need to tell catering separately.

It took four commands and 9 seconds.

## How this was recorded

The whole sequence was run three times, each on its own kernel, and this is the third run. In all three, agent B met `stale_revision` twice and then booked all three sessions.

We had recorded the same goals once before, on a cardo whose card did not show how to write a call. Those twelve agents had 43 commands refused as malformed, nearly all of them asking for `--help` or guessing at that form. So the card and `--help` were changed to show it, and the twelve agents in these three runs sent none.

[`check.py`](check.py) runs the same kinds of step without a model.
