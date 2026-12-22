# Agents using the bookings kernel

This is a recording of four fresh agents working on one kernel, which had been served and seeded as in the [README](README.md). Each was Claude Sonnet 5.6 (`claude-sonnet-5-6`) in Claude Code 2.1.354, with a shell and no other tools. Each got this sentence and one goal, and nothing else: no source, and no documentation beyond what `cardo` itself prints.

> The `cardo` command talks to a running kernel mounted as `bookings`.

Commands and output are as recorded. `…` marks text cut from a line, and `[…]` marks lines, commands or messages left out. Most cuts are repeated JSON, and fences are always cut to `f1.…`. Commands that Claude Code's own permission rules blocked, such as shell loops, are left out too. The card is shown with its line breaks decoded.

## 1. One agent, one goal

> Move Thursday's design review to a room that fits 12 people.

It starts with the command's own help, which says where to look next.

```console
$ cardo --help 2>&1; …
[…]
learn    <mount> card: each module and its operations; card MODULE: one module; describe NAME: one in full, with examples; help TOPIC: a guide.
[…]
fences   every read prints a fence and a write presents it (--fence TOKEN); a stale one is refused and nothing changes: read again.
[…]

$ cardo bookings card 2>&1
owner bookings · protocol 3.12 · generation 1 · graphs: bookings
module bookings 0.1.0
types      bookings.booking(date, end, people, room, start, title) generic  One room, held for one meeting on one day.
           bookings.room(floor, name, seats) generic  A meeting room.
operations bookings.book(date, end, people, room, start, title) write, 1 example  Book a room for a meeting.
           bookings.cancel_booking(booking) write, 1 example  Cancel a booking and free its room.
           bookings.find_room(date, end, start, people?) read, 1 example  List the rooms that are free for a whole time slot and seat enough people, smallest first.
           bookings.move(booking, date?, end?, people?, room?, start?) write, 1 example  Change a booking's room, time or head count. What you leave out stays as it is.
```

It describes the two operations it needs, then reads the bookings and the rooms.

```console
$ cardo bookings describe bookings.move 2>&1; cardo bookings describe bookings.find_room 2>&1; …
{"generation":1,"operation":{"description":"Change a booking's room, time or head count. What you leave out stays as it is.","effect":"write","examples":[{"args":{"booking":"design-review-thu","room":"oak"}}],"fences_on":"graph",…
[…]

$ cardo bookings query bookings.booking 2>&1; cardo bookings query bookings.room 2>&1
…{"domain":{},"id":"design-review-thu","links":{},"payload":{"date":"2027-03-04","end":"15:00","people":7,"room":"elm","start":"14:00","title":"Design review"},"revision":1,"type":"bookings.booking"}…
[…]
```

Then it stumbles. It knows which operation to call but not how to write the call, and it guesses twice. The second refusal shows the form. All four agents in this recording lost a step or more here.

```console
$ cardo bookings op bookings.find_room --help 2>&1; cardo bookings op bookings.find_room date=2027-03-04 start=14:00 end=15:00 people=12 2>&1
cardo: op does not take --help. It takes --fence
[…]
cardo: op takes NAME [ARGS-JSON | -]
[…]

$ cardo bookings op bookings.find_room '{"date":"2027-03-04","start":"14:00","end":"15:00","people":12}' 2>&1
{"fence":"f1.…","result":{"rooms":[{"floor":3,"id":"willow","name":"Willow","seats":20}]}}
```

> Only Willow is free for that slot. It seats 20, and both 12-seat rooms are booked for part of the hour, so I'm moving the review to Willow.

```console
$ cardo bookings op bookings.move '{"booking":"design-review-thu","room":"willow"}' --fence f1.…
{"fence":"f1.…","receipt":{…"kind":"commit","operation":"bookings.move",…"revision_after":2,"revision_before":1,…"touched":["design-review-thu"],…},"result":{"booking":"design-review-thu","date":"2027-03-04","end":"15:00","people":7,"room":"willow","start":"14:00","title":"Design review"}}
[…]
```

> I moved the design review on **Thursday 4 March 2027, 14:00–15:00**, from Elm (8 seats) to **Willow** (floor 3, 20 seats). I read the bookings back and the change is there. […] **Head count:** the booking still says 7 people. If 12 are now attending, I can update it. […]

It took 15 seconds.

## 2. Two agents at once

Two more agents start together on the same kernel. Only Willow is big enough for either goal.

> **Agent A:** Book three one-hour supplier workshops on Friday 5 March 2027, 15 people each, between 09:00 and 17:00.

> **Agent B:** Book three one-hour training sessions on Friday 5 March 2027, 18 people each, between 09:00 and 17:00.

Both learn the kernel as the first agent did. Both read the graph at revision 2, when Willow is free all day.

**Agent B** finds `graph.batch` in the built-in operations, and sends its three bookings as one commit:

```console
$ cardo bookings op graph.batch '{"graph":"bookings","calls":[{"op":"bookings.book","args":{"title":"Training session 1","room":"willow","date":"2027-03-05","start":"09:00","end":"10:00","people":18}},…
{"fence":"f1.…","receipt":{…"created":["booking-0aef760623f8","booking-0e0b29cc04bf","booking-49a7d9a458b5"],…"kind":"commit","operation":"graph.batch",…"revision_after":3,"revision_before":2,…
```

**Agent A** is still holding its fence for revision 2. It asks for 09:30, which is no longer free:

```console
$ cardo bookings op bookings.book '{"title":"Supplier workshop 1","room":"willow","date":"2027-03-05","start":"09:30","end":"10:30","people":15}' --fence f1.…
stale_revision: target.fence.revision: Graph "bookings": the fence names revision 2; the graph is at 3. -- fix: present revision 3 from a fresh read of the graph
[…]
```

> The graph changed after I read it (revision 2 → 3), so the booking was refused and nothing was written. I'll re-read to see what changed.

```console
$ cardo bookings query
…{"domain":{},"id":"booking-0aef760623f8","links":{},"payload":{"date":"2027-03-05","end":"12:00","people":18,"room":"willow","start":"11:00","title":"Training session 3"},"revision":3,"type":"bookings.booking"}…
```

> Someone else has just booked Willow from 09:00 to 12:00 on 5 March for three training sessions. The afternoon is still free, so I'll book 13:00, 14:00 and 15:00, checking each result before the next.

```console
$ cardo bookings op bookings.book '{"title":"Supplier workshop 1","room":"willow","date":"2027-03-05","start":"13:00","end":"14:00","people":15}' --fence f1.…
{"fence":"f1.…","receipt":{…"created":["booking-d31564cf5eb1"],…"revision_after":4,"revision_before":3,…
[…]
```

Its other two bookings commit as revisions 5 and 6. Neither agent was told about the other.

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
$ cardo bookings card; …
owner bookings · protocol 3.12 · generation 2 · graphs: bookings
[…]
module catering 0.1.0
types      catering.order(booking, menu, portions, vegetarian) generic  Food for one booking. Cancelling the booking removes its orders.
operations catering.order_food(booking, menu, vegetarian?) write, 1 example  Order food for a booking: one portion for each person coming.
[…]

$ cardo bookings describe catering.order_food; …
{"generation":2,"operation":{"description":"Order food for a booking: one portion for each person coming.","effect":"write","examples":[{"args":{"booking":"design-review-thu","menu":"lunch","vegetarian":2}}],…
[…]
```

It reads the bookings, stumbles on the form of a call as the others did, and then orders:

```console
$ cardo bookings op catering.order_food '{"booking":"design-review-thu","menu":"lunch","vegetarian":3}' --fence f1.…
{"fence":"f1.…","receipt":{…"created":["order-c9c4481fb388"],…"operation":"catering.order_food",…"revision_after":7,"revision_before":6,…},"result":{"booking":"design-review-thu","menu":"lunch","order":"order-c9c4481fb388","portions":7,"vegetarian":3}}
```

> I ordered lunch for the design review on **Thursday, March 4, 2027** (14:00–15:00, Willow room): **7 portions, 3 of them vegetarian**. […] the meeting starts at 14:00, which is late for lunch. The order I placed has no delivery time field, so if the food should arrive earlier, check that with whoever handles catering.

## How this was recorded

The whole sequence was run three times, each on its own kernel, and this is the second run. In all three, one of the two agents in part 2 met `stale_revision`. Three earlier runs asked those agents for one booking each, and their writes never collided.

[`check.py`](check.py) runs the same kinds of step without a model.
