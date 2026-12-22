# Bookings: a kernel an agent can learn

This example is a small kernel that books meeting rooms. It is two directories of JSON and Python, with no Rust. You will serve it, break its one important rule, write from an old read, and add a second module while it runs.

[TRANSCRIPT.md](TRANSCRIPT.md) shows AI agents doing the same, given only the `cardo` command and a goal.

## Start it

From a checkout, install the CLI. This compiles cardo, which takes most of the time you will spend here.

```sh
just install-cli
```

Serve the module under a scratch root, so that nothing here touches other kernels:

```sh
export CARDO_ROOT=$(mktemp -d)
cardo serve examples/bookings/modules/bookings &
```

When it prints a line with `"status":"serving"`, ask the kernel what it offers. An agent starts here too:

```sh
cardo bookings card
cardo bookings describe bookings.move
```

## Write to it

Every read returns a `fence`, which names the exact state you read. Every write must present one. This shell function reads a fresh fence:

```sh
fence() { cardo bookings query | python3 -c 'import json, sys; print(json.load(sys.stdin)["fence"])'; }
```

Add six rooms and nine bookings, as one commit:

```sh
cardo bookings batch examples/bookings/seed.jsonl --fence "$(fence)"
cardo bookings query bookings.booking
```

Now move Thursday's design review to Oak, for 12 people:

```sh
cardo bookings op bookings.move '{"booking": "design-review-thu", "room": "oak", "people": 12}' --fence "$(fence)"
```

The kernel refuses, and says what to do instead:

```
room_taken: design-review-thu.room: Oak is booked for Board prep from 13:30 to 15:30 on 2027-03-04 -- fix: call bookings.find_room {"date": "2027-03-04", "start": "14:00", "end": "15:00", "people": 12} and use a room it lists, or choose another time
```

Follow the fix:

```sh
cardo bookings op bookings.find_room '{"date": "2027-03-04", "start": "14:00", "end": "15:00", "people": 12}'
cardo bookings op bookings.move '{"booking": "design-review-thu", "room": "willow", "people": 12}' --fence "$(fence)"
```

The rule belongs to the graph, not to `bookings.move`. A plain edit that breaks it is refused in the same way:

```sh
cardo bookings patch all-hands --set start=14:30 --fence "$(fence)"
```

## Write from an old read

Take one fence and use it twice, as two agents would if they had read at the same moment:

```sh
seen=$(fence)
cardo bookings op bookings.book '{"title": "Supplier workshop", "room": "oak", "date": "2027-03-05", "start": "09:00", "end": "10:00", "people": 10}' --fence "$seen"
cardo bookings op bookings.book '{"title": "Training", "room": "oak", "date": "2027-03-05", "start": "09:00", "end": "10:00", "people": 10}' --fence "$seen"
```

The second is refused with `stale_revision`, and nothing changes. Its writer has to read again, and then sees that Oak is gone.

The kernel checks this fence when the call starts. If another write commits while the call's Python is still running, the call can still commit, but `rules.py` judges it against the newest state first. So two overlapping bookings can never both commit.

## Add a module while it runs

```sh
cardo bookings load examples/bookings/modules/catering
cardo bookings card
```

The card now lists `catering.order_food`. No client needs an update: the next one to read the card can use it.

```sh
cardo bookings op catering.order_food '{"booking": "design-review-thu", "menu": "lunch", "vegetarian": 3}' --fence "$(fence)"
```

An order refers to its booking, so cancelling the booking removes the lunch in the same commit. One undo brings both back:

```sh
cardo bookings op bookings.cancel_booking '{"booking": "design-review-thu"}' --fence "$(fence)"
cardo bookings undo --fence "$(fence)"
cardo bookings query catering.order
```

## Restart it

Each commit is saved before the kernel answers, and a module you loaded is remembered. Stop the kernel and serve the same directory again:

```sh
cardo bookings stop
cardo serve examples/bookings/modules/bookings &
```

When it is serving, the bookings, the lunch and the catering module are all still there:

```sh
cardo bookings card
cardo bookings query catering.order
cardo bookings stop
```

## What is in it

| File | What it holds |
|---|---|
| [`modules/bookings/types/`](modules/bookings/types) | The shape of a room and a booking |
| [`modules/bookings/operations/bookings.py`](modules/bookings/operations/bookings.py) | `find_room`, `book`, `move` and `cancel_booking` |
| [`modules/bookings/rules.py`](modules/bookings/rules.py) | What must hold after every commit: no overlaps, enough seats, and an end after the start |
| [`modules/catering/`](modules/catering) | The second module: food for a booking |
| [`seed.jsonl`](seed.jsonl) | The rooms and bookings, one call to a line |
| [`check.py`](check.py) | The whole scenario without a model, checked at each step |

Edit any module file while the kernel runs and it reloads. `cardo help modules` is the guide to writing your own.

`python3 examples/bookings/check.py` runs everything above on a temporary root in a few seconds.
