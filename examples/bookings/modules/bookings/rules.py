"""What must be true of the bookings graph after every commit."""
import json

from cardo import Changes, Graph, Violation


def validate(graph: Graph, changes: Changes) -> list[Violation]:
    rooms = {room.id: room for room in graph.nodes("bookings.room")}
    bookings = sorted(graph.nodes("bookings.booking"), key=lambda b: (b["date"], b["start"]))
    found = []
    for i, b in enumerate(bookings):
        room = rooms[b["room"]]
        if b["end"] <= b["start"]:
            found.append(Violation(f"{b.id}.end", "ends_before_start",
                                   f"{b['title']} ends at {b['end']} but starts at {b['start']}",
                                   "give an end later than the start, on the same day"))
        if b["people"] > room["seats"]:
            found.append(Violation(f"{b.id}.room", "room_too_small",
                                   f"{room['name']} seats {room['seats']}, and {b['title']} has {b['people']} people",
                                   find_another_room(b)))
        for other in bookings[:i]:
            if (other["room"], other["date"]) == (b["room"], b["date"]) and b["start"] < other["end"]:
                # Report the booking this commit touched, not the one that was already there.
                new, old = (other, b) if other.id in changes.created | changes.changed else (b, other)
                found.append(Violation(f"{new.id}.room", "room_taken",
                                       f"{room['name']} is booked for {old['title']}"
                                       f" from {old['start']} to {old['end']} on {old['date']}",
                                       find_another_room(new) + ", or choose another time"))
    return found


def find_another_room(booking):
    slot = {key: booking[key] for key in ("date", "start", "end", "people")}
    return f"call bookings.find_room {json.dumps(slot)} and use a room it lists"
