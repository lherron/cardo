from cardo import Graph, Refusal, operation

DATE = {"kind": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"}
TIME = {"kind": "string", "pattern": r"^([01]\d|2[0-3]):[0-5]\d$"}
WHEN = {"date": DATE, "start": TIME, "end": TIME}


@operation("bookings.find_room", effect="read", inputs=WHEN,
           example={"date": "2027-03-04", "start": "14:00", "end": "15:00", "people": 8})
def find_room(graph: Graph, date: str, start: str, end: str, people: int = 1) -> dict:
    """List the rooms that are free for a whole time slot and seat enough people, smallest first.

    :param date: The day, as YYYY-MM-DD.
    :param start: When the slot starts, as HH:MM.
    :param end: When the slot ends, as HH:MM.
    :param people: How many people must fit.
    """
    taken = {b["room"] for b in graph.query("bookings.booking", where={"date": date})
             if b["start"] < end and start < b["end"]}
    free = [room for room in graph.query("bookings.room", where={"seats": {"gte": people}})
            if room.id not in taken]
    free.sort(key=lambda room: room["seats"])
    return {"rooms": [{"id": room.id, **room.payload} for room in free]}


@operation("bookings.book", inputs=WHEN,
           example={"title": "Budget review", "room": "oak", "date": "2027-03-05",
                    "start": "10:00", "end": "11:00", "people": 5})
def book(graph: Graph, title: str, room: str, date: str, start: str, end: str, people: int) -> dict:
    """Book a room for a meeting.

    :param title: What the meeting is.
    :param room: The id of the room.
    :param date: The day, as YYYY-MM-DD.
    :param start: When it starts, as HH:MM.
    :param end: When it ends, as HH:MM.
    :param people: How many people are coming.
    """
    id = graph.new_id("bookings.booking")
    payload = {"title": title, "room": room, "date": date, "start": start, "end": end, "people": people}
    return graph.propose([{"set": {"id": id, "type": "bookings.booking", "payload": payload}}],
                         value={"booking": id, **payload})


@operation("bookings.move", inputs=WHEN, example={"booking": "design-review-thu", "room": "oak"})
def move(graph: Graph, booking: str, room: str | None = None, date: str | None = None,
         start: str | None = None, end: str | None = None, people: int | None = None) -> dict:
    """Change a booking's room, time or head count. What you leave out stays as it is.

    :param booking: The id of the booking.
    :param room: The id of the new room.
    :param date: The new day, as YYYY-MM-DD.
    :param start: The new start, as HH:MM.
    :param end: The new end, as HH:MM.
    :param people: The new number of people.
    """
    node = _booking(graph, booking)
    given = {"room": room, "date": date, "start": start, "end": end, "people": people}
    new = {key: value for key, value in given.items() if value is not None}
    return graph.propose([{"patch": {"id": booking, "set": new}}],
                         value={"booking": booking, **node.payload, **new})


@operation("bookings.cancel_booking", example={"booking": "design-review-thu"})
def cancel_booking(graph: Graph, booking: str) -> dict:
    """Cancel a booking and free its room.

    :param booking: The id of the booking.
    """
    node = _booking(graph, booking)
    return graph.propose([{"remove": {"id": booking}}], value={"cancelled": booking, **node.payload})


def _booking(graph, id):
    node = graph.get(id)
    if node is None or node.type != "bookings.booking":
        raise Refusal("booking_missing", f"No booking has the id {id!r}",
                      "query bookings.booking and use an id it lists")
    return node
