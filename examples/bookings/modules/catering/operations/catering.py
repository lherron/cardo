from typing import Literal

from cardo import Graph, Refusal, operation


@operation("catering.order_food",
           example={"booking": "design-review-thu", "menu": "lunch", "vegetarian": 2})
def order_food(graph: Graph, booking: str, menu: Literal["coffee", "breakfast", "lunch"],
               vegetarian: int = 0) -> dict:
    """Order food for a booking: one portion for each person coming.

    :param booking: The id of the booking.
    :param menu: What to serve.
    :param vegetarian: How many of the portions are vegetarian.
    """
    meeting = graph.get(booking)
    if meeting is None or meeting.type != "bookings.booking":
        raise Refusal("booking_missing", f"No booking has the id {booking!r}",
                      "query bookings.booking and use an id it lists")
    portions = meeting["people"]
    if vegetarian > portions:
        raise Refusal("too_many_vegetarian", f"{meeting['title']} has {portions} people, not {vegetarian}",
                      f"ask for {portions} vegetarian portions or fewer, or raise the head count with bookings.move")
    payload = {"booking": booking, "menu": menu, "portions": portions, "vegetarian": vegetarian}
    id = graph.new_id("catering.order")
    return graph.propose([{"set": {"id": id, "type": "catering.order", "payload": payload}}],
                         value={"order": id, **payload})
