"""Cardo's standard-library process and wire helpers."""


class Stopped(SystemExit):
    """The host closed stdin. Uncaught, this exits successfully."""

    def __init__(self):
        super().__init__(0)


# A directory's handlers declare themselves with these (design §3.3).
from cardo.handlers import Graph, Node, Proposal, Refusal, operation  # noqa: E402

__all__ = ["Stopped", "operation", "Graph", "Node", "Proposal", "Refusal"]
