"""Cardo's standard-library process and wire helpers."""


class Stopped(SystemExit):
    """The host closed stdin. Uncaught, this exits successfully."""

    def __init__(self):
        super().__init__(0)
