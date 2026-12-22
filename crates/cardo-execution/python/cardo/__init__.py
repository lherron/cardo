"""Cardo's standard-library process and wire helpers."""


class Stopped(SystemExit):
    """The host closed stdin. Uncaught, this exits successfully."""

    def __init__(self):
        super().__init__(0)


# A module's handlers declare themselves with these (docs/cardo-lattice-v1.md
# §3.3). They are imported on first use, so that `python -m cardo.handlers`
# (the handler process) does not find its own module imported by the package
# before it runs.
_HANDLERS = ("operation", "Graph", "Node", "Proposal", "Refusal")


def __getattr__(name):
    if name in ("Changes", "Violation"):
        from cardo import rules
        return getattr(rules, name)
    if name in ("mount", "mounts", "search", "use_errors"):
        from cardo import live
        return getattr(live, name)
    if name == "check":
        from cardo.checks import check
        return check
    if name == "migration":
        from cardo.migrations import migration
        return migration
    if name in _HANDLERS:
        from cardo import handlers
        return getattr(handlers, name)
    raise AttributeError(f"module 'cardo' has no attribute {name!r}")


__all__ = ["check", "Stopped", "migration", "Changes", "Violation", "mount", "mounts", "search", "use_errors", *_HANDLERS]
