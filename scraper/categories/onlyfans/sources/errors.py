"""Shared exceptions for OnlyFans source adapters."""


class SourceUnavailable(RuntimeError):
    """The upstream source is temporarily unreachable or in maintenance.

    Adapters raise this instead of a generic error so the multi-site feed can
    report the source as degraded/skipped rather than failing the whole feed
    (and, with it, the cycle summary) because one third-party site is down.
    """
