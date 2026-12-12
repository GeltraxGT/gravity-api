"""Gravity API: an anti-REST intent protocol.

Declare what you care about and your freshness budget; the server
gravity-pulls updates only when they're worth it.  No polling, no
wasteful pushes.
"""

from .intent import Intent
from .scheduler import Decision, GravityScheduler, Scheduler, SendDecision
from .server import GravityServer

__version__ = "0.1.0"

__all__ = [
    "Intent",
    "Scheduler",
    "GravityScheduler",
    "Decision",
    "SendDecision",
    "GravityServer",
    "__version__",
]
