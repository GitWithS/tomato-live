"""Worker entry point: `python -m app.jobs` (what `make worker` runs).

Why a separate file: `python -m app.jobs.worker` would load worker.py under the name __main__, and handler
modules importing app.jobs.worker would get a SECOND copy with its own empty HANDLERS dict, so the worker
would start without their handlers. Starting from here, worker.py is imported once, normally.
"""

import asyncio

from app.jobs.worker import amain

asyncio.run(amain())
