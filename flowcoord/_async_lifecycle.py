"""Share event-loop ownership and cleanup operations across async components."""

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Coroutine
from typing import Any, Protocol, TypeVar

from ._compatibility import BaseExceptionGroup

T = TypeVar("T")
_loop_binding_lock = threading.Lock()


class _LoopOwner(Protocol):
    _loop: asyncio.AbstractEventLoop | None


def create_task_safely(
    coroutine: Coroutine[Any, Any, T],
    *,
    name: str | None = None,
    loop: asyncio.AbstractEventLoop | None = None,
) -> asyncio.Task[T]:
    """Close a fresh coroutine if its event loop rejects task creation."""
    try:
        if loop is None:
            return asyncio.create_task(coroutine, name=name)
        return loop.create_task(coroutine, name=name)
    except BaseException:
        coroutine.close()
        raise


def ensure_future_safely(operation: Awaitable[T]) -> asyncio.Future[T]:
    """Close a coroutine if its event loop rejects scheduling it."""
    try:
        return asyncio.ensure_future(operation)
    except BaseException:
        if inspect.iscoroutine(operation):
            operation.close()
        raise


def bind_running_loop(owner: _LoopOwner, name: str) -> asyncio.AbstractEventLoop:
    """Bind to the active loop or reject use from another loop."""
    loop = asyncio.get_running_loop()
    current = owner._loop
    if current is None:
        with _loop_binding_lock:
            current = owner._loop
            if current is None:
                owner._loop = loop
                return loop
    if current is not loop:
        raise RuntimeError(f"{name} belongs to a different event loop")
    return loop


def request_task_cancellation(task: asyncio.Task[T], loop: asyncio.AbstractEventLoop) -> bool:
    """Request cancellation on the task's loop; return false when it cannot be queued."""
    if task.done():
        return False
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        return task.cancel()
    try:
        loop.call_soon_threadsafe(task.cancel)
    except RuntimeError:
        return False
    return True


async def finish_cleanup(operation: Awaitable[T]) -> T:
    task = ensure_future_safely(operation)
    if task is asyncio.current_task():
        raise RuntimeError("Cleanup cannot await itself")
    cancellation: asyncio.CancelledError | None = None
    if not task.done():
        completed = asyncio.Event()
        task.add_done_callback(lambda _task: completed.set())
        while not task.done():
            try:
                await completed.wait()
            except asyncio.CancelledError as exc:
                cancellation = exc
    try:
        result = task.result()
    except BaseException as error:
        if cancellation is not None:
            raise cancellation from error
        raise
    if cancellation is not None:
        raise cancellation
    return result


async def finish_cleanup_errors(
    cleanup: asyncio.Task[list[BaseException]], *, message: str
) -> list[BaseException]:
    try:
        return await finish_cleanup(cleanup)
    except asyncio.CancelledError as cancellation:
        if cleanup.done() and not cleanup.cancelled():
            errors = cleanup.result()
            if errors:
                raise cancellation from BaseExceptionGroup(message, errors)
        raise
