import pytest

from resilience import Fallback


async def test_static_value():
    fb = Fallback.static({"status": "pending"})
    assert await fb.resolve(RuntimeError("x"), 1, a=2) == {"status": "pending"}


async def test_sync_function_receives_exception_and_original_arguments():
    fb = Fallback(lambda exc, order_id, amount=0: (type(exc).__name__, order_id, amount))
    assert await fb.resolve(ConnectionError(), "o1", amount=5) == ("ConnectionError", "o1", 5)


async def test_async_function():
    async def handler(exc):
        return "from async"

    assert await Fallback(handler).resolve(RuntimeError()) == "from async"


def test_handles_only_configured_exceptions():
    fb = Fallback.static(None, handles=(ConnectionError,))
    assert fb.handles(ConnectionError())
    assert not fb.handles(ValueError())


async def test_handler_errors_propagate():
    def handler(exc):
        raise RuntimeError("fallback failed too")

    with pytest.raises(RuntimeError, match="fallback failed too"):
        await Fallback(handler).resolve(ConnectionError())
