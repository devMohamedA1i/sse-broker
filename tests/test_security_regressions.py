import asyncio

import pytest

from py_sse_broker.core import Broker, BrokerEvent


def test_blocks_sse_frame_injection_and_handles_zero_limit():
    broker = Broker()
    with pytest.raises(ValueError):
        asyncio.run(broker.publish("ok\ndata: injected\n\nevent: fake", "hi"))
    ev = BrokerEvent(1, "bad\nevent: fake", "hello")
    assert b"\nevent: fake" not in ev.encode()
    asyncio.run(broker.publish("msg", "hello"))
    assert broker.history(limit=0) == []
