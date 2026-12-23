"""What the bridge gives Python and the client, call kind by call kind: paths, metadata,
headers, trailers, request streams, cancellation, limits. Uses `Server` alone, as
fastgrpc3 does, so that a change inside the extension cannot hide behind `bench/bridge.py`."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import grpc
import grpc.aio
import pytest
from fastgrpc3_transport import CLOSED, FULL, SENT, Call, Server

UNARY, DOWN, UP, BIDI = "/s.S/Unary", "/s.S/Down", "/s.S/Up", "/s.S/Bidi"
KINDS = {UNARY: "unary", DOWN: "server_stream", UP: "client_stream", BIDI: "bidi_stream"}


class Events:
    """Everything `Server.take()` returned so far, by kind."""

    def __init__(self, server: Server) -> None:
        self.server = server
        self.calls: list[Call] = []
        self.writable: list[int] = []
        self.requests: list[tuple[int, bytes | None, int]] = []
        self.cancelled: list[int] = []

    def take(self, max_events: int = 1000) -> bool:
        calls, writable, requests, cancelled, more = self.server.take(max_events)
        self.calls += calls
        self.writable += writable
        self.requests += requests
        self.cancelled += cancelled
        return more

    async def until(self, condition: Callable[[], bool]) -> None:
        for _ in range(500):
            self.take()
            if condition():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("timed out")

    async def call(self, count: int = 1) -> Call:
        await self.until(lambda: len(self.calls) >= count)
        return self.calls[count - 1]


@asynccontextmanager
async def serving(**options: int) -> AsyncIterator[tuple[grpc.aio.Channel, Events]]:
    server = Server(**options)
    for path, kind in KINDS.items():
        server.add_route(path, kind)
    port, _ = server.start_queue(0)
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            yield channel, Events(server)
    finally:
        server.stop()


async def test_a_call_carries_its_path_body_metadata_and_deadline() -> None:
    sent = (("a", "1"), ("a", "2"), ("raw-bin", b"\x00\xff"))
    async with serving() as (channel, events):
        for path in (UNARY, DOWN):
            method = channel.unary_unary if path == UNARY else channel.unary_stream
            rpc = method(path)(b"body", metadata=sent, timeout=20)
            call = await events.call(len(events.calls) + 1)
            assert type(call.path) is str and call.path == path
            assert type(call.body) is bytes and call.body == b"body"
            assert call.streaming is (path == DOWN)
            assert [pair for pair in call.metadata() if pair[0] != "user-agent"] == list(sent)
            remaining = call.time_remaining()
            assert remaining is not None and 10 < remaining < 21  # grpc rounds it up
            assert call.peer.startswith("ipv4:127.0.0.1:")
            assert call.peer_identities() is None and call.auth_context() == {}
            rpc.cancel()
        assert events.calls[0].id != events.calls[1].id


async def test_a_unary_answer_carries_headers_and_trailers() -> None:
    async with serving() as (channel, events):
        rpc = channel.unary_unary(UNARY)(b"")
        call = await events.call()
        call.send_initial_metadata([("h", "1"), ("h-bin", b"\x01")])
        with pytest.raises(ValueError):
            call.send_initial_metadata([])
        call.set_trailing_metadata([("replaced", "x")])
        call.set_trailing_metadata([("t", "2"), ("t", "3")])
        events.server.reply_many([(call, b"answer")])
        assert await rpc == b"answer"
        assert [p for p in await rpc.initial_metadata() if p[0].startswith("h")] == [
            ("h", "1"),
            ("h-bin", b"\x01"),
        ]
        assert tuple(await rpc.trailing_metadata()) == (("t", "2"), ("t", "3"))


async def test_a_failure_carries_headers_trailers_and_details() -> None:
    async with serving() as (channel, events):
        rpc = channel.unary_unary(UNARY)(b"")
        call = await events.call()
        call.send_initial_metadata([("h", "1")])
        call.set_trailing_metadata([("t", "2")])
        call.fail(5, "not there: é", b"details")
        assert await rpc.code() == grpc.StatusCode.NOT_FOUND
        assert await rpc.details() == "not there: é"
        trailers = dict(await rpc.trailing_metadata())
        assert trailers["grpc-status-details-bin"] == b"details"
        assert trailers["h"] == "1" and trailers["t"] == "2"


async def test_a_response_stream_sends_headers_messages_then_trailers() -> None:
    async with serving(stream_capacity=2) as (channel, events):
        rpc = channel.unary_stream(DOWN)(b"")
        call = await events.call()
        call.send_initial_metadata([("h", "1")])
        assert ("h", "1") in tuple(await rpc.initial_metadata())  # before any message
        sent = 0
        while sent < 50:
            state = call.try_send(b"%d" % sent)
            if state == SENT:
                sent += 1
                continue
            assert state == FULL
            events.writable.clear()
            call.when_writable()
            await events.until(lambda: events.writable == [call.id])
        call.set_trailing_metadata([("t", "2")])
        call.finish()
        assert [m async for m in rpc] == [b"%d" % i for i in range(50)]
        assert tuple(await rpc.trailing_metadata()) == (("t", "2"),)
        assert call.try_send(b"late") == CLOSED


@pytest.mark.parametrize("path", [UP, BIDI])
async def test_a_request_stream_arrives_in_order_after_its_call(path: str) -> None:
    async def messages() -> AsyncIterator[bytes]:
        for i in range(100):
            yield b"%d" % i

    async with serving(stream_capacity=4) as (channel, events):
        method = channel.stream_unary if path == UP else channel.stream_stream
        rpc = method(path)(messages())
        call = await events.call()
        assert call.body == b""
        consumed = 0

        def ended() -> bool:
            nonlocal consumed
            for _ in events.requests[consumed:]:
                call.consumed()
                consumed += 1
            assert all(call_id == call.id for call_id, _, _ in events.requests)
            return bool(events.requests) and events.requests[-1][1] is None

        await events.until(ended)
        assert events.requests[-1] == (call.id, None, 0)
        assert [m for _, m, _ in events.requests[:-1]] == [b"%d" % i for i in range(100)]
        if path == UP:
            call.reply(b"done")
            assert await rpc == b"done"
        else:
            assert call.try_send(b"done") == SENT
            call.finish()
            assert [m async for m in rpc] == [b"done"]


@pytest.mark.parametrize("path", [UNARY, DOWN])
async def test_a_call_cancelled_by_its_client_is_reported_once(path: str) -> None:
    async with serving() as (channel, events):
        method = channel.unary_unary if path == UNARY else channel.unary_stream
        rpc = method(path)(b"")
        call = await events.call()
        rpc.cancel()
        await events.until(lambda: bool(events.cancelled))
        await asyncio.sleep(0.05)
        events.take()
        assert events.cancelled == [call.id]
        call.fail(1, "cancelled")  # harmless: the call is over


async def test_answered_calls_are_not_reported_as_cancelled() -> None:
    async with serving() as (channel, events):
        rpcs = [channel.unary_unary(UNARY)(b"%d" % i) for i in range(50)]
        await events.call(50)
        events.server.reply_many([(call, call.body) for call in events.calls])
        assert await asyncio.gather(*rpcs) == [b"%d" % i for i in range(50)]
        await asyncio.sleep(0.05)
        events.take()
        assert events.cancelled == []


async def test_take_returns_what_remains_in_order() -> None:
    async with serving() as (channel, events):
        rpcs = [channel.unary_unary(UNARY)(b"%d" % i) for i in range(20)]
        await asyncio.sleep(0.3)  # all queued
        assert events.take(1) and len(events.calls) == 1
        assert events.take(5) and len(events.calls) == 6
        assert not events.take(14) and len(events.calls) == 20
        assert not events.take() and len(events.calls) == 20
        ids = [call.id for call in events.calls]
        assert ids == sorted(ids)
        events.server.reply_many([(call, call.body) for call in events.calls])
        assert await asyncio.gather(*rpcs) == [b"%d" % i for i in range(20)]


@pytest.mark.parametrize("size", [0, 1, 500, 5_000, 20_000, 1_000_000])
async def test_messages_of_any_size_come_back_whole(size: int) -> None:
    data = bytes(i % 251 for i in range(size))
    async with serving() as (channel, events):
        rpc = channel.unary_unary(UNARY)(data)
        call = await events.call()
        assert call.body == data
        call.reply(call.body)
        assert await rpc == data


async def test_messages_over_the_limits_are_refused() -> None:
    async with serving(max_recv_bytes=1000, max_send_bytes=1000) as (channel, events):
        with pytest.raises(grpc.aio.AioRpcError) as received:
            await channel.unary_unary(UNARY)(b"x" * 1001)
        assert received.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        rpc = channel.unary_unary(UNARY)(b"x" * 1000)
        (await events.call()).reply(b"x" * 1001)
        with pytest.raises(grpc.aio.AioRpcError) as sent:
            await rpc
        assert sent.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert sent.value.details() == "Sent message larger than max (1001 vs. 1000)"


# fastgrpc3 passes `sys.maxsize >> 3` for "no limit".
@pytest.mark.parametrize("limit", [1024, (2**63 - 1) >> 3])
async def test_calls_run_with_any_admission_limit(limit: int) -> None:
    async with serving(max_concurrent_rpcs=limit) as (channel, events):
        rpcs = [channel.unary_unary(UNARY)(b"%d" % i) for i in range(200)]
        await events.call(200)
        events.server.reply_many([(call, call.body) for call in events.calls])
        assert await asyncio.gather(*rpcs) == [b"%d" % i for i in range(200)]
