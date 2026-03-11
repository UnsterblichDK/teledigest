import datetime as dt

import pytest

from teledigest import telegram_client


class Msg:
    def __init__(self, mid, date, text):
        self.id = mid
        self.date = date
        self.message = text


class AsyncIter:
    def __init__(self, items):
        self._items = items

    def __aiter__(self):
        async def gen():
            for item in self._items:
                yield item

        return gen()


# ---------------------------------------------------------------------------
# Happy path tests for _scrape_single_chat, covering:
# - Messages within range are saved
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scrape_single_chat_saves_new_messages(monkeypatch):
    range_start = dt.datetime(2026, 3, 10, 0, 0, tzinfo=dt.UTC)
    range_end = dt.datetime(2026, 3, 11, 0, 0, tzinfo=dt.UTC)

    msgs = [
        Msg(1, range_start + dt.timedelta(hours=1), "hello"),
        Msg(2, range_start + dt.timedelta(hours=2), "world"),
    ]

    # Fake client with iter_messages returning an async iterable
    class FakeClient:
        def iter_messages(self, chat_id, offset_date=None, reverse=None):
            return AsyncIter(msgs)

    telegram_client.user_client = FakeClient()
    telegram_client.chat_id_to_name = {123: "NewsChannel"}

    saved_calls: list[tuple] = []

    def fake_save_message(msg_id, channel, date, text):
        saved_calls.append((msg_id, channel, text))

    monkeypatch.setattr(telegram_client, "save_message", fake_save_message)

    saved = await telegram_client._scrape_single_chat(
        chat_id=123,
        existing_ids=set(),
        range_start=range_start,
        range_end=range_end,
    )

    assert saved == 2
    assert saved_calls == [
        ("NewsChannel_1", "NewsChannel", "hello"),
        ("NewsChannel_2", "NewsChannel", "world"),
    ]


# ---------------------------------------------------------------------------
# Skipping messages outside time range to scrape
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scrape_single_chat_skips_outside_range(monkeypatch):
    range_start = dt.datetime(2026, 3, 10, 0, 0, tzinfo=dt.UTC)
    range_end = dt.datetime(2026, 3, 11, 0, 0, tzinfo=dt.UTC)

    msgs = [
        Msg(1, range_start - dt.timedelta(hours=1), "too early"),
        Msg(2, range_end + dt.timedelta(hours=1), "too late"),
    ]

    class FakeClient:
        def iter_messages(self, chat_id, offset_date=None, reverse=None):
            return AsyncIter(msgs)

    telegram_client.user_client = FakeClient()
    telegram_client.chat_id_to_name = {123: "NewsChannel"}

    saved_calls: list[tuple[str, str, str]] = []

    def fake_save_message(msg_id, channel, date, text):
        saved_calls.append((msg_id, channel, text))

    monkeypatch.setattr(telegram_client, "save_message", fake_save_message)

    saved = await telegram_client._scrape_single_chat(
        chat_id=123,
        existing_ids=set(),
        range_start=range_start,
        range_end=range_end,
    )

    assert saved == 0
    assert saved_calls == []


# ---------------------------------------------------------------------------
# Skipping existing messages and save new ones, respecting existing_ids set
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scrape_single_chat_respects_existing_ids(monkeypatch):
    range_start = dt.datetime(2026, 3, 10, 0, 0, tzinfo=dt.UTC)
    range_end = dt.datetime(2026, 3, 11, 0, 0, tzinfo=dt.UTC)

    msgs = [
        Msg(1, range_start + dt.timedelta(hours=1), "msg1"),
        Msg(2, range_start + dt.timedelta(hours=2), "msg2_existing"),
        Msg(3, range_start + dt.timedelta(hours=3), "msg3"),
    ]

    class FakeClient:
        def iter_messages(self, chat_id, offset_date=None, reverse=None):
            return AsyncIter(msgs)

    telegram_client.user_client = FakeClient()
    telegram_client.chat_id_to_name = {123: "NewsChannel"}

    saved_calls: list[str] = []

    def fake_save_message(msg_id, channel, date, text):
        saved_calls.append(msg_id)

    monkeypatch.setattr(telegram_client, "save_message", fake_save_message)

    existing_ids = {"NewsChannel_2"}

    saved = await telegram_client._scrape_single_chat(
        chat_id=123,
        existing_ids=existing_ids,
        range_start=range_start,
        range_end=range_end,
    )

    # We expect 1 and 3 to be saved, 2 skipped as existing.
    assert saved == 2
    assert saved_calls == ["NewsChannel_1", "NewsChannel_3"]


# ---------------------------------------------------------------------------
# Warning when user client is not initialized, and returning 0 saved messages
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scrape_single_chat_user_client_none_returns_zero(caplog):
    telegram_client.user_client = None

    saved = await telegram_client._scrape_single_chat(
        chat_id=123,
        existing_ids=set(),
        range_start=dt.datetime.now(dt.UTC),
        range_end=dt.datetime.now(dt.UTC),
    )

    assert saved == 0
    assert any("User client not initialized" in rec.message for rec in caplog.records)
