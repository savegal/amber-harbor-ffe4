"""Replay shared polling failures offline with a simulated monotonic clock."""

import asyncio
import sys
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from aiogram.methods import GetUpdates

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import funnel_runner as runner
from funnel_outages import PollingOutages


def incident_checks():
    now = 0
    desired = {i: (1,) for i in range(1, 7)}
    send = Mock(return_value=True)
    monitor = PollingOutages(send, lambda: now)
    monitor.failed((1, 1))
    now = 29
    monitor.tick(desired)
    monitor.resolved((1, 1), confirmed=True)
    now = 60
    monitor.tick(desired)
    send.assert_not_called()

    for i in range(1, 6):
        monitor.failed((i, 1))
    for now in range(61, 180):
        monitor.failed((2, 1))
        monitor.tick(desired)
        assert send.call_count == int(now >= 90)
    assert "5 из 6" in send.call_args.args[0] and "30 с" in send.call_args.args[0]
    for i in range(1, 5):
        monitor.resolved((i, 1), confirmed=True)
    now = 180
    monitor.tick(desired)
    assert send.call_count == 2 and "1 из 6" in send.call_args.args[0]
    assert "ID ботов · 5" in send.call_args.args[0]
    now = 300
    monitor.tick(desired)
    monitor.resolved((5, 1), confirmed=True)
    now = 310
    monitor.tick(desired)
    monitor.failed((2, 1))
    now = 320
    monitor.tick(desired)
    monitor.resolved((2, 1), confirmed=True)
    now = 334
    monitor.tick(desired)
    assert send.call_count == 2
    now = 335
    monitor.tick(desired)
    monitor.tick(desired)
    text = send.call_args.args[0]
    assert send.call_count == 3 and "✅" in text and "4 мин 20 с" in text and "ботов · 5" in text

    # A full queue does not mark a notice as sent. A delayed scan skips stale levels.
    monitor.failed((1, 1))
    now += 135
    send.return_value = False
    monitor.tick(desired)
    send.return_value = True
    monitor.tick(desired)
    monitor.tick(desired)
    assert send.call_count == 5 and "🚨" in send.call_args.args[0]
    desired[1] = (2,)
    monitor.tick(desired)
    monitor.resolved((1, 2), confirmed=True)
    now += 15
    monitor.tick(desired)
    assert send.call_count == 6 and "Без подтверждения" in send.call_args.args[0]

    monitor.failed((2, 1))
    del desired[2]
    now += 10
    monitor.tick(desired)
    now += 180
    monitor.tick(desired)
    assert send.call_count == 6


async def poll_checks():
    statuses = []
    bot = Mock()

    @asynccontextmanager
    async def context():
        yield bot

    bot.context = context
    bot.set_my_commands = AsyncMock()
    bot.get_updates = AsyncMock(side_effect=[
        runner.TelegramServerError(GetUpdates(), "Bad Gateway"),
        runner.TelegramNetworkError(GetUpdates(), "Request timeout error"),
        [], asyncio.CancelledError(),
    ])

    async def db(fn, *args, **kwargs):
        if fn == runner.change_status:
            statuses.append(args[-1])
            return True
        if fn == runner.due_reminders:
            assert kwargs == {"limit": 1}
            return []
        if fn == runner.next_poll_timeout:
            return 10
        raise AssertionError(fn)

    monitor = PollingOutages(Mock())

    async def poll():
        statuses.clear()
        with suppress(asyncio.CancelledError):
            await runner.poll_bot(101, 1, 99, "", 350, db, outages=monitor)

    with (
        patch.object(runner, "decrypt_token", return_value="mock"),
        patch.object(runner, "create_telegram_bot", return_value=bot),
        patch.object(runner.asyncio, "sleep", new_callable=AsyncMock) as sleep,
        patch.object(runner, "deliver_broadcast", new_callable=AsyncMock),
        patch.object(runner, "deliver_outbox", new_callable=AsyncMock) as outbox,
        patch.object(runner.LOG, "warning") as warning,
        patch.object(runner.LOG, "exception") as error,
    ):
        await poll()
        assert statuses == ["network", "network", "online"] and not monitor.down
        assert [call.kwargs["offset"] for call in bot.get_updates.await_args_list] == [350] * 4
        assert [call.args[0] for call in sleep.await_args_list] == [5, 5]
        warning.assert_not_called()
        error.assert_not_called()

        # The same exception outside the poll must still reach diagnostics immediately.
        outbox.side_effect = runner.TelegramNetworkError(GetUpdates(), "outbound timeout")
        bot.get_updates.side_effect = [[], asyncio.CancelledError()]
        await poll()
        warning.assert_called_once()
        assert not monitor.down
        bot.get_updates.side_effect = [[], asyncio.CancelledError()]

        async def db_timeout(fn, *args):
            if fn == runner.change_status and args[-1] == "online":
                raise TimeoutError("database timeout")
            return await db(fn, *args)

        with suppress(asyncio.CancelledError):
            await runner.poll_bot(101, 1, 99, "", 350, db_timeout, outages=monitor)
        assert warning.call_count == 2 and not monitor.down

        bot.get_updates.side_effect = [runner.TelegramRetryAfter(GetUpdates(), "slow down", retry_after=17),
                                       asyncio.CancelledError()]
        await poll()
        sleep.assert_awaited_with(17)
        assert not statuses and not monitor.down

        bot.get_updates.side_effect = [runner.TelegramConflictError(GetUpdates(), "conflict"),
                                       runner.TelegramUnauthorizedError(GetUpdates(), "invalid token")]
        await poll()
        assert statuses == ["conflict", "invalid"] and error.call_count == 2
        assert not monitor.down


if __name__ == "__main__":
    incident_checks()
    asyncio.run(poll_checks())
    print("Funnel outage checks passed")
