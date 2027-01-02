"""One owner notification sequence per Telegram polling incident, shared by all funnels."""

import time
from collections.abc import Callable

# A replacement must not confirm recovery for its predecessor.
BotKey = tuple[int, int]
WARN_AFTER = 30
ESCALATE_AFTER = 120
STABLE_FOR = 15


def _duration(seconds: float) -> str:
    minutes, seconds = divmod(int(seconds), 60)
    return f"{minutes} мин {seconds} с" if minutes else f"{seconds} с"


class PollingOutages:
    """Called only on the runner event loop. Enqueue never waits for Telegram."""

    def __init__(self, enqueue: Callable[[str], bool], clock=time.monotonic):
        self.enqueue = enqueue
        self.clock = clock
        self._reset()

    def _reset(self):
        self.started = None
        self.cleared = None
        self.stage = 0
        self.down: set[BotKey] = set()
        self.affected: set[int] = set()
        self.unconfirmed: set[BotKey] = set()

    def failed(self, key: BotKey):
        if self.started is None:
            self.started = self.clock()
        self.cleared = None
        self.down.add(key)
        self.affected.add(key[0])

    def resolved(self, key: BotKey, *, confirmed: bool):
        if confirmed:
            self.unconfirmed.discard(key)
        if key not in self.down:
            return
        self.down.remove(key)
        if not confirmed:
            self.unconfirmed.add(key)
        if not self.down:
            self.cleared = self.clock()
            if self.cleared - self.started < WARN_AFTER:
                self._reset()

    def tick(self, desired: dict):
        if self.started is None:
            return
        for bot_id, generation in self.down.copy():
            if bot_id not in desired or desired[bot_id][0] != generation:
                self.resolved((bot_id, generation), confirmed=False)
        if self.started is None:
            return

        now = self.clock()
        if self.cleared is not None:
            # Allow a brief relapse without reopening the same incident.
            if now - self.cleared < STABLE_FOR:
                return
            if self.unconfirmed:
                title = "ℹ️ Боты-воронки · проверка связи завершена"
                detail = f"Без подтверждения восстановления · {len({key[0] for key in self.unconfirmed})}"
            else:
                title = "✅ Боты-воронки · связь с Telegram восстановлена"
                detail = "Telegram снова отвечает на запросы затронутых ботов."
            if self.enqueue(f"{title}\n{detail}\nЗатронуто ботов · {len(self.affected)}"
                            f"\nДлительность перебоя · {_duration(self.cleared - self.started)}"):
                self._reset()
            return

        elapsed = now - self.started
        stage = 2 if elapsed >= ESCALATE_AFTER else 1 if elapsed >= WARN_AFTER else 0
        if stage <= self.stage:
            return
        title = ("⚠️ Боты-воронки · перебои связи с Telegram" if stage == 1
                 else "🚨 Боты-воронки · перебои связи с Telegram продолжаются")
        ids = ", ".join(str(bot_id) for bot_id, _ in sorted(self.down)[:5])
        if len(self.down) > 5:
            ids += f" и ещё {len(self.down) - 5}"
        if self.enqueue(f"{title}\nБез ответа сейчас · {len(self.down)} из {len(desired)}"
                        f"\nID ботов · {ids}"
                        f"\nЗатронуто за всё время · {len(self.affected)}"
                        f"\nДлительность · {_duration(elapsed)}"
                        "\nСообщения могут приходить с задержкой. Повторяю запросы автоматически."):
            self.stage = stage
