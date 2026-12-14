"""A scheduling pause during slot preparation must not create an overdue slot."""
import asyncio
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lead_notifier_runtime import NotifierRuntime


async def main():
    runtime = NotifierRuntime(messages_per_second=25, chat_interval=1.1)
    try:
        # Twenty seconds elapse during preparation, without another coroutine
        # running. A deadline based on the first timestamp is already overdue.
        with patch("lead_notifier_runtime.monotonic", side_effect=[100.0, 120.0]):
            await runtime.wait_slot(123)
        assert runtime.next_global >= 120.04, runtime.next_global
        assert runtime.next_chat[123] >= 121.1, runtime.next_chat
    finally:
        runtime.close(wait=True)
    print("PASS: scheduling pauses cannot backdate notifier pacing deadlines")


if __name__ == "__main__":
    asyncio.run(main())
