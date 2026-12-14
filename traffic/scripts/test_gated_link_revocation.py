import asyncio
import os
import sys
from unittest.mock import AsyncMock, MagicMock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from aiogram.exceptions import TelegramRetryAfter, TelegramAPIError
from telegram_mutations import TelegramMutationGate, telegram_mutation_gate
from app import _revoke_chat_invite_link_safe

async def main():
    print("Testing gated link revocation...")
    
    # Test 1: Paced execution through telegram_mutation_gate
    fake_bot = MagicMock()
    call_log = []
    
    async def mock_revoke(chat_id, invite_link):
        call_log.append((chat_id, invite_link))
        return True
        
    fake_bot.revoke_chat_invite_link = AsyncMock(side_effect=mock_revoke)
    
    details = {}
    res = await _revoke_chat_invite_link_safe(
        fake_bot,
        chat_id=12345,
        invite_link="https://t.me/+abcde",
        result_details=details,
        priority=10,
    )
    assert res is True
    assert details.get("kind") == "revoked"
    assert len(call_log) == 1
    assert call_log[0] == (12345, "https://t.me/+abcde")
    print("Test 1 (Basic gated revocation): PASS")
    
    # Test 2: Priority ordering: Priority 0 jumps ahead of Priority 10
    gate = TelegramMutationGate(0.01)
    
    # Patch app's telegram_mutation_gate temporarily
    import app
    orig_gate = app.telegram_mutation_gate
    app.telegram_mutation_gate = gate
    
    order = []
    started = asyncio.Event()
    release = asyncio.Event()
    
    async def in_flight(chat_id, invite_link):
        order.append("in_flight")
        started.set()
        await release.wait()
        return True
        
    async def next_op(tag):
        order.append(tag)
        return True
        
    try:
        fake_bot.revoke_chat_invite_link = AsyncMock(side_effect=in_flight)
        t1 = asyncio.create_task(_revoke_chat_invite_link_safe(fake_bot, 1, "link1", priority=10))
        await started.wait()
        
        # Now enqueue a background revocation (priority 10) and a foreground user action (priority 0)
        t_bg = asyncio.create_task(gate.run(lambda: next_op("bg_revocation"), priority=10))
        t_fg = asyncio.create_task(gate.run(lambda: next_op("fg_manual_user_action"), priority=0))
        
        await asyncio.sleep(0.01)
        release.set()
        await asyncio.gather(t1, t_bg, t_fg)
        
        assert order == ["in_flight", "fg_manual_user_action", "bg_revocation"]
        print("Test 2 (Priority ordering - foreground jumps ahead of background): PASS")
        
        # Test 3: Flood control / TelegramRetryAfter handling
        async def flood_revoke(chat_id, invite_link):
            exc = TelegramRetryAfter(method=MagicMock(), message="Flood wait", retry_after=5)
            raise exc
            
        fake_bot.revoke_chat_invite_link = AsyncMock(side_effect=flood_revoke)
        flood_details = {}
        res = await _revoke_chat_invite_link_safe(
            fake_bot,
            chat_id=999,
            invite_link="https://t.me/+flood",
            max_retries=1,
            result_details=flood_details,
            priority=10,
        )
        assert res is False
        assert flood_details.get("kind") == "rate_limited"
        assert flood_details.get("retry_after") == 5.0
        
        # Check that the mutation gate recorded _blocked_until in the future
        loop = asyncio.get_running_loop()
        assert gate._blocked_until >= loop.time() + 4.0
        print("Test 3 (Flood wait propagates to gate._blocked_until): PASS")
        
    finally:
        app.telegram_mutation_gate = orig_gate
        
    print("ALL REVOCATION GATE TESTS PASSED!")

if __name__ == "__main__":
    asyncio.run(main())
