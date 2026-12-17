import asyncio
from proxima_bot.api import Telegram, TelegramError


class Recorder(Telegram):
    def __init__(self, fail_edit=None):
        super().__init__(None, 'x')
        self.calls = []
        self.fail_edit = fail_edit

    async def call(self, method, data, *, timeout=25):
        self.calls.append((method, data))
        if method == 'editMessageText' and self.fail_edit:
            raise TelegramError(400, self.fail_edit)
        return {'message_id': data.get('message_id', 99), 'chat': {'id': data['chat_id']}}


def run(coro):
    return asyncio.run(coro)


def test_first_message_after_button_edits_then_sends_new():
    async def scenario():
        tg = Recorder()
        token = tg.edit_in_place(1, 10)
        await tg.send(1, 'menu', {'inline_keyboard': []})
        await tg.send(1, 'second')
        await tg.send(2, 'other user')
        tg.reset_edit(token)
        await tg.send(1, 'outside button')
        return [m for m, _ in tg.calls]
    assert run(scenario()) == ['editMessageText', 'sendMessage', 'sendMessage', 'sendMessage']


def test_reply_keyboard_and_failed_edit_fall_back_to_new_message():
    async def scenario():
        tg = Recorder()
        token = tg.edit_in_place(1, 10)
        await tg.send(1, 'kb', {'keyboard': [[{'text': 'Главное меню'}]]})
        tg.reset_edit(token)
        bad = Recorder(fail_edit="message can't be edited")
        token = bad.edit_in_place(1, 10)
        await bad.rich(1, '<p>x</p>', 'x')
        bad.reset_edit(token)
        return [m for m, _ in tg.calls], [m for m, _ in bad.calls]
    first, second = run(scenario())
    assert first == ['sendMessage']
    assert second == ['editMessageText', 'editMessageText', 'sendRichMessage']


def test_not_modified_counts_as_success_and_notifies_listeners():
    async def scenario():
        tg = Recorder(fail_edit='Bad Request: message is not modified')
        seen = []
        tg.edit_listeners.append(lambda chat, mid: seen.append((chat, mid)))
        token = tg.edit_in_place(1, 10)
        result = await tg.send(1, 'same')
        tg.reset_edit(token)
        return result, seen, [m for m, _ in tg.calls]
    result, seen, calls = run(scenario())
    assert result['message_id'] == 10 and seen == [(1, 10)] and calls == ['editMessageText']


def test_preferred_rich_home_sends_a_rich_message_after_rejected_edit():
    class PlainMessageRecorder(Recorder):
        async def call(self, method, data, *, timeout=25):
            if method == 'editMessageText' and 'rich_message' in data:
                self.calls.append((method, data))
                raise TelegramError(400, 'message does not support rich edits')
            return await super().call(method, data, timeout=timeout)

    async def scenario():
        tg = PlainMessageRecorder()
        token = tg.edit_in_place(1, 10)
        try:
            await tg.rich(1, '<h2>TikTok</h2>', 'TikTok', prefer_rich=True)
        finally:
            tg.reset_edit(token)
        return [method for method, _ in tg.calls]

    assert run(scenario()) == ['editMessageText', 'sendRichMessage']


def test_background_home_refresh_edits_a_cover_and_never_sends_replacement():
    async def scenario():
        tg = Recorder(fail_edit="message can't be edited")
        token = tg.edit_in_place(1, 10, edit_only=True)
        try:
            result = await tg.rich(1, '<h2>TikTok</h2>', 'TikTok', photo_file_id='cover')
            assert result['message_id'] == 10
        finally:
            tg.reset_edit(token)
        assert [method for method, _ in tg.calls] == ['editMessageText', 'editMessageCaption']

        tg.calls.clear()
        token = tg.edit_in_place(1, 11, edit_only=True)
        try:
            assert await tg.rich(1, '<h2>TikTok</h2>', 'TikTok') == {}
        finally:
            tg.reset_edit(token)
        assert [method for method, _ in tg.calls] == ['editMessageText', 'editMessageText']

    run(scenario())


def test_stale_media_cover_logs_reason_and_keeps_rich_without_cover(caplog):
    import logging

    class StaleCoverRecorder(Recorder):
        async def call(self, method, data, *, timeout=25, photo=None):
            self.calls.append((method, data))
            has_media = isinstance(data.get('rich_message'), dict) and bool(data['rich_message'].get('media'))
            if method == 'sendRichMessage' and has_media:
                raise TelegramError(400, 'Bad Request: RICH_MESSAGE_DOCUMENT_INVALID')
            if method == 'sendVideo':
                raise TelegramError(400, 'Bad Request: wrong file identifier/HTTP URL specified')
            return {'message_id': 120, 'chat': {'id': data['chat_id']}}

    async def scenario():
        tg = StaleCoverRecorder()
        with caplog.at_level(logging.WARNING):
            res = await tg.rich(
                1,
                '<h2>TikTok</h2><video src="tg://video?id=preview"></video><p>Готово</p>',
                'TikTok\nГотово',
                media_file=('video', 'stale-video-id'),
                prefer_rich=True,
            )
        return res, tg.calls

    res, calls = run(scenario())
    assert res['message_id'] == 120
    assert [m for m, _ in calls] == ['sendRichMessage', 'sendVideo', 'sendRichMessage']
    assert 'media' not in calls[-1][1]['rich_message']
    assert '<video' not in calls[-1][1]['rich_message']['html']
    assert 'RICH_MESSAGE_DOCUMENT_INVALID' in caplog.text
    assert 'wrong file identifier/HTTP URL specified' in caplog.text
