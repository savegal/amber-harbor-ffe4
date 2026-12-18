import asyncio
import time
from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.api import ApiError
from proxima_bot.config import Config
from proxima_bot.extended import ProximaApp
from proxima_bot.bot import BotApp, MAIN_MENU_TEXT


class MockTG:
    def __init__(self):
        self.out = []
    async def send(self, uid, text, markup=None, **kw):
        self.out.append((uid, text, markup))
    async def rich(self, uid, rich, plain, markup=None):
        self.out.append((uid, rich, markup))


class MockAPI:
    def __init__(self, stats_payload=None, accounts_payload=None, fail=False):
        self.stats_payload = stats_payload
        self.accounts_payload = accounts_payload
        self.fail = fail
        self.calls = []

    async def stats(self):
        self.calls.append('stats')
        if self.fail:
            raise ApiError('connection_unavailable', 503)
        return self.stats_payload or {}

    async def account_page(self, offset=0, limit=200, **kwargs):
        self.calls.append(('account_page', offset, limit, kwargs))
        if self.fail:
            raise ApiError('connection_unavailable', 503)
        return self.accounts_payload or {'accounts': [], 'total': 0}


def test_hub_member_menu_and_proxy_report_keep_context():
    async def run():
        db = ExtendedStore(':memory:')
        try:
            uid = 7
            db.grant(uid, 30)
            app = ProximaApp(Config('bot', 'tok', 99, hub_mode=True), db, MockTG(), MockAPI())

            async def read_task(upstream_id):
                return {'id': upstream_id, 'state': 'running', 'proxyBytes': 0}

            app.api.task = read_task

            def actions():
                return [b['callback_data'] for row in app.tg.out[-1][2]['inline_keyboard'] for b in row]

            async def click(action):
                assert action in actions()
                await app.callback(uid, {'data': action})

            await app.show_home(uid, quick=True)
            assert actions()[0] == 'create'
            assert {'proxies', 'accounts', 'images', 'settings', 'access', 'tools', 'tasks'} <= set(actions())
            assert {'templates', 'schedules', 'order_help'}.isdisjoint(actions())
            await click('tools')
            assert actions() == ['traffic:report', 'stats', 'home']
            await click('traffic:report')
            assert 'Нет замеров' in app.tg.out[-1][1]

            db.assign(uid, 'acc7')
            task_id = db.queue_task(uid, 'Замер', 'fetch', {'assets': {'accountIds': ['acc7']}})
            db.transition(task_id, 'running', upstream_id='provider1', snapshot={'proxyBytes': 0})
            await click('traffic:report')
            assert '0 Б' in app.tg.out[-1][1]
            assert 'Точные замеры' in app.tg.out[-1][1]
            await click('traffic:report:orders:0:month:date')
            await click('traffic:report:orders:0:month:usage')
            await click(f'traffic:report:task:{task_id}:0:month:usage')
            await click(f'traffic:report:refresh:{task_id}:0:month:usage')
            await click('traffic:report:orders:0:month:usage')
            await click('traffic:report')
            await click('traffic:report:prev')
            await click('tools')
            await click('stats')
            assert 'Статистика заказов' in app.tg.out[-1][1]
            await click('tools')
            await click('home')
            assert 'proxies' in actions()
        finally:
            db.close()

    asyncio.run(run())


def test_main_menu_formatting_with_exact_user_numbers():
    db = ExtendedStore(':memory:')
    app = BotApp(Config('token', 'key', 99), db, MockTG(), MockAPI())
    metrics = {
        'total_accounts': 359,
        'available_accounts': 147,
        'comments_today': 60,
        'replies_today': 0,
        'moderation_today': 1,
        'comments_day': 60,
        'replies_day': 2,
        'moderation_day': 26,
        'comments_week': 60,
        'replies_week': 2,
        'moderation_week': 26,
        'total_published': 62,
    }
    text = app.format_main_menu(metrics)
    assert '<b>𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁</b>' in text
    assert 'Аккаунты · <b>147 из 359 активны</b>' in text
    assert '<b>Публикации сегодня</b>' in text
    assert 'Комментарии <b>60</b> · Ответы <b>0</b>' in text
    assert 'На модерации · <b>1</b>' in text
    assert '24 часа · 60 / 2 / 26' in text
    assert '7 дней · 60 / 2 / 26' in text
    assert 'Всего опубликовано · <b>62</b>' in text
    db.close()


def test_main_menu_data_extraction_from_upstream_payload():
    async def run():
        db = ExtendedStore(':memory:')
        stats_payload = {
            'activeTaskCount': 0,
            'today': {'comments': 60, 'replies': 0, 'moderation': 1, 'attempts': 61},
            'day': {'comments': 60, 'replies': 2, 'moderation': 26, 'attempts': 88},
            'week': {'comments': 60, 'replies': 2, 'moderation': 26, 'attempts': 88},
            'all': {'comments': 60, 'replies': 2, 'moderation': 26, 'attempts': 88},
        }
        accounts_payload = {
            'accounts': [],
            'total': 359,
            'counts': {
                'total': 359,
                'active': 147,
                'expired': 12,
                'error': 5,
            }
        }
        api = MockAPI(stats_payload=stats_payload, accounts_payload=accounts_payload)
        app = ProximaApp(Config('token', 'key', 99), db, MockTG(), api)

        metrics = await app.get_main_menu_data()
        assert metrics['total_accounts'] == 359
        assert metrics['available_accounts'] == 147
        assert metrics['comments_today'] == 60
        assert metrics['replies_today'] == 0
        assert metrics['moderation_today'] == 1
        assert metrics['comments_day'] == 60
        assert metrics['replies_day'] == 2
        assert metrics['moderation_day'] == 26
        assert metrics['comments_week'] == 60
        assert metrics['replies_week'] == 2
        assert metrics['moderation_week'] == 26
        assert metrics['total_published'] == 62

        await app.show_home(99)
        assert len(app.tg.out) == 1
        sent_text = app.tg.out[0][1]
        assert '<h2>𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁</h2>' in sent_text
        assert '<td>Аккаунты</td><td>147 из 359 активны</td>' in sent_text
        assert '<td>Выполняются</td><td>0</td>' in sent_text
        assert '<td>В очереди</td><td>0</td>' in sent_text
        assert '<td>На паузе</td><td>0</td>' in sent_text
        assert 'Комментарии <b>60</b> · Ответы <b>0</b>' in sent_text
        assert 'На модерации · <b>1</b>' in sent_text
        assert '<details><summary>Статистика публикаций</summary>' in sent_text
        assert '<td>24 часа</td><td>60</td><td>2</td><td>26</td>' in sent_text
        assert '<td>7 дней</td><td>60</td><td>2</td><td>26</td>' in sent_text
        assert 'Всего опубликовано · <b>62</b>' in sent_text

        # Verify caching: second call does not invoke API methods again
        call_count_before = len(api.calls)
        metrics2 = await app.get_main_menu_data()
        assert len(api.calls) == call_count_before
        assert metrics2 == metrics

        db.close()
    asyncio.run(run())


def test_main_menu_fallback_on_api_error():
    async def run():
        db = ExtendedStore(':memory:')
        db.assign(7, 'acc-user-1')
        db.assign(7, 'acc-user-2')
        api = MockAPI(fail=True)
        app = ProximaApp(Config('token', 'key', 99), db, MockTG(), api)

        # Even with failed API, get_main_menu_data should not raise
        metrics = await app.get_main_menu_data(uid=7)
        assert metrics['total_accounts'] == 2
        assert metrics['available_accounts'] is None
        assert 'Всего 2 · статус уточняется' in app.format_main_menu(metrics)
        assert metrics['comments_today'] == 0
        assert metrics['total_published'] == 0

        await app.show_home(7)
        assert len(app.tg.out) == 1
        text = app.tg.out[0][1]
        assert '<h2>𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁</h2>' in text
        assert '<td>Аккаунты</td><td>Всего 2 · статус уточняется</td>' in text
        assert 'Комментарии <b>0</b> · Ответы <b>0</b>' in text
        assert 'Подписка не активна' in text
        assert app.tg.out[-1][2]['inline_keyboard'][0][0]['callback_data']=='create'
        assert app.tg.out[-1][2]['inline_keyboard'][4][0]['callback_data']=='access'
        assert 'Всего опубликовано · <b>0</b>' in text

        db.close()
    asyncio.run(run())


def test_main_menu_triggers_on_texts():
    async def run():
        db = ExtendedStore(':memory:')
        app = ProximaApp(Config('token', 'key', 99), db, MockTG(), MockAPI())
        for trigger in (MAIN_MENU_TEXT, 'Главное меню', '⌂ Главное меню', '🏠 Главное меню'):
            update = {
                'message': {
                    'chat': {'type': 'private'},
                    'from': {'id': 99},
                    'text': trigger
                }
            }
            await app.handle(update)
            assert '<h2>𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁</h2>' in app.tg.out[-1][1]
        db.close()
    asyncio.run(run())


def test_member_home_stats_are_isolated_from_workspace_and_owner():
    async def run():
        db = ExtendedStore(':memory:')
        try:
            db.grant(7, 30)
            db.grant(8, 30)
            db.assign(7, 'a7')
            db.assign(8, 'a8-1')
            db.assign(8, 'a8-2')
            t7 = db.queue_task(7, 'Свой заказ', 'publish', {'assets': {'accountIds': ['a7']}})
            db.transition(t7, 'completed', snapshot={'awemes': [{'comments': 5, 'replies': 2}], 'published': 7})
            t8 = db.queue_task(8, 'Чужой заказ', 'publish', {'assets': {'accountIds': ['a8-1']}})
            db.transition(t8, 'completed', snapshot={'awemes': [{'comments': 999, 'replies': 0}], 'published': 999})

            cfg = Config('bot', 'tok', 99, dispatch_enabled=True)
            api = MockAPI(
                stats_payload={
                    'accounts': {'total': 50, 'active': 40},
                    'tasks': {'active': 12},
                    'today': {'comments': 777, 'replies': 333, 'likes': 111},
                },
                accounts_payload={'accounts': [{'accountId': 'a7', 'status': 'active'}], 'total': 50},
            )
            app = ProximaApp(cfg, db, MockTG(), api)
            member_data = await app.get_main_menu_data(7)
            assert member_data['total_accounts'] == 1
            assert member_data['available_accounts'] == 1
            assert member_data['comments_today'] == 5
            assert member_data['replies_today'] == 2
            assert member_data['total_published'] == 7

            owner_data = await app.get_main_menu_data(99)
            assert owner_data['total_accounts'] == 50
            assert owner_data['comments_today'] == 777
        finally:
            db.close()

    asyncio.run(run())


def test_daily_quota_resets_at_configured_timezone_midnight(monkeypatch):
    from datetime import datetime, timezone

    # 2026-06-01 20:30 UTC is 23:30 in Europe/Moscow (+3) vs 01:30 next day in Asia/Almaty (+5)
    t_before = int(datetime(2026, 6, 1, 20, 30, tzinfo=timezone.utc).timestamp())
    t_after = int(datetime(2026, 6, 1, 21, 5, tzinfo=timezone.utc).timestamp())  # 00:05 MSK!
    clock = [t_before]
    monkeypatch.setattr('proxima_bot.db.now', lambda: clock[0])

    db = ExtendedStore(':memory:', timezone_name='Europe/Moscow')
    try:
        db.grant(7, 30)
        db.change_limit(7, 99, 'daily', 1)
        db.assign(7, 'a7')
        tid = db.queue_task(7, 'Дневной 1', 'publish', {'assets': {'accountIds': ['a7']}})
        db.transition(tid, 'completed')
        try:
            db.queue_task(7, 'Дневной 2', 'publish', {'assets': {'accountIds': ['a7']}})
            assert False, 'Expected daily quota limit before MSK midnight'
        except ValueError:
            pass

        # 21:05 UTC is 00:05 MSK next day -> quota resets even though UTC date didn't change yet!
        clock[0] = t_after
        tid2 = db.queue_task(7, 'После полуночи МСК', 'publish', {'assets': {'accountIds': ['a7']}})
        assert tid2
    finally:
        db.close()


def test_quick_home_does_not_flash_refresh_button_unless_stats_unavailable():
    async def run():
        db = ExtendedStore(':memory:')
        api = MockAPI(
            stats_payload={'today': {'comments': 3, 'replies': 1, 'moderation': 0},
                           'day': {'comments': 3, 'replies': 1, 'moderation': 0},
                           'week': {'comments': 3, 'replies': 1, 'moderation': 0},
                           'all': {'comments': 3, 'replies': 1, 'moderation': 0}},
            accounts_payload={'accounts': [], 'total': 5, 'counts': {'total': 5, 'active': 4}},
        )
        app = ProximaApp(Config('token', 'key', 99), db, MockTG(), api)
        try:
            # 1. Empty cache -> stats_pending without temporary refresh button
            await app.show_home(99, quick=True)
            pending_text, pending_markup = app.tg.out[-1][1], app.tg.out[-1][2]
            assert 'Обновляем сводку публикаций…' in pending_text
            assert 'Данные обновляются…' in pending_text
            assert 'Данные временно недоступны' not in pending_text
            assert all(b.get('callback_data') != 'home' for row in pending_markup['inline_keyboard'] for b in row)

            # 2. Stale (>20s) cache -> renders cached disclosure without flashing refresh button
            metrics = await app.get_main_menu_data(99)
            app._home_stats_cache['owner'] = (time.monotonic() - 30.0, metrics)
            await app.show_home(99, quick=True)
            stale_text, stale_markup = app.tg.out[-1][1], app.tg.out[-1][2]
            assert '<details><summary>Статистика публикаций</summary>' in stale_text
            assert 'Последняя загруженная сводка' not in stale_text
            assert all(b.get('callback_data') != 'home' for row in stale_markup['inline_keyboard'] for b in row)

            # 3. Actual API failure -> shows manual retry button and does not pin failed cache
            app._home_stats_cache.clear()
            api.fail = True
            await app.show_home(99)
            err_text, err_markup = app.tg.out[-1][1], app.tg.out[-1][2]
            assert 'Статистика публикаций временно недоступна.' in err_text
            assert any(b.get('callback_data') == 'home' for row in err_markup['inline_keyboard'] for b in row)
            calls_before = len(api.calls)
            await app.get_main_menu_data(99)
            assert len(api.calls) > calls_before
        finally:
            db.close()

    asyncio.run(run())
