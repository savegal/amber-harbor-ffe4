import asyncio
from datetime import datetime, timedelta

from test_extended import seed_approved_template, button_callback, new_app
from test_guided_order_form import click
from test_order_flows import VIDEO


def save(app, uid=7, mode='publish', **fields):
    return seed_approved_template(app, uid, 'Готовые тексты', mode, {'draft': {
        'name': 'Готовые тексты', 'comments': ['Комментарий из шаблона'],
        'replies': ['Ответ из шаблона'], 'ask_fields': ['videos'], **fields,
    }})


def test_library_search_and_filters_keep_the_order_and_return_to_the_same_list():
    async def run():
        app=new_app()
        try:
            tid=save(app)
            pending=app.db.save_template(7,'Правка','publish',{'draft':{'comments':['Текст']}})
            review=app.db.template_review(7,pending)
            app.db.decide_template_review(99,review['revision'],False)
            await app.choose_order_template(7,'publish',{'name':'Черновик','videos':[VIDEO]})
            before=app.db.draft(7)
            await app.templates(7)
            await click(app,'templates_scope:declined:')
            assert 'Правка' in app.tg.out[-1][1] and 'Готовые тексты' not in app.tg.out[-1][1]
            await click(app,'tpl_find')
            await app.input_draft(7,'гоТОвые')
            assert 'Готовые тексты' in app.tg.out[-1][1] and 'Правка' not in app.tg.out[-1][1]
            assert app.db.draft(7)['data']==before['data']
            await click(app,'templates_scope:ready:')
            await click(app,'tpl:'+tid)
            await click(app,'templates_scope:ready:0')
            await click(app,'tpl_reset')
            assert 'Правка' in app.tg.out[-1][1] and 'Готовые тексты' in app.tg.out[-1][1]
            await click(app,'wiz_continue')
            assert app.db.draft(7)['data']==before['data']
        finally:
            app.db.close()
    asyncio.run(run())


def test_quick_schedule_stops_on_review_and_source_replies_stay_in_collection():
    from proxima_bot.db import now
    from test_guided_order_form import options

    async def run():
        app=new_app()
        try:
            await app.create(7)
            assert 'source_reply' not in str(app.tg.out[-1]) and 'collections_pick' not in str(app.tg.out[-1])
            await options(app,'fetch')
            await click(app,'wiz:quick:')
            await click(app,'wiz:edit_when:')
            start=now()
            await click(app,'wiz:delay_60:')
            draft=app.db.draft(7)
            assert draft['step']=='review' and start+3600<=draft['data']['fire_at']<=now()+3600
            assert not app.db.recent_tasks(7)
        finally:
            app.db.close()
    asyncio.run(run())


def test_template_can_be_chosen_inside_new_order_and_volume_is_still_confirmed():
    async def run():
        app = new_app()
        try:
            tid = save(app, videos=['7420000000000000000'])
            await app.callback(7, {'data': 'new:publish'})
            assert app.db.draft(7)['step']=='choose_template'
            await click(app, 'wiz:tpl_' + tid + ':')
            assert app.db.draft(7)['step'] == 'videos'
            assert 'Шаблон ·' in app.tg.out[-1][1] and 'Готовые тексты' in app.tg.out[-1][1]
            assert 'Выбрать шаблон' not in str(app.tg.out[-1][2])
            # When another approved template exists, offer a secondary switch button instead of primary 'Выбрать шаблон'.
            save(app, videos=['7420000000000000000'])
            await app.show_wizard(7)
            assert 'Сменить шаблон · 2' in str(app.tg.out[-1][2])
            assert 'Выбрать шаблон' not in str(app.tg.out[-1][2])
            await app.input_draft(7, VIDEO)
            draft = app.db.draft(7)
            assert draft['step'] == 'options'
            assert draft['data']['comments'] == ['Комментарий из шаблона']
            assert draft['data']['replies'] == ['Ответ из шаблона']
            assert app.db.recent_tasks(7) == []
            await click(app, 'wiz:quick:')
            assert app.db.draft(7)['step'] == 'review'
        finally:
            app.db.close()
    asyncio.run(run())


def test_template_preview_keeps_draft_and_detects_a_replaced_revision():
    async def run():
        app=new_app()
        try:
            tid=save(app)
            app.db.set_template_approval_required(99,False)
            await app.choose_order_template(7,'publish',{'name':'Черновик','videos':[VIDEO]})
            before=app.db.draft(7)
            await click(app,'wiz:tplpeek_'+tid+'_')
            assert 'Комментарий из шаблона' in app.tg.out[-1][1]
            assert app.db.draft(7)==before
            choose=button_callback(app,'wiz:tplpick_'+tid+'_')
            app.db.save_template(7,'Новая версия','publish',{'draft':{'comments':['Правка']}},template_id=tid)
            await app.callback(7,{'data':choose})
            assert app.db.draft(7)==before
            assert 'Версия шаблона изменилась' in app.tg.out[-1][1]
            await click(app,'wiz:tplpeek_'+tid+'_')
            await click(app,'wiz:tplpick_'+tid+'_')
            after=app.db.draft(7)
            assert after['step']=='options' and after['data']['videos']==[VIDEO]
            assert after['data']['comments']==['Правка']
        finally:
            app.db.close()
    asyncio.run(run())


def test_quick_template_selection_uses_the_revision_displayed_in_the_picker():
    async def run():
        app=new_app()
        try:
            tid=save(app)
            app.db.set_template_approval_required(99,False)
            await app.choose_order_template(7,'publish',{'name':'Черновик','videos':[VIDEO]})
            old=button_callback(app,'wiz:tpl_'+tid+':')
            assert 'Главные 1 · Ответы 1' in app.tg.out[-1][1]
            before=app.db.draft(7)
            app.db.save_template(7,'Правки','publish',{'draft':{'comments':['Новые тексты']}},template_id=tid)
            await app.callback(7,{'data':old})
            assert 'Версия шаблона изменилась' in app.tg.out[-1][1]
            assert app.db.draft(7)==before
            await click(app,'wiz:tpl_'+tid+':')
            assert app.db.draft(7)['data']['comments']==['Новые тексты']
        finally:
            app.db.close()
    asyncio.run(run())


def test_opening_another_reply_template_allows_returning_to_the_same_review():
    async def run():
        app=new_app()
        try:
            save(app)
            app.save_wizard_step(7,'source_reply','review',{'source_task':'source','target_count':17})
            expected=app.db.draft(7)
            returned=[]

            async def review(uid):
                returned.append(app.db.draft(uid))

            app.source_reply_preview=review
            token=expected['data']['wizard_token']
            await app.callback(7,{'data':f'source:template:{token}'})
            assert 'Выбор шаблона' in app.tg.out[-1][1]
            assert app.db.draft(7)==expected
            await click(app,'source:review:')
            assert returned==[expected]
        finally:
            app.db.close()
    asyncio.run(run())


def test_create_and_edit_template_from_order_without_losing_targets():
    async def run():
        app=new_app()
        try:
            app.db.set_template_approval_required(99,False)
            await app.choose_order_template(7,'publish',{'name':'Черновик','videos':[VIDEO]})
            original=app.db.draft(7)['data']
            await click(app,'tpl_new')
            await click(app,'tpl_new:full')
            await app.input_draft(7,'Мои тексты')
            assert app.db.draft(7)['step']=='comments'
            await app.input_draft(7,'Комментарий')
            assert app.db.draft(7)['step']=='replies'
            await app.input_draft(7,'Первый ответ')
            await click(app,'lt:save:')
            tid=app.db.templates(7)[0]['template_id']
            assert app.db.draft(7)['data']==original
            await click(app,'tpl_edit:'+tid)
            await click(app,'lt:edit_replies:')
            await click(app,'lt:download:')
            assert app.tg.documents[-1][1].decode()=='Первый ответ\n'
            await click(app,'lt:append:')
            await app.input_draft(7,'Второй ответ\nПервый ответ')
            await click(app,'lt:save:')
            await click(app,'wiz:tplpeek_'+tid+'_')
            await click(app,'wiz:tplpick_'+tid+'_')
            data=app.db.draft(7)['data']
            assert data['videos']==[VIDEO] and data['name']=='Черновик'
            assert data['replies']==['Первый ответ','Второй ответ']
        finally:
            app.db.close()
    asyncio.run(run())


def test_template_selection_keeps_targets_and_applies_saved_volume():
    async def run():
        app = new_app()
        try:
            tid = save(app, videos=['7420000000000000009'], options={'commentsPerVideo': 60})
            await app.choose_order_template(7,'publish',{'name':'Повтор','videos':[VIDEO]})
            await click(app, 'wiz:tpl_' + tid + ':')
            current = app.db.draft(7)
            assert current['step'] == 'options'
            assert current['data']['videos'] == [VIDEO]
            assert current['data']['options']['commentsPerVideo'] == 60
        finally:
            app.db.close()
    asyncio.run(run())


def test_picker_filters_ownership_type_and_handles_cancel_and_pagination():
    async def run():
        app = new_app()
        try:
            foreign = save(app, uid=8)
            other = save(app, mode='reply_links')
            ids = [save(app) for _ in range(12)]
            await app.callback(7, {'data': 'new:publish'})
            original = app.db.draft(7)
            assert foreign not in str(app.tg.out[-1][2])
            assert other not in str(app.tg.out[-1][2])
            await click(app, 'wiz:tplpage_1:')
            assert ids[0] in str(app.tg.out[-1][2])
            await click(app, 'create')
            assert app.db.draft(7)['data'] == original['data']
            token = original['data']['wizard_token']
            for tid in (foreign, other):
                await app.callback(7, {'data': f'wiz:tpl_{tid}:{token}'})
                assert app.db.draft(7)['data'] == original['data']
                assert 'недоступен' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_no_template_prevents_order_creation():
    async def run():
        app = new_app()
        try:
            await app.callback(7, {'data': 'new:publish'})
            assert app.db.draft(7)['step'] == 'choose_template'
            await app.input_draft(7,VIDEO)
            await app.submit(7)
            assert app.db.draft(7)['step']=='choose_template'
            assert not app.db.recent_tasks(7)
            assert 'одобренный владельцем' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_template_order_can_be_scheduled_from_volume_screen():
    async def run():
        app = new_app()
        try:
            tid = save(app)
            await app.from_template(7,tid)
            await app.input_draft(7,VIDEO)
            assert app.db.draft(7)['step']=='options'
            await click(app,'wiz:skip:')
            assert app.db.draft(7)['step']=='when'
            when=(datetime.now(app.schedule_zone)+timedelta(days=1)).replace(second=0,microsecond=0)
            await app.input_draft(7,when.strftime('%d.%m.%Y %H:%M'))
            await click(app,'wiz:submit:')
            task,=app.db.recent_tasks(7)
            assert task['fire_at']==int(when.timestamp())
        finally:
            app.db.close()

    asyncio.run(run())
