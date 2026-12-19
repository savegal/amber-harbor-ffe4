"""Defaults for new orders, stored separately for each member of a cabinet."""
from dataclasses import replace

from .order_form import OrderField, field_text, order_fields, parse_field, preset_rows
from .order_limits import fetch_quick_rows
from .presentation import keyboard
from .rich_ui import HOME_BACK, screen


PUBLICATION_DEFAULTS = tuple(order_fields('publish', {'form_template': True}))
ORDER_DEFAULTS = {
    field.key: field for field in (
        *PUBLICATION_DEFAULTS,
        OrderField('likes', 'Лайков на комментарий', 15, 100, 1),
        OrderField('fetch_count', 'Комментариев на видео', 100, 1000, 1),
        OrderField('fetch_replies', 'Собирать ответы', False),
    )
}
SETTINGS_GROUPS = {
    'publication': ('Комментарии и ответы', tuple(field.key for field in PUBLICATION_DEFAULTS)),
    'collection': ('Сбор комментариев', ('fetch_count', 'fetch_replies')),
    'likes': ('Лайки на комментарии', ('likes',)),
}
GROUP_BY_FIELD = {key:group for group,(_,keys) in SETTINGS_GROUPS.items() for key in keys}
SETTINGS_LABELS = {
    'commentsPerVideo': 'Главных на видео',
    'repliesPerComment': 'Ответов на комментарий',
    'likesPerComment': 'Лайков на главный',
    'likesPerReply': 'Лайков на ответ',
}
LIMIT_KEYS={'fetch_count':'fetchCount','likes':'likesPerItem'}


class PersonalSettingsMixin:
    def personal_defaults_for(self, uid, mode, data):
        choices = self.saved_order_defaults(uid)
        values = dict(data)
        if mode in ('publish', 'reply_links', 'keyword_reply', 'source_reply'):
            defaults = {f.key: choices[f.key] for f in PUBLICATION_DEFAULTS
                        if type(choices.get(f.key)) is int and f.minimum <= choices[f.key] <= f.maximum}
            if mode != 'publish' and defaults.get('repliesPerComment') == 0:
                defaults.pop('repliesPerComment')
            values['options'] = {**defaults, **(data.get('options') or {})}
        elif mode == 'fetch':
            count=choices.get('fetch_count')
            if type(count) is int and 1<=count<=1000:
                values.setdefault('fetch_count', count)
            if type(choices.get('fetch_replies')) is bool:
                values.setdefault('fetch_replies', choices['fetch_replies'])
        elif mode == 'commentlike':
            if type(choices.get('likes')) is int and 1 <= choices['likes'] <= 100:
                values.setdefault('likes', choices['likes'])
        return values

    def saved_order_defaults(self,uid):
        saved=self.db.preferences(uid).get('order_defaults')
        return saved if isinstance(saved,dict) else {}

    @staticmethod
    def limited_default_field(key,limits):
        field=ORDER_DEFAULTS[key]
        cap=limits.get(LIMIT_KEYS.get(key,key))
        if cap is None:return field
        return replace(field,default=min(field.default,cap),maximum=cap)

    @staticmethod
    def order_default_text(field,value):
        return ('Да' if value else 'Нет') if field.boolean else field_text(field,value)

    async def order_defaults_screen(self, uid, group='', *, notice=''):
        saved=self.saved_order_defaults(uid)
        draft=self.db.draft(uid)
        if draft and draft['mode']=='order_default':
            self.db.clear_draft(uid)
        if not group:
            rich,plain=screen('⚙ Настройки',subtitle='Эти значения подставляются в твои новые заказы.',caption=notice)
            rows=[[(title,'defaults:group:'+key,None)] for key,(title,_) in SETTINGS_GROUPS.items()]
            if not self.owner(uid) and hasattr(self,'proxy_import_policy'):
                rows.append([('Источник прокси для заказов','ws:proxy-source',None)])
            if saved:
                rows.append([('Вернуть стандартные значения','defaults:reset',None)])
            return await self.tg.rich(uid,rich,plain,keyboard(*rows,[HOME_BACK]))

        title,keys=SETTINGS_GROUPS[group]
        limits=self.db.order_volume_caps()
        rows=[]
        for key in keys:
            field=self.limited_default_field(key,limits)
            label=SETTINGS_LABELS.get(key,field.label)
            current=saved.get(key,field.default)
            if not field.boolean and type(current) is int:current=min(current,field.maximum)
            value=self.order_default_text(field,current)
            rows.append([(f'{label} · {value}','defaults:edit:'+key,None)])
        rich,plain=screen('⚙ '+title,caption=notice)
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Настройки','settings',None)]))

    def set_order_default(self, uid, key, value):
        prefs = self.db.preferences(uid)
        prefs['order_defaults'] = {**self.saved_order_defaults(uid), key: value}
        self.db.set_preferences(uid, prefs)

    async def order_defaults_editor(self,uid,key,*,error=''):
        limits=self.db.order_volume_caps()
        field=self.limited_default_field(key,limits)
        saved=self.saved_order_defaults(uid)
        label=SETTINGS_LABELS.get(key,field.label)
        current=saved.get(key,field.default)
        if type(current) is int:current=min(current,field.maximum)
        value=self.order_default_text(field,current)
        choices=[[(str(n),f'defaults:set:{key}:{n}',None) for n in row]
                 for row in fetch_quick_rows(limits)] if key=='fetch_count' else []
        if key=='repliesPerComment':
            choices=[[(str(n),f'defaults:set:{key}:{n}','primary' if n==current else None)
                      for n in row] for row in preset_rows(field)]
        hint=(('Выбери кнопку или введи' if choices else 'Введи')+f' число от {field.minimum} до {field.maximum}.')
        rich,plain=screen(label,[('Сейчас',value)],caption=error or hint)
        await self.tg.rich(uid,rich,plain,keyboard(*choices,[('↶ Назад','defaults:group:'+GROUP_BY_FIELD[key],None)]))

    async def order_defaults_callback(self, uid, action):
        if not self.db.is_active(uid, self.cfg.owner_id):
            return await self.access(uid)
        if action == 'defaults':
            return await self.order_defaults_screen(uid)
        if action == 'defaults:reset':
            prefs = self.db.preferences(uid)
            prefs.pop('order_defaults', None)
            self.db.set_preferences(uid, prefs)
            return await self.order_defaults_screen(uid,notice='Стандартные значения восстановлены.')
        parts = action.split(':')
        if len(parts) < 3:
            return
        _, verb, key, *rest = parts
        if verb=='group' and key in SETTINGS_GROUPS and not rest:
            return await self.order_defaults_screen(uid,key)
        field = ORDER_DEFAULTS.get(key)
        if field is None:
            return
        saved = self.saved_order_defaults(uid)
        if verb == 'edit' and not rest:
            if field.boolean:
                self.set_order_default(uid, key, not saved.get(key, field.default))
                return await self.order_defaults_screen(uid,GROUP_BY_FIELD[key],notice='Сохранено.')
            self.db.save_draft(uid, 'order_default', key, {})
            return await self.order_defaults_editor(uid,key)
        if verb == 'set' and len(rest) == 1:
            return await self.order_defaults_input(uid, rest[0], key=key)

    async def order_defaults_input(self, uid, text, *, key):
        draft = self.db.draft(uid)
        if not draft or draft['mode'] != 'order_default' or draft['step'] != key:
            return
        field = ORDER_DEFAULTS.get(key)
        if not field or not self.db.is_active(uid, self.cfg.owner_id):
            return
        limits=self.db.order_volume_caps()
        try:
            value = parse_field(self.limited_default_field(key,limits), text)
        except ValueError as exc:
            return await self.order_defaults_editor(uid,key,error=str(exc))
        self.set_order_default(uid, key, value)
        await self.order_defaults_screen(uid,GROUP_BY_FIELD[key],notice='Сохранено.')
