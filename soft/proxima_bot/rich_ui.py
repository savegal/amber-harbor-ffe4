"""Native Bot API 10.3+ layout primitives; no browser HTML or custom CSS."""
from __future__ import annotations

from .brand import HOME_TITLE
from .presentation import date_from_unix, h, number, rich_table, rich_time


STAGES=('Материалы','Объём','Проверка')
HOME_BACK=('↶ В кабинет','home',None)


def stage_html(stage:int)->str:
    if not 1<=stage<=len(STAGES):raise ValueError('Unknown order stage')
    return '<footer>'+(' → '.join('<b>'+label+'</b>' if i==stage else ('✓ '+label if i<stage else label)
                                 for i,label in enumerate(STAGES,1)))+'</footer>'


def screen(title:str,items=(),*,subtitle:str='',stage:int|None=None,lead:tuple[str,str]=('',''),caption:str='')->tuple[str,str]:
    rich='<h2>'+h(title)+'</h2>'
    plain='<b>'+h(title)+'</b>'
    if stage:
        rich+=stage_html(stage)
        plain+='\n'+str(stage)+' из 3 · '+STAGES[stage-1]
    if subtitle:
        rich+='<p>'+h(subtitle)+'</p>'
        plain+='\n'+h(subtitle)
    rich+=lead[0]
    plain+=lead[1]
    for label,value in items:
        rich+='<p>'+h(label)+' · <b>'+h(value)+'</b></p>'
        plain+='\n'+h(label)+' · <b>'+h(value)+'</b>'
    if caption:
        rich+='<footer>'+h(caption)+'</footer>'
        plain+='\n\n'+h(caption)
    return rich,plain


def order_launch(fire_at:int|None,timezone_name:str,*,paused:bool)->tuple[str,str]:
    if fire_at:
        date=date_from_unix(fire_at,timezone_name)
        rich='<p><b>Запуск</b> · не раньше '+rich_time(fire_at,date)+'</p>'
        plain='\n<b>Запуск</b> · не раньше '+h(date)
    else:
        rich='<p><b>Запуск</b> · по очереди кабинета</p>'
        plain='\n<b>Запуск</b> · по очереди кабинета'
    if paused:
        notice='Запуск очереди приостановлен. Заказ будет ждать её возобновления.'
        rich='<blockquote>'+h(notice)+'</blockquote>'+rich
        plain='\n<b>'+h(notice)+'</b>'+plain
    return rich,plain+'\n'


def button_row(*buttons:tuple[str,str,str|None])->str:
    """Documented RichMessageButton callback data is limited to 1–64 bytes."""
    if not 1<=len(buttons)<=8:raise ValueError('A Rich button row requires 1–8 buttons')
    result='<tg-button-row>'
    for label,callback,style in buttons:
        if not 1<=len(callback.encode('utf-8'))<=64:raise ValueError('callback too long')
        if style not in (None,'primary','success','danger','link'):raise ValueError('Unknown Rich button style')
        result+='<tg-button type="callback_data" data="'+h(callback)+'"'+(' style="'+style+'"' if style else '')+'>'+h(label)+'</tg-button>'
    return result+'</tg-button-row>'


def disclosure(label:str,body:str,*,opened:bool=False)->str:
    return '<details'+(' open' if opened else '')+'><summary>'+h(label)+'</summary>'+body+'</details>'


def linked_entry(title:str,action:str,*details:str)->tuple[str,str]:
    lines=[h(line) for line in details if line]
    rich=button_row((title,action,'link'))
    plain='\n\n<b>'+h(title)+'</b>'
    if lines:
        rich+='<footer>'+'<br>'.join(lines)+'</footer>'
        plain+='\n'+'\n'.join(lines)
    return rich,plain


def order_entry(title:str,action:str,status:str,kind:str,progress:str='',context:str='',
                *,open_label:str='Открыть заказ')->tuple[str,str]:
    summary=' · '.join(part for part in (kind if kind not in title else '',progress) if part)
    line=f'<b>{h(status)}</b>'+(' · '+h(summary) if summary else '')
    rich=f'<hr><h3>{h(title)}</h3><p>{line}</p>'
    plain=f'\n\n<b>{h(title)}</b>\n{line}'
    if context:
        rich+=f'<footer>{h(context)}</footer>'
        plain+=f'\n{h(context)}'
    return rich+button_row((open_label,action,'link')),plain


def home_card(metrics:dict,*,access:str='',pool:str='',orders:tuple[int,int]|None=None,
              order_label:str='Мои заказы',primary:tuple[str,str,str|None]|None=None,
              secondary:tuple[str,str,str|None]|None=None,
              title:str=HOME_TITLE,description:str='')->tuple[str,str]:
    pool_label = '' if pool.strip().casefold() == 'основной' else pool
    rich, plain = screen(title, subtitle=description)
    if pool_label:
        rich += '<p>' + h(pool_label) + '</p>'
        plain += '\n' + h(pool_label)
    actions = [button for button in (primary, secondary) if button is not None]
    if actions:
        rich += button_row(*actions)
    if access:
        rich+='<p>'+h(access)+'</p>'
        plain+='\n'+h(access)

    total=number(metrics.get('total_accounts'))
    available=metrics.get('available_accounts')
    accounts=(f'Всего {total} · статус уточняется' if available is None
              else f'{number(available)} из {total} активны')
    if total=='0':
        if metrics.get('stats_pending') and metrics.get('accounts_unavailable'):
            accounts='Данные обновляются…'
        else:
            accounts='Данные временно недоступны' if metrics.get('accounts_unavailable') else 'Нет аккаунтов'
    if metrics.get('web_only') and available is not None:
        accounts=f'По сводке {number(available)} из {total}'
    overview=[('Аккаунты',accounts)]
    if orders is not None:
        running,queued=orders
        overview.append((order_label,f'В работе {number(running)} · ждут {number(queued)}'))
    rich+=rich_table(('Сводка','Сейчас'),overview)
    plain+='\n\n'+'\n'.join(f'{h(label)} · <b>{h(value)}</b>' for label,value in overview)
    if metrics.get('web_only'):
        note='Только веб · '+number(metrics['web_only'])+'. Эти сессии могут входить в сводку.'
        rich+='<footer>'+h(note)+'</footer>'
        plain+='\n'+h(note)
    if metrics.get('stats_unavailable'):
        note='Статистика публикаций временно недоступна.'
        return rich+'<footer>'+note+'</footer>',plain+'\n\n'+note
    if metrics.get('stats_pending'):
        note='Обновляем сводку публикаций…'
        return rich+'<footer>'+note+'</footer>',plain+'\n\n'+note

    today=(f'Комментарии <b>{number(metrics.get("comments_today"))}</b>'
           f' · Ответы <b>{number(metrics.get("replies_today"))}</b>')
    today_title = 'Публикации в заказах за сегодня' if metrics.get('by_order_date') else 'Публикации сегодня'
    stats=f'<h3>{today_title}</h3><p>'+today+'</p>'
    plain+='\n\n'+('<blockquote expandable>' if primary else '') + f'<b>{today_title}</b>\n'+today
    if moderation:=metrics.get('moderation_today'):
        text='На модерации · <b>'+number(moderation)+'</b>'
        stats+='<p>'+text+'</p>'
        plain+='\n'+text

    history=[(label,*(number(metrics.get(f'{key}_{period}')) for key in ('comments','replies','moderation')))
             for period,label in (('day','24 часа'),('week','7 дней'))]
    published=number(metrics.get('total_published'))
    stats+=rich_table(('Период','Комм.','Ответы','Модер.'),history)
    rich+=disclosure('Статистика публикаций',stats+f'<p>Всего опубликовано · <b>{published}</b></p>')
    plain+='\n\n<b>Комментарии / ответы / модерация</b>\n'+'\n'.join(
        f'{h(label)} · {comments} / {replies} / {moderation}' for label,comments,replies,moderation in history)
    plain+=f'\nВсего опубликовано · <b>{published}</b>'
    if primary:plain+='</blockquote>'
    return rich,plain
