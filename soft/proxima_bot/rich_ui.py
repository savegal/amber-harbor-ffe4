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


def clip_text(value:object,width:int)->str:
    txt=' '.join(str(value if value is not None else '—').split())
    if len(txt)<=width:
        return txt
    return txt[:max(1,width-1)]+'…'


def kv_block(
    title:str|None,
    headers:tuple[str,str],
    rows:list[tuple[str,object]],
    *,
    code_values:bool=False,
)->tuple[str,str]:
    """Render key-value parameters as a bordered Rich table and crisp tree block in plain HTML."""
    clean=[(str(k),str(v) if (v is not None and str(v).strip()!='') else '—') for k,v in rows]
    if not clean:
        return '',''
    rich=(f'<h3>{h(title)}</h3>' if title else '')+rich_table(headers,clean)
    plain_lines=[f'<b>{h(title)}</b>'] if title else []
    for idx,(k,v) in enumerate(clean):
        branch='└' if idx==len(clean)-1 else '├'
        val_html=f'<code>{h(v)}</code>' if code_values else f'<b>{h(v)}</b>'
        plain_lines.append(f'{branch} {h(k)} · {val_html}')
    return rich,'\n'.join(plain_lines)


def grid_block(
    title:str|None,
    headers:tuple[str,...],
    rows:list[tuple[object,...]],
    *,
    empty:str='Пока записей нет.',
    widths:tuple[int,...]|None=None,
)->tuple[str,str]:
    """Render multi-column data as a Rich table and compact monospace <pre> table in plain HTML."""
    if not rows:
        rich=(f'<h3>{h(title)}</h3>' if title else '')+f'<p>{h(empty)}</p>'
        plain=(f'<b>{h(title)}</b>\n' if title else '')+h(empty)
        return rich,plain
    str_rows=[[str(c) if (c is not None and str(c).strip()!='') else '—' for c in r] for r in rows]
    rich=(f'<h3>{h(title)}</h3>' if title else '')+rich_table(headers,str_rows)
    col_widths:list[int]=[]
    for i,hdr in enumerate(headers):
        cap=widths[i] if (widths and i<len(widths)) else 18
        w=min(cap,max([len(hdr),*(len(' '.join(r[i].split())) for r in str_rows)]))
        col_widths.append(max(2,w))
    clipped=[[clip_text(r[i],col_widths[i]) for i in range(len(headers))] for r in str_rows]
    hdr_line=' │ '.join(clip_text(headers[i],col_widths[i]).ljust(col_widths[i]) for i in range(len(headers)))
    sep_line='─┼─'.join('─'*w for w in col_widths)
    body_lines=[' │ '.join(r[i].ljust(col_widths[i]) for i in range(len(headers))) for r in clipped]
    pre='\n'.join([hdr_line,sep_line,*body_lines])
    plain=(f'<b>{h(title)}</b>\n' if title else '')+f'<pre>{h(pre)}</pre>'
    return rich,plain


def callout_block(text:str,*,prefix:str='',label:str='')->tuple[str,str]:
    """Render a short guidance/warning blockquote cleanly for both Rich and standard Telegram."""
    lines=[ln.strip() for ln in str(text or '').split('\n') if ln.strip()]
    if not lines:
        return '',''
    if prefix and not lines[0].startswith(('⚠️','ℹ️','✅','❌','🔑','⏳','💡','!')):
        lines[0]=f'{prefix} {lines[0]}'
    escaped=[h(ln) for ln in lines]
    if label:
        rich='<blockquote><b>'+h(label)+'</b><br>'+'<br>'.join(escaped)+'</blockquote>'
        plain='<blockquote><b>'+h(label)+'</b>\n'+'\n'.join(escaped)+'</blockquote>'
    else:
        rich='<blockquote>'+'<br>'.join(escaped)+'</blockquote>'
        plain='<blockquote>'+'\n'.join(escaped)+'</blockquote>'
    return rich,plain


def compose_screen(
    title:str,
    *,
    subtitle:str='',
    stage:int|None=None,
    lead:tuple[str,str]=('',''),
    blocks:list[tuple[str,str]]=(),
    callouts:list[tuple[str,str]]=(),
    footer:str='',
)->tuple[str,str]:
    """Compose a structured Rich + plain Telegram screen without raw text walls."""
    rich_parts=[f'<h2>{h(title)}</h2>']
    plain_parts=[f'<b>{h(title)}</b>']
    if stage is not None:
        rich_parts.append(stage_html(stage))
        plain_parts.append(f'Шаг {stage} из {len(STAGES)} · {STAGES[stage-1]}')
    if subtitle:
        rich_parts.append(f'<p>{h(subtitle)}</p>')
        plain_parts.append(h(subtitle))
    if lead[0]:
        rich_parts.append(lead[0])
    if lead[1] and lead[1].strip():
        plain_parts.append(lead[1].strip())
    for r_blk,p_blk in blocks:
        if r_blk:
            rich_parts.append(r_blk)
        if p_blk:
            plain_parts.append(p_blk)
    for r_call,p_call in callouts:
        if r_call:
            rich_parts.append(r_call)
        if p_call:
            plain_parts.append(p_call)
    if footer:
        f_lines=[h(ln.strip()) for ln in footer.split('\n') if ln.strip()]
        if f_lines:
            rich_parts.append('<footer>'+'<br>'.join(f_lines)+'</footer>')
            plain_parts.append('<i>'+'\n'.join(f_lines)+'</i>')
    return ''.join(rich_parts),'\n\n'.join(plain_parts)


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


def home_card(metrics:dict,*,access:str='',pool:str='',orders:tuple[int,int]|None=None,paused:int|None=None,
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
        if paused is None:
            overview.append((order_label,f'В работе {number(running)} · ждут {number(queued)}'))
        else:
            overview.extend([('Выполняются',number(running)),('В очереди',number(queued)),('На паузе',number(paused))])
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
