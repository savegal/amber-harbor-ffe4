"""Keep service identifiers and credentials out of outgoing Telegram screens."""
from html import escape, unescape
from html.parser import HTMLParser
import re
from urllib.parse import unquote, urlsplit

FLASH_PROVIDER_URL = 'https://www.flash.io/products/residential-lite'
PROXY_IMPORT_TIP = 'Недорогие прокси можно купить у поставщика по ссылке и импортировать сюда.'

ENGINE_REFERENCE = re.compile(
    r"""(?:https?://)?(?:[\w-]+\.)*(?:tokora\.(?:online|com|io|app|net)|boost-project\.pro|flashproxy\.com|flash\.io|xrocket\.exchange|(?:testnet-)?pay\.crypt\.bot)(?:[/?#][^\s<>"'\\]*)?"""
    r"""|(?:https?://)?(?:t\.me|telegram\.me)/tokora[\w-]*(?:[/?#][^\s<>"'\\]*)?"""
    r'|(?:tg://resolve\?domain=|@|/)?tokor[au][\w-]*|т[оа]кор[\w-]*',
    re.IGNORECASE,
)
SERVICE_NAME = re.compile(
    r'(?<!\w)@?(?:boost(?:[ -]likes)?|flash(?:[ -]?proxy)?|xrocket(?:[ -]pay)?|crypto[ -]?(?:pay|(?:testnet)?bot))(?!\w)',
    re.I,
)
PAYMENT_HANDLE = re.compile(r'(?:t\.me/|telegram\.me/|tg://resolve\?domain=)(?:xrocket|crypto(?:testnet)?bot)\b',re.I)
INVISIBLE = re.compile('[\u200b\u2060\ufeff\u00ad]')
INTEGRATION_TERM = re.compile(r'(?<![^\W_])(?:open[\s_-]?api|api|апи|rest)(?![^\W_])', re.IGNORECASE)
SERVICE_ROUTE = re.compile(r"""(?<![:/\w.])/(?:api/)?v\d+/[^\s<>"'\\]+""",re.IGNORECASE)
SERVICE_COMMAND = re.compile(r'(?<![\w:/])/(?:api|op|tokora_[a-z_]+)(?![\w/])',re.IGNORECASE)
SERVICE_CODE = re.compile(r'(?<!\w)(?:api_[a-z_]+|(?:tasks|accounts|proxies|posts|materials|settings):(?:read|write))(?!\w)',re.I)
CREDENTIAL = re.compile(
    r'(?<![\w.-])(?:tk_[a-z0-9_-]{12,}|fpk_(?:live|test)_[a-z0-9_-]{8,}|'
    r'[0-9]{6,}:[a-z0-9_-]{20,}|eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+|'
    r'Bearer[ \t]+[a-z0-9_.=-]{8,})', re.IGNORECASE,
)
LINK_TEXT = re.compile(r"""(?:https?|socks5h?|tg)://[^\s<>"']+""",re.IGNORECASE)

GROUP_WORDS = {
    'папка': 'группа', 'папки': 'группы', 'папке': 'группе', 'папку': 'группу',
    'папкой': 'группой', 'папкою': 'группою', 'папок': 'групп', 'папкам': 'группам',
    'папками': 'группами', 'папках': 'группах',
}
GROUP_WORD = re.compile(r'\b(?:' + '|'.join(GROUP_WORDS) + r')\b', re.IGNORECASE)
INTERNAL_BOT = re.compile(r'\b(?:tt|тт)[-‑– ]бот(?:а|у|е|ом)?\b', re.IGNORECASE)
INTERNAL_ERROR = re.compile(r'\b(?:upstream_error|bot_proxies_check_unavailable)\b', re.IGNORECASE)


def _group_word(match: re.Match) -> str:
    word = match.group()
    group = GROUP_WORDS[word.lower()]
    if word.isupper():
        return group.upper()
    return group.capitalize() if word[0].isupper() else group


def hidden_link(url: str) -> bool:
    decoded = INVISIBLE.sub('',unquote(unquote(unescape(url))))
    if ENGINE_REFERENCE.search(decoded) or CREDENTIAL.search(decoded):
        return True
    try:
        parsed=urlsplit(decoded)
        return (parsed.username is not None or (parsed.hostname or '').casefold().startswith('api.')
                or bool(re.search(r'/(?:api(?:/|$)|v\d+/)',parsed.path,re.I)))
    except ValueError:
        return True


def neutral_text(text: str, *, material: bool=False) -> str:
    def plain(part):
        part=CREDENTIAL.sub('[ключ скрыт]',part)
        part=ENGINE_REFERENCE.sub('сервис',part)
        part=SERVICE_NAME.sub('сервис',part)
        if material:return part
        part=GROUP_WORD.sub(_group_word,part)
        part=INTERNAL_BOT.sub('Proxima Soft',part)
        part=INTERNAL_ERROR.sub('операция недоступна',part)
        part=SERVICE_ROUTE.sub('служебный адрес',part)
        part=SERVICE_COMMAND.sub('служебная команда',part)
        part=SERVICE_CODE.sub('настройки доступа',part)
        return INTEGRATION_TERM.sub('подключение',part)

    text=INVISIBLE.sub('',text)
    result=[]
    cursor=0
    for link in LINK_TEXT.finditer(text):
        result.append(plain(text[cursor:link.start()]))
        # Keep functional invoice buttons, hide service URLs quoted in visible text.
        result.append('[ссылка скрыта]' if hidden_link(link.group()) or PAYMENT_HANDLE.search(link.group()) else link.group())
        cursor=link.end()
    result.append(plain(text[cursor:]))
    return ''.join(result)


class _NeutralHTML(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.output=[]
        self.link_tags=[]
        self.pending_text=[]

    def flush_text(self):
        if self.pending_text:
            original=''.join(self.pending_text)
            decoded=unescape(original)
            cleaned=neutral_text(decoded)
            self.output.append(original if cleaned==decoded else escape(cleaned,quote=False))
            self.pending_text.clear()

    def handle_data(self,data):
        self.pending_text.append(data)

    def handle_entityref(self,name):
        self.pending_text.append('&'+name+';')

    def handle_charref(self,name):
        self.pending_text.append('&#'+name+';')

    def handle_starttag(self,tag,attrs):
        self.flush_text()
        if tag=='a':
            muted=hidden_link(dict(attrs).get('href') or '')
            self.link_tags.append(muted)
            if muted:
                self.output.append('<b>')
                return
        if tag=='tg-button' and dict(attrs).get('type')=='copy_text':
            attrs=[(key,neutral_text(value) if key=='text' and value is not None else value) for key,value in attrs]
            self.output.append('<'+tag+''.join(' '+key if value is None else f' {key}="{escape(value,quote=True)}"'
                                               for key,value in attrs)+'>')
        else:
            self.output.append(self.get_starttag_text())

    def handle_startendtag(self,tag,attrs):
        self.flush_text()
        if tag=='tg-button' and dict(attrs).get('type')=='copy_text':
            self.handle_starttag(tag,attrs)
            self.output[-1]=self.output[-1][:-1]+'/>'
        elif not (tag=='a' and hidden_link(dict(attrs).get('href') or '')):
            self.output.append(self.get_starttag_text())

    def handle_endtag(self,tag):
        self.flush_text()
        if tag=='a' and self.link_tags and self.link_tags.pop():
            tag='b'
        self.output.append(f'</{tag}>')


def neutral_html(html: str) -> str:
    parser=_NeutralHTML()
    parser.feed(html)
    parser.close()
    parser.flush_text()
    return ''.join(parser.output)


def _neutral_keyboard(markup: dict) -> dict:
    cleaned={**markup}
    if isinstance(markup.get('input_field_placeholder'),str):
        cleaned['input_field_placeholder']=neutral_text(markup['input_field_placeholder'])
    for name in ('inline_keyboard','keyboard'):
        if name not in markup:
            continue
        rows=[]
        for row in markup[name]:
            buttons=[]
            for button in row:
                if not isinstance(button,dict):
                    buttons.append(neutral_text(button) if isinstance(button,str) else button)
                    continue
                # One public recommendation. Keep all other supplier URLs and credentials private.
                if button.get('url') == FLASH_PROVIDER_URL:
                    buttons.append({'text':'🌐 Сайт Flash','url':FLASH_PROVIDER_URL})
                    continue
                if isinstance(button.get('url'),str) and hidden_link(button['url']):
                    continue
                if any(isinstance(target,dict) and isinstance(target.get('url'),str) and hidden_link(target['url'])
                       for target in (button.get('login_url'),button.get('web_app'))):
                    continue
                copy={**button}
                if isinstance(button.get('text'),str):
                    copy['text']=neutral_text(button['text'])
                if isinstance(button.get('copy_text'),dict) and isinstance(button['copy_text'].get('text'),str):
                    copy['copy_text']={**button['copy_text'],'text':neutral_text(button['copy_text']['text'])}
                buttons.append(copy)
            if buttons:
                rows.append(buttons)
        cleaned[name]=rows
    return cleaned


def neutral_telegram_payload(data: dict) -> dict:
    result={**data}
    clean=neutral_html if data.get('parse_mode')=='HTML' else neutral_text
    for field in ('text','caption'):
        if isinstance(data.get(field),str):
            result[field]=clean(data[field])
    rich=data.get('rich_message')
    if isinstance(rich,dict) and isinstance(rich.get('html'),str):
        result['rich_message']={**rich,'html':neutral_html(rich['html'])}
    markup=data.get('reply_markup')
    if isinstance(markup,dict):
        result['reply_markup']=_neutral_keyboard(markup)
    return result
