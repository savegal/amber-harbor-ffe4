"""Shared product wording for the main Telegram screens."""

BRAND_NAME = 'Proxima Soft'
HOME_TITLE = '𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁'
BRAND_OVERVIEW = 'Управление заказами и аккаунтами в Telegram.'


def brand_title(section:str)->str:
    return f'{BRAND_NAME} · {section}'


def soft_notice(text:str)->str:
    return f'<b>TikTok · {BRAND_NAME}</b>\n\n{text}'
