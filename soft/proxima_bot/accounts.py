"""Safe, shared interpretation of the provider's account session states."""
from collections import Counter
from collections.abc import Iterable
import re
import time


ACCOUNT_FOLDER_ID = re.compile(r'[0-9a-f]{8}')


def valid_task_folder(folder: object, *, allow_workspace: bool = False) -> bool:
    """Validate an accountFolder value accepted by POST /v1/tasks."""
    if not isinstance(folder, str):
        return False
    if allow_workspace and folder in ('', 'none'):
        return True
    return bool(ACCOUNT_FOLDER_ID.fullmatch(folder))


def valid_account_query_folder(folder: object) -> bool:
    """Validate a folder filter accepted by GET /v1/accounts."""
    if not isinstance(folder, str):
        return False
    return folder in ('', 'all', 'none') or bool(ACCOUNT_FOLDER_ID.fullmatch(folder))


ACCOUNT_STATUS={
    'active':'✓ Активен',
    'web_only':'↗ Только веб',
    'expired':'× Сессия истекла',
    'error':'! Ошибка проверки',
    'unknown':'○ Статус неизвестен',
    'missing':'○ Аккаунт не найден',
}
CHECK_ACTIVE_STATES = {'running', 'working', 'checking', 'queued', 'pending',
                       'starting', 'stopping', 'in_progress', 'active'}
CHECK_IDLE_STATES = {'idle', 'unchecked', 'done', 'finished', 'completed', 'complete',
                     'success', 'stopped', 'canceled', 'cancelled', 'error', 'failed'}


def session_state(account:dict|None)->str:
    if account is None:return 'missing'
    status=account.get('status')
    return status if isinstance(status,str) and status in ('active','web_only','expired','error') else 'unknown'


def account_counts(ids:list[str],accounts:dict[str,dict])->dict[str,int]:
    counts=Counter(session_state(accounts.get(aid)) for aid in ids)
    return {key:counts[key] for key in ACCOUNT_STATUS}


def has_proxy_binding(account:dict)->bool:
    return bool(account.get('proxyId') or account.get('proxy'))


def check_status(status: dict) -> str:
    """Interpret an account check snapshot without clearing a hold on unknown state."""
    state = status.get('state') if isinstance(status, dict) else None
    if not isinstance(state, str):
        return 'unknown'
    state = state.strip().lower()
    if state in CHECK_ACTIVE_STATES:
        return 'active'
    if state in CHECK_IDLE_STATES:
        return 'idle'
    return 'unknown'


def check_is_active(status: dict) -> bool:
    return check_status(status) == 'active'


def account_health_summary(accounts: Iterable[dict] | dict[str, dict], *, now_ms: int | None = None) -> dict[str, int]:
    """Summarize session states and publication health across a pool without leaking provider fields."""
    rows = accounts.values() if isinstance(accounts, dict) else accounts
    current_ms = int(time.time() * 1000) if now_ms is None else now_ms
    summary = {
        'total': 0, 'active': 0, 'web_only': 0, 'expired': 0, 'error': 0, 'unknown': 0,
        'active_healthy': 0, 'restricted': 0, 'cooldown': 0, 'with_errors': 0,
    }
    for account in rows:
        if not isinstance(account, dict):
            continue
        state = session_state(account)
        summary['total'] += 1
        if state in summary:
            summary[state] += 1
        if state not in ('active', 'web_only'):
            continue
        health = account.get('publicationHealth')
        health = health if isinstance(health, dict) else {}
        last_error = str(account.get('lastError') or '').strip()
        block_reason = str(health.get('blockReason') or '').strip()
        cooldown_until = health.get('cooldownUntil')
        in_cooldown = type(cooldown_until) is int and cooldown_until > current_ms
        is_restricted = bool(block_reason) or last_error == 'account_restricted'
        consecutive = health.get('consecutiveErrors') if type(health.get('consecutiveErrors')) is int else 0
        errors24 = health.get('errors24h') if type(health.get('errors24h')) is int else 0
        if is_restricted:
            summary['restricted'] += 1
        if in_cooldown:
            summary['cooldown'] += 1
        if last_error or consecutive > 0 or errors24 > 0:
            summary['with_errors'] += 1
        if state == 'active' and not is_restricted and not in_cooldown and not last_error and consecutive == 0:
            summary['active_healthy'] += 1
    return summary


def summary_from_preflight(preflight: dict | None, *, health: dict[str, int] | None = None) -> dict[str, int]:
    """Combine preflight session counts and optional health breakdown into one consistent mapping."""
    data = preflight if isinstance(preflight, dict) else {}
    embedded = data.get('pool_health') if isinstance(data.get('pool_health'), dict) else {}
    merged_health = health if isinstance(health, dict) else embedded
    active = data.get('active') if type(data.get('active')) is int else merged_health.get('active', 0)
    total = data.get('requested') if type(data.get('requested')) is int else merged_health.get('total', 0)
    summary = {
        'total': total,
        'active': active,
        'web_only': data.get('web_only') if type(data.get('web_only')) is int else merged_health.get('web_only', 0),
        'expired': data.get('expired') if type(data.get('expired')) is int else merged_health.get('expired', 0),
        'error': data.get('error') if type(data.get('error')) is int else merged_health.get('error', 0),
        'unknown': data.get('unknown') if type(data.get('unknown')) is int else merged_health.get('unknown', 0),
        'missing': data.get('missing') if type(data.get('missing')) is int else 0,
        'active_healthy': merged_health.get('active_healthy', active) if merged_health else active,
        'restricted': merged_health.get('restricted', 0),
        'cooldown': merged_health.get('cooldown', 0),
        'with_errors': merged_health.get('with_errors', 0),
        'has_health': int(bool(merged_health)),
    }
    return summary


def pool_burn_warnings(summary: dict[str, int], *, publish_errors_24h: int = 0) -> list[str]:
    """Return short human warnings when the selected pool shows session burn or restriction risks."""
    total = summary.get('total', 0)
    active = summary.get('active', 0)
    web_only = summary.get('web_only', 0)
    expired = summary.get('expired', 0)
    active_healthy = summary.get('active_healthy', active)
    restricted = summary.get('restricted', 0)
    cooldown = summary.get('cooldown', 0)
    warnings: list[str] = []
    if active > 0 and summary.get('has_health', 1) and active_healthy == 0:
        warnings.append('среди активных сессий нет ни одной без ошибок или ограничений')
    if expired > 0 and (expired >= max(1, active) or (total > 0 and expired * 2 >= total)):
        warnings.append(f'истекли {expired} из {total} аккаунтов')
    if web_only > active:
        if summary.get('active_approximate'):
            warnings.append(f'много аккаунтов «Только веб» ({web_only})')
        else:
            warnings.append(f'аккаунтов «Только веб» больше, чем полноценных активных ({web_only} против {active})')
    if restricted > 0:
        warnings.append(f'есть ограничения публикаций ({restricted})')
    if cooldown > 0:
        warnings.append(f'активна пауза публикаций ({cooldown})')
    if publish_errors_24h >= max(20, active * 2):
        warnings.append(f'за 24 ч зафиксировано {publish_errors_24h} ошибок публикаций')
    return warnings


def format_pool_line(summary: dict[str, int]) -> str:
    """Render a compact one-line session summary safe for both owner and member views."""
    parts = [f'активных {summary.get("active", 0)} из {summary.get("total", 0)}']
    for key, label in (('web_only', 'только веб'), ('expired', 'истекли'),
                       ('error', 'ошибки'), ('unknown', 'неизвестны'), ('missing', 'не найдены')):
        value = summary.get(key, 0)
        if value:
            parts.append(f'{label} {value}')
    return ' · '.join(parts)
