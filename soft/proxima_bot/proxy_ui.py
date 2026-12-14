"""Shared navigation for the cabinet and personal proxy lists."""
from collections import Counter

from .presentation import h, number, pagination
from .rich_ui import button_row, disclosure


PAGE_SIZE = 8
FILTERS = {'all': 'Все', 'valid': 'Рабочие', 'failed': 'Проблемы', 'unknown': 'Без результата'}
MARKERS = {'all': '▤', 'valid': '✓', 'failed': '!', 'unknown': '○'}


def short_name(name, limit=22):
    if len(name) <= limit:
        return name
    return name[:limit-8] + '…' + name[-7:]


class ProxyPage:
    def __init__(self, states, status, page):
        self.status = status
        self.counts = Counter(states.values())
        self.counts['all'] = len(states)
        matches = [(index, pid) for index, (pid, state) in enumerate(states.items(), 1)
                   if status in ('all', state)]
        self.total = len(matches)
        self.pages = max(1, (self.total + PAGE_SIZE - 1) // PAGE_SIZE)
        self.page = min(max(0, page), self.pages - 1)
        start = self.page * PAGE_SIZE
        self.visible = matches[start:start + PAGE_SIZE]

    @property
    def suffix(self):
        return '' if self.status == 'all' and not self.page else f':{self.status}:{self.page}'

    def render(self, prefix, cards, *, selecting=False, pending_label=None):
        """Keep the same controls in Rich messages and in the plain keyboard."""
        labels = dict(FILTERS)
        if pending_label:
            labels['unknown'] = pending_label
        filters = [(f'{MARKERS[key]} {label} · {number(self.counts[key])}', f'{prefix}{key}:0',
                    'primary' if key == self.status else None)
                   for key, label in labels.items() if self.counts[key] or key == self.status]
        show_filters = selecting or self.suffix or self.counts['failed'] or self.counts['unknown']
        rows = [filters[i:i+2] for i in range(0, len(filters), 2)] if show_filters else []
        rich = ''.join(button_row(*row) for row in rows)
        if not cards:
            message = 'В этой группе нет прокси. Нажми «Все», чтобы вернуться к списку.'
            return rich + f'<p>{message}</p>', '\n\n' + message, rows
        title = 'Список прокси' if self.status == 'all' else labels[self.status]
        if self.pages > 1:
            title += f' · {self.page+1} из {self.pages}'
        nav = pagination(f'{prefix}{self.status}:', self.page, self.page+1 < self.pages)
        body = ''.join(button_row((label, route, style or 'link')) for label, route, style in cards)
        if nav:
            body += button_row(*nav)
        if len(cards) > 4 and not self.suffix and not selecting:
            rich += disclosure('Показать список · ' + number(self.total), body)
        else:
            rich += '<h3>' + h(title) + '</h3>' + body
        # Short ID labels fit in pairs on a phone. Keep full-width address rows.
        width = 2 if all(len(label) <= 16 for label,_,_ in cards) else 1
        rows.extend(cards[i:i+width] for i in range(0, len(cards), width))
        if nav:
            rows.append(nav)
        return rich, '\n\n<b>' + h(title) + '</b>', rows
