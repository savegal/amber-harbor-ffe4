"""Admin-only helpers for the existing funnel text and comment format."""

import re
import unicodedata

from funnel_service import default_config, parse_phrases
from traffic_link_policy import reference_spans
from transition_posts import _text_entity_range


def _key(value):
    return unicodedata.normalize("NFC", " ".join(value.split())).casefold()


_BASE_STAGES = default_config()["stages"]
_BASE_COMMENTS = {_key(p) for stage in _BASE_STAGES for p in stage["phrases"]}
_BASE_WORDS = [word for stage in _BASE_STAGES for word in re.findall("«([^»]+)»", stage["text"])]
_BOLD = re.compile(r"\*\*([^*\n]+)\*\*")
_SLOTS = re.compile(r"\{[a-z_]+\}")


def default_comment(phrase):
    return _key(phrase) in _BASE_COMMENTS


def default_words(stage):
    text = _key(stage["text"].replace("**", ""))
    return [word for word in _BASE_WORDS if re.search(r"(?<!\w)" + re.escape(_key(word)) + r"(?!\w)", text)]


def comment_issue(stage):
    """An ordinary step without a comment slot does not require a list."""
    if "{comment}" not in stage["text"]:
        return "hidden" if stage["phrases"] else None
    if not stage["phrases"]:
        return "empty"
    if any(map(default_comment, stage["phrases"])):
        return "stock"
    return None


def comment_issues(cfg):
    return {i: issue for i, stage in enumerate(cfg["stages"]) if (issue := comment_issue(stage))}


def content_warning(cfg, *, personal=False):
    problems = comment_issues(cfg)
    issues = []
    for issue, label in (
        ("stock", "Обязательно замените комментарии по умолчанию"),
        ("empty", "Нет вариантов комментариев"),
        ("hidden", "Список не вставлен в текст"),
    ):
        numbers = [str(i + 1) for i, problem in problems.items() if problem == issue]
        if numbers:
            issues.append(f"{label} · {', '.join(numbers)}")
    if not personal:
        words = [str(i) for i, stage in enumerate(cfg["stages"], 1) if default_words(stage)]
        if words:
            issues.append("Проверьте слова для поиска · " + ", ".join(words))
    return "! Проверьте этапы\n" + "\n".join(issues) if issues else ""


# Search terms belong to the post itself. Only edit an unambiguous list,
# preserving the rest of the owner's text, including surrounding emphasis.
_WORD_BLOCK = re.compile(
    r"(?P<bullets>^(?:\*\*)?• «[^«»\n]+»(?:\*\*)?(?:\n(?:\*\*)?• «[^«»\n]+»(?:\*\*)?)*$)"
    r"|(?<=со словами )(?P<inline>«[^«»\n]+»(?:(?:, | или )«[^«»\n]+»)*)"
    r"(?=[.!?\n]|$)", re.MULTILINE | re.IGNORECASE,
)


def word_block(text):
    matches = list(_WORD_BLOCK.finditer(text))
    return matches[0] if len(matches) == 1 else None


def replace_words(text, value):
    block = word_block(text)
    if not block:
        raise ValueError("Откройте текст этапа и измените слова в нём.")
    words, _ = parse_phrases(value)
    if any(re.search(r"[«»{}*]", word) for word in words):
        raise ValueError("Пришлите слова без кавычек «», звёздочек и фигурных скобок.")
    quoted = [f"«{word}»" for word in words]
    if block["bullets"]:
        old = block[0].splitlines()
        lines = []
        for i, word in enumerate(quoted):
            line = old[min(i, len(old) - 1)]
            lines.append(line.replace(line[line.index("«"):line.index("»") + 1], word))
        replacement = "\n".join(lines)
    else:
        replacement = " или ".join(filter(None, (", ".join(quoted[:-1]), quoted[-1])))
    return text[:block.start()] + replacement + text[block.end():]


def _emphasize(text, spans):
    """Keep references and template slots intact. The viewer renders bold per line."""
    protected = [(a, b) for a, b, _ in reference_spans(text)]
    protected.extend(m.span() for m in _SLOTS.finditer(text))
    protected.extend(m.span() for m in _BOLD.finditer(text))
    protected.sort()
    parts, cursor = [], 0
    for start, end in sorted(spans):
        start = max(cursor, start)
        if start >= end:
            continue
        parts.append(text[cursor:start])
        for a, b in protected:
            if a >= end:
                break
            if b <= start:
                continue
            if a > start:
                parts.append(_bold_lines(text[start:a]))
            parts.append(text[max(a, start):min(b, end)])
            start = min(b, end)
        parts.append(_bold_lines(text[start:end]))
        cursor = end
    parts.append(text[cursor:])
    return "".join(parts)


def _bold_lines(text):
    return re.sub(r"[^*\n\s](?:[^*\n]*[^*\n\s])?", r"**\g<0>**", text)


def telegram_post(message):
    """Convert native Telegram bold to the stored syntax before stripping whitespace."""
    text = message.text or ""
    spans = []
    for entity in message.entities or ():
        if entity.type == "bold":
            span = _text_entity_range(text, entity.model_dump())
            if span:
                spans.append(span)
    return (_emphasize(text, spans) if spans else text).strip()


def style_post(text, mode):
    plain = _BOLD.sub(r"\1", text)
    if mode == "plain":
        return plain
    end = len(plain) if mode == "bold" else len(plain.partition("\n")[0])
    return _emphasize(plain, [(0, end)])
