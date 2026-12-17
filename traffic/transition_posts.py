"""Safe Telegram transition-post inspection and link replacement.

The bot never rebuilds a channel post from Markdown.  Telegram entities use
UTF-16 offsets, so replacing a visible URL requires updating every affected
entity explicitly.  Keeping this code pure makes the risky part testable
without a bot token or a database.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit


_URL_RE = re.compile(
    r"(?i)(?<![\w@])(?:https?://|tg://|www\.|t\.me/)[^\s<>\]\[(){}\"']+"
)
_TRAILING_URL_PUNCTUATION = ".,;:!?…"
_NESTABLE_FORMATTING_ENTITY_TYPES = {
    "bold",
    "italic",
    "underline",
    "strikethrough",
    "spoiler",
}


def _iter_raw_url_spans(text: str) -> Iterable[tuple[int, int, str]]:
    """Yield URL spans without swallowing sentence punctuation."""
    for match in _URL_RE.finditer(str(text or "")):
        value = match.group(0).rstrip(_TRAILING_URL_PUNCTUATION)
        if not value:
            continue
        yield match.start(), match.start() + len(value), value


def utf16_length(value: str) -> int:
    return len(str(value or "").encode("utf-16-le")) // 2


def _utf16_to_python_index(value: str, offset: int) -> int:
    target = max(int(offset or 0), 0)
    consumed = 0
    for index, character in enumerate(value):
        if consumed == target:
            return index
        consumed += utf16_length(character)
        if consumed > target:
            raise ValueError("Telegram entity offset splits a UTF-16 code point")
    if consumed == target:
        return len(value)
    raise ValueError("Telegram entity offset is outside the message")


def normalize_url(value: str | None) -> str:
    """Return a conservative comparison form without changing link identity."""
    raw = str(value or "").strip().rstrip(_TRAILING_URL_PUNCTUATION)
    if not raw:
        return ""
    if raw.lower().startswith("www."):
        raw = "https://" + raw
    elif raw.lower().startswith("t.me/"):
        # Telegram clients recognize a copied t.me link even when a user
        # removes the visible scheme. Treat it as the same invite-link
        # identity that the Bot API originally returned with https://.
        raw = "https://" + raw
    try:
        split = urlsplit(raw)
    except ValueError:
        return raw
    if split.scheme.lower() not in {"http", "https", "tg"}:
        return raw
    scheme = split.scheme.lower()
    host = split.netloc.lower()
    path = split.path.rstrip("/") if split.path not in {"", "/"} else split.path
    return urlunsplit((scheme, host, path, split.query, split.fragment))


def link_fingerprint(value: str | None) -> str:
    normalized = normalize_url(value)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest() if normalized else ""


def _entity_dict(entity: Any) -> dict[str, Any]:
    if isinstance(entity, dict):
        return deepcopy(entity)
    if hasattr(entity, "model_dump"):
        return entity.model_dump(mode="json", exclude_none=True)
    raise TypeError(f"Unsupported Telegram entity: {type(entity)!r}")


def _markup_dict(markup: Any) -> dict[str, Any] | None:
    if markup is None:
        return None
    if isinstance(markup, dict):
        return deepcopy(markup)
    if hasattr(markup, "model_dump"):
        # Omitted aiogram defaults can be sentinels rather than JSON values.
        return markup.model_dump(mode="json", exclude_none=True, exclude_unset=True)
    raise TypeError(f"Unsupported Telegram reply markup: {type(markup)!r}")


def snapshot_from_message(message: Any, *, allow_empty: bool = False) -> dict[str, Any]:
    """Serialize only fields that editMessageText/Caption can preserve safely."""
    text = getattr(message, "text", None)
    caption = getattr(message, "caption", None)
    rich_message = _markup_dict(getattr(message, "rich_message", None))
    reply_markup = _markup_dict(getattr(message, "reply_markup", None))
    link_preview_options = _markup_dict(
        getattr(message, "link_preview_options", None)
    )
    if rich_message is not None:
        kind = "rich"
        body = ""
        entities = []
    elif text is not None:
        kind = "text"
        body = str(text)
        entities = getattr(message, "entities", None) or []
    elif caption is not None:
        kind = "caption"
        body = str(caption)
        entities = getattr(message, "caption_entities", None) or []
    elif reply_markup:
        kind = "markup"
        body = ""
        entities = []
    elif allow_empty:
        # An existing media post can lose its complete caption and keyboard.
        # Persist that edit as a no-link state instead of retaining a stale
        # snapshot that could later restore content the user removed.
        kind = "empty"
        body = ""
        entities = []
    else:
        raise ValueError("Пост должен содержать текст, подпись или URL-кнопку.")
    return {
        "kind": kind,
        "text": body,
        "entities": [_entity_dict(entity) for entity in entities],
        "rich_message": rich_message,
        "reply_markup": reply_markup,
        "link_preview_options": link_preview_options,
        "show_caption_above_media": bool(
            getattr(message, "show_caption_above_media", False)
        ),
    }


def snapshot_json(snapshot: dict[str, Any]) -> str:
    return json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def snapshot_fingerprint(snapshot: dict[str, Any]) -> str:
    if "_link_policy_blocked" in snapshot:
        snapshot = {key: value for key, value in snapshot.items() if key != "_link_policy_blocked"}
    return hashlib.sha256(snapshot_json(snapshot).encode("utf-8")).hexdigest()


_RICH_MEDIA_BLOCK_FIELDS = {
    "animation": "animation",
    "audio": "audio",
    "document": "document",
    "photo": "photo",
    "video": "video",
    "voice_note": "voice_note",
}


def _rich_media_file_id(value: Any) -> str:
    if isinstance(value, list):
        # Telegram orders PhotoSize variants from the smallest to the largest.
        for item in reversed(value):
            file_id = _rich_media_file_id(item)
            if file_id:
                return file_id
        return ""
    if not isinstance(value, dict):
        return ""
    direct_media = value.get("media")
    if isinstance(direct_media, str) and direct_media:
        return direct_media
    return str(value.get("file_id") or "")


def rich_message_to_input(value: dict[str, Any]) -> dict[str, Any]:
    """Convert received RichMessage media blocks into reusable input blocks.

    Received media objects contain Telegram file metadata, whereas their input
    counterparts require an InputMedia object.  Reusing file_id preserves the
    exact uploaded media without a download or a new upload.
    """
    result = deepcopy(value)

    def convert_block(block: Any) -> None:
        if not isinstance(block, dict):
            return
        block_type = str(block.get("type") or "")
        media_field = _RICH_MEDIA_BLOCK_FIELDS.get(block_type)
        if media_field:
            media_value = block.get(media_field)
            if not (
                isinstance(media_value, dict)
                and isinstance(media_value.get("media"), str)
                and media_value.get("media")
            ):
                file_id = _rich_media_file_id(media_value)
                if not file_id:
                    raise ValueError(
                        f"Rich media block {block_type!r} has no reusable Telegram file_id"
                    )
                input_media: dict[str, Any] = {
                    "type": block_type,
                    "media": file_id,
                }
                if block_type in {"animation", "photo", "video"} and bool(
                    block.get("has_spoiler", False)
                ):
                    input_media["has_spoiler"] = True
                block[media_field] = input_media
            block.pop("has_spoiler", None)
        for field in ("blocks", "items"):
            for nested in block.get(field) or []:
                convert_block(nested)

    for top_level in list(result.get("blocks") or []):
        convert_block(top_level)
    return result


def _text_entity_url(text: str, entity: dict[str, Any]) -> str:
    try:
        start = _utf16_to_python_index(text, int(entity.get("offset") or 0))
        end = _utf16_to_python_index(
            text,
            int(entity.get("offset") or 0) + int(entity.get("length") or 0),
        )
    except (TypeError, ValueError):
        return ""
    return text[start:end]


def _text_entity_range(
    text: str,
    entity: dict[str, Any],
) -> tuple[int, int] | None:
    """Return a Telegram entity range as Python character indexes."""
    try:
        start = _utf16_to_python_index(text, int(entity.get("offset") or 0))
        end = _utf16_to_python_index(
            text,
            int(entity.get("offset") or 0) + int(entity.get("length") or 0),
        )
    except (TypeError, ValueError):
        return None
    return start, end


def _span_overlaps(
    start: int,
    end: int,
    ranges: Iterable[tuple[int, int]],
) -> bool:
    return any(start < blocked_end and end > blocked_start for blocked_start, blocked_end in ranges)


def _iter_nested_urls(value: Any) -> Iterable[str]:
    """Yield Telegram URL fields without assuming one particular markup shape.

    Inline buttons can store a link directly in ``url`` or inside structures
    such as ``login_url`` and ``web_app``.  Rich Message blocks use the same
    field name at arbitrary nesting levels.
    """
    stack: list[Any] = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            for key, child in current.items():
                if key == "url" and isinstance(child, str) and child:
                    yield child
                else:
                    stack.append(child)
        elif isinstance(current, list):
            stack.extend(current)


def _replace_nested_urls(value: Any, old_normalized: str, new_value: str) -> int:
    changed = 0
    stack: list[Any] = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            for key, child in current.items():
                if (
                    key == "url"
                    and isinstance(child, str)
                    and normalize_url(child) == old_normalized
                ):
                    current[key] = new_value
                    changed += 1
                else:
                    stack.append(child)
        elif isinstance(current, list):
            stack.extend(current)
    return changed


def iter_snapshot_urls(snapshot: dict[str, Any], *, include_mentions: bool = False) -> Iterable[str]:
    text = str(snapshot.get("text") or "")
    # ``text_link`` has a visible label and a separate click target in
    # entity.url.  The label must never be reinterpreted as another URL.
    # Likewise, URL-looking text inside code/pre is not a business link.
    raw_scan_blocked_ranges: set[tuple[int, int]] = set()
    for entity in list(snapshot.get("entities") or []):
        entity_type = str(entity.get("type") or "")
        entity_range = _text_entity_range(text, entity)
        if entity_type == "text_link":
            url = str(entity.get("url") or "")
            if url:
                yield url
            if entity_range is not None:
                raw_scan_blocked_ranges.add(entity_range)
        elif entity_type == "url":
            url = _text_entity_url(text, entity)
            if url:
                yield url
            if entity_range is not None:
                raw_scan_blocked_ranges.add(entity_range)
        elif include_mentions and entity_type == "mention":
            mention = _text_entity_url(text, entity)
            if mention.startswith("@"):
                yield f"https://t.me/{mention[1:]}"
        elif entity_type in {"code", "pre"} and entity_range is not None:
            raw_scan_blocked_ranges.add(entity_range)

    for start, end, value in _iter_raw_url_spans(text):
        if not _span_overlaps(start, end, raw_scan_blocked_ranges):
            yield value

    # Telegram Rich Messages and inline-button payloads can nest links inside
    # tables, login_url, web_app and other containers.  Inspect all URL fields
    # while preserving the original structure.
    yield from _iter_nested_urls(snapshot.get("rich_message"))
    yield from _iter_nested_urls(snapshot.get("reply_markup"))
    yield from _iter_nested_urls(snapshot.get("link_preview_options"))


def distinct_snapshot_urls(snapshot: dict[str, Any], *, include_mentions: bool = False) -> dict[str, str]:
    result: dict[str, str] = {}
    for value in iter_snapshot_urls(snapshot, include_mentions=include_mentions):
        normalized = normalize_url(value)
        if normalized:
            result.setdefault(normalized, str(value))
    return result


@dataclass(frozen=True)
class SnapshotClassification:
    all_urls: frozenset[str]
    own_links: frozenset[str]
    foreign_links: frozenset[str]
    target_present: bool


def classify_snapshot_links(
    snapshot: dict[str, Any],
    *,
    own_fingerprints: set[str],
    foreign_fingerprints: set[str],
    target_url: str,
) -> SnapshotClassification:
    urls = frozenset(distinct_snapshot_urls(snapshot))
    target = normalize_url(target_url)
    own = frozenset(
        url for url in urls if link_fingerprint(url) in own_fingerprints
    )
    foreign = frozenset(
        url for url in urls if link_fingerprint(url) in foreign_fingerprints
    )
    return SnapshotClassification(
        all_urls=urls,
        own_links=own,
        foreign_links=foreign,
        target_present=bool(target and target in urls),
    )


@dataclass(frozen=True)
class ReplacementResult:
    snapshot: dict[str, Any]
    replacements: int


def _map_boundary(
    boundary: int,
    replacements: list[tuple[int, int, str]],
    source: str,
) -> int:
    delta = 0
    for start, end, replacement in replacements:
        if boundary <= start:
            break
        if boundary < end:
            raise ValueError("A Telegram entity partially overlaps the replaced URL")
        source_start = _utf16_to_python_index(source, start)
        source_end = _utf16_to_python_index(source, end)
        delta += utf16_length(replacement) - utf16_length(source[source_start:source_end])
    return boundary + delta


def replace_snapshot_link(
    snapshot: dict[str, Any],
    old_url: str,
    new_url: str,
) -> ReplacementResult:
    """Replace one exact logical URL while preserving text/caption formatting."""
    old_normalized = normalize_url(old_url)
    new_value = str(new_url or "").strip()
    if not old_normalized or not normalize_url(new_value):
        raise ValueError("Both old and new links must be valid URLs")

    result = deepcopy(snapshot)
    text = str(result.get("text") or "")
    entities = list(result.get("entities") or [])
    replacements_by_chars: dict[tuple[int, int], str] = {}
    raw_scan_blocked_ranges: set[tuple[int, int]] = set()
    changed = 0

    for entity in entities:
        entity_type = str(entity.get("type") or "")
        entity_range = _text_entity_range(text, entity)
        if entity_type == "text_link":
            entity_url_matches = (
                normalize_url(str(entity.get("url") or "")) == old_normalized
            )
            if entity_url_matches:
                entity["url"] = new_value
                changed += 1
                # Preserve the familiar "URL shown as a hidden link" shape,
                # but only when the visible value and real click target were
                # the same before replacement.  A misleading visible URL with
                # a foreign href is intentionally left untouched.
                if (
                    entity_range is not None
                    and normalize_url(text[entity_range[0] : entity_range[1]])
                    == old_normalized
                ):
                    replacements_by_chars[entity_range] = new_value
            if entity_range is not None:
                raw_scan_blocked_ranges.add(entity_range)
        elif entity_type == "url":
            if entity_range is None:
                continue
            start, end = entity_range
            if normalize_url(text[start:end]) == old_normalized:
                replacements_by_chars[(start, end)] = new_value
            raw_scan_blocked_ranges.add((start, end))
        elif entity_type in {"code", "pre"} and entity_range is not None:
            raw_scan_blocked_ranges.add(entity_range)

    for start, end, value in _iter_raw_url_spans(text):
        if (
            not _span_overlaps(start, end, raw_scan_blocked_ranges)
            and normalize_url(value) == old_normalized
        ):
            replacements_by_chars[(start, end)] = new_value

    replacements = [
        (utf16_length(text[:start]), utf16_length(text[:end]), replacement)
        for (start, end), replacement in sorted(replacements_by_chars.items())
    ]
    if replacements:
        for first, second in zip(replacements, replacements[1:]):
            if first[1] > second[0]:
                raise ValueError("Overlapping URL replacements are unsafe")

        updated_entities: list[dict[str, Any]] = []
        for entity in entities:
            old_start = int(entity.get("offset") or 0)
            old_end = old_start + int(entity.get("length") or 0)
            entity_type = str(entity.get("type") or "")
            exact_replacement = next(
                (
                    replacement
                    for start, end, replacement in replacements
                    if old_start == start and old_end == end
                ),
                None,
            )
            nested_replacement = next(
                (
                    (start, end, replacement)
                    for start, end, replacement in replacements
                    if start <= old_start and old_end <= end
                    and (old_start, old_end) != (start, end)
                ),
                None,
            )
            if (
                nested_replacement is not None
                and entity_type in _NESTABLE_FORMATTING_ENTITY_TYPES
            ):
                replacement_start, replacement_end, replacement_value = (
                    nested_replacement
                )
                replacement_new_start = _map_boundary(
                    replacement_start,
                    replacements,
                    text,
                )
                source_start = _utf16_to_python_index(text, replacement_start)
                source_end = _utf16_to_python_index(text, replacement_end)
                old_width = source_end - source_start
                new_width = len(replacement_value)
                relative_start = _utf16_to_python_index(text, old_start) - source_start
                relative_end = _utf16_to_python_index(text, old_end) - source_start
                # Map to whole characters before converting back to Telegram offsets.
                new_char_start = min(
                    round(relative_start * new_width / old_width), new_width - 1
                )
                new_char_end = max(
                    round(relative_end * new_width / old_width), new_char_start + 1
                )
                new_start = replacement_new_start + utf16_length(
                    replacement_value[:new_char_start]
                )
                new_end = replacement_new_start + utf16_length(
                    replacement_value[:new_char_end]
                )
            else:
                new_start = _map_boundary(old_start, replacements, text)
                new_end = _map_boundary(old_end, replacements, text)
            if exact_replacement is not None and entity_type == "url":
                new_end = new_start + utf16_length(exact_replacement)
            entity["offset"] = new_start
            entity["length"] = new_end - new_start
            updated_entities.append(entity)
        entities = updated_entities

        pieces: list[str] = []
        cursor = 0
        for start_u16, end_u16, replacement in replacements:
            start = _utf16_to_python_index(text, start_u16)
            end = _utf16_to_python_index(text, end_u16)
            pieces.append(text[cursor:start])
            pieces.append(replacement)
            cursor = end
            changed += 1
        pieces.append(text[cursor:])
        result["text"] = "".join(pieces)
        result["entities"] = entities

    changed += _replace_nested_urls(
        result.get("reply_markup"), old_normalized, new_value
    )
    changed += _replace_nested_urls(
        result.get("rich_message"), old_normalized, new_value
    )
    changed += _replace_nested_urls(
        result.get("link_preview_options"), old_normalized, new_value
    )

    return ReplacementResult(snapshot=result, replacements=changed)
