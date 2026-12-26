"""Regression checks for safe transition-channel automation."""

# The standalone check adds the project root to sys.path before project imports.
# ruff: noqa: E402

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNetworkError,
)
from aiogram.methods import CreateChatInviteLink, EditMessageText
from aiogram.types import Message
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import transition_runtime as runtime
from db import (
    Base,
    LinkPermission,
    Offer,
    TransitionAlert,
    TransitionChannel,
    TransitionJob,
    TransitionLinkHistory,
    TransitionPostCandidate,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)
from telegram_mutations import TelegramMutationGate
from transition_posts import (
    classify_snapshot_links,
    distinct_snapshot_urls,
    link_fingerprint,
    normalize_url,
    replace_snapshot_link,
    rich_message_to_input,
    snapshot_fingerprint,
    snapshot_from_message,
    utf16_length,
)


OLD_LINK = "https://t.me/+old-traffer-link"
SECOND_OLD_LINK = "https://t.me/+second-old-traffer-link"
NEW_LINK = "https://t.me/+new-traffer-link-2026"
FOREIGN_LINK = "https://t.me/+foreign-traffer-link"
RULES_LINK = "https://example.com/rules"


def _test_safe_post_replacement() -> None:
    bare_old_link = OLD_LINK.removeprefix("https://")
    assert normalize_url(bare_old_link) == normalize_url(OLD_LINK)
    bare_snapshot = {
        "kind": "text",
        "text": f"Переход: {bare_old_link}",
        "entities": [],
        "reply_markup": None,
    }
    assert normalize_url(OLD_LINK) in distinct_snapshot_urls(bare_snapshot)
    assert replace_snapshot_link(bare_snapshot, OLD_LINK, NEW_LINK).snapshot["text"] == (
        f"Переход: {NEW_LINK}"
    )
    assert runtime._select_replacement_source_url(
        {normalize_url(OLD_LINK), normalize_url(SECOND_OLD_LINK)},
        OLD_LINK,
    ) == normalize_url(OLD_LINK)
    assert runtime._select_replacement_source_url(
        {normalize_url(SECOND_OLD_LINK)},
        OLD_LINK,
    ) == normalize_url(SECOND_OLD_LINK)
    assert runtime._select_replacement_source_url(
        {normalize_url(OLD_LINK), normalize_url(SECOND_OLD_LINK)},
        None,
    ) is None

    empty_message = type(
        "EmptyPost",
        (),
        {
            "text": None,
            "caption": None,
            "rich_message": None,
            "reply_markup": None,
            "link_preview_options": None,
            "show_caption_above_media": False,
        },
    )()
    assert snapshot_from_message(empty_message, allow_empty=True)["kind"] == "empty"
    try:
        snapshot_from_message(empty_message)
    except ValueError:
        pass
    else:
        raise AssertionError("A new empty post must not be accepted for binding")

    prefix = "🔥 Жми "
    text = f"{prefix}{OLD_LINK}. Правила"
    snapshot = {
        "kind": "text",
        "text": text,
        "entities": [
            {
                "type": "url",
                "offset": utf16_length(prefix),
                "length": utf16_length(OLD_LINK),
            },
            {
                "type": "bold",
                "offset": 0,
                "length": utf16_length(text),
            },
        ],
        "reply_markup": {
            "inline_keyboard": [
                [{"text": "Перейти", "url": OLD_LINK}],
                [{"text": "Правила", "url": RULES_LINK}],
            ]
        },
        "link_preview_options": {"is_disabled": True},
        "show_caption_above_media": False,
    }
    result = replace_snapshot_link(snapshot, OLD_LINK, NEW_LINK)
    assert result.replacements == 2
    assert result.snapshot["text"] == f"{prefix}{NEW_LINK}. Правила"
    assert result.snapshot["text"].endswith(". Правила")
    assert result.snapshot["entities"][0]["length"] == utf16_length(NEW_LINK)
    assert result.snapshot["entities"][1]["length"] == utf16_length(result.snapshot["text"])
    assert result.snapshot["reply_markup"]["inline_keyboard"][0][0]["url"] == NEW_LINK
    assert result.snapshot["reply_markup"]["inline_keyboard"][1][0]["url"] == RULES_LINK
    assert result.snapshot["link_preview_options"] == {"is_disabled": True}

    nested_markup = {
        "kind": "markup",
        "text": "",
        "entities": [],
        "reply_markup": {
            "inline_keyboard": [
                [{"text": "Войти", "login_url": {"url": OLD_LINK}}],
                [{"text": "Правила", "web_app": {"url": RULES_LINK}}],
            ]
        },
        "show_caption_above_media": False,
    }
    assert set(distinct_snapshot_urls(nested_markup)) == {
        normalize_url(OLD_LINK),
        normalize_url(RULES_LINK),
    }
    nested_result = replace_snapshot_link(nested_markup, OLD_LINK, NEW_LINK)
    assert nested_result.replacements == 1
    assert (
        nested_result.snapshot["reply_markup"]["inline_keyboard"][0][0]
        ["login_url"]["url"]
        == NEW_LINK
    )
    assert (
        nested_result.snapshot["reply_markup"]["inline_keyboard"][1][0]
        ["web_app"]["url"]
        == RULES_LINK
    )

    hidden = {
        "kind": "caption",
        "text": "Подать заявку",
        "entities": [
            {
                "type": "text_link",
                "offset": 0,
                "length": utf16_length("Подать заявку"),
                "url": OLD_LINK,
            }
        ],
        "reply_markup": None,
        "show_caption_above_media": True,
    }
    hidden_result = replace_snapshot_link(hidden, OLD_LINK, NEW_LINK)
    assert hidden_result.replacements == 1
    assert hidden_result.snapshot["text"] == hidden["text"]
    assert hidden_result.snapshot["entities"][0]["url"] == NEW_LINK
    assert hidden_result.snapshot["show_caption_above_media"] is True

    misleading_visible_url = {
        "kind": "text",
        "text": OLD_LINK,
        "entities": [{
            "type": "text_link",
            "offset": 0,
            "length": utf16_length(OLD_LINK),
            "url": RULES_LINK,
        }],
        "reply_markup": None,
    }
    # Ownership and replacement are based on the real click target, never on
    # a URL-looking label that points somewhere else.
    assert normalize_url(OLD_LINK) not in distinct_snapshot_urls(
        misleading_visible_url
    )
    misleading_result = replace_snapshot_link(
        misleading_visible_url, OLD_LINK, NEW_LINK
    )
    assert misleading_result.replacements == 0
    assert misleading_result.snapshot == misleading_visible_url

    visible_and_target_match = {
        **misleading_visible_url,
        "entities": [{
            **misleading_visible_url["entities"][0],
            "url": OLD_LINK,
        }],
    }
    matching_result = replace_snapshot_link(
        visible_and_target_match, OLD_LINK, NEW_LINK
    )
    assert matching_result.snapshot["text"] == NEW_LINK
    assert matching_result.snapshot["entities"][0]["url"] == NEW_LINK

    code_snapshot = {
        "kind": "text",
        "text": OLD_LINK,
        "entities": [{
            "type": "code",
            "offset": 0,
            "length": utf16_length(OLD_LINK),
        }],
        "reply_markup": None,
    }
    assert not distinct_snapshot_urls(code_snapshot)
    assert replace_snapshot_link(
        code_snapshot, OLD_LINK, NEW_LINK
    ).replacements == 0

    preview_snapshot = {
        "kind": "text",
        "text": OLD_LINK,
        "entities": [],
        "reply_markup": None,
        "link_preview_options": {"url": OLD_LINK, "prefer_large_media": True},
    }
    preview_result = replace_snapshot_link(preview_snapshot, OLD_LINK, NEW_LINK)
    assert preview_result.snapshot["text"] == NEW_LINK
    assert preview_result.snapshot["link_preview_options"]["url"] == NEW_LINK
    assert normalize_url(OLD_LINK) not in distinct_snapshot_urls(
        preview_result.snapshot
    )

    duplicate = {
        "kind": "text",
        "text": f"{OLD_LINK}\n{OLD_LINK}",
        "entities": [],
        "reply_markup": None,
        "show_caption_above_media": False,
    }
    duplicate_result = replace_snapshot_link(duplicate, OLD_LINK, NEW_LINK)
    assert duplicate_result.replacements == 2
    assert duplicate_result.snapshot["text"] == f"{NEW_LINK}\n{NEW_LINK}"

    nested_formatting = {
        "kind": "text",
        "text": OLD_LINK,
        "entities": [
            {"type": "url", "offset": 0, "length": utf16_length(OLD_LINK)},
            {"type": "bold", "offset": 8, "length": 4},
        ],
        "reply_markup": None,
    }
    nested_formatting_result = replace_snapshot_link(
        nested_formatting,
        OLD_LINK,
        NEW_LINK,
    )
    assert nested_formatting_result.snapshot["text"] == NEW_LINK
    nested_bold = nested_formatting_result.snapshot["entities"][1]
    assert nested_bold["type"] == "bold"
    assert 0 <= int(nested_bold["offset"]) < utf16_length(NEW_LINK)
    assert int(nested_bold["length"]) > 0
    assert int(nested_bold["offset"]) + int(nested_bold["length"]) <= utf16_length(NEW_LINK)

    unicode_link = "https://example.com/🙂"
    last_character_bold = {
        **nested_formatting,
        "entities": [
            nested_formatting["entities"][0],
            {"type": "bold", "offset": utf16_length(OLD_LINK) - 1, "length": 1},
        ],
    }
    unicode_result = replace_snapshot_link(last_character_bold, OLD_LINK, unicode_link)
    assert unicode_result.snapshot["text"] == unicode_link
    assert unicode_result.snapshot["entities"][1] == {
        "type": "bold",
        "offset": utf16_length(unicode_link) - 2,
        "length": 2,
    }

    urls = distinct_snapshot_urls(snapshot)
    assert normalize_url(OLD_LINK) in urls
    assert normalize_url(RULES_LINK) in urls
    classified = classify_snapshot_links(
        snapshot,
        own_fingerprints={link_fingerprint(OLD_LINK)},
        foreign_fingerprints={link_fingerprint(FOREIGN_LINK)},
        target_url=NEW_LINK,
    )
    assert classified.own_links == frozenset({normalize_url(OLD_LINK)})
    assert not classified.foreign_links
    assert len(classified.all_urls) == 2  # extra public links are preserved, not blockers

    with_foreign = {
        "kind": "text",
        "text": f"{OLD_LINK}\n{FOREIGN_LINK}",
        "entities": [],
        "reply_markup": None,
        "show_caption_above_media": False,
    }
    foreign_result = replace_snapshot_link(with_foreign, OLD_LINK, NEW_LINK)
    assert foreign_result.snapshot["text"] == f"{NEW_LINK}\n{FOREIGN_LINK}"

    rich_snapshot = {
        "kind": "rich",
        "text": "",
        "entities": [],
        "rich_message": {
            "blocks": [
                {
                    "type": "paragraph",
                    "text": [
                        {"type": "bold", "text": "Новий офер: "},
                        {"type": "url", "text": "Відкрити", "url": OLD_LINK},
                    ],
                }
            ]
        },
        "reply_markup": None,
        "show_caption_above_media": False,
    }
    assert normalize_url(OLD_LINK) in distinct_snapshot_urls(rich_snapshot)
    rich_result = replace_snapshot_link(rich_snapshot, OLD_LINK, NEW_LINK)
    assert rich_result.replacements == 1
    assert (
        rich_result.snapshot["rich_message"]["blocks"][0]["text"][1]["url"]
        == NEW_LINK
    )
    # The original snapshot is immutable from the caller's perspective.
    assert rich_snapshot["rich_message"]["blocks"][0]["text"][1]["url"] == OLD_LINK

    media_rich = {
        "blocks": [{
            "type": "photo",
            "photo": [
                {"file_id": "small-file", "file_unique_id": "small", "width": 90, "height": 90},
                {"file_id": "large-file", "file_unique_id": "large", "width": 1280, "height": 720},
            ],
            "has_spoiler": True,
            "caption": {"text": {"type": "url", "text": "Відкрити", "url": OLD_LINK}},
        }]
    }
    prepared_media = rich_message_to_input(media_rich)
    prepared_photo = prepared_media["blocks"][0]["photo"]
    assert prepared_photo == {
        "type": "photo",
        "media": "large-file",
        "has_spoiler": True,
    }
    assert "has_spoiler" not in prepared_media["blocks"][0]
    runtime.InputRichMessage.model_validate(prepared_media)
    # Conversion must not mutate the saved source snapshot.
    assert isinstance(media_rich["blocks"][0]["photo"], list)


def _test_rich_message_adapter() -> None:
    class RichBot:
        def __init__(self):
            self.method = None

        async def __call__(self, method):
            self.method = method
            return object()

    source = Message.model_validate({
        "message_id": 77,
        "date": datetime.now(timezone.utc),
        "chat": {"id": -1001, "type": "channel"},
        "rich_message": {"blocks": [
            {
                "type": "paragraph",
                "text": {"type": "url", "text": "Відкрити", "url": OLD_LINK},
            },
            {"type": "list", "items": [{
                "label": "•",
                "blocks": [{
                    "type": "photo",
                    "photo": [{
                        "file_id": "original-photo",
                        "file_unique_id": "photo",
                        "width": 1280,
                        "height": 720,
                    }],
                    "has_spoiler": True,
                }],
            }]},
        ]},
        "link_preview_options": {
            "url": OLD_LINK,
            "is_disabled": False,
            "show_above_text": True,
        },
    })
    rich_snapshot = replace_snapshot_link(
        snapshot_from_message(source), OLD_LINK, NEW_LINK,
    ).snapshot
    rich_bot = RichBot()
    original_assert = runtime._assert_edit_context_current
    original_gate = runtime.telegram_mutation_gate
    try:
        runtime._assert_edit_context_current = lambda *_args, **_kwargs: None
        runtime.telegram_mutation_gate = TelegramMutationGate(0)
        asyncio.run(runtime._edit_transition_post(
            rich_bot,
            {
                "transition_id": 1,
                "worker_id": 1,
                "offer_id": 1,
                "channel_id": -1001,
                "message_id": 77,
                "transition_version": 1,
            },
            rich_snapshot,
            expected_source_fingerprint="source",
        ))
        assert rich_bot.method is not None
        assert rich_bot.method.__api_method__ == "editMessageText"
        paragraph, media_list = rich_bot.method.rich_message.blocks
        assert paragraph.text.url == NEW_LINK
        photo = media_list.items[0].blocks[0].photo
        assert photo.media == "original-photo"
        assert photo.has_spoiler is True
        preview = rich_bot.method.link_preview_options
        assert preview is not None
        assert preview.url == NEW_LINK
        assert preview.is_disabled is False
        assert preview.show_above_text is True
    finally:
        runtime._assert_edit_context_current = original_assert
        runtime.telegram_mutation_gate = original_gate


def _test_standard_edit_adapters() -> None:
    class EditBot:
        def __init__(self):
            self.calls: list[tuple[str, dict]] = []

        async def edit_message_text(self, **kwargs):
            self.calls.append(("text", dict(kwargs)))
            return object()

        async def edit_message_caption(self, **kwargs):
            self.calls.append(("caption", dict(kwargs)))
            return object()

        async def edit_message_reply_markup(self, **kwargs):
            self.calls.append(("markup", dict(kwargs)))
            return object()

    context = {
        "transition_id": 1,
        "worker_id": 1,
        "offer_id": 1,
        "channel_id": -1001,
        "message_id": 77,
        "transition_version": 1,
    }
    markup = {
        "inline_keyboard": [[{"text": "Відкрити", "url": NEW_LINK}]],
    }
    source = {
        "message_id": 77,
        "date": datetime.now(timezone.utc),
        "chat": {"id": -1001, "type": "channel"},
        "text": OLD_LINK,
        "entities": [{"type": "url", "offset": 0, "length": utf16_length(OLD_LINK)}],
        "reply_markup": {"inline_keyboard": [[{"text": "Відкрити", "url": OLD_LINK}]]},
    }
    preview = {"is_disabled": False, "url": OLD_LINK, "prefer_large_media": True}
    assert snapshot_from_message(Message.model_validate(source))["link_preview_options"] is None
    for options in ({}, {"is_disabled": True}):
        original = snapshot_from_message(Message.model_validate({**source, "link_preview_options": options}))
        assert original["link_preview_options"] == options
    original = snapshot_from_message(Message.model_validate({**source, "link_preview_options": preview}))
    assert original["link_preview_options"] == preview
    text_snapshot = replace_snapshot_link(original, OLD_LINK, NEW_LINK).snapshot
    caption_snapshot = {
        "kind": "caption",
        "text": "Відкрити",
        "entities": [
            {
                "type": "text_link",
                "offset": 0,
                "length": utf16_length("Відкрити"),
                "url": NEW_LINK,
            }
        ],
        "reply_markup": markup,
        "show_caption_above_media": True,
    }
    markup_snapshot = {
        "kind": "markup",
        "text": "",
        "entities": [],
        "reply_markup": markup,
    }
    edit_bot = EditBot()
    original_assert = runtime._assert_edit_context_current
    original_gate = runtime.telegram_mutation_gate
    try:
        runtime._assert_edit_context_current = lambda *_args, **_kwargs: None
        runtime.telegram_mutation_gate = TelegramMutationGate(0)
        for snapshot in (text_snapshot, caption_snapshot, markup_snapshot):
            asyncio.run(runtime._edit_transition_post(
                edit_bot,
                context,
                snapshot,
                expected_source_fingerprint="source",
            ))
    finally:
        runtime._assert_edit_context_current = original_assert
        runtime.telegram_mutation_gate = original_gate

    assert [name for name, _payload in edit_bot.calls] == ["text", "caption", "markup"]
    text_call = edit_bot.calls[0][1]
    assert text_call["text"] == NEW_LINK
    assert text_call["entities"][0].type == "url"
    assert text_call["link_preview_options"].is_disabled is False
    assert text_call["link_preview_options"].url == NEW_LINK
    assert text_call["link_preview_options"].prefer_large_media is True
    assert text_call["reply_markup"].inline_keyboard[0][0].url == NEW_LINK
    caption_call = edit_bot.calls[1][1]
    assert caption_call["caption"] == "Відкрити"
    assert caption_call["caption_entities"][0].url == NEW_LINK
    assert caption_call["show_caption_above_media"] is True
    assert edit_bot.calls[2][1]["reply_markup"].inline_keyboard[0][0].url == NEW_LINK


def _test_database_rules() -> None:
    with TemporaryDirectory(prefix="transition_channels_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'transition.sqlite3'}",
            future=True,
        )

        @event.listens_for(engine, "connect")
        def _enable_foreign_keys(connection, _record):
            cursor = connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = runtime.session
        original_link_control = runtime.link_control_enabled
        original_set_setting = runtime.set_setting
        original_spool_dir = runtime.TRANSITION_POST_SPOOL_DIR
        try:
            runtime.session = lambda: Session()
            runtime.set_setting = lambda _key, _value: None
            runtime.link_control_enabled = lambda: True
            runtime.TRANSITION_POST_SPOOL_DIR = Path(temp_dir) / "post-inbox"
            with Session.begin() as s:
                active = Worker(
                    tg_id=811001,
                    username="active_transition",
                    display_name="Active Traffer",
                    is_approved=True,
                    is_blocked=False,
                )
                blocked = Worker(
                    tg_id=811002,
                    username="blocked_transition",
                    display_name="Blocked Traffer",
                    is_approved=True,
                    is_blocked=True,
                )
                offer = Offer(
                    title="Sole transition offer",
                    channel_id=-100811001,
                    price_uah=125,
                    description="",
                    is_open=True,
                )
                s.add_all([active, blocked, offer])
                s.flush()
                active_link = WorkerOfferLink(
                    worker_id=int(active.id),
                    offer_id=int(offer.id),
                    invite_link=OLD_LINK,
                    invite_code="old-traffer-link",
                    link_name="Active 1",
                    is_active=True,
                )
                blocked_link = WorkerOfferLink(
                    worker_id=int(blocked.id),
                    offer_id=int(offer.id),
                    invite_link=FOREIGN_LINK,
                    invite_code="foreign-traffer-link",
                    link_name="Blocked 1",
                    is_active=True,
                )
                s.add_all([active_link, blocked_link])
                s.flush()
                s.add_all([
                    TransitionLinkHistory(
                        worker_id=int(active.id),
                        source_offer_id=int(offer.id),
                        source_worker_offer_link_id=int(active_link.id),
                        invite_link=OLD_LINK,
                        link_fingerprint=link_fingerprint(OLD_LINK),
                    ),
                    TransitionLinkHistory(
                        worker_id=int(blocked.id),
                        source_offer_id=int(offer.id),
                        source_worker_offer_link_id=int(blocked_link.id),
                        invite_link=FOREIGN_LINK,
                        link_fingerprint=link_fingerprint(FOREIGN_LINK),
                    ),
                    TransitionChannel(
                        worker_id=int(active.id),
                        channel_id=-100811101,
                        channel_title="Active bridge",
                        channel_username="active_bridge",
                        message_id=10,
                        snapshot_json=(
                            '{"entities":[],"kind":"text","reply_markup":null,'
                            '"show_caption_above_media":false,'
                            f'"text":"{OLD_LINK}"}}'
                        ),
                        content_fingerprint="active",
                        auto_replace_enabled=True,
                        status="active",
                    ),
                    TransitionChannel(
                        worker_id=int(blocked.id),
                        channel_id=-100811102,
                        channel_title="Blocked bridge",
                        channel_username="blocked_bridge",
                        message_id=20,
                        snapshot_json="{}",
                        content_fingerprint="blocked",
                        auto_replace_enabled=True,
                        status="active",
                    ),
                ])
                active_worker_id = int(active.id)
                blocked_worker_id = int(blocked.id)
                offer_id = int(offer.id)

            # Only active, approved, unblocked automation is selected for the
            # background permission audit. Healthy channels use the long
            # interval; a confirmed access loss uses the shorter retry window.
            due_transition_id = runtime.due_access_check_transition_id()
            assert due_transition_id is not None
            with Session.begin() as s:
                transition = s.get(TransitionChannel, due_transition_id)
                assert int(transition.worker_id) == active_worker_id
                transition.last_checked_at = datetime.now(timezone.utc)
            assert runtime.due_access_check_transition_id() is None
            with Session.begin() as s:
                transition = s.get(TransitionChannel, due_transition_id)
                transition.status = "no_rights"
                transition.last_checked_at = datetime.now(timezone.utc) - timedelta(
                    minutes=int(runtime.CFG.TRANSITION_ACCESS_RETRY_MINUTES) + 1
                )
            assert runtime.due_access_check_transition_id() == due_transition_id
            assert runtime.due_access_check_transition_id(
                excluded_ids=(due_transition_id,)
            ) is None
            with Session.begin() as s:
                transition = s.get(TransitionChannel, due_transition_id)
                transition.status = "active"
                transition.last_checked_at = datetime.now(timezone.utc)

            enabled, message = runtime.set_auto_enabled(blocked_worker_id, True)
            assert not enabled
            assert "неактивен" in message.lower()

            with Session() as s:
                valid, _reason, own, foreign = runtime.validate_binding_snapshot_tx(
                    s,
                    active_worker_id,
                    {
                        "kind": "text",
                        "text": f"{OLD_LINK}\n{FOREIGN_LINK}",
                        "entities": [],
                        "reply_markup": None,
                        "show_caption_above_media": False,
                    },
                )
                assert not valid and _reason == runtime.RESTRICTED
                assert link_fingerprint(OLD_LINK) in own
                assert link_fingerprint(FOREIGN_LINK) in foreign

            # A corrupt/imported ownership collision must fail closed instead
            # of letting either traffer rewrite a post using the shared link.
            with Session.begin() as s:
                collision = TransitionLinkHistory(
                    worker_id=blocked_worker_id,
                    source_offer_id=offer_id,
                    invite_link=OLD_LINK,
                    link_fingerprint=link_fingerprint(OLD_LINK),
                )
                s.add(collision)
                s.flush()
                collision_id = int(collision.id)
            with Session() as s:
                valid, _reason, own, foreign = runtime.validate_binding_snapshot_tx(
                    s,
                    active_worker_id,
                    {
                        "kind": "text",
                        "text": OLD_LINK,
                        "entities": [],
                        "reply_markup": None,
                        "show_caption_above_media": False,
                    },
                )
                assert not valid
                assert link_fingerprint(OLD_LINK) not in own
                assert link_fingerprint(OLD_LINK) in foreign
            with Session.begin() as s:
                s.delete(s.get(TransitionLinkHistory, collision_id))

            # A forwarded channel post can be missing its original inline
            # keyboard.  Manual toggling must not bypass the required exact
            # edited_channel_post synchronization step.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                transition.auto_replace_enabled = False
                transition.disabled_reason = "awaiting_post_sync"
                transition.status = "awaiting_sync"
                initial_version = int(transition.version or 0)
            enabled, message = runtime.set_auto_enabled(active_worker_id, True)
            assert not enabled
            assert "синхронизац" in message.lower()
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert not transition.auto_replace_enabled
                assert int(transition.version or 0) == initial_version
                transition.auto_replace_enabled = True
                transition.disabled_reason = ""

            # The global safety stop caused by two simultaneous offers must
            # also survive exact post re-synchronization.  Rebinding is not an
            # implicit consent to turn automation back on.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                transition.auto_replace_enabled = False
                transition.disabled_reason = "awaiting_post_sync_multiple_offers"
                transition.status = "awaiting_sync"
            sync_result = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot={
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
            )
            ready_id = sync_result.get("ready_notification_id")
            assert ready_id is not None
            with Session.begin() as s:
                ready_notice = s.get(WorkerNotification, int(ready_id))
                assert ready_notice.category.startswith("transition_ready:")
                assert "Публикация переходника подтверждена" in ready_notice.text
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.status == "active"
                assert transition.auto_replace_enabled
                assert transition.disabled_reason == ""

            # Rebinding a post must retain the traffer's explicit choice to
            # keep automation disabled after exact synchronization completes.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                transition.auto_replace_enabled = False
                transition.disabled_reason = "awaiting_post_sync_manual_off"
                transition.status = "awaiting_sync"
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot={
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
            )
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.status == "active"
                assert not transition.auto_replace_enabled
                assert transition.disabled_reason == "worker_disabled"
                transition.auto_replace_enabled = True
                transition.disabled_reason = ""

            # Receiving channel_post only confirms content.  It must never
            # clear a previously confirmed loss of edit permission.  An exact
            # pending sync may complete, but activation still waits for the
            # explicit rights probe.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                transition.status = "no_rights"
                transition.status_reason = "missing edit right"
                transition.auto_replace_enabled = False
                transition.disabled_reason = "awaiting_post_sync"
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot={
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
            )
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.status == "no_rights"
                assert transition.status_reason == "missing edit right"
                assert transition.auto_replace_enabled
                assert transition.disabled_reason == ""
                transition.status = "active"
                transition.status_reason = ""

            unknown_snapshot = {
                "kind": "text",
                "text": RULES_LINK,
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot=unknown_snapshot,
            )
            with Session() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.status == "needs_link"
                assert set(s.scalars(select(TransitionAlert.kind)).all()) == {"unknown_link"}

            multiple_snapshot = {
                "kind": "text",
                "text": f"{OLD_LINK}\n{RULES_LINK}",
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot=multiple_snapshot,
            )
            with Session() as s:
                alerts = list(s.scalars(select(TransitionAlert)).all())
                assert {row.kind for row in alerts} == {
                    "unknown_link",
                    "multiple_links",
                }
                assert next(row for row in alerts if row.kind == "unknown_link").resolved_at
                multiple_alert = next(row for row in alerts if row.kind == "multiple_links")
                assert multiple_alert.resolved_at is None
                assert multiple_alert.text.startswith("! В переходнике несколько ссылок")
                assert "Траффер:" in multiple_alert.text
                assert "Действие бота:" in multiple_alert.text
                assert "Что проверить:" in multiple_alert.text
                assert "Пост в переходнике" in multiple_alert.text

            # Once the post is fixed, a warning that has not yet been sent
            # must not be delivered a minute later as if the problem remained.
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot={**multiple_snapshot, "text": OLD_LINK},
            )
            with Session() as s:
                assert all(
                    row.resolved_at is not None
                    for row in s.scalars(select(TransitionAlert)).all()
                )

            # Returning the exact same bad content after a clean state is a
            # new episode: warn once again, while repeated identical updates
            # inside that episode remain deduplicated.
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot=unknown_snapshot,
            )
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot=unknown_snapshot,
            )
            with Session() as s:
                alerts = list(s.scalars(select(TransitionAlert)).all())
                assert len(alerts) == 3
                assert len([row for row in alerts if row.kind == "unknown_link"]) == 2
                assert len([row for row in alerts if row.resolved_at is None]) == 1

            runtime.link_control_enabled = lambda: False
            runtime.record_channel_post(
                channel_id=-100811101,
                message_id=10,
                snapshot={**multiple_snapshot, "text": f"{OLD_LINK}\nhttps://instagram.com/example"},
            )
            with Session() as s:
                assert len(list(s.scalars(select(TransitionAlert.id)).all())) == 3
            runtime.set_link_control_enabled(False)
            with Session() as s:
                unresolved_control_alerts = list(s.scalars(
                    select(TransitionAlert.id).where(
                        TransitionAlert.resolved_at.is_(None)
                    )
                ).all())
                assert unresolved_control_alerts == []
            runtime.link_control_enabled = lambda: True

            # Do not advertise an unusable replacement candidate when the
            # new post contains two different historical links of the same
            # traffer.  The explicit binding validator would reject it too.
            with Session.begin() as s:
                s.add(TransitionLinkHistory(
                    worker_id=active_worker_id,
                    source_offer_id=offer_id,
                    invite_link=SECOND_OLD_LINK,
                    link_fingerprint=link_fingerprint(SECOND_OLD_LINK),
                ))
            candidate_result = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=77,
                snapshot={
                    "kind": "text",
                    "text": f"{OLD_LINK}\n{SECOND_OLD_LINK}",
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
            )
            assert candidate_result.get("candidate") is False
            with Session() as s:
                candidates = list(s.scalars(select(TransitionPostCandidate)).all())
                assert len(candidates) == 1
                assert not candidates[0].is_valid

            with Session.begin() as s:
                offer = s.get(Offer, offer_id)
                assert offer is not None
                assert runtime.queue_offer_transition_jobs_tx(s, offer) == 1
                assert runtime.queue_offer_transition_jobs_tx(s, offer) == 1
            with Session() as s:
                jobs = list(s.scalars(select(TransitionJob)).all())
                assert len(jobs) == 1
                assert int(jobs[0].worker_id) == active_worker_id

            # If disabling/unlinking cancels a job while Telegram is already
            # answering, the late result cannot overwrite the cancellation.
            with Session.begin() as s:
                job = s.scalar(select(TransitionJob))
                job.status = "processing"
                cancelled_job_id = int(job.id)
            with Session.begin() as s:
                job = s.get(TransitionJob, cancelled_job_id)
                job.status = "skipped"
                job.last_error = "cancelled by worker"
            runtime._finish_job(cancelled_job_id, status="done")
            with Session() as s:
                job = s.get(TransitionJob, cancelled_job_id)
                assert job.status == "skipped"
                assert job.last_error == "cancelled by worker"

            # A job claimed immediately before a process/DB interruption is
            # recoverable without restarting the whole bot.
            with Session.begin() as s:
                job = s.scalar(select(TransitionJob))
                job.status = "processing"
                job.started_at = datetime.now(timezone.utc) - timedelta(minutes=16)
            assert runtime.recover_current_offer_jobs() == 0
            with Session() as s:
                assert s.scalar(select(TransitionJob.status)) == "retry"

            # A transient skip (for example, the worker was blocked while the
            # job was waiting) is resumable after eligibility is checked again.
            with Session.begin() as s:
                job = s.scalar(select(TransitionJob))
                job.status = "skipped"
                job.last_error = "temporarily blocked"
                offer = s.get(Offer, offer_id)
                runtime.queue_offer_transition_jobs_tx(s, offer)
            with Session() as s:
                assert s.scalar(select(TransitionJob.status)) == "pending"
                assert len(list(s.scalars(select(TransitionJob)).all())) == 1

            with Session.begin() as s:
                second = Offer(
                    title="Second open offer",
                    channel_id=-100811003,
                    price_uah=130,
                    description="",
                    is_open=True,
                )
                s.add(second)
                s.flush()
            # An unrelated offer must leave the existing transition job intact.
            assert runtime.recover_current_offer_jobs() == 0
            with Session() as s:
                transitions = list(s.scalars(select(TransitionChannel)).all())
                assert not any(row.disabled_reason == "multiple_open_offers" for row in transitions)
                assert next(row for row in transitions if row.worker_id == active_worker_id).auto_replace_enabled
                assert all(status == "pending" for status in s.scalars(select(TransitionJob.status)))

            with Session.begin() as s:
                second = s.scalar(select(Offer).where(Offer.id != offer_id))
                assert second is not None
                second.is_open = False
                s.add(second)
            with Session() as s:
                active_transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert active_transition is not None
                assert active_transition.auto_replace_enabled

            assert runtime.set_auto_enabled(active_worker_id, False)[0]

            with Session.begin() as s:
                rebound = runtime.save_binding_tx(
                    s,
                    worker_id=active_worker_id,
                    channel_id=-100811101,
                    channel_title="Active bridge",
                    channel_username="active_bridge",
                    message_id=10,
                    snapshot={
                        "kind": "text",
                        "text": OLD_LINK,
                        "entities": [],
                        "reply_markup": None,
                        "show_caption_above_media": False,
                    },
                )
                assert not rebound.auto_replace_enabled
                assert rebound.disabled_reason == "worker_disabled"

            enabled, message = runtime.set_auto_enabled(active_worker_id, True)
            assert enabled and "включена" in message.lower()
            with Session() as s:
                assert s.scalar(
                    select(TransitionChannel.auto_replace_enabled).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                ) is True
                assert len(list(s.scalars(select(TransitionJob)).all())) == 2

            # Ownership history must outlive deletion of its original offer/link.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                source_link = s.scalar(
                    select(WorkerOfferLink).where(
                        WorkerOfferLink.worker_id == active_worker_id
                    ).limit(1)
                )
                transition.current_link_id = int(source_link.id)
                transition.current_source_url = OLD_LINK
                transition.current_source_fingerprint = link_fingerprint(OLD_LINK)
                s.delete(s.get(Offer, offer_id))
            with Session() as s:
                history = s.scalar(
                    select(TransitionLinkHistory).where(
                        TransitionLinkHistory.worker_id == active_worker_id,
                        TransitionLinkHistory.link_fingerprint == link_fingerprint(OLD_LINK),
                    )
                )
                assert history is not None
                assert history.invite_link == OLD_LINK
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.current_link_id is None
                assert transition.current_source_url == OLD_LINK
                assert transition.current_source_fingerprint == link_fingerprint(OLD_LINK)

            # Telegram has no deleted_channel_post update.  When the old post
            # later fails to edit, one unambiguous observed replacement post
            # is promoted safely and all stale candidates are cleared.
            with Session.begin() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                old_message_id = int(transition.message_id)
                transition.status = "missing"
                candidate_snapshot = {
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                }
                s.add(TransitionPostCandidate(
                    transition_id=int(transition.id),
                    message_id=99,
                    message_kind="text",
                    snapshot_json=runtime.snapshot_json(candidate_snapshot),
                    content_fingerprint=snapshot_fingerprint(candidate_snapshot),
                    matched_link_fingerprints=f'["{link_fingerprint(OLD_LINK)}"]',
                ))
                promotion_context = {
                    "transition_id": int(transition.id),
                    "channel_id": int(transition.channel_id),
                    "message_id": old_message_id,
                }
            assert runtime._promote_unique_candidate_after_missing(promotion_context)
            with Session() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.message_id == 99
                assert transition.status == "active"
                assert not list(s.scalars(select(TransitionPostCandidate.id)).all())

            spooled_path = runtime.spool_channel_post_update(
                channel_id=-100811101,
                message_id=99,
                snapshot={
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
                channel_title="Recovered bridge",
                channel_username="recovered_bridge",
            )
            assert spooled_path.exists()
            assert runtime.count_spooled_channel_posts() == 1
            assert runtime.has_pending_spooled_channel_post(-100811101, 99)
            assert runtime.drain_spooled_channel_posts(limit=10) == 1
            assert not spooled_path.exists()
            assert runtime.count_spooled_channel_posts() == 0
            assert not runtime.has_pending_spooled_channel_post(-100811101, 99)
            with Session() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.channel_title == "Recovered bridge"
                assert transition.channel_username == "recovered_bridge"
                recovered_version = int(transition.version or 0)
            duplicate_path = runtime.spool_channel_post_update(
                channel_id=-100811101,
                message_id=99,
                snapshot={
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                },
                channel_title="Recovered bridge",
                channel_username="recovered_bridge",
            )
            assert runtime.drain_spooled_channel_posts(limit=10) == 1
            assert not duplicate_path.exists()
            with Session() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert int(transition.version or 0) == recovered_version

            # A newer direct update must win over an older spool file even if
            # that file is replayed later.
            newest_sequence = 9_000_000_000_000_000_000
            older_sequence = newest_sequence - 1
            newest_snapshot = {
                "kind": "text",
                "text": f"Нова версия\n{OLD_LINK}",
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }
            older_snapshot = {
                **newest_snapshot,
                "text": f"Стара версия\n{OLD_LINK}",
            }
            old_spool = runtime.spool_channel_post_update(
                channel_id=-100811101,
                message_id=99,
                snapshot=older_snapshot,
                ingest_sequence=older_sequence,
            )
            direct_result = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=99,
                snapshot=newest_snapshot,
                ingest_sequence=newest_sequence,
            )
            assert direct_result["tracked"] and not direct_result.get("stale")
            assert runtime.drain_spooled_channel_posts(limit=10) == 1
            assert not old_spool.exists()
            with Session() as s:
                transition = s.scalar(
                    select(TransitionChannel).where(
                        TransitionChannel.worker_id == active_worker_id
                    )
                )
                assert transition.snapshot_json == runtime.snapshot_json(newest_snapshot)
                assert transition.last_ingest_sequence == newest_sequence

            # A later edit that removes the known link invalidates the saved
            # candidate; an older replay cannot resurrect it.
            candidate_snapshot = {
                "kind": "text",
                "text": OLD_LINK,
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }
            valid_candidate = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=120,
                snapshot=candidate_snapshot,
                ingest_sequence=500,
            )
            assert valid_candidate.get("candidate") is not False
            invalid_candidate = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=120,
                snapshot={**candidate_snapshot, "text": "Посилання видалено"},
                ingest_sequence=700,
            )
            assert invalid_candidate.get("candidate") is False
            stale_candidate = runtime.record_channel_post(
                channel_id=-100811101,
                message_id=120,
                snapshot=candidate_snapshot,
                ingest_sequence=600,
            )
            assert stale_candidate.get("stale") is True
            with Session() as s:
                candidate = s.scalar(
                    select(TransitionPostCandidate).where(
                        TransitionPostCandidate.message_id == 120
                    )
                )
                assert candidate is not None and not candidate.is_valid
            assert runtime.latest_candidate(active_worker_id) is None

        finally:
            runtime.session = original_session
            runtime.link_control_enabled = original_link_control
            runtime.set_setting = original_set_setting
            runtime.TRANSITION_POST_SPOOL_DIR = original_spool_dir
            engine.dispose()


def _test_job_preserves_extra_links() -> None:
    class FakeBot:
        def __init__(self):
            self.id = 900001
            self.edits: list[dict] = []
            self.bot_can_edit = True
            self.created_links = 0
            self.forbid_offer_link = False
            self.missing_post = False
            self.reject_post_content = False
            self.next_invite_link = NEW_LINK

        async def get_chat(self, _channel_id: int):
            return type(
                "Chat",
                (),
                {"type": "channel", "title": "Renamed bridge", "username": "renamed_bridge"},
            )()

        async def get_me(self):
            return type("User", (), {"id": 900001})()

        async def get_chat_member(self, _channel_id: int, user_id: int):
            assert int(user_id) == self.id
            return type(
                "Member",
                (),
                {"status": "administrator", "can_edit_messages": self.bot_can_edit},
            )()

        async def create_chat_invite_link(self, **_kwargs):
            self.created_links += 1
            if self.forbid_offer_link:
                raise TelegramForbiddenError(
                    method=CreateChatInviteLink(
                        chat_id=-100822002,
                        creates_join_request=True,
                    ),
                    message="Forbidden: bot is not an administrator of the offer channel",
                )
            return type(
                "Invite", (), {
                    "invite_link": self.next_invite_link,
                    "creates_join_request": bool(_kwargs.get("creates_join_request", False)),
                }
            )()

        async def revoke_chat_invite_link(self, **_kwargs):
            return True

        async def edit_message_text(self, **kwargs):
            if self.missing_post:
                raise TelegramBadRequest(
                    method=EditMessageText(
                        chat_id=int(kwargs["chat_id"]),
                        message_id=int(kwargs["message_id"]),
                        text=str(kwargs["text"]),
                    ),
                    message="Bad Request: message to edit not found",
                )
            if self.reject_post_content:
                raise TelegramBadRequest(
                    method=EditMessageText(
                        chat_id=int(kwargs["chat_id"]),
                        message_id=int(kwargs["message_id"]),
                        text=str(kwargs["text"]),
                    ),
                    message="Bad Request: can't parse entities",
                )
            self.edits.append(dict(kwargs))
            return object()

    async def revoke_orphan(_channel_id: int, _invite_link: str) -> bool:
        return True

    with TemporaryDirectory(prefix="transition_job_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'job.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = runtime.session
        original_control = runtime.link_control_enabled
        original_gate = runtime.telegram_mutation_gate
        try:
            runtime.session = lambda: Session()
            runtime.link_control_enabled = lambda: False
            runtime.telegram_mutation_gate = TelegramMutationGate(0)
            with Session.begin() as s:
                owner = Worker(
                    tg_id=822001,
                    display_name="Owner Traffer",
                    is_approved=True,
                    is_blocked=False,
                )
                other = Worker(
                    tg_id=822002,
                    display_name="Other Traffer",
                    is_approved=True,
                    is_blocked=False,
                )
                old_offer = Offer(
                    title="Old",
                    channel_id=-100822001,
                    price_uah=100,
                    description="",
                    is_open=False,
                )
                new_offer = Offer(
                    title="New",
                    channel_id=-100822002,
                    price_uah=110,
                    description="",
                    is_open=True,
                )
                s.add_all([owner, other, old_offer, new_offer])
                s.flush()
                s.add_all([
                    LinkPermission(
                        worker_id=int(owner.id),
                        offer_id=None,
                        max_links=5,
                    ),
                    TransitionLinkHistory(
                        worker_id=int(owner.id),
                        source_offer_id=int(old_offer.id),
                        invite_link=OLD_LINK,
                        link_fingerprint=link_fingerprint(OLD_LINK),
                    ),
                    TransitionLinkHistory(
                        worker_id=int(other.id),
                        source_offer_id=int(old_offer.id),
                        invite_link=FOREIGN_LINK,
                        link_fingerprint=link_fingerprint(FOREIGN_LINK),
                    ),
                ])
                transition_snapshot = {
                    "entities": [],
                    "kind": "text",
                    "reply_markup": None,
                    "show_caption_above_media": False,
                    "text": f"{OLD_LINK}\n{FOREIGN_LINK}",
                }
                transition = TransitionChannel(
                    worker_id=int(owner.id),
                    channel_id=-100822101,
                    channel_title="Bridge",
                    channel_username="bridge_test",
                    message_id=77,
                    snapshot_json=runtime.snapshot_json(transition_snapshot),
                    content_fingerprint=snapshot_fingerprint(transition_snapshot),
                    auto_replace_enabled=True,
                    status="active",
                )
                s.add(transition)
                s.flush()
                held_notice = WorkerNotification(
                    worker_id=int(owner.id),
                    tg_id=int(owner.tg_id),
                    category=f"offer_announcement:{int(new_offer.id)}",
                    text="pending placeholder",
                    parse_mode=None,
                    status="held",
                    attempts=0,
                )
                s.add(held_notice)
                s.flush()
                held_notice_id = int(held_notice.id)
                runtime.queue_transition_job_tx(s, transition, new_offer)

            fake_bot = FakeBot()
            delivered_notice_ids: list[int] = []

            async def deliver_notice(notification_id: int) -> bool:
                delivered_notice_ids.append(int(notification_id))
                return True

            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                deliver_worker_notification=deliver_notice,
                limit=1,
            ))
            assert processed == 1
            assert delivered_notice_ids == [held_notice_id]
            assert len(fake_bot.edits) == 1
            assert fake_bot.edits[0]["text"] == f"{NEW_LINK}\n{FOREIGN_LINK}"
            with Session() as s:
                completed_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.asc()).limit(1)
                )
                assert completed_job.status == "done"
                assert completed_job.remote_invite_state == "persisted"
                assert completed_job.remote_invite_url == NEW_LINK
                assert completed_job.link_generation == 1
                assert len(list(s.scalars(select(TransitionAlert.id)).all())) == 0
                stored_transition = s.scalar(select(TransitionChannel))
                assert stored_transition.channel_title == "Renamed bridge"
                assert stored_transition.channel_username == "renamed_bridge"
                stored_created_link = s.scalar(
                    select(WorkerOfferLink).where(
                        WorkerOfferLink.offer_id == new_offer.id
                    )
                )
                assert stored_created_link.invite_link == NEW_LINK
                assert stored_created_link.creation_request_key == (
                    f"transition-job:{int(completed_job.id)}:g:1"
                )
                frozen_permission = s.scalar(
                    select(LinkPermission).where(
                        LinkPermission.worker_id == int(owner.id),
                        LinkPermission.offer_id == int(new_offer.id),
                    )
                )
                assert frozen_permission is not None
                assert frozen_permission.max_links == 5
                notices = list(s.scalars(select(WorkerNotification)).all())
                assert len(notices) == 1
                assert notices[0].category == f"offer_announcement:{int(new_offer.id)}"
                assert notices[0].status == "pending"
                assert notices[0].text.startswith("→ Новый оффер")
                assert "✓ Ссылка в переходнике заменена" in notices[0].text
                assert "https://t.me/renamed_bridge/77" in notices[0].text

            # If a stale version finishes while a newer version is already
            # queued, the worker must not receive a premature failure.  The
            # last live job owns the one combined offer notification.
            with Session.begin() as s:
                notice = s.get(WorkerNotification, held_notice_id)
                notice.status = "held"
                notice.text = "held for the newest job"
                stale_job = TransitionJob(
                    transition_id=int(stored_transition.id),
                    worker_id=int(owner.id),
                    offer_id=int(new_offer.id),
                    job_key="regression:stale-version",
                    priority=10,
                    status="processing",
                    attempts=1,
                )
                newest_job = TransitionJob(
                    transition_id=int(stored_transition.id),
                    worker_id=int(owner.id),
                    offer_id=int(new_offer.id),
                    job_key="regression:newest-version",
                    priority=10,
                    status="pending",
                    attempts=0,
                )
                s.add_all([notice, stale_job, newest_job])
                s.flush()
                stale_job_id = int(stale_job.id)
                newest_job_id = int(newest_job.id)
            runtime._finish_job(
                stale_job_id,
                status="skipped",
                error="Допис змінився до фиксации результата.",
            )
            with Session.begin() as s:
                assert s.get(WorkerNotification, held_notice_id).status == "held"
                newest_job = s.get(TransitionJob, newest_job_id)
                newest_job.status = "processing"
                newest_job.attempts = 1
            runtime._finish_job(
                newest_job_id,
                status="failed",
                error="Остання спроба фактично не виконано.",
            )
            with Session() as s:
                final_notice = s.get(WorkerNotification, held_notice_id)
                assert final_notice.status == "pending"
                assert "! Автозамена не выполнена" in final_notice.text
                assert "Остання спроба фактично не виконано" in final_notice.text

            # Every bulk/manual cancellation must release the combined offer
            # notification instead of leaving it invisible in held forever.
            with Session.begin() as s:
                notice = s.get(WorkerNotification, held_notice_id)
                notice.status = "held"
                cancelled_notice_job = TransitionJob(
                    transition_id=int(stored_transition.id),
                    worker_id=int(owner.id),
                    offer_id=int(new_offer.id),
                    job_key="regression:cancel-releases-held",
                    priority=10,
                    status="pending",
                    attempts=0,
                )
                s.add_all([notice, cancelled_notice_job])
                s.flush()
                runtime.cancel_transition_jobs_tx(
                    s,
                    int(stored_transition.id),
                    "Автозамена отключена траффером.",
                )
            with Session() as s:
                notice = s.get(WorkerNotification, held_notice_id)
                assert notice.status == "pending"
                assert "Автозамена отключена траффером" in notice.text

            # If a foreground/manual link appeared while the background task
            # was waiting for the Telegram lane, it must be reused without a
            # second createChatInviteLink request.
            existing_id, existing_url = asyncio.run(runtime._ensure_target_link(
                {
                    "transition_id": int(stored_transition.id),
                    "transition_version": int(stored_transition.version or 1),
                    "worker_id": int(owner.id),
                    "worker_name": str(owner.display_name),
                    "offer_id": int(new_offer.id),
                    "offer_channel_id": int(new_offer.channel_id),
                    "link_id": None,
                    "link_url": "",
                },
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
            ))
            assert existing_id > 0
            assert existing_url == NEW_LINK
            assert fake_bot.created_links == 1

            # A user edit can arrive after the job refreshed its snapshot but
            # while it is waiting behind another Telegram mutation.  The
            # final in-lane check must skip the stale write before Telegram is
            # called, not merely refuse to save its result afterwards.
            changed_snapshot = {
                "kind": "text",
                "text": f"Змінено трафером\n{OLD_LINK}",
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }

            class MutatingGate:
                async def run(self, operation, *, priority=0):
                    del priority
                    if operation.__name__ == "edit_text":
                        with Session.begin() as s:
                            current = s.scalar(select(TransitionChannel))
                            current.snapshot_json = runtime.snapshot_json(changed_snapshot)
                            current.content_fingerprint = snapshot_fingerprint(changed_snapshot)
                            current.version = int(current.version or 0) + 1
                    return await operation()

            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                old_snapshot = {
                    "kind": "text",
                    "text": OLD_LINK,
                    "entities": [],
                    "reply_markup": None,
                    "show_caption_above_media": False,
                }
                current.snapshot_json = runtime.snapshot_json(old_snapshot)
                current.content_fingerprint = snapshot_fingerprint(old_snapshot)
                current.status = "active"
                current.status_reason = ""
                current.version = int(current.version or 0) + 1
                runtime.queue_transition_job_tx(
                    s, current, s.get(Offer, new_offer.id)
                )
            runtime.telegram_mutation_gate = MutatingGate()
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                limit=1,
            ))
            assert processed == 1
            assert len(fake_bot.edits) == 1
            with Session() as s:
                latest_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.desc()).limit(1)
                )
                current = s.scalar(select(TransitionChannel))
                assert latest_job.status == "skipped"
                assert current.snapshot_json == runtime.snapshot_json(changed_snapshot)
                stale_problem_context = {
                    "transition_id": int(current.id),
                    "channel_id": int(current.channel_id),
                    "message_id": int(current.message_id),
                    "transition_version": int(current.version or 1) - 1,
                    "worker_id": int(owner.id),
                    "offer_id": int(new_offer.id),
                }

            runtime._mark_transition_problem(
                stale_problem_context,
                status="error",
                reason="stale failure",
            )
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                assert current.status == "active"
                assert current.status_reason != "stale failure"
                protected_context = {
                    **stale_problem_context,
                    "transition_version": int(current.version or 1),
                    "offer_title": str(new_offer.title),
                    "channel_title": str(current.channel_title),
                }
                protected_link_id = int(latest_job.target_link_id or 1)

            runtime._mark_transition_problem(
                protected_context,
                status="error",
                reason="Краткая причина",
                alert_kind="error",
                alert_token="diagnostic-alert",
                alert_text=(
                    f"Етап: post_edit. Telegram: detailed failure {OLD_LINK}"
                ),
            )
            with Session.begin() as s:
                alert = s.scalar(
                    select(TransitionAlert)
                    .where(TransitionAlert.dedupe_key.like("%diagnostic-alert%"))
                    .limit(1)
                )
                assert alert is not None
                assert "Етап: post_edit" in alert.text
                assert OLD_LINK not in alert.text
                current = s.scalar(select(TransitionChannel))
                current.status = "active"
                current.status_reason = ""

            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                current.status = "no_rights"
                current.status_reason = "confirmed access loss"
            assert not runtime._mark_success(
                protected_context,
                snapshot=changed_snapshot,
                link_id=protected_link_id,
                already_current=False,
            )
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                assert current.status == "no_rights"
                assert current.status_reason == "confirmed access loss"
                current.status = "active"
                current.status_reason = ""

            # A stop committed while editMessage* was in flight must prevent
            # the stale Telegram result from being recorded as current or from
            # releasing the held offer announcement.
            with Session.begin() as s:
                stopped_during_edit = s.get(Offer, int(new_offer.id))
                stopped_during_edit.is_open = False
                stopped_during_edit.stop_at = datetime.now(timezone.utc)
            assert not runtime._mark_success(
                protected_context,
                snapshot=changed_snapshot,
                link_id=protected_link_id,
                already_current=False,
            )
            with Session.begin() as s:
                stopped_during_edit = s.get(Offer, int(new_offer.id))
                stopped_during_edit.is_open = True
                stopped_during_edit.stop_at = None

            runtime.telegram_mutation_gate = TelegramMutationGate(0)

            # Check the bot's edit right before creating a link or editing the post.
            with Session.begin() as s:
                transition = s.scalar(select(TransitionChannel))
                transition.status = "active"
                transition.status_reason = ""
                transition.version = int(transition.version or 0) + 1
                runtime.queue_transition_job_tx(s, transition, s.get(Offer, new_offer.id))
            fake_bot.bot_can_edit = False
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                limit=1,
            ))
            assert processed == 1
            assert fake_bot.created_links == 1
            assert len(fake_bot.edits) == 1
            with Session() as s:
                latest_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.desc()).limit(1)
                )
                assert latest_job.status == "failed"
                transition = s.get(TransitionChannel, stored_transition.id)
                assert transition.status == "no_rights"
                assert not transition.auto_replace_enabled
                assert "Изменение сообщений" in transition.status_reason
                assert "no_rights" in set(s.scalars(select(TransitionAlert.kind)).all())

            stale_context = {
                "transition_id": int(stored_transition.id),
                "channel_id": int(stored_transition.channel_id),
                "message_id": int(stored_transition.message_id),
                "transition_version": int(stored_transition.version or 1),
                "worker_id": int(owner.id),
                "offer_id": int(new_offer.id),
                "offer_title": str(new_offer.title),
                "channel_title": str(stored_transition.channel_title),
            }
            with Session.begin() as s:
                rebound = s.get(TransitionChannel, int(stored_transition.id))
                rebound.message_id = 88
                rebound.snapshot_json = '{"kind":"text","text":"new binding"}'
                rebound.content_fingerprint = "new-binding-fingerprint"
                rebound.version = int(rebound.version or 0) + 1
            assert not runtime._mark_success(
                stale_context,
                snapshot={
                    "kind": "text",
                    "text": NEW_LINK,
                    "entities": [],
                    "reply_markup": None,
                },
                link_id=int(latest_job.target_link_id or 1),
                already_current=False,
            )
            with Session() as s:
                rebound = s.get(TransitionChannel, int(stored_transition.id))
                assert rebound.message_id == 88
                assert rebound.content_fingerprint == "new-binding-fingerprint"

            # Telegram has no deleted_channel_post update. A confirmed missing
            # message is terminal for this task (not eight pointless retries),
            # and keeps the transition in a state that requires a new post.
            valid_snapshot = {
                "kind": "text",
                "text": OLD_LINK,
                "entities": [],
                "reply_markup": None,
                "show_caption_above_media": False,
            }
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                current.snapshot_json = runtime.snapshot_json(valid_snapshot)
                current.content_fingerprint = snapshot_fingerprint(valid_snapshot)
                current.status = "active"
                current.status_reason = ""
                current.auto_replace_enabled = True
                current.version = int(current.version or 0) + 1
                runtime.queue_transition_job_tx(
                    s,
                    current,
                    s.get(Offer, int(new_offer.id)),
                )
            fake_bot.bot_can_edit = True
            fake_bot.missing_post = True
            runtime.telegram_mutation_gate = TelegramMutationGate(0)
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                limit=1,
            ))
            assert processed == 1
            with Session() as s:
                latest_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.desc()).limit(1)
                )
                current = s.scalar(select(TransitionChannel))
                assert latest_job.status == "failed"
                assert int(latest_job.attempts) == 1
                assert current.status == "missing"

            # A deterministic content/format rejection must fail once and
            # stay distinct from a permission error. Rechecking rights cannot
            # make the unchanged post safe, so the UI asks for a corrected or
            # different post instead of starting an eight-attempt loop.
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                current.message_id = 88
                current.snapshot_json = runtime.snapshot_json(valid_snapshot)
                current.content_fingerprint = snapshot_fingerprint(valid_snapshot)
                current.status = "active"
                current.status_reason = ""
                current.auto_replace_enabled = True
                current.version = int(current.version or 0) + 1
                runtime.queue_transition_job_tx(
                    s,
                    current,
                    s.get(Offer, int(new_offer.id)),
                )
            fake_bot.missing_post = False
            fake_bot.reject_post_content = True
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                limit=1,
            ))
            assert processed == 1
            with Session() as s:
                latest_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.desc()).limit(1)
                )
                current = s.scalar(select(TransitionChannel))
                latest_notice = s.scalar(
                    select(WorkerNotification)
                    .order_by(WorkerNotification.id.desc())
                    .limit(1)
                )
                assert latest_job.status == "failed"
                assert int(latest_job.attempts) == 1
                assert current.status == "content_error"
                assert runtime.TRANSITION_WORKER_SUPPORT_TEXT in latest_notice.text

            # Losing create-link rights in the main offer channel is not a
            # transition-channel permission failure. The persisted reason and
            # admin alert must point to the correct channel/operation.
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                current.message_id = 88
                current.snapshot_json = runtime.snapshot_json(valid_snapshot)
                current.content_fingerprint = snapshot_fingerprint(valid_snapshot)
                current.status = "active"
                current.status_reason = ""
                current.auto_replace_enabled = True
                current.version = int(current.version or 0) + 1
                existing_link = s.scalar(
                    select(WorkerOfferLink).where(
                        WorkerOfferLink.offer_id == int(new_offer.id)
                    )
                )
                if existing_link is not None:
                    s.delete(existing_link)
                s.flush()
                runtime.queue_transition_job_tx(
                    s,
                    current,
                    s.get(Offer, int(new_offer.id)),
                )
            fake_bot.missing_post = False
            fake_bot.reject_post_content = False
            fake_bot.forbid_offer_link = True
            runtime.telegram_mutation_gate = TelegramMutationGate(0)
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot,
                total_link_limit=50,
                build_link_name=lambda _name, _worker_id, _number: "Owner 1",
                revoke_orphan=revoke_orphan,
                limit=1,
            ))
            assert processed == 1
            with Session() as s:
                latest_job = s.scalar(
                    select(TransitionJob).order_by(TransitionJob.id.desc()).limit(1)
                )
                current = s.scalar(select(TransitionChannel))
                latest_alert = s.scalar(
                    select(TransitionAlert).order_by(TransitionAlert.id.desc()).limit(1)
                )
                assert latest_job.status == "failed"
                assert current.status == "error"
                assert "каналу оффера" in current.status_reason
                assert latest_alert.kind == "error"
                assert "каналу оффера" in latest_alert.text

            # Temporary transport failures remain retryable and do not mark
            # an otherwise valid transition as broken.
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                current.status = "active"
                current.status_reason = ""
                current.auto_replace_enabled = True
                current.version = int(current.version or 0) + 1
                retry_job = runtime.queue_transition_job_tx(
                    s,
                    current,
                    s.get(Offer, int(new_offer.id)),
                )
                retry_job.status = "processing"
                retry_job.attempts = 1
                s.flush()
                retry_job_id = int(retry_job.id)
                retry_context = {
                    "attempts": 1,
                    "transition_id": int(current.id),
                    "channel_id": int(current.channel_id),
                    "message_id": int(current.message_id),
                    "transition_version": int(current.version or 1),
                    "worker_id": int(owner.id),
                    "worker_name": str(owner.display_name),
                    "offer_id": int(new_offer.id),
                    "offer_title": str(new_offer.title),
                    "channel_title": str(current.channel_title),
                }
            runtime._retry_or_fail_job(
                retry_job_id,
                retry_context,
                TelegramNetworkError(
                    EditMessageText(
                        chat_id=-100822101,
                        message_id=88,
                        text=NEW_LINK,
                    ),
                    "temporary network failure",
                ),
            )
            with Session() as s:
                retry_job = s.get(TransitionJob, retry_job_id)
                current = s.scalar(select(TransitionChannel))
                assert retry_job.status == "retry"
                assert retry_job.next_attempt_at is not None
                assert current.status == "active"

            # Revoking generation 1 must not make its unique idempotency key
            # block a replacement URL for the same transition job.
            revoked_generation_url = "https://t.me/+revoked-generation-one"
            replacement_generation_url = "https://t.me/+replacement-generation-two"
            with Session.begin() as s:
                retry_job = s.get(TransitionJob, retry_job_id)
                retry_job.link_generation = 1
                retry_job.remote_invite_url = revoked_generation_url
                retry_job.remote_invite_code = "revoked-generation-one"
                retry_job.remote_invite_state = "persisted"
                s.add(WorkerOfferLink(
                    worker_id=int(owner.id),
                    offer_id=int(new_offer.id),
                    invite_link=revoked_generation_url,
                    invite_code="revoked-generation-one",
                    link_name="Owner revoked",
                    creation_request_key=f"transition-job:{retry_job_id}:g:1",
                    is_active=False,
                    revoked_at=datetime.now(timezone.utc),
                ))
            fake_bot.forbid_offer_link = False
            fake_bot.next_invite_link = replacement_generation_url
            runtime.telegram_mutation_gate = TelegramMutationGate(0)
            replacement_id, replacement_url = asyncio.run(
                runtime._ensure_target_link(
                    {
                        **retry_context,
                        "job_id": retry_job_id,
                        "offer_channel_id": int(new_offer.channel_id),
                        "link_id": None,
                        "link_url": "",
                    },
                    bot=fake_bot,
                    total_link_limit=50,
                    build_link_name=lambda *_args: "Owner replacement",
                    revoke_orphan=revoke_orphan,
                )
            )
            assert replacement_id > 0
            assert replacement_url == replacement_generation_url
            with Session() as s:
                retry_job = s.get(TransitionJob, retry_job_id)
                replacement_link = s.get(WorkerOfferLink, replacement_id)
                assert retry_job.link_generation == 2
                assert retry_job.remote_invite_state == "persisted"
                assert replacement_link.creation_request_key == (
                    f"transition-job:{retry_job_id}:g:2"
                )

            # After a hard interruption with only a durable "planned" marker,
            # the result is unknowable. Fail closed instead of creating a
            # second possibly orphaned Telegram link.
            with Session.begin() as s:
                current = s.scalar(select(TransitionChannel))
                unknown_job = TransitionJob(
                    transition_id=int(current.id),
                    worker_id=int(owner.id),
                    offer_id=int(new_offer.id),
                    job_key="regression:unknown-remote-create",
                    status="processing",
                    attempts=2,
                    remote_invite_state="planned",
                    link_generation=1,
                )
                s.add(unknown_job)
                s.flush()
                unknown_job_id = int(unknown_job.id)
            created_before_unknown = fake_bot.created_links
            try:
                asyncio.run(runtime._ensure_target_link(
                    {
                        **retry_context,
                        "job_id": unknown_job_id,
                        "offer_channel_id": int(new_offer.channel_id),
                        "link_id": None,
                        "link_url": "",
                    },
                    bot=fake_bot,
                    total_link_limit=50,
                    build_link_name=lambda *_args: "must not create",
                    revoke_orphan=revoke_orphan,
                ))
            except runtime.RemoteInviteOutcomeUnknown:
                pass
            else:
                raise AssertionError("An uncertain remote create must fail closed")
            assert fake_bot.created_links == created_before_unknown
            with Session() as s:
                assert (
                    s.get(TransitionJob, unknown_job_id).remote_invite_state
                    == "uncertain"
                )
            with Session.begin() as s:
                for old in s.scalars(select(Offer)):
                    old.is_open = False
                a = Offer(title="Выбранный", channel_id=-100822091, price_uah=300, description="", is_open=True)
                b = Offer(title="Другой", channel_id=-100822092, price_uah=500, description="", is_open=True)
                s.add_all([a, b])
                s.flush()
                choices = [WorkerOfferLink(worker_id=owner.id, offer_id=a.id, invite_link=f"https://t.me/+Selected{index}",
                                          invite_code=f"Selected{index}", link_name=f"Ссылка {index}") for index in (1, 2)]
                s.add_all(choices)
                current = s.scalar(select(TransitionChannel))
                before = {"kind": "text", "text": f"{NEW_LINK}\n{FOREIGN_LINK}", "entities": []}
                current.status, current.status_reason = "active", ""
                current.auto_replace_enabled, current.binding_pending = True, False
                current.disabled_reason = ""
                current.snapshot_json = runtime.snapshot_json(before)
                current.content_fingerprint = snapshot_fingerprint(before)
                current.current_link_id, current.current_offer_id = stored_created_link.id, new_offer.id
                current.current_source_url = NEW_LINK
                current.version += 1
                s.flush()
                transition_id, revision, picked, other_offer = current.id, current.version, choices[1].id, b.id
            runtime.recover_current_offer_jobs()
            with Session() as s:
                assert runtime.transition_choice_tx(s, owner.id).id == transition_id
            assert runtime.choose_transition_destination(owner.id, transition_id, revision, link_id=picked)
            assert not runtime.choose_transition_destination(owner.id, transition_id, revision, offer_id=other_offer)
            processed = asyncio.run(runtime.process_due_jobs(
                bot=fake_bot, total_link_limit=50, build_link_name=lambda *_args: "unused",
                revoke_orphan=revoke_orphan, deliver_worker_notification=deliver_notice, limit=1,
            ))
            assert processed == 1
            assert fake_bot.edits[-1]["text"] == f"https://t.me/+Selected2\n{FOREIGN_LINK}"
            with Session() as s:
                assert s.get(TransitionChannel, transition_id).current_link_id == picked
        finally:
            runtime.session = original_session
            runtime.link_control_enabled = original_control
            runtime.telegram_mutation_gate = original_gate
            engine.dispose()


async def _test_priority_gate() -> None:
    gate = TelegramMutationGate(0)
    started = asyncio.Event()
    release = asyncio.Event()
    order: list[str] = []

    async def first_operation():
        order.append("background-in-flight")
        started.set()
        await release.wait()

    async def named_operation(name: str):
        order.append(name)

    first = asyncio.create_task(gate.run(first_operation, priority=10))
    await started.wait()
    background = asyncio.create_task(
        gate.run(lambda: named_operation("background-next"), priority=10)
    )
    manual = asyncio.create_task(
        gate.run(lambda: named_operation("manual-next"), priority=0)
    )
    await asyncio.sleep(0)
    release.set()
    await asyncio.gather(first, background, manual)
    assert order == ["background-in-flight", "manual-next", "background-next"]

    # Cancelling the current waiter during the configured pause must release
    # the lane.  Otherwise every future link operation would hang forever.
    cancellation_gate = TelegramMutationGate(0.05)
    await cancellation_gate.run(lambda: named_operation("warmup"), priority=0)
    cancelled = asyncio.create_task(
        cancellation_gate.run(lambda: named_operation("must-not-run"), priority=10)
    )
    await asyncio.sleep(0)
    cancelled.cancel()
    try:
        await cancelled
    except asyncio.CancelledError:
        pass
    await asyncio.wait_for(
        cancellation_gate.run(lambda: named_operation("after-cancel"), priority=0),
        timeout=0.5,
    )
    assert "must-not-run" not in order
    assert order[-1] == "after-cancel"


def main() -> int:
    _test_safe_post_replacement()
    _test_rich_message_adapter()
    _test_standard_edit_adapters()
    _test_database_rules()
    _test_job_preserves_extra_links()
    asyncio.run(_test_priority_gate())
    print("OK: transition channel replacement, ownership, queue and priority checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
