"""Seed, verify, and safely remove the full UI demonstration dataset.

Usage from the project directory::

    python scripts/demo_data.py seed
    python scripts/demo_data.py check
    python scripts/demo_data.py clear

The seeder is deterministic and transactional.  Every offer carries a
``demo_full:`` create-token marker and a manifest in ``settings`` records the
pre-existing viewer profile plus every root entity needed for exact cleanup.
The cleanup command deletes only rows connected to that manifest; unrelated
workers, offers, leads, and payments are left untouched.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

from sqlalchemy import delete, func, insert, or_, select

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from config import CFG
from db import (
    AdminDeductionApplication,
    FinancialAdjustment,
    InviteLinkAlertDelivery,
    InviteLinkRevocation,
    Lead,
    LeadAttributionEvent,
    LeadIngestEvent,
    LinkPermission,
    LinkRequest,
    Offer,
    OfferAccessAlertDelivery,
    OfferAccessWarning,
    OfferAccessWarningDelivery,
    OfferLeadNotificationDelivery,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerRateOverride,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Profile,
    Setting,
    TrafficQualityAlert,
    TrafficQualityAlertDelivery,
    UiState,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
    SYNC_DATABASE_URL,
    ensure_schema,
    session,
)
from stats_service import (
    build_admin_global_snapshot,
    build_worker_my_stats_snapshot,
    get_effective_offer_total_leads,
    get_worker_effective_pricing_by_offer,
)
from traffic_quality import (
    build_language_alert_candidate,
    get_global_language_quality,
    get_offer_language_quality,
)
from utils import get_ukraine_tz


MANIFEST_KEY = "full_demo_dataset_manifest_v1"
TOKEN_PREFIX = "demo_full:"
DATASET_VERSION = 1
DEMO_TG_BASE = 900_000_000_000
DEMO_USER_BASE = 700_000_000_000
LEAD_BATCH_SIZE = 2_500


LANGUAGE_PROFILES: dict[str, list[tuple[str | None, int]]] = {
    "standard": [("ru", 62), ("uk", 32), ("en", 3), ("pl", 1), (None, 2)],
    "bilingual": [("ru", 42), ("uk", 48), ("en", 5), ("pl", 2), (None, 3)],
    "mild": [("ru", 55), ("uk", 25), ("en", 8), ("pl", 4), ("de", 2), (None, 6)],
    "mixed": [("ru", 45), ("uk", 25), ("en", 12), ("pl", 8), ("de", 4), (None, 6)],
    "foreign_de": [("ru", 28), ("uk", 12), ("de", 35), ("en", 15), ("pl", 6), (None, 4)],
    "foreign_ar": [("ru", 25), ("uk", 12), ("ar", 38), ("en", 12), ("tr", 8), (None, 5)],
    "unknown_heavy": [("ru", 10), ("uk", 6), ("en", 3), (None, 81)],
}


WORKER_SPECS = [
    ("Артем Коваленко", "artem_flow", None, "standard", 130, "approved"),
    ("Марія Бондар", "maria_traffic", 1_950, "bilingual", 125, "approved"),
    ("Олексій Савчук", "oleksii_stream", None, "standard", 115, "approved"),
    ("Дарина Шевченко", "dasha_media", None, "mild", 108, "approved"),
    ("Максим Ткаченко", "max_click", 2_100, "standard", 103, "approved"),
    ("Ірина Мельник", "iryna_ua", None, "bilingual", 98, "approved"),
    ("Антон Гриценко", "anton_scale", None, "foreign_de", 94, "approved"),
    ("Катерина Лисенко", "katya_performance", 1_850, "standard", 90, "approved"),
    ("Владислав Коваль", "vlad_traffic", None, "mixed", 86, "approved"),
    ("Софія Романюк", "sofia_buy", None, "standard", 83, "approved"),
    ("Денис Марченко", "denis_target", None, "foreign_ar", 80, "approved"),
    ("Наталія Кравець", "natalia_growth", None, "bilingual", 77, "approved"),
    ("Богдан Петренко", "bohdan_leads", 2_250, "standard", 74, "approved"),
    ("Аліна Мороз", "alina_cpa", None, "mild", 71, "approved"),
    ("Дмитро Бойко", "dmytro_flow", None, "standard", 68, "approved"),
    ("Євгенія Поліщук", "evgenia_ads", None, "unknown_heavy", 65, "approved"),
    ("Роман Левченко", "roman_media", None, "standard", 62, "approved"),
    ("Вікторія Іваненко", "vika_mobile", 2_000, "bilingual", 59, "approved"),
    ("Сергій Дяченко", "serhii_click", None, "mild", 56, "approved"),
    ("Юлія Костенко", "yulia_stream", None, "standard", 53, "approved"),
    ("Микола Олійник", "mykola_traffic", None, "standard", 50, "approved"),
    ("Анна Соколова", "anna_target", None, "mixed", 48, "approved"),
    ("Павло Кравчук", "pavlo_scale", None, "standard", 46, "approved"),
    ("Олена Руденко", "olena_media", None, "bilingual", 44, "approved"),
    ("Михайло Кучер", "mykhailo_leads", None, "standard", 42, "approved"),
    ("Валерія Бондаренко", "valeria_cpa", 1_750, "mild", 40, "approved"),
    ("Андрій Черненко", "andrii_flow", None, "standard", 38, "approved"),
    ("Христина Литвин", "khrystyna_ads", None, "standard", 36, "approved"),
    ("Тарас Мазур", "taras_mobile", None, "mixed", 34, "approved"),
    ("Поліна Яремчук", "polina_buy", None, "standard", 32, "approved"),
    ("Назар Климчук", "nazar_stream", None, "foreign_de", 30, "approved"),
    ("Лілія Ткачук", "liliia_target", None, "standard", 28, "approved"),
    ("Георгій Мельниченко", "heorhii_traffic", None, "standard", 26, "approved"),
    ("Оксана Дорошенко", "oksana_growth", None, "bilingual", 24, "approved"),
    ("Олександр-Ярослав Вернигора", "oleksandr_long_name", None, "standard", 22, "approved"),
    ("Ілля Гордієнко", "illia_paused", None, "standard", 35, "blocked"),
    ("Тетяна Гончар", "tetiana_paused", 1_900, "bilingual", 31, "blocked"),
    ("Руслан Кириленко", "ruslan_paused", None, "mixed", 27, "blocked"),
    ("Вероніка Павленко", "veronika_new", None, "standard", 0, "pending"),
    ("Арсен Федоренко", "arsen_new", None, "standard", 0, "pending"),
    ("Кіра Зінченко", "kira_new", None, "bilingual", 0, "pending"),
    ("Степан Рибак", "stepan_new", None, "standard", 0, "pending"),
    ("Маргарита Семенюк", "margo_new", None, "standard", 0, "pending"),
    ("Вадим Орлов", "vadym_rejected", None, "mixed", 0, "rejected"),
    ("Людмила Середа", "liudmyla_rejected", None, "standard", 0, "rejected"),
    ("Ігор Бабенко", "ihor_rejected", None, "standard", 0, "rejected"),
    ("Єлизавета Ковтун", "elyzaveta_rejected", None, "mild", 0, "rejected"),
]


OFFER_SPECS = [
    {
        "key": "mobile_open", "title": "UA Mobile | Київ і область", "category": "mobile",
        "channel": -100_910_000_001, "price": 2_250, "target": 12_640,
        "start_days": 12, "stop_days": None, "participants": 20, "threshold": 10_000,
        "description": "Мобільна аудиторія 21–45 років. Гео: Київ та область. Основні джерела — Meta, TikTok і тематичні Telegram-розміщення.",
    },
    {
        "key": "fintech_open", "title": "FinTech UA — Android", "category": "fintech",
        "channel": -100_910_000_002, "price": 3_175, "target": 7_850,
        "start_days": 9, "stop_days": None, "participants": 18, "threshold": 10_000,
        "description": "Android-трафік в Україні. Не використовувати мотивовані джерела та креативи, що вводять в оману.",
    },
    {
        "key": "ecom_open", "title": "E-commerce | Жінки 25–44", "category": "ecom",
        "channel": -100_910_000_003, "price": 1_840, "target": 9_420,
        "start_days": 16, "stop_days": None, "participants": 19, "threshold": None,
        "description": "Каталог товарів для дому. Пріоритет — жіноча аудиторія 25–44, великі та середні міста України.",
    },
    {
        "key": "crypto_open", "title": "Crypto UA | Retarget", "category": "crypto",
        "channel": -100_910_000_004, "price": 4_200, "target": 4_780,
        "start_days": 7, "stop_days": None, "participants": 15, "threshold": 5_000,
        "description": "Ретаргет на україномовні та російськомовні сегменти. Посилений ручний контроль якості джерел.",
        "forced": ["denis_target"],
    },
    {
        "key": "jobs_open", "title": "Вакансії Україна — регіони", "category": "jobs",
        "channel": -100_910_000_005, "price": 1_625, "target": 13_420,
        "start_days": 20, "stop_days": None, "participants": 22, "threshold": 15_000,
        "description": "Робітничі та сервісні вакансії. Окремі зв’язки для обласних центрів і районів.",
        "forced": ["evgenia_ads"],
    },
    {
        "key": "education_open", "title": "Education UA | Осінній набір", "category": "education",
        "channel": -100_910_000_006, "price": 2_400, "target": 2_315,
        "start_days": 5, "stop_days": None, "participants": 13, "threshold": 3_000,
        "description": "Онлайн-курси з мов і цифрових професій. Аудиторія 18–39 років.",
    },
    {
        "key": "catalog_empty", "title": "Каталог локальних брендів | Новий тест", "category": "ecom",
        "channel": -100_910_000_017, "price": 1_500, "target": 0,
        "start_days": 1, "stop_days": None, "participants": 8, "threshold": None,
        "description": "",
    },
    {
        "key": "insurance_open", "title": "Insurance UA | Тест креативів", "category": "fintech",
        "channel": -100_910_000_018, "price": 2_780, "target": 1_240,
        "start_days": 4, "stop_days": None, "participants": 11, "threshold": None,
        "description": "Страхові продукти для водіїв. Тест трьох груп креативів без обіцянок гарантованої економії.",
    },
    {
        "key": "travel_open", "title": "Travel UA | Осінні напрямки", "category": "general",
        "channel": -100_910_000_019, "price": 2_050, "target": 860,
        "start_days": 3, "stop_days": None, "participants": 10, "threshold": 1_500,
        "description": "Подорожі з виїздом з України та сусідніх країн. Без обмеження за типом пристрою.",
    },
    {
        "key": "home_open", "title": "Home & Garden UA", "category": "ecom",
        "channel": -100_910_000_020, "price": 1_720, "target": 1_720,
        "start_days": 8, "stop_days": None, "participants": 12, "threshold": 1_500,
        "description": "Товари для дому й саду. Сезонні посадкові матеріали винесені в окремі зв’язки.",
    },
    {
        "key": "auto_open", "title": "Auto UA | Київ", "category": "mobile",
        "channel": -100_910_000_021, "price": 2_680, "target": 2_140,
        "start_days": 6, "stop_days": None, "participants": 12, "threshold": 2_000,
        "description": "Автотовари та сервісні послуги. Гео Київ, Буча, Ірпінь і Бориспіль.",
    },
    {
        "key": "kids_open", "title": "Kids UA | Батьки 25–40", "category": "ecom",
        "channel": -100_910_000_022, "price": 1_960, "target": 1_380,
        "start_days": 10, "stop_days": None, "participants": 12, "threshold": None,
        "description": "Дитячі товари й освітні активності. Без медичних обіцянок у рекламних матеріалах.",
    },
    {
        "key": "mobile_july", "title": "UA Mobile | Липень", "category": "mobile",
        "channel": -100_910_000_001, "price": 2_100, "target": 11_700,
        "start_days": 58, "stop_days": 31, "participants": 20, "payment": "enabled",
        "description": "Попередня хвиля мобільного офера. Дані зафіксовані після ручної зупинки.",
    },
    {
        "key": "fintech_july", "title": "FinTech UA | Липень", "category": "fintech",
        "channel": -100_910_000_002, "price": 2_950, "target": 7_860,
        "start_days": 63, "stop_days": 37, "participants": 18, "payment": "enabled",
        "description": "Липнева хвиля фінансового офера. Частина ставок скоригована після закриття.",
    },
    {
        "key": "ecom_june", "title": "E-commerce | Червень", "category": "ecom",
        "channel": -100_910_000_003, "price": 1_760, "target": 8_350,
        "start_days": 92, "stop_days": 65, "participants": 19, "payment": "enabled",
        "description": "Закритий червневий набір. Більшість активних учасників уже отримала оплату.",
    },
    {
        "key": "crypto_june", "title": "Crypto UA | Червень", "category": "crypto",
        "channel": -100_910_000_004, "price": 3_900, "target": 3_680,
        "start_days": 101, "stop_days": 74, "participants": 15, "payment": "delayed",
        "description": "Оплата вручну затримана адміністратором до завершення перевірки якості джерел.",
        "forced": ["denis_target"],
    },
    {
        "key": "jobs_may", "title": "Вакансії UA | Травень", "category": "jobs",
        "channel": -100_910_000_005, "price": 1_520, "target": 12_440,
        "start_days": 130, "stop_days": 103, "participants": 22, "payment": "enabled",
        "description": "Закрита травнева хвиля. Повністю зафіксовані заявки, мови інтерфейсу та ставки.",
    },
    {
        "key": "education_july", "title": "Education UA | Липень", "category": "education",
        "channel": -100_910_000_006, "price": 2_250, "target": 2_275,
        "start_days": 55, "stop_days": 36, "participants": 13, "payment": "enabled",
        "description": "Липневий набір на навчальні програми. Є чеки, що очікують перевірки.",
    },
    {
        "key": "beauty_spring", "title": "Beauty UA | Весна", "category": "ecom",
        "channel": -100_910_000_007, "price": 1_680, "target": 4_910,
        "start_days": 170, "stop_days": 141, "participants": 17, "payment": "blocked",
        "description": "Весняна кампанія. Подача на виплату поки заблокована, є фінансові коригування.",
    },
    {
        "key": "regional_april", "title": "Регіональний набір | Квітень", "category": "jobs",
        "channel": -100_910_000_008, "price": 1_450, "target": 2_520,
        "start_days": 205, "stop_days": 181, "participants": 15, "payment": "enabled",
        "stop_reason": "access_lost",
        "description": "Проєкт автоматично завершений після підтвердженої втрати прав бота в каналі.",
        "forced": ["illia_paused"],
    },
    {
        "key": "content_march", "title": "Контентні підписки | Березень", "category": "general",
        "channel": -100_910_000_009, "price": 1_320, "target": 1_180,
        "start_days": 238, "stop_days": 217, "participants": 12, "payment": "enabled",
        "description": "Невеликий закритий проєкт із кількома ручними відмітками оплати.",
    },
    {
        "key": "partner_lastyear", "title": "Партнерський набір | Минулого року", "category": "general",
        "channel": -100_910_000_010, "price": 1_180, "target": 3_240,
        "start_days": 355, "stop_days": 326, "participants": 16, "payment": "enabled",
        "description": "Історичний проєкт для перевірки річної та помісячної статистики.",
    },
    {
        "key": "marketplace_feb", "title": "Marketplace UA | Лютий", "category": "ecom",
        "channel": -100_910_000_011, "price": 1_540, "target": 980,
        "start_days": 196, "stop_days": 176, "participants": 10, "payment": "enabled",
        "description": "Локальний маркетплейс. Невеликий, але повністю оплачений тестовий зріз.",
    },
    {
        "key": "news_january", "title": "Новинні підписки | Січень", "category": "general",
        "channel": -100_910_000_012, "price": 1_260, "target": 760,
        "start_days": 232, "stop_days": 214, "participants": 9, "payment": "blocked",
        "description": "Невеликий архівний проєкт із заблокованою подачею на виплату.",
    },
]


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _datetime_json(value: datetime | None) -> str | None:
    return _utc(value).isoformat() if value is not None else None


def _datetime_from_json(value: object) -> datetime | None:
    compact = str(value or "").strip()
    return datetime.fromisoformat(compact) if compact else None


def _db_fingerprint() -> str:
    return hashlib.sha256(str(SYNC_DATABASE_URL).encode("utf-8")).hexdigest()[:20]


def _wallet(seed: int) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    body = "".join(alphabet[(seed * 17 + pos * 29) % len(alphabet)] for pos in range(33))
    return "T" + body


def _language_cycle(profile_name: str) -> list[str | None]:
    result: list[str | None] = []
    for code, count in LANGUAGE_PROFILES[profile_name]:
        result.extend([code] * int(count))
    if len(result) != 100:
        raise AssertionError(f"Language profile {profile_name} does not contain 100 slots")
    return result


LANGUAGE_CYCLES = {name: _language_cycle(name) for name in LANGUAGE_PROFILES}


def _language_for(profile_name: str, index: int, salt: int) -> str | None:
    cycle = LANGUAGE_CYCLES[profile_name]
    return cycle[(int(index) * 37 + int(salt) * 11) % 100]


def _load_manifest(s) -> dict | None:
    raw = s.scalar(select(Setting.value).where(Setting.key == MANIFEST_KEY))
    if raw is None:
        return None
    try:
        payload = json.loads(str(raw))
    except json.JSONDecodeError as exc:
        raise RuntimeError("Маніфест демоданих пошкоджено; автоматичне очищення зупинено.") from exc
    if int(payload.get("version", 0) or 0) != DATASET_VERSION:
        raise RuntimeError("Версія маніфесту демоданих не підтримується.")
    return payload


def _allocate_exact(total: int, weighted_workers: list[tuple[Worker, float]]) -> dict[int, int]:
    if total <= 0 or not weighted_workers:
        return {int(worker.id): 0 for worker, _weight in weighted_workers}
    base = {int(worker.id): 1 for worker, _weight in weighted_workers}
    remaining = max(int(total) - len(weighted_workers), 0)
    weight_sum = sum(max(float(weight), 0.001) for _worker, weight in weighted_workers)
    raw_parts = [remaining * max(float(weight), 0.001) / weight_sum for _worker, weight in weighted_workers]
    floors = [int(value) for value in raw_parts]
    for (worker, _weight), value in zip(weighted_workers, floors):
        base[int(worker.id)] += int(value)
    missing = int(total) - sum(base.values())
    order = sorted(
        range(len(weighted_workers)),
        key=lambda idx: (-(raw_parts[idx] - floors[idx]), int(weighted_workers[idx][0].id)),
    )
    for idx in order[:missing]:
        base[int(weighted_workers[idx][0].id)] += 1
    return base


def _lead_timestamp(
    *,
    start_at: datetime,
    end_at: datetime,
    index: int,
    count: int,
    salt: int,
) -> datetime:
    start = _utc(start_at)
    end = _utc(end_at)
    if end <= start:
        return start
    fraction = (int(index) + 0.5) / max(int(count), 1)
    base = start + (end - start) * fraction
    jitter = timedelta(seconds=((int(index) * 7_919 + int(salt) * 97) % 5_401) - 2_700)
    return min(max(base + jitter, start), end - timedelta(seconds=1))


def _select_viewer_worker(s) -> Worker:
    admin_ids = [int(value) for value in CFG.ADMIN_IDS]
    if admin_ids:
        viewer = s.scalar(select(Worker).where(Worker.tg_id.in_(admin_ids)).order_by(Worker.id.asc()))
        if viewer is not None:
            return viewer
    viewer = s.scalar(select(Worker).where(Worker.is_approved == True).order_by(Worker.id.asc()))  # noqa: E712
    if viewer is not None:
        return viewer
    if not admin_ids:
        raise RuntimeError("В ADMIN_IDS немає адміністратора, а в базі немає схваленого облікового запису для демонстраційного перегляду.")
    viewer = Worker(
        tg_id=int(admin_ids[0]),
        display_name="Адміністратор",
        is_approved=True,
        is_blocked=False,
        created_at=datetime.now(timezone.utc),
        approved_at=datetime.now(timezone.utc),
    )
    s.add(viewer)
    s.flush()
    return viewer


def _participant_score(meta: dict, offer_index: int, category: str) -> float:
    categories = ["mobile", "fintech", "ecom", "crypto", "jobs", "education", "general"]
    category_index = categories.index(category) if category in categories else len(categories) - 1
    idx = int(meta["index"])
    affinity = 0.82 + (((idx * 7 + category_index * 11 + offer_index * 3) % 11) / 20.0)
    if idx % len(categories) == category_index:
        affinity += 0.28
    return max(float(meta["volume"]) * affinity, 1.0)


def _pick_participants(
    spec: dict,
    offer_index: int,
    viewer: Worker,
    workers_by_username: dict[str, Worker],
    worker_meta: dict[int, dict],
) -> list[tuple[Worker, float]]:
    is_open = spec.get("stop_days") is None
    candidates = [
        meta for meta in worker_meta.values()
        if meta["worker"].id != viewer.id
        and meta["status"] in ({"approved"} if is_open else {"approved", "blocked"})
    ]
    ranked = sorted(
        candidates,
        key=lambda meta: (
            -_participant_score(meta, offer_index, str(spec["category"])),
            int(meta["worker"].id),
        ),
    )
    wanted = max(int(spec.get("participants", 1)), 1)
    selected: list[Worker] = [viewer]
    for username in list(spec.get("forced") or []):
        worker = workers_by_username.get(str(username))
        if worker is not None and worker.id not in {item.id for item in selected}:
            selected.append(worker)
    for meta in ranked:
        if len(selected) >= wanted:
            break
        worker = meta["worker"]
        if worker.id not in {item.id for item in selected}:
            selected.append(worker)
    return [
        (
            worker,
            82.0 if worker.id == viewer.id else _participant_score(
                worker_meta[int(worker.id)], offer_index, str(spec["category"])
            ),
        )
        for worker in selected
    ]


def _add_links_and_permissions(
    s,
    *,
    dataset_id: str,
    offer_index: int,
    offer: Offer,
    spec: dict,
    participants: list[tuple[Worker, float]],
    viewer_id: int,
    now_utc: datetime,
) -> dict[int, list[WorkerOfferLink]]:
    links_by_worker: dict[int, list[WorkerOfferLink]] = {}
    total_links = 0
    for participant_index, (worker, _weight) in enumerate(participants, start=1):
        if worker.id == viewer_id and spec["key"] == "mobile_open":
            desired = 13
        elif worker.id == viewer_id and spec["key"] == "ecom_open":
            desired = 3
        elif worker.id == viewer_id and spec.get("stop_days") is None and offer_index % 3 == 0:
            desired = 2
        elif spec.get("stop_days") is None and (participant_index + offer_index) % 4 == 0:
            desired = 2
        else:
            desired = 1
        desired = min(desired, max(1, 50 - total_links))
        rows: list[WorkerOfferLink] = []
        for link_index in range(1, desired + 1):
            suffix = f"{offer_index:02d}{participant_index:02d}{link_index:02d}"
            invite_code = f"DEMO{dataset_id[:8].upper()}{suffix}"
            label = (
                "Основний потік" if link_index == 1
                else "Stories / вертикальні креативи" if link_index == 2
                else "Резервна зв’язка" if link_index == 3
                else f"Зв’язка {link_index}"
            )
            row = WorkerOfferLink(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                invite_link=f"https://t.me/+{invite_code}",
                invite_code=invite_code,
                link_name=f"{str(worker.display_name or worker.username or 'Трафер').split()[0]} · {label}",
                creation_request_key=f"{TOKEN_PREFIX}{dataset_id}:link:{suffix}",
                is_active=True,
                last_checked_at=(now_utc + timedelta(days=365) if bool(offer.is_open) else offer.stop_at),
                last_check_error="",
                created_at=_utc(offer.start_at) + timedelta(hours=participant_index),
            )
            s.add(row)
            rows.append(row)
        total_links += len(rows)
        links_by_worker[int(worker.id)] = rows

        if len(rows) > 1 or worker.id == viewer_id:
            if worker.id == viewer_id and spec["key"] == "mobile_open":
                max_links = 13
            else:
                max_links = min(max(len(rows) + 2, 3), 50)
            s.add(LinkPermission(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                max_links=int(max_links),
                created_at=_utc(offer.start_at),
                updated_at=now_utc - timedelta(hours=offer_index),
            ))
    s.flush()
    return links_by_worker


def _seed_leads_for_offer(
    s,
    *,
    offer_index: int,
    offer: Offer,
    spec: dict,
    allocations: dict[int, int],
    participants: list[tuple[Worker, float]],
    links_by_worker: dict[int, list[WorkerOfferLink]],
    worker_meta: dict[int, dict],
    now_utc: datetime,
    next_user_id: int,
) -> int:
    batch: list[dict] = []
    end_at = _utc(offer.stop_at) if offer.stop_at else now_utc
    risk_recent_by_username = {
        ("crypto_open", "denis_target"): 160,
        ("jobs_open", "evgenia_ads"): 180,
        ("ecom_open", "anton_scale"): 130,
    }
    participant_by_id = {int(worker.id): worker for worker, _weight in participants}
    for worker_id, lead_count in allocations.items():
        worker = participant_by_id[int(worker_id)]
        meta = worker_meta[int(worker_id)]
        profile = str(meta["language"])
        links = links_by_worker[int(worker_id)]
        special_recent = int(risk_recent_by_username.get((spec["key"], str(worker.username or "")), 0))
        for lead_index in range(int(lead_count)):
            recent_index = lead_index - max(int(lead_count) - special_recent, 0)
            if special_recent and recent_index >= 0:
                created_at = now_utc - timedelta(
                    minutes=(special_recent - recent_index) * 52 / max(special_recent, 1),
                    seconds=(recent_index * 17 + offer_index) % 53,
                )
                link = links[0]
            else:
                created_at = _lead_timestamp(
                    start_at=_utc(offer.start_at),
                    end_at=end_at,
                    index=lead_index,
                    count=max(int(lead_count), 1),
                    salt=int(worker_id) + offer_index,
                )
                if len(links) == 1 or lead_index % 10 < 7:
                    link = links[0]
                else:
                    link = links[1 + ((lead_index + offer_index) % (len(links) - 1))]
            rate_cents = (
                int(worker.fixed_price_uah)
                if worker.fixed_price_uah is not None
                else int(offer.price_uah or 0)
            )
            batch.append({
                "offer_id": int(offer.id),
                "worker_id": int(worker.id),
                "user_tg_id": int(next_user_id),
                "source_channel_id": int(offer.channel_id),
                "invited_by_link": str(link.invite_link),
                "invited_by_code": str(link.invite_code),
                "language_code": _language_for(profile, lead_index, offer_index + int(meta["index"])),
                "worker_price_uah": max(rate_cents, 0),
                "created_at": created_at,
            })
            next_user_id += 1
            if len(batch) >= LEAD_BATCH_SIZE:
                s.execute(insert(Lead), batch)
                batch.clear()
    if batch:
        s.execute(insert(Lead), batch)
    return int(next_user_id)


def _seed_within_offer_attribution_events(
    s,
    *,
    offer: Offer,
    participants: list[tuple[Worker, float]],
    links_by_worker: dict[int, list[WorkerOfferLink]],
    now_utc: datetime,
) -> list[int]:
    total = int(s.scalar(select(func.count(Lead.id)).where(Lead.offer_id == int(offer.id))) or 0)
    if total <= 0:
        return []
    event_count = min(max(total // 140, 6), 95)
    rows = s.scalars(
        select(Lead)
        .where(Lead.offer_id == int(offer.id))
        .order_by(Lead.id.asc())
        .limit(event_count)
    ).all()
    participant_workers = [worker for worker, _weight in participants]
    event_ids: list[int] = []
    for index, lead in enumerate(rows):
        previous_worker_id = int(lead.worker_id)
        previous_link = str(lead.invited_by_link or "")
        new_worker = participant_workers[(index * 7 + 3) % len(participant_workers)]
        if int(new_worker.id) == previous_worker_id:
            new_worker = participant_workers[(index * 7 + 4) % len(participant_workers)]
        new_link = links_by_worker[int(new_worker.id)][0]
        occurred_at = min(_utc(lead.created_at) + timedelta(minutes=4), now_utc)
        event = LeadAttributionEvent(
            user_tg_id=int(lead.user_tg_id),
            source_channel_id=int(lead.source_channel_id or offer.channel_id),
            previous_offer_id=int(offer.id),
            previous_worker_id=previous_worker_id,
            previous_invite_link=previous_link,
            new_offer_id=int(offer.id),
            new_worker_id=int(new_worker.id),
            new_invite_link=str(new_link.invite_link),
            attribution_kind="tracked",
            occurred_at=occurred_at,
        )
        s.add(event)
        lead.worker_id = int(new_worker.id)
        lead.invited_by_link = str(new_link.invite_link)
        lead.invited_by_code = str(new_link.invite_code)
        lead.worker_price_uah = (
            int(new_worker.fixed_price_uah)
            if new_worker.fixed_price_uah is not None
            else int(offer.price_uah or 0)
        )
        s.add(lead)
        s.flush()
        event_ids.append(int(event.id))

    # A smaller incoming audit trail represents people whose previous source
    # was not managed by this bot.  The current Lead rows already carry the
    # final tracked attribution.
    incoming_rows = rows[-min(12, len(rows)):]
    for lead in incoming_rows:
        event = LeadAttributionEvent(
            user_tg_id=int(lead.user_tg_id),
            source_channel_id=int(lead.source_channel_id or offer.channel_id),
            previous_offer_id=None,
            previous_worker_id=None,
            previous_invite_link="",
            new_offer_id=int(offer.id),
            new_worker_id=int(lead.worker_id),
            new_invite_link=str(lead.invited_by_link or ""),
            attribution_kind="tracked",
            occurred_at=min(_utc(lead.created_at) + timedelta(minutes=2), now_utc),
        )
        s.add(event)
        s.flush()
        event_ids.append(int(event.id))
    return event_ids


def _move_frozen_leads_to_new_offer(
    s,
    *,
    old_offer: Offer,
    new_offer: Offer,
    count: int,
    new_participants: list[tuple[Worker, float]],
    new_links: dict[int, list[WorkerOfferLink]],
    worker_meta: dict[int, dict],
    now_utc: datetime,
) -> list[int]:
    rows = s.scalars(
        select(Lead)
        .where(Lead.offer_id == int(old_offer.id))
        .order_by(Lead.id.desc())
        .limit(max(int(count), 0))
    ).all()
    targets = [worker for worker, _weight in new_participants]
    event_ids: list[int] = []
    for index, lead in enumerate(rows):
        previous_worker_id = int(lead.worker_id)
        previous_link = str(lead.invited_by_link or "")
        new_worker = targets[(index * 5 + 2) % len(targets)]
        new_link = new_links[int(new_worker.id)][0]
        new_time = now_utc - timedelta(days=(index % 4), minutes=(index * 13) % 1_200)
        event = LeadAttributionEvent(
            user_tg_id=int(lead.user_tg_id),
            source_channel_id=int(new_offer.channel_id),
            previous_offer_id=int(old_offer.id),
            previous_worker_id=previous_worker_id,
            previous_invite_link=previous_link,
            new_offer_id=int(new_offer.id),
            new_worker_id=int(new_worker.id),
            new_invite_link=str(new_link.invite_link),
            attribution_kind="tracked",
            occurred_at=new_time,
        )
        s.add(event)
        lead.offer_id = int(new_offer.id)
        lead.worker_id = int(new_worker.id)
        lead.source_channel_id = int(new_offer.channel_id)
        lead.invited_by_link = str(new_link.invite_link)
        lead.invited_by_code = str(new_link.invite_code)
        lead.language_code = _language_for(
            str(worker_meta[int(new_worker.id)]["language"]), index, int(new_offer.id)
        )
        lead.worker_price_uah = (
            int(new_worker.fixed_price_uah)
            if new_worker.fixed_price_uah is not None
            else int(new_offer.price_uah or 0)
        )
        lead.created_at = new_time
        s.add(lead)
        s.flush()
        event_ids.append(int(event.id))
    return event_ids


def _seed_external_outgoing_events(
    s,
    *,
    offer: Offer,
    count: int,
    now_utc: datetime,
) -> list[int]:
    rows = s.scalars(
        select(Lead)
        .where(Lead.offer_id == int(offer.id))
        .order_by(Lead.id.desc())
        .limit(max(int(count), 0))
    ).all()
    event_ids: list[int] = []
    for index, lead in enumerate(rows):
        occurred_at = min(
            now_utc,
            max(_utc(lead.created_at) + timedelta(minutes=7), _utc(offer.stop_at or now_utc)),
        )
        event = LeadAttributionEvent(
            user_tg_id=int(lead.user_tg_id),
            source_channel_id=int(lead.source_channel_id or offer.channel_id),
            previous_offer_id=int(offer.id),
            previous_worker_id=int(lead.worker_id),
            previous_invite_link=str(lead.invited_by_link or ""),
            new_offer_id=None,
            new_worker_id=None,
            new_invite_link=f"https://t.me/+UNTRACKED{index:04d}",
            attribution_kind="untracked",
            occurred_at=occurred_at,
        )
        s.add(event)
        s.delete(lead)
        s.flush()
        event_ids.append(int(event.id))
    return event_ids


def _payment_created_at(offer: Offer, offset_days: int) -> datetime:
    base = _utc(offer.stop_at or offer.start_at)
    return min(base + timedelta(days=max(int(offset_days), 1)), datetime.now(timezone.utc) - timedelta(hours=2))


def _create_project_payment(
    s,
    *,
    worker: Worker,
    offer: Offer,
    status: str,
    fraction: float = 1.0,
    claim: bool = False,
    origin: str = "worker_request",
    offset_days: int = 2,
    settled_adjustment_cents: int = 0,
    admin_deduction_cents: int = 0,
) -> tuple[Payment, list[int]]:
    pricing = get_worker_effective_pricing_by_offer(
        s, int(worker.id), offer_ids=[int(offer.id)]
    ).get(int(offer.id), {})
    full_leads = int(pricing.get("leads") or 0)
    full_amount = int(pricing.get("amount_cents") or 0)
    if full_leads <= 0 or full_amount <= 0:
        raise RuntimeError(f"Немає нарахування для чека: worker={worker.id}, offer={offer.id}")
    fraction = min(max(float(fraction), 0.01), 1.0)
    if fraction < 1.0:
        item_leads = max(int(full_leads * fraction), 1)
        single_rate = pricing.get("single_rate_cents")
        if single_rate is not None:
            subtotal = item_leads * int(single_rate)
            item_price = int(single_rate)
        else:
            subtotal = max(int(full_amount * fraction), 1)
            item_price = 0
    else:
        item_leads = int(full_leads)
        subtotal = int(full_amount)
        item_price = int(pricing["single_rate_cents"]) if pricing.get("single_rate_cents") is not None else 0
    created_at = _payment_created_at(offer, offset_days)
    processed_at = created_at + timedelta(hours=5) if status in {"paid", "declined", "rejected"} else None
    payment = Payment(
        worker_id=int(worker.id),
        usdt_trc20=str(worker.payout_method or _wallet(int(worker.id))),
        amount_uah=max(int(subtotal) + int(settled_adjustment_cents) - int(admin_deduction_cents), 0),
        status=str(status),
        origin=str(origin),
        created_at=created_at,
        processed_at=processed_at,
        admin_id=(int(CFG.ADMIN_IDS[0]) if CFG.ADMIN_IDS and status != "pending" else None),
    )
    s.add(payment)
    s.flush()
    s.add(PaymentItem(
        payment_id=int(payment.id),
        offer_id=int(offer.id),
        leads_count=int(item_leads),
        price_uah=int(item_price),
        subtotal_uah=int(subtotal),
    ))
    if claim:
        s.add(PaymentProjectClaim(
            payment_id=int(payment.id),
            worker_id=int(worker.id),
            offer_id=int(offer.id),
            created_at=created_at,
        ))
    adjustment_ids: list[int] = []
    if settled_adjustment_cents:
        row = FinancialAdjustment(
            worker_id=int(worker.id),
            offer_id=int(offer.id),
            kind="accounting_correction",
            note="Уточнення суми за погодженою звіркою",
            origin_unlinked=0,
            amount_uah=int(settled_adjustment_cents),
            created_at=created_at - timedelta(hours=1),
            taken=1,
            payment_id=int(payment.id),
        )
        s.add(row)
        s.flush()
        adjustment_ids.append(int(row.id))
    if admin_deduction_cents:
        deduction = FinancialAdjustment(
            worker_id=int(worker.id),
            offer_id=None,
            kind="admin_deduction",
            note="Ручне списання після звірки дубльованого рекламного джерела",
            origin_unlinked=1,
            amount_uah=-abs(int(admin_deduction_cents)),
            created_at=created_at - timedelta(hours=2),
            taken=0,
        )
        s.add(deduction)
        s.flush()
        applied = app._apply_admin_deductions_to_payment(
            s,
            worker_id=int(worker.id),
            payment_id=int(payment.id),
            max_apply_cents=abs(int(admin_deduction_cents)),
        )
        if int(applied) != abs(int(admin_deduction_cents)):
            raise RuntimeError("Не вдалося застосувати демонстраційне списання до чека")
        adjustment_ids.append(int(deduction.id))
    s.flush()
    app._assert_payment_accounting_total(s, int(payment.id))
    return payment, adjustment_ids


def _seed_finances(
    s,
    *,
    viewer: Worker,
    offers: dict[str, Offer],
    participants_by_offer: dict[str, list[tuple[Worker, float]]],
) -> tuple[list[int], list[int]]:
    payment_ids: list[int] = []
    adjustment_ids: list[int] = []
    used_claims: set[tuple[int, int]] = set()

    def add_payment(worker: Worker, offer_key: str, status: str, **kwargs) -> None:
        offer = offers[offer_key]
        claim = bool(kwargs.pop("claim", status in {"paid", "pending"}))
        pair = (int(worker.id), int(offer.id))
        if claim and pair in used_claims:
            return
        payment, new_adjustments = _create_project_payment(
            s, worker=worker, offer=offer, status=status, claim=claim, **kwargs
        )
        payment_ids.append(int(payment.id))
        adjustment_ids.extend(new_adjustments)
        if claim:
            used_claims.add(pair)

    # The viewer account gets every important history state: fully paid,
    # partially paid, pending review, declined, and still-unpaid projects.
    add_payment(viewer, "ecom_june", "paid", origin="worker_request", offset_days=3)
    add_payment(viewer, "mobile_july", "paid", fraction=0.42, claim=False, origin="admin_manual_paid", offset_days=4)
    add_payment(viewer, "education_july", "pending", origin="worker_request", offset_days=2)
    add_payment(viewer, "regional_april", "declined", claim=False, origin="worker_request", offset_days=2)
    add_payment(viewer, "partner_lastyear", "paid", origin="admin_manual_paid", offset_days=5)

    def participant_workers(key: str) -> list[Worker]:
        return [worker for worker, _weight in participants_by_offer[key] if int(worker.id) != int(viewer.id)]

    for worker in participant_workers("ecom_june")[:8]:
        add_payment(worker, "ecom_june", "paid", origin="worker_request", offset_days=3)
    for index, worker in enumerate(participant_workers("jobs_may")[:10]):
        add_payment(
            worker,
            "jobs_may",
            "paid",
            origin="admin_manual_paid" if index % 3 == 0 else "worker_request",
            offset_days=2 + (index % 4),
            admin_deduction_cents=(15_000 if index == 0 else 0),
        )
    for worker in participant_workers("education_july")[:6]:
        add_payment(worker, "education_july", "pending", origin="worker_request", offset_days=2)
    for worker in participant_workers("regional_april")[:5]:
        add_payment(worker, "regional_april", "declined", claim=False, origin="worker_request", offset_days=2)
    for worker in participant_workers("content_march")[:4]:
        add_payment(worker, "content_march", "paid", origin="admin_manual_paid", offset_days=4)
    for worker in participant_workers("partner_lastyear")[:6]:
        add_payment(worker, "partner_lastyear", "paid", origin="worker_request", offset_days=5)
    for index, worker in enumerate(participant_workers("marketplace_feb")[:5]):
        add_payment(
            worker,
            "marketplace_feb",
            "paid",
            origin="worker_request",
            offset_days=3,
            settled_adjustment_cents=(7_500 if index == 0 else 0),
        )

    # Open accounting rows keep the team payable panel non-empty and exercise
    # both project-linked and "other" correction groups.
    open_rows = [
        (viewer, offers["beauty_spring"], 12_500, "Донарахування після фінальної звірки конверсій", 0),
        (viewer, offers["fintech_july"], -3_500, "Корекція помилково врахованого тестового переходу", 0),
        (viewer, None, 5_000, "Компенсація округлення за кількома закритими проєктами", 1),
    ]
    extra_workers = participant_workers("beauty_spring")[:4]
    if extra_workers:
        open_rows.extend([
            (extra_workers[0], offers["beauty_spring"], 18_000, "Донарахування за погодженою звіркою", 0),
            (extra_workers[1], offers["fintech_july"], -9_000, "Зняття технічного дубля", 0),
            (extra_workers[2], None, 7_500, "Перенесення залишку зі старого обліку", 1),
        ])
        pending_deduction = FinancialAdjustment(
            worker_id=int(extra_workers[3].id),
            offer_id=None,
            kind="admin_deduction",
            note="Очікує покриття наступною виплатою після ручної звірки",
            origin_unlinked=1,
            amount_uah=-25_000,
            created_at=datetime.now(timezone.utc) - timedelta(days=3),
            taken=0,
        )
        s.add(pending_deduction)
        s.flush()
        adjustment_ids.append(int(pending_deduction.id))
    for index, (worker, offer, amount, note, origin_unlinked) in enumerate(open_rows):
        row = FinancialAdjustment(
            worker_id=int(worker.id),
            offer_id=(int(offer.id) if offer is not None else None),
            kind="accounting_correction",
            note=str(note),
            origin_unlinked=int(origin_unlinked),
            amount_uah=int(amount),
            created_at=datetime.now(timezone.utc) - timedelta(days=8 - index),
            taken=0,
        )
        s.add(row)
        s.flush()
        adjustment_ids.append(int(row.id))
    return payment_ids, adjustment_ids


def _cleanup_manifest_dataset(s, manifest: dict) -> dict[str, int]:
    offer_ids = sorted({int(value) for value in manifest.get("offer_ids", [])})
    worker_ids = sorted({int(value) for value in manifest.get("demo_worker_ids", [])})
    seeded_payment_ids = {int(value) for value in manifest.get("payment_ids", [])}
    seeded_adjustment_ids = {int(value) for value in manifest.get("adjustment_ids", [])}
    viewer_worker_id = int(manifest.get("viewer_worker_id") or 0)

    for offer in s.scalars(select(Offer).where(Offer.id.in_(offer_ids))).all() if offer_ids else []:
        if not str(offer.create_token or "").startswith(TOKEN_PREFIX):
            raise RuntimeError(
                f"Офер #{offer.id} із маніфесту більше не має demo-маркера; очищення зупинено."
            )

    related_payment_ids = set(seeded_payment_ids)
    if offer_ids:
        related_payment_ids.update(int(value) for value in s.scalars(
            select(PaymentItem.payment_id).where(PaymentItem.offer_id.in_(offer_ids))
        ).all())
        related_payment_ids.update(int(value) for value in s.scalars(
            select(PaymentProjectClaim.payment_id).where(PaymentProjectClaim.offer_id.in_(offer_ids))
        ).all())
        related_payment_ids.update(int(value) for value in s.scalars(
            select(FinancialAdjustment.payment_id)
            .where(FinancialAdjustment.offer_id.in_(offer_ids))
            .where(FinancialAdjustment.payment_id.is_not(None))
        ).all())

    related_adjustment_ids = set(seeded_adjustment_ids)
    adjustment_scope = []
    if offer_ids:
        adjustment_scope.append(FinancialAdjustment.offer_id.in_(offer_ids))
    if worker_ids:
        adjustment_scope.append(FinancialAdjustment.worker_id.in_(worker_ids))
    if related_payment_ids:
        adjustment_scope.extend([
            FinancialAdjustment.payment_id.in_(related_payment_ids),
            FinancialAdjustment.source_payment_id.in_(related_payment_ids),
        ])
    if adjustment_scope:
        related_adjustment_ids.update(int(value) for value in s.scalars(
            select(FinancialAdjustment.id).where(or_(*adjustment_scope))
        ).all())

    link_ids = set()
    request_ids = set()
    channel_ids = {int(value) for value in manifest.get("channel_ids", [])}
    if offer_ids:
        link_ids.update(int(value) for value in s.scalars(
            select(WorkerOfferLink.id).where(WorkerOfferLink.offer_id.in_(offer_ids))
        ).all())
        request_ids.update(int(value) for value in s.scalars(
            select(LinkRequest.id).where(LinkRequest.offer_id.in_(offer_ids))
        ).all())
        channel_ids.update(int(value) for value in s.scalars(
            select(Offer.channel_id).where(Offer.id.in_(offer_ids))
        ).all())

    # Notification rows have no offer FK.  Delete exact seeded rows plus rows
    # generated later by UI actions whose durable category names point to a
    # demo offer, payment, link, or request.
    notification_ids = {int(value) for value in manifest.get("notification_ids", [])}
    category_conditions = []
    for offer_id in offer_ids:
        category_conditions.extend([
            WorkerNotification.category.like(f"payment_state:{offer_id}:%"),
            WorkerNotification.category == f"offer_stopped:{offer_id}",
            WorkerNotification.category == f"offer_announcement:{offer_id}",
        ])
    for payment_id in related_payment_ids:
        category_conditions.extend([
            WorkerNotification.category.like(f"payment_paid:{payment_id}%"),
            WorkerNotification.category.like(f"payment_declined:{payment_id}%"),
            WorkerNotification.category.like(f"payment_recalculated:{payment_id}:%"),
            WorkerNotification.category.like(f"payment_reverted:{payment_id}%"),
        ])
    for link_id in link_ids:
        category_conditions.append(WorkerNotification.category == f"invite_link_revoked:{link_id}")
    for request_id in request_ids:
        category_conditions.append(WorkerNotification.category == f"link_request_rejected:{request_id}")
    if notification_ids:
        s.execute(delete(WorkerNotification).where(WorkerNotification.id.in_(notification_ids)))
    if category_conditions:
        s.execute(delete(WorkerNotification).where(or_(*category_conditions)))

    if related_payment_ids:
        s.execute(delete(AdminDeductionApplication).where(
            AdminDeductionApplication.payment_id.in_(related_payment_ids)
        ))
    if related_adjustment_ids:
        s.execute(delete(AdminDeductionApplication).where(
            AdminDeductionApplication.adjustment_id.in_(related_adjustment_ids)
        ))
        s.execute(delete(FinancialAdjustment).where(FinancialAdjustment.id.in_(related_adjustment_ids)))
    if related_payment_ids:
        s.execute(delete(Payment).where(Payment.id.in_(related_payment_ids)))

    if offer_ids:
        s.execute(delete(LeadAttributionEvent).where(or_(
            LeadAttributionEvent.previous_offer_id.in_(offer_ids),
            LeadAttributionEvent.new_offer_id.in_(offer_ids),
        )))
    dataset_id = str(manifest.get("dataset_id") or "")
    if dataset_id:
        s.execute(delete(LeadIngestEvent).where(
            LeadIngestEvent.ingest_key.like(f"{TOKEN_PREFIX}{dataset_id}:%")
        ))
    if channel_ids:
        s.execute(delete(InviteLinkRevocation).where(InviteLinkRevocation.chat_id.in_(channel_ids)))
    if offer_ids:
        s.execute(delete(Offer).where(Offer.id.in_(offer_ids)))
    if worker_ids:
        demo_tg_ids = [int(value) for value in manifest.get("demo_worker_tg_ids", [])]
        if demo_tg_ids:
            s.execute(delete(Profile).where(Profile.tg_id.in_(demo_tg_ids)))
        s.execute(delete(Worker).where(Worker.id.in_(worker_ids)))

    viewer = s.get(Worker, viewer_worker_id) if viewer_worker_id > 0 else None
    viewer_before = dict(manifest.get("viewer_before") or {})
    if viewer is not None:
        viewer.payout_method = viewer_before.get("payout_method")
        if "is_approved" in viewer_before:
            viewer.is_approved = bool(viewer_before["is_approved"])
        if "is_blocked" in viewer_before:
            viewer.is_blocked = bool(viewer_before["is_blocked"])
        if "approved_at" in viewer_before:
            viewer.approved_at = _datetime_from_json(viewer_before.get("approved_at"))
        if "rejected_at" in viewer_before:
            viewer.rejected_at = _datetime_from_json(viewer_before.get("rejected_at"))
        s.add(viewer)
    profile_before = dict(manifest.get("viewer_profile_before") or {})
    viewer_tg_id = int(manifest.get("viewer_tg_id") or 0)
    if viewer_tg_id > 0:
        if bool(profile_before.get("exists")):
            profile = s.get(Profile, viewer_tg_id) or Profile(tg_id=viewer_tg_id, usdt_trc20="")
            profile.usdt_trc20 = str(profile_before.get("usdt_trc20") or "")
            s.add(profile)
        else:
            s.execute(delete(Profile).where(Profile.tg_id == viewer_tg_id))

    ui_before = dict(manifest.get("viewer_ui_state_before") or {})
    if viewer_worker_id > 0 and "viewer_ui_state_before" in manifest:
        if bool(ui_before.get("exists")):
            ui_state = s.get(UiState, viewer_worker_id) or UiState(
                worker_id=viewer_worker_id,
                chat_id=int(ui_before.get("chat_id") or viewer_tg_id),
                message_id=int(ui_before.get("message_id") or 0),
                path="[]",
            )
            ui_state.chat_id = int(ui_before.get("chat_id") or viewer_tg_id)
            ui_state.message_id = int(ui_before.get("message_id") or 0)
            ui_state.path = str(ui_before.get("path") or "[]")
            s.add(ui_state)
        else:
            s.execute(delete(UiState).where(UiState.worker_id == viewer_worker_id))

    s.execute(delete(Setting).where(Setting.key == MANIFEST_KEY))
    return {
        "offers": len(offer_ids),
        "workers": len(worker_ids),
        "payments": len(related_payment_ids),
        "adjustments": len(related_adjustment_ids),
    }


def clear_demo_dataset() -> dict[str, int]:
    ensure_schema()
    with session() as s:
        manifest = _load_manifest(s)
        if manifest is None:
            raise RuntimeError("Керований демонстраційний набір у цій базі не знайдено.")
        try:
            result = _cleanup_manifest_dataset(s, manifest)
            s.commit()
        except Exception:
            s.rollback()
            raise
    return result


def seed_demo_dataset(*, replace: bool = False) -> dict:
    ensure_schema()
    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    dataset_id = now_utc.strftime("%Y%m%d%H%M%S")
    with session() as s:
        existing = _load_manifest(s)
        if existing is not None:
            if not replace:
                raise RuntimeError(
                    "Демонстраційний набір уже встановлено. Використай `python scripts/demo_data.py clear` "
                    "або повтори seed з --replace."
                )
            _cleanup_manifest_dataset(s, existing)
            s.flush()

        try:
            viewer = _select_viewer_worker(s)
            viewer_before = {
                "payout_method": viewer.payout_method,
                "is_approved": bool(viewer.is_approved),
                "is_blocked": bool(viewer.is_blocked),
                "approved_at": _datetime_json(viewer.approved_at),
                "rejected_at": _datetime_json(viewer.rejected_at),
            }
            existing_profile = s.get(Profile, int(viewer.tg_id))
            viewer_profile_before = {
                "exists": existing_profile is not None,
                "usdt_trc20": str(existing_profile.usdt_trc20 or "") if existing_profile else "",
            }
            existing_ui_state = s.get(UiState, int(viewer.id))
            viewer_ui_state_before = {
                "exists": existing_ui_state is not None,
                "chat_id": int(existing_ui_state.chat_id) if existing_ui_state else None,
                "message_id": int(existing_ui_state.message_id) if existing_ui_state else None,
                "path": str(existing_ui_state.path or "[]") if existing_ui_state else "[]",
            }
            viewer_wallet = _wallet(777)
            viewer.payout_method = viewer_wallet
            viewer.is_approved = True
            viewer.is_blocked = False
            s.add(viewer)
            profile = existing_profile or Profile(tg_id=int(viewer.tg_id), usdt_trc20="")
            profile.usdt_trc20 = viewer_wallet
            s.add(profile)

            demo_workers: list[Worker] = []
            workers_by_username: dict[str, Worker] = {}
            worker_meta: dict[int, dict] = {}
            for index, (name, username, fixed_rate, language, volume, status) in enumerate(WORKER_SPECS, start=1):
                created_at = now_utc - timedelta(days=15 + ((index * 13) % 330), hours=index % 20)
                approved = status in {"approved", "blocked"}
                blocked = status in {"blocked", "rejected"}
                worker = Worker(
                    tg_id=DEMO_TG_BASE + index,
                    username=str(username),
                    display_name=str(name),
                    payout_method=(_wallet(index) if approved else None),
                    fixed_price_uah=(int(fixed_rate) if fixed_rate is not None else None),
                    is_blocked=blocked,
                    is_approved=approved,
                    created_at=created_at,
                    approved_at=(created_at + timedelta(hours=3) if approved else None),
                    rejected_at=(created_at + timedelta(hours=5) if blocked else None),
                    approval_notified_at=(created_at + timedelta(minutes=20) if status != "pending" else None),
                    last_started_bot_username="demo_preview_bot",
                    last_started_at=(now_utc - timedelta(days=index % 18, minutes=index * 7) if status != "rejected" else created_at),
                    broadcast_fail_count=(2 if status == "blocked" else 0),
                    last_broadcast_error_at=(now_utc - timedelta(days=2) if status == "blocked" else None),
                )
                s.add(worker)
                demo_workers.append(worker)
            s.flush()
            for index, worker in enumerate(demo_workers, start=1):
                spec = WORKER_SPECS[index - 1]
                workers_by_username[str(worker.username)] = worker
                worker_meta[int(worker.id)] = {
                    "worker": worker,
                    "index": index,
                    "language": spec[3],
                    "volume": spec[4],
                    "status": spec[5],
                }
            worker_meta[int(viewer.id)] = {
                "worker": viewer,
                "index": 0,
                "language": "standard",
                "volume": 82,
                "status": "approved",
            }

            offers: dict[str, Offer] = {}
            offer_ids: list[int] = []
            participants_by_offer: dict[str, list[tuple[Worker, float]]] = {}
            links_by_offer: dict[str, dict[int, list[WorkerOfferLink]]] = {}
            allocations_by_offer: dict[str, dict[int, int]] = {}
            for offer_index, spec in enumerate(OFFER_SPECS, start=1):
                is_open = spec.get("stop_days") is None
                start_at = now_utc - timedelta(days=int(spec["start_days"]), hours=offer_index % 7)
                stop_at = (
                    None if is_open
                    else now_utc - timedelta(days=int(spec["stop_days"]), hours=offer_index % 5)
                )
                payment_state = str(spec.get("payment") or "blocked")
                offer = Offer(
                    title=str(spec["title"]),
                    channel_id=int(spec["channel"]),
                    price_uah=int(spec["price"]),
                    description=str(spec.get("description") or ""),
                    payment_enabled=(payment_state == "enabled" and not is_open),
                    payment_delayed=(payment_state == "delayed" and not is_open),
                    payment_enabled_at=(
                        _utc(stop_at) + timedelta(days=1)
                        if stop_at is not None and payment_state == "enabled" else None
                    ),
                    start_at=start_at,
                    stop_at=stop_at,
                    is_open=is_open,
                    channel_access_checked_at=(now_utc - timedelta(minutes=8) if is_open else stop_at),
                    channel_access_last_ok_at=(now_utc - timedelta(minutes=8) if is_open else stop_at),
                    channel_access_failure_count=(2 if spec.get("stop_reason") == "access_lost" else 0),
                    channel_access_failure_reason=("invite_permission_lost" if spec.get("stop_reason") == "access_lost" else ""),
                    channel_access_loss_at=(stop_at if spec.get("stop_reason") == "access_lost" else None),
                    channel_access_alert_sent_at=(stop_at if not is_open else None),
                    stop_reason=(str(spec.get("stop_reason") or "manual") if not is_open else None),
                    create_token=f"{TOKEN_PREFIX}{dataset_id}:{offer_index:02d}",
                    lead_notification_threshold=(int(spec["threshold"]) if spec.get("threshold") else None),
                )
                s.add(offer)
                s.flush()
                offers[str(spec["key"])] = offer
                offer_ids.append(int(offer.id))

                participants = _pick_participants(
                    spec, offer_index, viewer, workers_by_username, worker_meta
                )
                participants_by_offer[str(spec["key"])] = participants
                allocations = _allocate_exact(int(spec["target"]), participants)
                allocations_by_offer[str(spec["key"])] = allocations
                links_by_offer[str(spec["key"])] = _add_links_and_permissions(
                    s,
                    dataset_id=dataset_id,
                    offer_index=offer_index,
                    offer=offer,
                    spec=spec,
                    participants=participants,
                    viewer_id=int(viewer.id),
                    now_utc=now_utc,
                )

            # Add a globally configured link allowance for several workers so
            # the administration screens contain both global and per-project
            # limit variants.
            for index, worker in enumerate(demo_workers[:8], start=1):
                s.add(LinkPermission(
                    worker_id=int(worker.id),
                    offer_id=None,
                    max_links=2 + (index % 4),
                    created_at=now_utc - timedelta(days=40 - index),
                    updated_at=now_utc - timedelta(days=index),
                ))

            next_user_id = DEMO_USER_BASE
            for offer_index, spec in enumerate(OFFER_SPECS, start=1):
                key = str(spec["key"])
                next_user_id = _seed_leads_for_offer(
                    s,
                    offer_index=offer_index,
                    offer=offers[key],
                    spec=spec,
                    allocations=allocations_by_offer[key],
                    participants=participants_by_offer[key],
                    links_by_worker=links_by_offer[key],
                    worker_meta=worker_meta,
                    now_utc=now_utc,
                    next_user_id=next_user_id,
                )
            s.flush()

            attribution_event_ids: list[int] = []
            for spec in OFFER_SPECS:
                key = str(spec["key"])
                attribution_event_ids.extend(_seed_within_offer_attribution_events(
                    s,
                    offer=offers[key],
                    participants=participants_by_offer[key],
                    links_by_worker=links_by_offer[key],
                    now_utc=now_utc,
                ))

            # Freeze every closed project with the production finalization
            # routine before simulating later cross-project reattribution.
            for spec in OFFER_SPECS:
                if spec.get("stop_days") is None:
                    continue
                offer = offers[str(spec["key"])]
                app._freeze_offer_worker_finals(s, int(offer.id))
                s.flush()
                for final in s.scalars(
                    select(OfferWorkerFinal).where(OfferWorkerFinal.offer_id == int(offer.id))
                ).all():
                    final.created_at = _utc(offer.stop_at)
                    final.snapshot_complete = True
                    final.stop_notification_queued_at = _utc(offer.stop_at) + timedelta(minutes=3)
                    s.add(final)

            cross_moves = [
                ("mobile_july", "mobile_open", 180),
                ("fintech_july", "fintech_open", 110),
                ("ecom_june", "ecom_open", 95),
                ("crypto_june", "crypto_open", 55),
                ("jobs_may", "jobs_open", 125),
                ("education_july", "education_open", 45),
            ]
            for old_key, new_key, count in cross_moves:
                attribution_event_ids.extend(_move_frozen_leads_to_new_offer(
                    s,
                    old_offer=offers[old_key],
                    new_offer=offers[new_key],
                    count=count,
                    new_participants=participants_by_offer[new_key],
                    new_links=links_by_offer[new_key],
                    worker_meta=worker_meta,
                    now_utc=now_utc,
                ))
            attribution_event_ids.extend(_seed_external_outgoing_events(
                s,
                offer=offers["beauty_spring"],
                count=32,
                now_utc=now_utc,
            ))
            attribution_event_ids.extend(_seed_external_outgoing_events(
                s,
                offer=offers["regional_april"],
                count=18,
                now_utc=now_utc,
            ))

            # Closed-offer personal rates demonstrate the explicit post-stop
            # correction that overrides historical per-lead snapshots.
            override_specs = [
                ("beauty_spring", viewer, 2_375),
                ("fintech_july", participants_by_offer["fintech_july"][1][0], 3_250),
                ("beauty_spring", participants_by_offer["beauty_spring"][2][0], 1_980),
                ("regional_april", participants_by_offer["regional_april"][1][0], 1_700),
            ]
            for offer_key, worker, rate in override_specs:
                s.add(OfferWorkerRateOverride(
                    offer_id=int(offers[offer_key].id),
                    worker_id=int(worker.id),
                    rate_uah=int(rate),
                    updated_by_admin_id=(int(CFG.ADMIN_IDS[0]) if CFG.ADMIN_IDS else None),
                    updated_at=now_utc - timedelta(days=2),
                ))
            s.flush()

            # Link-request queue: current pending rows plus processed history.
            request_rows = [
                (viewer, "mobile_open", 20, "scale", "Потрібні окремі посилання для 7 рекламних кабінетів", "pending"),
                (demo_workers[2], "fintech_open", 6, "scale", "Розділити Android-зв’язки за джерелами", "pending"),
                (demo_workers[5], "jobs_open", 8, "regions", "Окремі посилання для чотирьох областей", "pending"),
                (demo_workers[8], "ecom_open", 5, "sources", "Розділити TikTok та Meta", "pending"),
                (demo_workers[11], "education_open", 4, "scale", "Новий рекламний кабінет", "approved"),
                (demo_workers[13], "auto_open", 3, "sources", "Дві додаткові зв’язки", "rejected"),
                (demo_workers[17], "home_open", 4, "regions", "Окремі гео-групи", "approved"),
            ]
            for index, (worker, offer_key, requested, reason, note, status) in enumerate(request_rows):
                created_at = now_utc - timedelta(hours=4 + index * 7)
                s.add(LinkRequest(
                    worker_id=int(worker.id),
                    offer_id=int(offers[offer_key].id),
                    requested_total=int(requested),
                    reason=str(reason),
                    note=str(note),
                    status=str(status),
                    created_at=created_at,
                    processed_at=(created_at + timedelta(hours=2) if status != "pending" else None),
                    processed_by=(int(CFG.ADMIN_IDS[0]) if status != "pending" and CFG.ADMIN_IDS else None),
                ))

            # Milestone states include delivered, configured-but-not-reached,
            # and closed-without-reaching examples.
            admin_ids = [int(value) for value in CFG.ADMIN_IDS]
            delivered_milestones = ["mobile_open", "ecom_june", "home_open", "auto_open"]
            for key in delivered_milestones:
                offer = offers[key]
                current_total = get_effective_offer_total_leads(s, int(offer.id))
                threshold = int(offer.lead_notification_threshold or 0)
                if threshold and current_total >= threshold:
                    offer.lead_notification_reached_count = int(current_total)
                    offer.lead_notification_reached_at = now_utc - timedelta(hours=2)
                    offer.lead_notification_completed_at = now_utc - timedelta(hours=2)
                    for admin_id in admin_ids:
                        s.add(OfferLeadNotificationDelivery(
                            offer_id=int(offer.id),
                            admin_tg_id=int(admin_id),
                            sent_at=now_utc - timedelta(hours=2),
                        ))
            for spec in OFFER_SPECS:
                if spec.get("stop_days") is not None:
                    offer = offers[str(spec["key"])]
                    if offer.lead_notification_threshold and offer.lead_notification_completed_at is None:
                        offer.lead_notification_completed_at = _utc(offer.stop_at) + timedelta(minutes=5)

            access_lost_offer = offers["regional_april"]
            for admin_id in admin_ids:
                s.add(OfferAccessAlertDelivery(
                    offer_id=int(access_lost_offer.id),
                    admin_tg_id=int(admin_id),
                    sent_at=_utc(access_lost_offer.stop_at) + timedelta(minutes=3),
                ))

            payment_ids, adjustment_ids = _seed_finances(
                s,
                viewer=viewer,
                offers=offers,
                participants_by_offer=participants_by_offer,
            )
            s.flush()

            # Pre-record alert cooldown rows so the realistic recent bursts are
            # visible in analytics without causing a flood after bot restart.
            alert_count = 0
            alert_delivery_count = 0
            special_alerts = [
                ("crypto_open", "denis_target"),
                ("jobs_open", "evgenia_ads"),
                ("ecom_open", "anton_scale"),
            ]
            for offer_key, username in special_alerts:
                worker = workers_by_username[username]
                link = links_by_offer[offer_key][int(worker.id)][0]
                candidate = build_language_alert_candidate(
                    s, int(offers[offer_key].id), int(worker.id), str(link.invite_link), now_utc=now_utc
                )
                if candidate is None:
                    raise RuntimeError(f"Не сформувався очікуваний антифрод-сигнал {offer_key}/{username}")
                alert = TrafficQualityAlert(
                    offer_id=int(candidate["offer_id"]),
                    worker_id=int(candidate["worker_id"]),
                    link_fingerprint=str(candidate["link_fingerprint"]),
                    invite_link=str(candidate["invite_link"]),
                    last_signal_type=str(candidate["signal_type"]),
                    last_known_count=int(candidate["signal_denominator"]),
                    last_nonstandard_count=int(candidate["signal_count"]),
                    last_share_bp=int(candidate["share_bp"]),
                    last_sent_at=now_utc - timedelta(minutes=12),
                    created_at=now_utc - timedelta(minutes=12),
                )
                s.add(alert)
                signal_key = hashlib.sha256(
                    f"{candidate['signal_type']}|initial".encode("utf-8")
                ).hexdigest()
                for admin_id in admin_ids:
                    s.add(TrafficQualityAlertDelivery(
                        offer_id=int(candidate["offer_id"]),
                        worker_id=int(candidate["worker_id"]),
                        link_fingerprint=str(candidate["link_fingerprint"]),
                        signal_key=signal_key,
                        admin_tg_id=int(admin_id),
                        sent_at=now_utc - timedelta(minutes=12),
                    ))
                    alert_delivery_count += 1
                alert_count += 1
            s.flush()

            # Durable ingestion history mirrors successful, duplicate, and
            # exhausted deliveries without leaving runnable pending jobs.
            for index in range(36):
                offer = offers[str(OFFER_SPECS[index % len(OFFER_SPECS)]["key"])]
                status = "done" if index < 32 else "failed"
                event_at = now_utc - timedelta(minutes=15 + index * 23)
                s.add(LeadIngestEvent(
                    ingest_key=f"{TOKEN_PREFIX}{dataset_id}:ingest:{index:04d}",
                    source_channel_id=int(offer.channel_id),
                    user_tg_id=DEMO_USER_BASE - 1_000 - index,
                    invite_link="",
                    invite_code="",
                    language_code=("ru" if index % 3 else "uk"),
                    event_at=event_at,
                    status=status,
                    attempts=(1 if status == "done" else 8),
                    processed_at=(event_at + timedelta(seconds=2) if status == "done" else None),
                    last_error=("telegram_server_error: demo exhausted retry" if status == "failed" else ""),
                    created_at=event_at,
                ))

            notification_ids: list[int] = []
            for index, worker in enumerate(demo_workers[:12]):
                note = WorkerNotification(
                    worker_id=int(worker.id),
                    tg_id=int(worker.tg_id),
                    category=f"{TOKEN_PREFIX}{dataset_id}:history:{index}",
                    text="Демонстраційне системне сповіщення: стан проєкту оновлено.",
                    parse_mode="Markdown",
                    status="sent",
                    attempts=1,
                    created_at=now_utc - timedelta(days=12 - index),
                    sent_at=now_utc - timedelta(days=12 - index, seconds=-4),
                )
                s.add(note)
                s.flush()
                notification_ids.append(int(note.id))

            s.flush()
            expected_offer_totals = {
                str(offer_id): int(get_effective_offer_total_leads(s, offer_id))
                for offer_id in offer_ids
            }
            manifest = {
                "version": DATASET_VERSION,
                "dataset_id": dataset_id,
                "database_fingerprint": _db_fingerprint(),
                "created_at": now_utc.isoformat(),
                "viewer_worker_id": int(viewer.id),
                "viewer_tg_id": int(viewer.tg_id),
                "viewer_before": viewer_before,
                "viewer_profile_before": viewer_profile_before,
                "viewer_ui_state_before": viewer_ui_state_before,
                "demo_worker_ids": [int(worker.id) for worker in demo_workers],
                "demo_worker_tg_ids": [int(worker.tg_id) for worker in demo_workers],
                "offer_ids": offer_ids,
                "channel_ids": sorted({int(offer.channel_id) for offer in offers.values()}),
                "offer_keys": {key: int(offer.id) for key, offer in offers.items()},
                "payment_ids": payment_ids,
                "adjustment_ids": adjustment_ids,
                "notification_ids": notification_ids,
                "attribution_event_ids": attribution_event_ids,
                "expected_offer_totals": expected_offer_totals,
                "expected": {
                    "offers": len(offer_ids),
                    "open_offers": sum(1 for offer in offers.values() if bool(offer.is_open)),
                    "closed_offers": sum(1 for offer in offers.values() if not bool(offer.is_open)),
                    "demo_workers": len(demo_workers),
                    "payments": len(payment_ids),
                    "alerts": int(alert_count),
                    "alert_deliveries": int(alert_delivery_count),
                },
            }
            s.add(Setting(
                key=MANIFEST_KEY,
                value=json.dumps(manifest, ensure_ascii=False, separators=(",", ":")),
            ))
            s.commit()
        except Exception:
            s.rollback()
            raise
    return manifest


def check_demo_dataset() -> dict[str, int]:
    ensure_schema()
    with session() as s:
        manifest = _load_manifest(s)
        if manifest is None:
            raise RuntimeError("Керований демонстраційний набір у цій базі не знайдено.")
        offer_ids = [int(value) for value in manifest["offer_ids"]]
        demo_worker_ids = [int(value) for value in manifest["demo_worker_ids"]]
        offers = s.scalars(select(Offer).where(Offer.id.in_(offer_ids))).all()
        if len(offers) != len(offer_ids):
            raise AssertionError("Частина демонстраційних оферів відсутня")
        if any(not str(offer.create_token or "").startswith(TOKEN_PREFIX) for offer in offers):
            raise AssertionError("Демонстраційний офер утратив захисний marker")
        if int(s.scalar(select(func.count(Worker.id)).where(Worker.id.in_(demo_worker_ids))) or 0) != len(demo_worker_ids):
            raise AssertionError("Частина демонстраційних траферів відсутня")

        for offer_id_text, expected_total in dict(manifest["expected_offer_totals"]).items():
            actual = int(get_effective_offer_total_leads(s, int(offer_id_text)))
            if actual != int(expected_total):
                raise AssertionError(
                    f"Підсумок офера #{offer_id_text} змінився: {actual} != {expected_total}"
                )

        duplicate_leads = int(s.scalar(
            select(func.count()).select_from(
                select(Lead.user_tg_id, Lead.offer_id)
                .where(Lead.offer_id.in_(offer_ids))
                .group_by(Lead.user_tg_id, Lead.offer_id)
                .having(func.count(Lead.id) > 1)
                .subquery()
            )
        ) or 0)
        if duplicate_leads:
            raise AssertionError(f"Знайдено дублікати заявок user+offer: {duplicate_leads}")

        closed_offer_ids = [int(offer.id) for offer in offers if not bool(offer.is_open)]
        for offer_id in closed_offer_ids:
            raw_total = int(s.scalar(
                select(func.coalesce(func.sum(OfferWorkerFinal.raw_leads), 0))
                .where(OfferWorkerFinal.offer_id == offer_id)
            ) or 0)
            frozen_total = int(s.scalar(
                select(func.count(OfferWorkerFinalLead.id))
                .where(OfferWorkerFinalLead.offer_id == offer_id)
            ) or 0)
            if raw_total != frozen_total:
                raise AssertionError(
                    f"Фінальний знімок офера #{offer_id} неповний: {raw_total} != {frozen_total}"
                )
            incomplete = int(s.scalar(
                select(func.count(OfferWorkerFinal.id))
                .where(OfferWorkerFinal.offer_id == offer_id)
                .where(OfferWorkerFinal.snapshot_complete.is_not(True))
            ) or 0)
            if incomplete:
                raise AssertionError(f"Офер #{offer_id} має незавершений знімок")

        for payment_id in [int(value) for value in manifest.get("payment_ids", [])]:
            app._assert_payment_accounting_total(s, payment_id)

        viewer_id = int(manifest["viewer_worker_id"])
        viewer_snapshot = build_worker_my_stats_snapshot(
            s, viewer_id, datetime.now(timezone.utc), get_ukraine_tz()
        )
        if int(viewer_snapshot["total"]["lead_count"]) <= 0:
            raise AssertionError("Особиста статистика облікового запису для перегляду порожня")
        viewer_balance = int(app._calculate_worker_balance(s, viewer_id))
        if viewer_balance <= 0:
            raise AssertionError("Баланс облікового запису для перегляду не містить неоплачених сценаріїв")

        global_snapshot = build_admin_global_snapshot(
            s, exclude_worker_tg_ids=CFG.ADMIN_IDS
        )
        if int(global_snapshot["calculated_leads"]) <= 0 or int(global_snapshot["active_workers"]) < 20:
            raise AssertionError("Глобальну статистику заповнено недостатньо")
        global_quality = get_global_language_quality(s, exclude_worker_tg_ids=CFG.ADMIN_IDS)
        if int(global_quality["totals"]["nonstandard"]) <= 0:
            raise AssertionError("Глобальна статистика якості не містить нестандартних мов")
        quality_sample_rows = [
            row for row in global_quality["rows"]
            if bool(row["sample_ready"]) or bool(row["unknown_sample_ready"])
        ]
        if len(quality_sample_rows) < 3:
            raise AssertionError("Недостатньо реалістичних рядків рейтингу якості")

        quality_offer_ids = [int(manifest["offer_keys"][key]) for key in ("crypto_open", "jobs_open", "ecom_open")]
        for offer_id in quality_offer_ids:
            quality = get_offer_language_quality(s, offer_id)
            if not quality["rows"]:
                raise AssertionError(f"Статистика якості офера #{offer_id} порожня")

        overlap_events = int(s.scalar(
            select(func.count(LeadAttributionEvent.id)).where(or_(
                LeadAttributionEvent.previous_offer_id.in_(offer_ids),
                LeadAttributionEvent.new_offer_id.in_(offer_ids),
            ))
        ) or 0)
        if overlap_events < 500:
            raise AssertionError("Недостатньо подій перетину аудиторії")

        worker_status_counts = {
            "approved": int(s.scalar(
                select(func.count(Worker.id))
                .where(Worker.id.in_(demo_worker_ids))
                .where(Worker.is_approved.is_(True), Worker.is_blocked.is_(False))
            ) or 0),
            "blocked": int(s.scalar(
                select(func.count(Worker.id))
                .where(Worker.id.in_(demo_worker_ids))
                .where(Worker.is_approved.is_(True), Worker.is_blocked.is_(True))
            ) or 0),
            "rejected": int(s.scalar(
                select(func.count(Worker.id))
                .where(Worker.id.in_(demo_worker_ids))
                .where(Worker.is_approved.is_(False), Worker.is_blocked.is_(True))
            ) or 0),
            "pending": int(s.scalar(
                select(func.count(Worker.id))
                .where(Worker.id.in_(demo_worker_ids))
                .where(Worker.is_approved.is_(False), Worker.is_blocked.is_(False))
            ) or 0),
        }
        required_statuses = {"approved", "blocked", "rejected", "pending"}
        if not required_statuses.issubset(worker_status_counts):
            raise AssertionError(f"Заповнено не всі статуси траферів: {worker_status_counts}")

        ui_views_checked = 0

        def validate_ui_view(label: str, view) -> None:
            nonlocal ui_views_checked
            if not view:
                raise AssertionError(f"Демонстраційний екран не побудовано: {label}")
            text, markup = view
            if len(str(text)) > 4_096:
                raise AssertionError(f"Екран {label} перевищує ліміт Telegram: {len(str(text))}")
            for row in list(getattr(markup, "inline_keyboard", None) or []):
                for button in row:
                    callback_data = getattr(button, "callback_data", None)
                    if callback_data is not None and len(str(callback_data).encode("utf-8")) > 64:
                        raise AssertionError(f"callback_data екрана {label} перевищує 64 байти")
                    if len(str(getattr(button, "text", "") or "")) > 64:
                        raise AssertionError(f"Текст кнопки екрана {label} перевищує 64 символи")
            ui_views_checked += 1

        for offer in offers:
            validate_ui_view(
                f"картка офера #{offer.id}",
                app._build_admin_offer_detail_view(int(offer.id), page=0),
            )
            validate_ui_view(
                f"список посилань офера #{offer.id}",
                app._build_admin_offer_links_list_view(int(offer.id), page=0),
            )
            if not bool(offer.is_open):
                validate_ui_view(
                    f"ставки закритого офера #{offer.id}",
                    app._build_offer_rate_override_panel(int(offer.id), page=0),
                )
        for offer_key in ("mobile_open", "ecom_open", "beauty_spring"):
            validate_ui_view(
                f"перетини {offer_key}",
                app._build_admin_offer_overlap_view(
                    int(manifest["offer_keys"][offer_key]), page=0
                ),
            )

        now_utc = datetime.now(timezone.utc)
        validate_ui_view(
            "особиста статистика",
            (
                app._worker_my_stats_summary_text(viewer_snapshot, now_utc),
                app._worker_my_stats_keyboard("summary"),
            ),
        )
        validate_ui_view(
            "особиста статистика за днями",
            (
                app._worker_my_stats_daily_text(viewer_snapshot, now_utc),
                app._worker_my_stats_keyboard("daily"),
            ),
        )
        validate_ui_view(
            "вибір проєктів для виплати",
            app._build_payout_selection_panel(
                s, viewer_id, selected_ids=set(), page=0, back_callback="menu"
            ),
        )
        payables = app._compute_admin_team_payables_snapshot(s)
        if int(payables["total_due_cents"]) != (
            int(payables["total_normal_cents"]) + int(payables["total_delayed_cents"])
        ):
            raise AssertionError("Адміністративний підсумок виплат не збігається за звичайною та затриманою частинами")
        if len(list(payables.get("workers") or [])) < 10:
            raise AssertionError("Розділ виплат містить недостатньо демонстраційних траферів")

        return {
            "offers": len(offers),
            "open_offers": sum(1 for offer in offers if bool(offer.is_open)),
            "closed_offers": len(closed_offer_ids),
            "demo_workers": len(demo_worker_ids),
            "effective_leads": sum(int(value) for value in manifest["expected_offer_totals"].values()),
            "live_lead_rows": int(s.scalar(select(func.count(Lead.id)).where(Lead.offer_id.in_(offer_ids))) or 0),
            "frozen_lead_rows": int(s.scalar(select(func.count(OfferWorkerFinalLead.id)).where(OfferWorkerFinalLead.offer_id.in_(offer_ids))) or 0),
            "overlap_events": overlap_events,
            "payments": int(s.scalar(select(func.count(Payment.id)).where(Payment.id.in_(manifest.get("payment_ids", [])))) or 0),
            "adjustments": int(s.scalar(select(func.count(FinancialAdjustment.id)).where(FinancialAdjustment.id.in_(manifest.get("adjustment_ids", [])))) or 0),
            "quality_ranking_rows": len(global_quality["rows"]),
            "quality_rows_with_sufficient_sample": len(quality_sample_rows),
            "viewer_total_leads": int(viewer_snapshot["total"]["lead_count"]),
            "viewer_balance_cents": viewer_balance,
            "global_total_leads_excluding_admins": int(global_snapshot["calculated_leads"]),
            "team_payables_workers": len(list(payables.get("workers") or [])),
            "ui_views_checked": int(ui_views_checked),
        }


def _print_summary(title: str, payload: dict) -> None:
    print(title)
    for key, value in payload.items():
        print(f"  {key}: {value}")


def main() -> int:
    # Windows may expose a legacy single-byte console even when the project
    # and database are UTF-8. Management commands must never finish their
    # work successfully and then crash while printing the Ukrainian summary.
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8", errors="replace")

    parser = argparse.ArgumentParser(description="Керовані повні демодані для перевірки інтерфейсу бота")
    subparsers = parser.add_subparsers(dest="command", required=True)
    seed_parser = subparsers.add_parser("seed", help="створити повний пов’язаний демонстраційний набір")
    seed_parser.add_argument("--replace", action="store_true", help="спочатку адресно видалити попередній демонстраційний набір")
    subparsers.add_parser("check", help="перевірити зв’язки, статистику, фінанси та антифрод")
    subparsers.add_parser("clear", help="видалити лише керований демонстраційний набір")
    args = parser.parse_args()

    if args.command == "seed":
        manifest = seed_demo_dataset(replace=bool(args.replace))
        _print_summary("Демонстраційний набір створено:", dict(manifest["expected"]))
        return 0
    if args.command == "check":
        _print_summary("Демонстраційний набір перевірено:", check_demo_dataset())
        return 0
    if args.command == "clear":
        _print_summary("Демонстраційний набір видалено:", clear_demo_dataset())
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
