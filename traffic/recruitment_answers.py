"""Experience phrases for the Russian and Ukrainian recruitment dialogue."""

from __future__ import annotations

from functools import lru_cache
import re

from group_stopwords import Matcher, normalize


LEGACY_YES = "да\nесть\nесть опыт"
LEGACY_NO = "нет\nнету\n-"
YES_KEYS = (
    "да\nесть\nага\nконечно\nтак\nє\nавжеж\nзвісно\n"
    "да есть\nтак є\nесть опыт\nопыт есть\nимею опыт\nопыт был\nопыт имеется\nнебольшой опыт\n"
    "работал с трафиком\nработала с трафиком\nє досвід\nдосвід є\nмаю досвід\nдосвід маю\nдосвід був\n"
    "невеликий досвід\nпрацював з трафіком\nпрацювала з трафіком"
)
NO_KEYS = (
    "нет\nнету\nнеа\nні\nнема\nнемає\n-\nпока нет\nещё нет\nще ні\nпоки ні\n"
    "нет опыта\nнету опыта\nопыта нет\nопыта нету\nне имею опыта\nбез опыта\nне работал с трафиком\n"
    "немає досвіду\nнема досвіду\nдосвіду немає\nдосвіду нема\nне маю досвіду\nбез досвіду"
)
_SHORT = frozenset("да есть ага конечно так є авжеж звісно нет нету неа ні нема немає".split())
_DASHES = frozenset(("-", "–", "—", "−"))
_TRAFFIC = r"(?:с трафиком|в трафике|в арбитраже|з трафіком|у трафіку|в трафіку|в арбітражі|у арбітражі)"
_WORK = r"(?:работал[а]?|работаю|працював|працювала|працюю|лил[а]?|лив|лью|ллю|запускал[а]?|запускав)"
_TRIAL = r"(?:пробовал[а]? лить|пробува(?:в|ла) лити)"
_NO_EXPERIENCE = (
    r"(?:нету? (?:никакого )?опыта|опыта (?:(?:пока(?: что)?|еще|вообще) )?(?:нету?|не было|не имею)|"
    r"никакого опыта нет|не (?:имею|имел[а]?|было) опыта|без опыта|"
    r"немає досвіду|нема досвіду|досвіду (?:ще )?немає|досвіду (?:ще )?нема|не маю досвіду|"
    r"досвіду (?:(?:ще|взагалі) )?не (?:маю|було)|не (?:мав|мала|було) досвіду|"
    r"без досвіду|жодного досвіду немає|опыт отсутствует|досвід відсутній|"
    r"(?:0|ноль) опыта|(?:0|нуль) досвіду|нулевой опыт|нульовий досвід|нет и не было|нема(?:є)? і не було)"
)
_SAFE_NO = re.compile(
    r"(?:(?:нет|нету|неа|ні|нема|немає) )?"
    rf"(?:(?:я|у меня|в мене|у мене|пока|пока что|еще|ще|поки|поки що|вообще|взагалі|"
    rf"никогда|ніколи|{_TRAFFIC}) )*"
    rf"(?:нет|нету|неа|ні|нема|немає|{_NO_EXPERIENCE}|"
    r"(?:никогда |ніколи )?не (?:работал[а]?|працюва(?:в|ла)|лил[а]?|лив)(?: трафик| трафік)?|"
    rf"(?:никогда |ніколи )?не {_TRIAL}|"
    r"(?:трафик|трафік) (?:(?:еще|ще) )?не (?:лил[а]?|лив)|"
    rf"{_TRAFFIC} (?:впервые|вперше|первый раз|перший раз))"
    rf"(?: {_TRAFFIC}| в этой сфере| у цій сфері| в цій сфері)?(?: вообще| взагалі)?"
)
_NO_ASSERTION = re.compile(rf"\b{_NO_EXPERIENCE}\b")
_BEGINNER = re.compile(
    r"(?:я )?(?:новичок|новеньк(?:ий|ая)|начинающ(?:ий|ая)|новачок|новеньк(?:ий|а)|початків(?:ець|иця)|"
    r"только начинаю|только начал[а]?|тільки починаю|щойно почав|щойно почала|впервые|вперше|0|ноль|нуль)"
)
_LIMITED = r"(?:немного|немножко|мало|чуть|чуть чуть|трохи|трішки|небагато)"
_DEGREE = r"(?:небольшой|большой|маленький|минимальный|невеликий|мінімальний|певний|небагатий)"
_HAVE = r"(?:есть|є|маю|имею|имел[а]?|был|був|мав|мала)"
_NEGATED_POSITIVE = re.compile(
    rf"\bне +(?:{_WORK}|{_TRIAL}|{_HAVE} (?:(?:{_DEGREE}|{_LIMITED}) )?(?:опыта?|досвіду?))\b"
)
_POSITIVE = re.compile(
    rf"\b(?:{_WORK}|(?:опыт|досвід) (?:(?:у меня|у мене|в мене) )?(?:уже |вже )?(?:есть|є|был|був|имеется|маю)|"
    rf"{_HAVE} (?:(?:{_DEGREE}|{_LIMITED}) )?(?:опыта?|досвіду?)|"
    rf"{_LIMITED} (?:опыта|досвіду)|(?:опыта|досвіду) {_LIMITED}|{_DEGREE} (?:опыт|досвід)|"
    rf"{_TRIAL})\b"
)
_BRIEF_EXPERIENCE = re.compile(
    rf"(?:(?:да|так|есть|є) )?{_LIMITED}(?: (?:есть|є))?(?: {_TRAFFIC})?|"
    r"(?:я )?(?:уже |вже )?(?:с опытом|з досвідом)"
)
_DURATION_UNIT = r"(?:дней|недель|месяц(?:а|ев)?|года?|лет|днів|тижн(?:і|ів)|місяц(?:ь|і|ів)|рік|рок(?:и|ів))"
_DURATION = rf"(?:полгода|пів ?року|0*[1-9][0-9]* {_DURATION_UNIT})"
_DURATION_EXPERIENCE = re.compile(
    rf"(?:(?:я )?(?:уже |вже )?(?:{_DURATION} {_TRAFFIC}|{_TRAFFIC} {_DURATION})|"
    rf"(?:опыт|досвід) (?:около |близько )?{_DURATION})"
)
_ZERO_EXPERIENCE = re.compile(
    rf"(?:(?:опыт|досвід) 0+(?: {_DURATION_UNIT})?|{_TRAFFIC} 0+ {_DURATION_UNIT}|"
    rf"0+ {_DURATION_UNIT}(?: {_TRAFFIC})?)"
)
_EXPERIENCE_TOPIC = re.compile(rf"\b(?:опыт(?:[аеу]|ом)?|досвід(?:[уі]|ом)?|{_WORK}|{_TRIAL})\b")
_UNCERTAIN = re.compile(
    r"\b(?:хз|не знаю|не уверен[а]?|не впевнен(?:ий|а)|не певн(?:ий|а)|не определил(?:ся|ась)|"
    r"почти нет|практически нет|майже нема(?:є)?|не то чтобы|не совсем|не зовсім|"
    r"еще не понял[а]?|ще не зрозумів|ще не зрозуміла)\b"
)
_GREETING = re.compile(
    r"^(?:привет(?:ствую)?|здравствуйте|здравствуй|добрый (?:день|вечер)|"
    r"привіт|вітаю|доброго (?:дня|вечора)|добрий (?:день|вечір)) "
)
_THANKS = re.compile(r" (?:спасибо|дякую)$")
_COURTESY = re.compile(
    r" (?:(?:но|але) )?(?:(?:готов[а]?|готовий) (?:учиться|вчитися|навчатися)|"
    r"хочу (?:научиться|попробовать|навчитися|навчитись|спробувати|вчитися|"
    r"(?:(?:начать|почати) )?(?:зар[ао]бат[ыи]ват[ьт]|заработать|заробляти|заробити|работать|працювати)))$"
)
_EXPERIENCE_MISSPELLING = re.compile(r"\bопит(а?)\b")
_UKRAINIAN_MISSPELLING = re.compile(r"\bдосв[iи]д(у?)\b")
_PARTS = re.compile(r"([^\n.!?;]+)([.!?;]*)")
_INLINE_QUOTE = re.compile(r'''«[^»]*»|“[^”]*”|„[^“]*“|"[^"\n]*"|(?<!\w)'[^'\n]*'(?!\w)''')
_QUESTION_TAIL = re.compile(
    r"[,–—]\s*(?:(?:а|і|и)\s+)?(?:как|когда|куда|что|где|сколько|як|коли|куди|що|де|скільки|можно|можна)\b"
)
_CUE_SEPARATOR = re.compile(r"[,:–—]")


def effective_keys(value: str, *, positive: bool) -> str:
    legacy, current = (LEGACY_YES, YES_KEYS) if positive else (LEGACY_NO, NO_KEYS)
    return current if value == legacy else value


def _words(text: str) -> str:
    # A comma or dash between words should behave like a space.
    normalized = _EXPERIENCE_MISSPELLING.sub(r"опыт\1", normalize(text).replace("ё", "е"))
    normalized = _UKRAINIAN_MISSPELLING.sub(r"досвід\1", normalized)
    normalized = re.sub(r"\b(?:нi|нє)\b", "ні", normalized)
    normalized = re.sub(r"\bда{2,}\b", "да", normalized)
    normalized = re.sub(r"\bне+т{2,}\b|\bне{2,}т+\b", "нет", normalized)
    return " ".join(re.findall(r"[\w]+(?:['’ʼ][\w]+)*", normalized))


@lru_cache(maxsize=32)
def _rules(text: str):
    keys = {_words(word) for word in text.splitlines()}
    phrases = [(word, word) for word in keys - _SHORT if word]
    return keys & _SHORT, Matcher(phrases), "-" in text.splitlines()


def _split_questions(raw: str) -> tuple[list[str], list[str]]:
    statements, questions = [], []
    for part, ending in _PARTS.findall(raw):
        if "?" in ending:
            tail = _QUESTION_TAIL.search(part)
            if tail:
                statements.append(part[:tail.start()].strip())
                part = part[tail.end():]
            questions.append(part.strip())
        else:
            statements.append(part.strip())
    return statements, questions


def experience_answer(yes_keys: str, no_keys: str, body: str) -> tuple[str | None, bool, bool]:
    """Return the branch, proof of no experience, and a reason to stop a pending approval."""
    lines = (normalize(line) for line in body.splitlines())
    raw = "\n".join(line for line in lines if line and not line.startswith(">"))
    raw, quote_count = _INLINE_QUOTE.subn(" ", raw)
    raw = raw.strip()
    if not raw or raw[0] in '«“"\'>':
        return None, False, False
    statements, questions = _split_questions(raw)
    sentence_words = [_words(part) for part in statements]
    words = " ".join(part for part in sentence_words if part)
    statement = _COURTESY.sub("", _THANKS.sub("", _GREETING.sub("", words)))
    safe_no = raw in _DASHES or bool(_SAFE_NO.fullmatch(statement) or _ZERO_EXPERIENCE.fullmatch(statement))
    # Mask direct negations of positive phrases, including “не маю досвіду”.
    positive_words = _NEGATED_POSITIVE.sub(" ", words)
    positive_proof = bool(
        _POSITIVE.search(positive_words) or _BRIEF_EXPERIENCE.fullmatch(statement)
        or _DURATION_EXPERIENCE.fullmatch(statement)
        or any(_DURATION_EXPERIENCE.fullmatch(part) for part in sentence_words)
    )
    yes_short, yes_phrases, yes_dash = _rules(effective_keys(yes_keys, positive=True))
    no_short, no_phrases, no_dash = _rules(effective_keys(no_keys, positive=False))
    cues = {_words(_CUE_SEPARATOR.split(part, maxsplit=1)[0]) for part in statements}
    cues.add(statement)
    yes = bool(
        (raw in _DASHES and yes_dash) or cues & yes_short
        or yes_phrases.match(positive_words)
        or (yes_keys in (LEGACY_YES, YES_KEYS) and positive_proof)
    )
    no = bool(
        (raw in _DASHES and no_dash) or cues & no_short
        or no_phrases.match(words)
        or (no_keys in (LEGACY_NO, NO_KEYS)
            and (safe_no or _NO_ASSERTION.search(words) or _BEGINNER.fullmatch(statement)))
    )
    # Standalone cues separated by punctuation still conflict, e.g. “нет, но да”.
    if yes or no:
        yes |= bool(no and re.search(r"\b(?:но|але)\s+(?:да|так|є|есть)\b", words))
        no |= bool(yes and re.search(r"\b(?:но|але)\s+(?:нет|ні|немає)\b", words))
    question_words = _words(" ".join(questions))
    question_about_experience = bool(
        questions and (_EXPERIENCE_TOPIC.search(question_words) or question_words in (_SHORT | _DASHES))
    )
    uncertain = any(_UNCERTAIN.fullmatch(part) or (_UNCERTAIN.search(part) and _EXPERIENCE_TOPIC.search(part))
                    for part in sentence_words)
    if question_about_experience or uncertain:
        return None, False, True
    clear_no = not quote_count and safe_no and no and not yes and not positive_proof
    review = yes or positive_proof or (not clear_no and bool(_EXPERIENCE_TOPIC.search(words)))
    choice = ("yes" if yes else "no") if yes != no else None
    return choice, clear_no, review
