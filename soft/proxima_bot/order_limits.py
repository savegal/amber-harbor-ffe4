"""Limits set by the owner within the volumes supported by the order API."""
from dataclasses import dataclass

from .catalog import COLLECTED_TARGETS_LIMIT, FEEDWARM_LIMITS, MAX_COLLECTED_REPLY_TARGETS, MAX_REPLY_LINKS, TASK_LIMITS


@dataclass(frozen=True)
class VolumeRule:
    label: str
    maximum: int
    minimum: int = 1


VOLUME_RULES = {
    'commentsPerVideo': VolumeRule('Главных комментариев на видео', TASK_LIMITS['commentsPerVideo']),
    'repliesPerComment': VolumeRule('Ответов на один комментарий', TASK_LIMITS['repliesPerComment']),
    'repliesPerVideo': VolumeRule('Всего ответов на видео', TASK_LIMITS['repliesPerVideo']),
    'likesPerComment': VolumeRule('Лайков на главный комментарий', TASK_LIMITS['likesPerComment'], 0),
    'likesPerReply': VolumeRule('Лайков на ответ', TASK_LIMITS['likesPerReply'], 0),
    'likesPerItem': VolumeRule('Лайков на цель в отдельном заказе', TASK_LIMITS['likesPerItem']),
    'fetchCount': VolumeRule('Комментариев для сбора с видео', TASK_LIMITS['fetchCount']),
    'searchLimit': VolumeRule('Видео в результатах поиска', FEEDWARM_LIMITS['searchLimit']),
    'videos': VolumeRule('Видео в одном заказе', TASK_LIMITS['videoCount']),
    'replyLinks': VolumeRule('Ссылок на комментарии для ответов', MAX_REPLY_LINKS),
    'likeLinks': VolumeRule('Ссылок на комментарии для лайков', 300),
    'sourceTargets': VolumeRule('Комментариев из сбора для ответов', MAX_COLLECTED_REPLY_TARGETS),
    'collectedLikes': VolumeRule('Комментариев из сбора для лайков', COLLECTED_TARGETS_LIMIT),
}
LIMITS_METADATA = 'order_volume:'
LIMITS_HOLD = 'order_volume_limit'
FORM_LIMITS = '_order_volume_limits'


class OrderVolumeError(ValueError):
    pass


def volume_maximum(limits:dict,key:str)->int:
    # Drafts may carry cabinet limits saved before an API limit changed.
    maximum=VOLUME_RULES[key].maximum
    return min(limits.get(key,maximum),maximum)


def default_fetch_count(limits:dict)->int:
    return min(100,volume_maximum(limits,'fetchCount'))


def fetch_quick_rows(limits:dict)->list[list[int]]:
    maximum=volume_maximum(limits,'fetchCount')
    amounts=[n for n in (10,15,20,25,30,35,40,50,100,250,500) if n<maximum]
    amounts.append(maximum)
    return [amounts[i:i+4] for i in range(0,len(amounts),4)]


def check_order_volume(limits:dict,payload:dict)->None:
    if not limits:return
    settings=payload.get('settings') or {}
    kind=payload.get('kind')
    assets=payload.get('assets') or {}
    photos=payload.get('orderPhotos') or {}
    counts={key:settings[key] for key in (
        'commentsPerVideo','repliesPerComment','repliesPerVideo','likesPerComment','likesPerReply','likesPerItem'
    ) if key in settings}
    if kind in ('publish','keyword_reply'):
        if assets.get('commentTexts') or photos.get('comments') or (payload.get('usePhoto') and not payload.get('disableCommentPhotos')):
            counts.setdefault('commentsPerVideo',None)
            counts.setdefault('likesPerComment',0 if settings.get('likeEnabled') is False or settings.get('likeComments') is False else None)
        if (assets.get('replyTexts') or photos.get('replies') or payload.get('replyLinks') or payload.get('sourceJob')
                or (payload.get('usePhoto') and not payload.get('disableReplyPhotos'))):
            counts.setdefault('repliesPerComment',None)
            if counts['repliesPerComment']!=0:
                counts.setdefault('repliesPerVideo',None)
                if counts['repliesPerVideo']==0:counts['repliesPerVideo']=None
                counts.setdefault('likesPerReply',0 if settings.get('likeEnabled') is False or settings.get('likeReplies') is False else None)
    if kind=='commentlike':
        amounts=(payload.get('likesPerComment'),settings.get('likesPerItem'),settings.get('likesPerComment'),settings.get('likesPerReply'))
        counts['likesPerItem']=max((n for n in amounts if type(n) is int and n>0),default=None)
    if kind in ('fetch','keyword_reply','usernames'):
        amount=settings.get('fetchCount')
        counts['fetchCount']=amount if type(amount) is int and amount>0 and settings.get('collectAll') is not True else None
    if kind=='feedwarm':
        amount=(payload.get('feedWarm') or {}).get('searchLimit')
        counts['searchLimit']=amount if type(amount) is int and amount>0 else None
    for field,key in (('awemeIds','videos'),('replyLinks','replyLinks'),('likeLinks','likeLinks'),
                      ('targetIds','sourceTargets'),('commentTargets','collectedLikes')):
        if isinstance(payload.get(field),list):counts[key]=len(payload[field])
    for key,maximum in limits.items():
        if key not in counts:continue
        value=counts[key]
        if type(value) is not int or value>maximum:
            description=f'{VOLUME_RULES[key].label} · предел кабинета {maximum}.'
            if type(value) is not int:description+=' Укажи количество явно.'
            raise OrderVolumeError(description)
