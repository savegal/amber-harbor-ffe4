import json
import re


PUBLICATION_KINDS = frozenset(('publish','keyword_reply'))
TEMPLATE_REUSE_THRESHOLD = 20
LOW_QUALITY_HINT = 'Попробуй обновить тексты и добавить больше разных вариантов.'
TEMPLATE_TEXT_TIP = 'Обновляй фразы и добавляй новые варианты. Если часто повторять одни тексты, конверсия может снизиться.'


def low_publication_rate(snapshot):
    published,attempts=snapshot.get('published'),snapshot.get('attempts')
    if type(published) is int and type(attempts) is int and 0<=published and published*100<attempts:
        return published,attempts
    return None


def text_variants(comments, replies):
    return tuple(tuple(sorted({re.sub(r'\s+',' ',text.strip()) for text in group
                               if isinstance(text,str) and text.strip()})) if isinstance(group,(list,tuple)) else ()
                 for group in (comments,replies))


def template_reuse(db, uid, template, current):
    if not template or not any(current):
        return 0
    key,name=template['template_id'],template['name']
    rows=db.conn.execute('''SELECT payload_json FROM tasks WHERE user_id=? AND upstream_id IS NOT NULL
        AND kind IN ('publish','keyword_reply') AND json_valid(payload_json)
        AND (json_extract(payload_json,'$.orderTemplateId')=? OR
          (json_extract(payload_json,'$.orderTemplateId') IS NULL AND json_extract(payload_json,'$.orderTemplate')=?))
        ORDER BY COALESCE(NULLIF(execution_started_at,0),created_at) DESC,rowid DESC LIMIT ?''',
        (uid,key,name,TEMPLATE_REUSE_THRESHOLD))
    total=0
    for row in rows:
        payload=json.loads(row[0]); assets=payload.get('assets') or {}
        if not isinstance(assets,dict) or text_variants(assets.get('commentTexts'),assets.get('replyTexts'))!=current:
            break
        total+=1
    return total
