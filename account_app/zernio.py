"""Zernio transport with explicit, isolated per-store migrations."""
import hashlib
import hmac
import json
import os
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import requests
from flask import jsonify, request
try:
    from . import ad_attribution, media, zernio_tiktok
    from .delivery_state import ANSWERED_SQL
except ImportError:
    import ad_attribution
    import media
    import zernio_tiktok
    from delivery_state import ANSWERED_SQL

STORE_ID = 'al-fatena'
STORE_FLAGS = {'al-fatena': 'ZERNIO_AL_FATENA_ENABLED',
               'baraah-kids': 'ZERNIO_BARAAH_KIDS_ENABLED',
               'nasmat-tifl': 'ZERNIO_NASMAT_TIFL_ENABLED'}
# One Zernio workspace holds both children's stores, so either webhook may carry the other's events.
SHARED_WORKSPACE = {'baraah-kids', 'nasmat-tifl'}
API_URL = 'https://zernio.com/api/v1'
PLATFORMS = ('facebook', 'instagram', 'tiktok')
INCOMING_DIRECTIONS = ('incoming', 'inbound')
_RECENT_WEBHOOK_ISSUES = []


def _record_webhook_issue(store_key, status_code, reason, data=None):
    data = data if isinstance(data, dict) else {}
    acct = data.get('account') if isinstance(data.get('account'), dict) else {}
    msg = data.get('message') if isinstance(data.get('message'), dict) else {}
    conv = data.get('conversation') if isinstance(data.get('conversation'), dict) else {}
    entry = {
        'at': datetime.now(timezone.utc).isoformat(),
        'store_key': str(store_key or ''),
        'status': int(status_code),
        'reason': str(reason or '')[:160],
        'event': str(data.get('event') or '')[:80],
        'account_id': str(acct.get('accountId') or acct.get('id') or '')[:64],
        'account_platform': str(acct.get('platform') or '')[:32],
        'conversation_platform': str(conv.get('platform') or '')[:32],
        'message_platform': str(msg.get('platform') or '')[:32],
        'direction': str(msg.get('direction') or '')[:32],
    }
    _RECENT_WEBHOOK_ISSUES.append(entry)
    del _RECENT_WEBHOOK_ISSUES[:-15]
    print(
        f"[ZernioWebhookIssue] store={entry['store_key']} status={entry['status']} "
        f"reason={entry['reason']} event={entry['event']} acct={entry['account_id']} "
        f"ap={entry['account_platform']} mp={entry['message_platform']} dir={entry['direction']}",
        flush=True,
    )
# Zernio officially supports send-side `replyTo` on Facebook Messenger and WhatsApp.
# Instagram ignores `replyTo` on send (returns warning ignored_field).
REPLY_TO_PLATFORMS = ('facebook', 'whatsapp')


def account_bindings():
    try:
        entries = json.loads(os.environ.get('ZERNIO_ACCOUNTS', '{}'))
        if not isinstance(entries, dict):
            return {}
        tiktok = os.environ.get('ZERNIO_TIKTOK_ACCOUNT_ID', '').strip()
        if tiktok:
            expected = {'store_id': 'baraah-kids', 'platform': 'tiktok'}
            if tiktok in entries and entries[tiktok] != expected:
                return {}  # Conflicting ownership must never send from another account.
            entries[tiktok] = expected
        for platform in ('facebook', 'instagram'):
            account = os.environ.get(f'ZERNIO_NASMAT_TIFL_{platform.upper()}_ACCOUNT_ID', '').strip()
            if account:
                expected = {'store_id': 'nasmat-tifl', 'platform': platform}
                if account in entries and entries[account] != expected:
                    print(f'[Zernio] nasmat-tifl {platform} account already belongs to another store; ignored', flush=True)
                    continue
                entries[account] = expected
        return {key: value for key, value in entries.items()
                if re.fullmatch(r'[a-fA-F0-9]{24}', key)
                and isinstance(value, dict) and value.get('store_id') in STORE_FLAGS
                and value.get('platform') in PLATFORMS
                and (value['platform'] != 'tiktok' or value['store_id'] == 'baraah-kids')}
    except (ValueError, TypeError):
        return {}


def enabled_for_store(store):
    # A broken mapping must fail closed, never silently return a migrated store to Chatwoot.
    flag = STORE_FLAGS.get(store)
    return bool(flag and os.environ.get(flag, '0') == '1')


def sender_store(sender_id):
    return str(sender_id or '').partition('::')[0] if '::' in str(sender_id or '') else ''


def configuration(store=STORE_ID):
    config = {
        'enabled': enabled_for_store(store), 'store_id': store,
        'key_present': bool(os.environ.get('ZERNIO_API_KEY', '').strip()),
        'webhook_secret_present': bool(os.environ.get('ZERNIO_WEBHOOK_SECRET', '').strip()),
        'accounts': {key: value for key, value in account_bindings().items()
                     if value['store_id'] == store},
        'webhook_url': os.environ.get('PUBLIC_URL', '').rstrip('/') + '/zernio/webhook/' + store,
    }
    config['ready'] = bool(config['enabled'] and config['key_present']
                           and config['webhook_secret_present'] and config['accounts'])
    return config


def init_db(db):
    zernio_tiktok.init_db(db)
    db.executescript('''
        CREATE TABLE IF NOT EXISTS zernio_conversations (
            sender_id TEXT PRIMARY KEY, account_id TEXT NOT NULL,
            conversation_id TEXT NOT NULL, participant_id TEXT NOT NULL,
            platform TEXT NOT NULL, store_id TEXT NOT NULL,
            UNIQUE(account_id, participant_id));
        CREATE TABLE IF NOT EXISTS zernio_ad_events (
            event_id TEXT PRIMARY KEY, sender_id TEXT NOT NULL,
            occurred_at TEXT NOT NULL, data TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS zernio_ads_sender ON zernio_ad_events(sender_id, occurred_at);
        CREATE TABLE IF NOT EXISTS zernio_message_products (
            store_id TEXT NOT NULL,
            sender_id TEXT NOT NULL,
            external_id TEXT NOT NULL,
            product_id TEXT,
            direction TEXT NOT NULL DEFAULT 'outgoing',
            text TEXT,
            image_url TEXT,
            created_at TEXT NOT NULL,
            PRIMARY KEY (store_id, sender_id, external_id));
        CREATE INDEX IF NOT EXISTS zernio_msg_prod_lookup
            ON zernio_message_products(sender_id, external_id);
        CREATE INDEX IF NOT EXISTS zernio_msg_prod_image
            ON zernio_message_products(store_id, sender_id, image_url);
    ''')


def _ensure_message_products_table(db):
    db.execute('''CREATE TABLE IF NOT EXISTS zernio_message_products (
        store_id TEXT NOT NULL,
        sender_id TEXT NOT NULL,
        external_id TEXT NOT NULL,
        product_id TEXT,
        direction TEXT NOT NULL DEFAULT 'outgoing',
        text TEXT,
        image_url TEXT,
        created_at TEXT NOT NULL,
        PRIMARY KEY (store_id, sender_id, external_id))''')


def record_message_product(db, store_id, sender_id, external_ids, *, product_id=None,
                           direction='outgoing', text='', image_url='', created_at=''):
    """Index Zernio message IDs scoped to (store_id, sender_id) for quotedMessageId lookup."""
    if not db or not store_id or not sender_id or not external_ids:
        return 0
    if isinstance(external_ids, str):
        external_ids = [external_ids]
    clean_ids = list(dict.fromkeys(
        ext.strip()[:500] for ext in external_ids
        if isinstance(ext, str) and ext.strip()
    ))
    if not clean_ids:
        return 0
    if not getattr(db, 'in_transaction', False):
        _ensure_message_products_table(db)
    pid = product_id.strip()[:120] if isinstance(product_id, str) and product_id.strip() else None
    dir_val = 'incoming' if direction == 'incoming' else 'outgoing'
    txt_val = str(text or '').strip()[:1000] or None
    img_val = str(image_url or '').strip()[:1000] or None
    stamp = created_at or datetime.now(timezone.utc).isoformat()
    for ext_id in clean_ids:
        db.execute('''INSERT INTO zernio_message_products
            (store_id, sender_id, external_id, product_id, direction, text, image_url, created_at)
            VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(store_id, sender_id, external_id) DO UPDATE SET
                product_id=COALESCE(excluded.product_id, zernio_message_products.product_id),
                text=COALESCE(excluded.text, zernio_message_products.text),
                image_url=COALESCE(excluded.image_url, zernio_message_products.image_url)''',
            (store_id, sender_id, ext_id, pid, dir_val, txt_val, img_val, stamp))
    return len(clean_ids)


def link_incoming_image_product(db, store_id, sender_id, image_url, product_id):
    """Backfill product_id on an already-recorded incoming Zernio image message.

    Never leaves an uncommitted implicit transaction open on ``db``.
    """
    if not db or not store_id or not sender_id or not image_url or not product_id:
        return 0
    params = (str(product_id).strip()[:120], store_id, sender_id, str(image_url).strip()[:1000])
    sql = '''UPDATE zernio_message_products
            SET product_id=?
            WHERE store_id=? AND sender_id=? AND image_url=? AND direction='incoming'
              AND (product_id IS NULL OR product_id='')'''
    try:
        if getattr(db, 'in_transaction', False):
            cur = db.execute(sql, params)
            return cur.rowcount
        with db:
            cur = db.execute(sql, params)
            return cur.rowcount
    except sqlite3.Error:
        return 0


def resolve_quoted_message(db, store_id, sender_id, quoted_message_id):
    """Resolve a customer's Zernio quotedMessageId strictly within the same store and sender."""
    if not db or not store_id or not sender_id or not isinstance(quoted_message_id, str):
        return None
    qid = quoted_message_id.strip()[:500]
    if not qid:
        return None
    try:
        row = db.execute('''SELECT external_id, product_id, direction, text, image_url, created_at
            FROM zernio_message_products
            WHERE store_id=? AND sender_id=? AND external_id=?
            LIMIT 1''', (store_id, sender_id, qid)).fetchone()
    except sqlite3.Error:
        return None
    if not row:
        return None
    return {
        'id': row[0],
        'product_id': row[1] or None,
        'direction': row[2] or 'outgoing',
        'text': row[3] or '',
        'image_url': row[4] or '',
        'created_at': row[5] or '',
    }


def resolve_quoted_messages(db, store_id, sender_id, candidate_ids, *, inline=None):
    """Resolve the first matching ID from a list of candidate quoted message IDs."""
    if isinstance(candidate_ids, str):
        candidate_ids = [candidate_ids]
    ids = [c.strip()[:500] for c in (candidate_ids or []) if isinstance(c, str) and c.strip()]
    for qid in ids:
        hit = resolve_quoted_message(db, store_id, sender_id, qid)
        if hit:
            if isinstance(inline, dict):
                if not hit.get('text') and isinstance(inline.get('text'), str) and inline['text'].strip():
                    hit['text'] = inline['text'].strip()[:1000]
                if not hit.get('image_url') and isinstance(inline.get('image_url'), str) and inline['image_url'].strip():
                    hit['image_url'] = inline['image_url'].strip()[:1000]
            return hit
    if isinstance(inline, dict) and (inline.get('text') or inline.get('image_url')):
        return {
            'id': ids[0] if ids else '',
            'product_id': None,
            'direction': inline.get('direction') or 'outgoing',
            'text': str(inline.get('text') or '').strip()[:1000],
            'image_url': str(inline.get('image_url') or '').strip()[:1000],
            'created_at': '',
        }
    return None


def _clean_quote_id(value):
    if isinstance(value, (str, int)) and not isinstance(value, bool):
        text = str(value).strip()
        if text:
            return text[:500]
    return ''


def extract_incoming_quote(data):
    """Extract all quoted/reply-to message IDs and inline preview from a Zernio webhook event.

    Handles Zernio's official ``metadata.quotedMessage`` (``platformMessageId`` + ``messageId``)
    at both top-level ``data.metadata`` and ``message.metadata``, plus ``quotedMessageId``,
    ``replyTo``, ``reply_to.mid`` (Meta Messenger), and ``context.id`` (WhatsApp).
    """
    if not isinstance(data, dict):
        return {'ids': [], 'primary_id': '', 'inline': None}
    message = data.get('message') if isinstance(data.get('message'), dict) else {}
    top_meta = data.get('metadata') if isinstance(data.get('metadata'), dict) else {}
    msg_meta = message.get('metadata') if isinstance(message.get('metadata'), dict) else {}

    containers = [c for c in (top_meta, msg_meta, message, data) if isinstance(c, dict) and c]
    # Also inspect nested raw/original platform payloads if Zernio attached one inside metadata.
    for meta_box in (top_meta, msg_meta):
        for raw_key in ('raw', 'rawMessage', 'raw_message', 'original', 'platformData'):
            nested = meta_box.get(raw_key)
            if isinstance(nested, dict):
                containers.append(nested)
                if isinstance(nested.get('message'), dict):
                    containers.append(nested['message'])

    ids = []
    inline = {}
    self_ids = {cid for cid in (_clean_quote_id(message.get('id')), _clean_quote_id(message.get('platformMessageId'))) if cid}

    def add_id(val):
        cid = _clean_quote_id(val)
        if cid and cid not in self_ids and cid not in ids and len(ids) < 8:
            ids.append(cid)

    def inspect_quote_dict(qobj):
        if not isinstance(qobj, dict):
            return
        for id_key in ('platformMessageId', 'platform_message_id', 'mid', 'messageId', 'message_id', 'id', 'wamid'):
            add_id(qobj.get(id_key))
        if not inline.get('text'):
            for tkey in ('text', 'message', 'body', 'caption', 'preview'):
                tv = qobj.get(tkey)
                if isinstance(tv, str) and tv.strip():
                    inline['text'] = tv.strip()[:500]
                    break
        if not inline.get('image_url'):
            for ikey in ('imageUrl', 'image_url', 'mediaUrl', 'media_url', 'thumbnailUrl'):
                iv = ad_attribution.safe_url(qobj.get(ikey))
                if iv:
                    inline['image_url'] = iv[:1000]
                    break
            if not inline.get('image_url') and isinstance(qobj.get('attachments'), list):
                for att in qobj['attachments']:
                    if isinstance(att, dict) and att.get('type') == 'image':
                        iv = ad_attribution.safe_url(att.get('url'))
                        if iv:
                            inline['image_url'] = iv[:1000]
                            break
        if not inline.get('direction'):
            dv = str(qobj.get('direction') or '').strip().lower()
            if dv in ('incoming', 'inbound'):
                inline['direction'] = 'incoming'
            elif dv in ('outgoing', 'outbound'):
                inline['direction'] = 'outgoing'

    dict_keys = ('quotedMessage', 'quoted_message', 'replyTo', 'reply_to', 'repliedMessage',
                 'replied_message', 'context', 'reply', 'referencedMessage', 'referenced_message', 'inReplyTo')
    str_keys = ('quotedMessageId', 'quoted_message_id', 'replyToMessageId', 'reply_to_message_id',
                'replyTo', 'reply_to', 'repliedMessageId', 'inReplyTo', 'in_reply_to', 'referencedMessageId')

    for box in containers:
        for dk in dict_keys:
            val = box.get(dk)
            if isinstance(val, dict):
                inspect_quote_dict(val)
        for sk in str_keys:
            val = box.get(sk)
            if not isinstance(val, dict):
                add_id(val)

    return {
        'ids': ids,
        'primary_id': ids[0] if ids else '',
        'inline': inline if (inline.get('text') or inline.get('image_url')) else None,
    }


def extract_stored_quote_info(raw_payload):
    """Extract stored quote candidate IDs, local target ID, and inline preview from messages.raw_payload."""
    if isinstance(raw_payload, str):
        try:
            meta = json.loads(raw_payload)
        except (ValueError, TypeError):
            return {'ids': [], 'primary_id': '', 'local_id': None, 'inline': None}
    elif isinstance(raw_payload, dict):
        meta = raw_payload
    else:
        return {'ids': [], 'primary_id': '', 'local_id': None, 'inline': None}
    if not isinstance(meta, dict):
        return {'ids': [], 'primary_id': '', 'local_id': None, 'inline': None}

    ids = []

    def add_id(val):
        cid = _clean_quote_id(val)
        if cid and cid not in ids and len(ids) < 8:
            ids.append(cid)

    if isinstance(meta.get('_quoted_message_ids'), list):
        for item in meta['_quoted_message_ids']:
            add_id(item)
    add_id(meta.get('_quoted_message_id'))

    entries = meta.get('entry') or []
    if isinstance(entries, list) and entries and isinstance(entries[0], dict):
        msging = entries[0].get('messaging') or []
        if isinstance(msging, list) and msging and isinstance(msging[0], dict):
            m_obj = msging[0].get('message') or {}
            if isinstance(m_obj, dict):
                if isinstance(m_obj.get('quoted_message_ids'), list):
                    for item in m_obj['quoted_message_ids']:
                        add_id(item)
                add_id(m_obj.get('quoted_message_id'))
                if isinstance(m_obj.get('reply_to'), dict):
                    add_id(m_obj['reply_to'].get('mid'))

    local_id = meta.get('_reply_to_local_id')
    if type(local_id) is not int:
        local_id = None
    inline = meta.get('_quoted_message_inline')
    if not isinstance(inline, dict) or not (inline.get('text') or inline.get('image_url')):
        inline = None
    return {
        'ids': ids,
        'primary_id': ids[0] if ids else '',
        'local_id': local_id,
        'inline': inline,
    }


def extract_platform_message_id(raw_payload):
    """Extract the native platformMessageId (preferred for Zernio replyTo) or provider_id."""
    if isinstance(raw_payload, str):
        try:
            meta = json.loads(raw_payload)
        except (ValueError, TypeError):
            return ''
    elif isinstance(raw_payload, dict):
        meta = raw_payload
    else:
        return ''
    if not isinstance(meta, dict):
        return ''
    for key in ('_platform_message_id', 'platform_message_id', 'provider_id'):
        val = meta.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()[:500]
    entries = meta.get('entry') or []
    if isinstance(entries, list) and entries and isinstance(entries[0], dict):
        msging = entries[0].get('messaging') or []
        if isinstance(msging, list) and msging and isinstance(msging[0], dict):
            msg = msging[0].get('message') or {}
            if isinstance(msg, dict):
                pmid = msg.get('platform_message_id')
                if isinstance(pmid, str) and pmid.strip():
                    return pmid.strip()[:500]
                mid = str(msg.get('mid') or '')
                if mid.startswith('zernio-'):
                    parts = mid.split('-', 2)
                    if len(parts) == 3 and parts[2].strip():
                        return parts[2].strip()[:500]
    return ''


def resolve_reply_to_platform_id(db, store_id, sender_id, message_row):
    """Return the safest replyTo identifier for a local messages row in the same store/sender."""
    if not message_row:
        return ''
    raw = message_row['raw_payload'] if 'raw_payload' in message_row.keys() else ''
    return extract_platform_message_id(raw)


def seed_kids_bindings(db, entries):
    """Link verified Meta participant IDs to existing kids conversation history."""
    if not isinstance(entries, list) or not entries or len(entries) > 500:
        raise ValueError('Provide 1 to 500 verified kids bindings')
    accounts = account_bindings()
    db.execute('SAVEPOINT kids_zernio_bindings')
    try:
        for entry in entries:
            if not isinstance(entry, dict):
                raise ValueError('Invalid binding')
            sender = entry.get('sender_id')
            account = entry.get('account_id')
            participant = entry.get('participant_id')
            conversation = entry.get('conversation_id')
            if (not isinstance(sender, str) or not re.fullmatch(r'baraah-kids::cw-\d+-\d+', sender)
                    or not isinstance(account, str) or account not in accounts
                    or accounts[account]['store_id'] != 'baraah-kids'
                    or not isinstance(participant, str) or not re.fullmatch(r'[0-9]{5,32}', participant)
                    or not isinstance(conversation, str) or not conversation.strip() or len(conversation) > 500):
                raise ValueError('Use an existing kids customer and its verified Meta identity')
            platform = accounts[account]['platform']
            customer = db.execute('SELECT store_id,platform FROM customers WHERE sender_id=?', (sender,)).fetchone()
            if not customer or customer['store_id'] != 'baraah-kids' or customer['platform'] != platform:
                raise ValueError('Customer store or platform does not match the kids account')
            old = db.execute('SELECT * FROM zernio_conversations WHERE sender_id=? OR (account_id=? AND participant_id=?)',
                             (sender, account, participant)).fetchall()
            if any(row['sender_id'] != sender or row['account_id'] != account or row['participant_id'] != participant
                   or row['store_id'] != 'baraah-kids' or row['platform'] != platform for row in old):
                raise ValueError('Meta identity is already linked to a different conversation')
            db.execute('''INSERT INTO zernio_conversations VALUES(?,?,?,?,?,?)
                ON CONFLICT(sender_id) DO UPDATE SET conversation_id=excluded.conversation_id''',
                       (sender, account, conversation.strip(), participant, platform, 'baraah-kids'))
            if 'ad_context' in entry:
                if not isinstance(entry['ad_context'], dict):
                    raise ValueError('Ad context must contain verified referral fields')
                context = ad_attribution.extract({'_ad_context': entry['ad_context']})
                if not any(context.get(key) for key in ('ad_id', 'source_id', 'ref')):
                    raise ValueError('Ad context requires an explicit source identity')
                latest = db.execute('SELECT MAX(id) FROM messages').fetchone()[0] or 0
                ad_attribution.save(db, sender, latest, {'_ad_context': context})
        db.execute('RELEASE SAVEPOINT kids_zernio_bindings')
    except (ValueError, sqlite3.IntegrityError):
        db.execute('ROLLBACK TO SAVEPOINT kids_zernio_bindings')
        db.execute('RELEASE SAVEPOINT kids_zernio_bindings')
        raise ValueError('Binding batch rejected; verify exact customer identities') from None
    return len(entries)


def event_time(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        if parsed.tzinfo is None:
            raise ValueError()
        return parsed.astimezone(timezone.utc).isoformat()
    except (ValueError, TypeError):
        raise ValueError('Invalid event timestamp')


PAGE_REPLY_DAYS = 7  # Customers ask about a sale staff closed days ago.


def external_page_replies(db, scope, cutoff):
    """Read recent page replies as context only. Never infer an order, consent or a human override."""
    token = os.environ.get('ZERNIO_API_KEY', '').strip()
    if not token or scope.channel != 'zernio' or not enabled_for_store(scope.store):
        return []
    binding = account_bindings().get(scope.account)
    if not binding or binding['store_id'] != scope.store or sender_store(scope.sender) != scope.store:
        return []
    try:
        row = db.execute('''SELECT conversation_id FROM zernio_conversations
            WHERE sender_id=? AND account_id=? AND store_id=? AND platform=?''',
            (scope.sender, scope.account, scope.store, binding['platform'])).fetchone()
        if not row or not row[0]:
            return []
        end = datetime.fromisoformat(event_time(cutoff)).timestamp()
        response = requests.get(API_URL + '/inbox/conversations/' + quote(row[0], safe='') + '/messages',
                                # The default order starts at the oldest message and hides what staff wrote last.
                                params={'accountId': scope.account, 'limit': 100, 'sortOrder': 'desc'},
                                headers={'Authorization': 'Bearer ' + token},
                                timeout=(1, 2), allow_redirects=False)
        if not 200 <= response.status_code < 300:
            return []
        body = response.json()
        items = body.get('messages', body.get('data')) if isinstance(body, dict) else None
        if not isinstance(items, list):
            return []
    except (sqlite3.Error, ValueError, TypeError, requests.RequestException):
        return []
    results = []
    for msg in items[:100]:
        if (not isinstance(msg, dict) or msg.get('direction') != 'outgoing' or msg.get('sentVia')
                or msg.get('isDeleted') or msg.get('isAutomated') or msg.get('deletedAt')
                or msg.get('conversationId', row[0]) != row[0] or msg.get('accountId', scope.account) != scope.account
                or msg.get('platform', binding['platform']) != binding['platform']):
            continue
        text = msg.get('message')
        if not isinstance(text, str) or not text.strip() or re.match(r'\s*https?://', text):
            continue
        try:
            when = datetime.fromisoformat(event_time(msg.get('createdAt'))).timestamp()
        except (ValueError, OverflowError, OSError):
            continue
        if 0 < end - when <= PAGE_REPLY_DAYS * 86400:
            results.append((when, text.strip()[:700]))
    return sorted(set(results))[-12:]


def _binding(module, data, store_key='', *, create_customer=True):
    account, conversation = data.get('account'), data.get('conversation')
    if not isinstance(account, dict) or not isinstance(conversation, dict):
        raise ValueError('Missing account or conversation')
    account_id = str(account.get('accountId') or account.get('id') or '')
    if account.get('id') and account.get('accountId') and account['id'] != account['accountId']:
        raise ValueError('Conflicting account identifiers')
    config = account_bindings().get(account_id)
    if not config or not enabled_for_store(config['store_id']):
        raise ValueError('Unmapped Zernio account')
    store = config['store_id']
    if store_key and store_key != store and not {store_key, store} <= SHARED_WORKSPACE:
        raise ValueError('Account does not belong to webhook store')
    if account.get('platform') != config['platform']:
        raise ValueError('Unexpected account platform')
    conv_id = str(
        conversation.get('id')
        or (data.get('message') or {}).get('conversationId')
        or conversation.get('platformConversationId')
        or ''
    ).strip()
    message_conversation = (data.get('message') or {}).get('conversationId')
    if message_conversation and message_conversation != conv_id:
        raise ValueError('Conflicting conversation identifiers')
    sender = (data.get('message') or {}).get('sender') or data.get('sender') or {}
    if not isinstance(sender, dict):
        raise ValueError('Invalid sender')
    participant = str(conversation.get('participantId') or sender.get('id') or '').strip()
    if sender.get('id') and conversation.get('participantId') and str(sender['id']) != participant:
        raise ValueError('Conflicting participant identifiers')
    if not conv_id or not participant or len(conv_id) > 500 or len(participant) > 250:
        raise ValueError('Missing conversation or participant identity')
    # Account and platform-scoped participant IDs, never names, identify a customer.
    identity = hashlib.sha256(participant.encode()).hexdigest()[:32]
    sender_id = f'{store}::zn-{account_id}-{identity}'
    db = module.get_db()
    if not db.execute('SELECT 1 FROM stores WHERE store_id=?', (store,)).fetchone():
        raise ValueError('Store is not configured')
    existing = db.execute('SELECT * FROM zernio_conversations WHERE account_id=? AND participant_id=?',
                          (account_id, participant)).fetchone()
    if existing:
        sender_id = existing['sender_id']
    elif not create_customer:
        existing_by_conv = db.execute(
            'SELECT * FROM zernio_conversations WHERE account_id=? AND conversation_id=?',
            (account_id, conv_id),
        ).fetchone()
        if existing_by_conv:
            return existing_by_conv['sender_id'], account_id, config['platform']
        return None, account_id, config['platform']
    if not create_customer:
        return sender_id, account_id, config['platform']
    old = db.execute('SELECT * FROM zernio_conversations WHERE sender_id=?', (sender_id,)).fetchone()
    if old and (old['account_id'] != account_id or old['participant_id'] != participant
                or old['store_id'] != store or old['platform'] != config['platform']
                or sender_store(sender_id) != store):
        raise ValueError('Conversation identity conflict')
    db.execute('''INSERT INTO zernio_conversations VALUES(?,?,?,?,?,?)
        ON CONFLICT(sender_id) DO UPDATE SET conversation_id=excluded.conversation_id''',
        (sender_id, account_id, conv_id, participant, config['platform'], store))
    module._current_store_id.set(store)
    module.get_or_create_customer(db, sender_id, 'zernio-' + account_id, config['platform'])
    name = sender.get('name') or conversation.get('participantName')
    if isinstance(name, str) and name.strip():
        db.execute('UPDATE customers SET name=? WHERE sender_id=?', (name.strip()[:250], sender_id))
    db.commit()
    return sender_id, account_id, config['platform']


def _ad_context(module, data, occurred_at):
    context = module.ad_attribution.extract(data)
    if not context:
        return {}
    try:
        context['captured_at'] = event_time(context.get('captured_at'))
    except ValueError:
        context['captured_at'] = occurred_at
    return context


def _save_ad(module, sender_id, data, occurred_at):
    context = _ad_context(module, data, occurred_at)
    if not context:
        return
    db = module.get_db()
    # Referral-only events must not create an incoming message or trigger AI.
    db.execute('INSERT OR IGNORE INTO zernio_ad_events VALUES(?,?,?,?)',
               ('zernio:' + str(data['account'].get('accountId') or data['account']['id']) + ':' + data['id'],
                sender_id, occurred_at, json.dumps(context, ensure_ascii=False)))
    latest = db.execute('SELECT MAX(id) FROM messages').fetchone()[0] or 0
    module.ad_attribution.save(db, sender_id, latest, {'_ad_context': context})
    db.commit()


def _unmapped_referral_belongs_to_image_turn(module, db, sender_id, text, captured):
    """A late attribution callback cannot erase an already verified photo.

    Bound the attribution to the photo's first completed accepted answer,
    rather than guessing a time-to-live. A referral captured after that answer
    remains a new reference; mapped ads and explicit corrections are handled
    separately by the normal product-selection path.
    """
    clean = module.sales_strategy.normalized(text)
    if re.search(r'اعلان.{0,12}(?:جديد|ثاني|اخر)|(?:جديد|ثاني|غير).{0,12}اعلان|اقصد\s+اعلان', clean):
        return False
    binding = module.get_active_product_binding(db, sender_id)
    if not binding or not ({binding.get('source'), binding.get('match_method')}
                           & {'image_recognition', 'manual_admin', 'manual', 'telegram_human', 'openrouter_catalog', 'vision_product_id'}):
        return False
    urls = {image.get('image_url') for image in module.customer_image_positions(db, sender_id)
            if image.get('product_found') and image.get('product_id') == binding.get('product_id') and image.get('image_url')}
    if not urls:
        return False

    def moment(value):
        try:
            value = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
            return value if value.tzinfo else value.replace(tzinfo=module.BAGHDAD_TZ)
        except (ValueError, TypeError):
            return None

    photo = next((row for row in db.execute('''SELECT id,created_at,image_url,media_json,raw_payload,direction,message_type
        FROM messages WHERE sender_id=? AND COALESCE(store_id,'default')=? AND direction='incoming' ORDER BY id DESC''',
        (sender_id, sender_store(sender_id))) if any(item.get('type') == 'image' and item.get('url') in urls
                                   for item in module.message_media(row))), None)
    photo_at = moment(photo['created_at']) if photo else None
    chosen_at = moment(binding.get('last_seen_at'))
    if not photo_at or not chosen_at or captured < photo_at:
        return False
    for answer in db.execute("SELECT created_at FROM messages WHERE sender_id=? AND COALESCE(store_id,'default')=? AND id>? "
                             "AND direction='outgoing' AND message_type='text' AND " + ANSWERED_SQL + ' ORDER BY id',
                             (sender_id, sender_store(sender_id), photo['id'])):
        answered_at = moment(answer['created_at'])
        if answered_at and answered_at >= chosen_at:
            return captured <= answered_at
    # No accepted answer has closed this verified image turn yet.
    return True


def product_event(module, db, event, products):
    """Use saved attribution once it is newer than the customer's product decisions."""
    sender_id = event.get('sender_id') or ''
    store = sender_store(sender_id)
    if not enabled_for_store(store):
        return event
    # Historical Chatwoot customers and other stores must never inherit this context.
    if not db.execute('SELECT 1 FROM zernio_conversations WHERE sender_id=? AND store_id=?',
                      (sender_id, store)).fetchone():
        return event
    context = module.ad_attribution.load(db, sender_id)
    if not context or not (context.get('ad_id') or context.get('ref')):
        return event
    result = dict(event, ad_id=None, ref=None)
    source = {key: context[key] for key in ('ad_id', 'ref', 'headline', 'post_id', 'captured_at') if context.get(key)}
    source['resolution'] = 'historical'
    result['_ad_source'] = source
    try:
        captured = datetime.fromisoformat(event_time(context.get('captured_at')))
    except ValueError:
        return result
    decisions = db.execute('''SELECT last_seen_at, rejected_at FROM customer_product_interests
        WHERE sender_id=? AND COALESCE(source,'')<>'auto_default_product'
        AND COALESCE(match_method,'') NOT IN ('auto_default_product','catalog_search','reply_product_context')''',
        (sender_id,)).fetchall()
    for decision in decisions:
        for value in decision:
            if not value:
                continue
            try:
                chosen = datetime.fromisoformat(value)
                if chosen.tzinfo is None:
                    chosen = chosen.replace(tzinfo=module.BAGHDAD_TZ)
                # Product decisions are stored to seconds; favour the customer's
                # choice when provider milliseconds fall in that same second.
                if chosen >= captured.replace(microsecond=0):
                    return result
            except (ValueError, TypeError):
                continue
    text = event.get('text') or ''
    named = module.first_message_named_products(text, products)
    explicit = module.customer_product_target(text, products)
    if (event.get('image_url') or event.get('attachments') or event.get('_selection_resolved')
            or module.is_product_objection(text) or module.sales_strategy.signals(text) == ['refusal']
            or explicit or len(named) == 1
            or module.sales_context.browse_request(text)
            or module.pending_product_choice(db, sender_id)):
        source['resolution'] = 'customer_choice'
        return result
    candidates = module.ad_attribution.product_candidates(products, context, store)
    if len(candidates) != 1:
        if not candidates and _unmapped_referral_belongs_to_image_turn(module, db, sender_id, text, captured):
            source['resolution'] = 'historical'
            source['image_context_preserved'] = True
            return result
        source['resolution'] = 'ambiguous' if candidates else 'unmapped'
        result['_ad_product_unresolved'] = True
        return result
    if module.select_customer_context_product(text, candidates) is None:
        source['resolution'] = 'customer_choice'
        return result
    source.update(resolution='matched', product_id=candidates[0]['product_id'])
    result.update(ad_id=context.get('ad_id'), ref=context.get('ref'))
    return result


def send(module, sender_id, messages, *, post=None, operation_key=None, reply_to=None):
    post = post or requests.post
    result = {'ok': False, 'status_code': 0, 'status': 'configuration_error', 'message': '', 'response': None}
    store = sender_store(sender_id)
    if not enabled_for_store(store):
        return dict(result, status='wrong_store', message='Zernio is disabled for this store')
    token = os.environ.get('ZERNIO_API_KEY', '').strip()
    if not token:
        return dict(result, status='missing_key', message='Configure ZERNIO_API_KEY')
    row = module.get_db().execute('SELECT * FROM zernio_conversations WHERE sender_id=?', (sender_id,)).fetchone()
    if not row:
        return dict(result, status='unmapped_conversation',
                    message='تحتاج هذه المحادثة رسالة واردة عبر Zernio قبل الإرسال؛ المحادثة القديمة محفوظة.')
    binding = account_bindings().get(row['account_id'])
    if (not binding or binding['platform'] != row['platform']
            or binding['store_id'] != store or row['store_id'] != store):
        return dict(result, status='wrong_account', message='Zernio account is not mapped to this store')
    if not messages:
        return dict(result, status='empty_messages')
    tiktok = row['platform'] == 'tiktok'
    if tiktok:
        try:
            messages = zernio_tiktok.prepare(messages)
        except ValueError as exc:
            return dict(result, status='unsupported_message', message=str(exc))
    # Per-job retries share keys; deliberate manual sends without a job remain distinct.
    batch = operation_key or module.ai_jobs.active_job.get() or uuid.uuid4().hex
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            return dict(result, status='unsupported_message')
        payload = {'accountId': row['account_id']}
        if message.get('type') == 'text' and str(message.get('text') or '').strip():
            payload['message'] = message['text']
        elif message.get('type') in {'image', 'audio'}:
            try:
                audio = message.get('type') == 'audio'
                reference = (message.get('url') or '') if audio else module.build_public_image_url(message.get('url') or '')
                parsed = urlparse(reference)
                public = urlparse(module.PUBLIC_URL or '')
                if (parsed.scheme != 'https' or not parsed.netloc or parsed.netloc != public.netloc
                        or parsed.username or parsed.password):
                    return dict(result, status='invalid_audio' if audio else 'invalid_image', message='Attachment must use this public HTTPS host')
                if audio:
                    path = Path(message.get('local_path') or '').resolve()
                    roots = [Path(module.OUTGOING_AUDIO_DIR).resolve()]
                    if not re.fullmatch(r'/outgoing_audio/[a-f0-9]{64}\.(?:webm|ogg|m4a|mp3)', parsed.path):
                        return dict(result, status='invalid_audio')
                else:
                    path = Path(module._local_image_path_from_reference(reference)).resolve()
                    roots = [Path(module.PRODUCT_IMAGE_DIR).resolve(), Path(module.UPLOADS_DIR).resolve()]
                    if not parsed.path.startswith('/product_image/'):
                        return dict(result, status='invalid_image')
                if not any(path.is_relative_to(root) for root in roots) or not path.is_file() or path.stat().st_size > 8 * 1024 * 1024:
                    return dict(result, status='invalid_audio' if audio else 'invalid_image', message='Attachment missing or exceeds 8 MB')
                if tiktok:
                    reference = zernio_tiktok.image_reference(module, path, reference)
            except (ValueError, TypeError, OSError):
                return dict(result, status='invalid_audio' if message.get('type') == 'audio' else 'invalid_image', message='Invalid attachment path')
            payload.update(attachmentUrl=reference, attachmentType='audio' if audio else 'image')
            if message.get('caption'):
                payload['message'] = message['caption']
        else:
            return dict(result, status='unsupported_message')
        item_reply_to = message.get('reply_to') if message.get('reply_to') is not None else (reply_to if index == 0 else None)
        if (isinstance(item_reply_to, str) and item_reply_to.strip()
                and row['platform'] in REPLY_TO_PLATFORMS):
            payload['replyTo'] = item_reply_to.strip()[:500]
            result['replied_to'] = payload['replyTo']
        key = hashlib.sha256(json.dumps([batch, sender_id, index, payload], sort_keys=True).encode()).hexdigest()
        if tiktok:
            reservation = zernio_tiktok.reserve(module.get_db(), sender_id, key)
            if not reservation['ok']:
                return dict(result, status=reservation['status'], message='TikTok reply unavailable; check the customer window or prior delivery.')
            if reservation['cached']:
                result['provider_id'] = reservation['provider_id']
                continue
            result.pop('provider_id', None)
        try:
            response = post(API_URL + '/inbox/conversations/' + quote(row['conversation_id'], safe='') + '/messages',
                json=payload, headers={'Authorization': 'Bearer ' + token, 'Idempotency-Key': key},
                timeout=30, allow_redirects=False)
            result['status_code'] = response.status_code
            if not 200 <= response.status_code < 300:
                if tiktok:
                    zernio_tiktok.finish(module.get_db(), key, rejected=400 <= response.status_code < 500 and response.status_code != 408)
                return dict(result, status='rejected', message=f'Zernio HTTP {response.status_code}')
            body = response.json()
            data = (body.get('data') or {}) if isinstance(body, dict) else {}
            if (not isinstance(body, dict) or body.get('success') is not True or not isinstance(data, dict)
                    or not (data.get('messageId') or data.get('messageIds')) or data.get('partialFailure')):
                if tiktok:
                    zernio_tiktok.finish(module.get_db(), key)
                return dict(result, status='unconfirmed', message='Zernio did not confirm the complete message')
            ids = data.get('messageIds')
            if data.get('messageId'):
                result['provider_id'] = str(data['messageId'])
            elif isinstance(ids, list) and len(ids) == 1 and ids[0]:
                result['provider_id'] = str(ids[0])
            if isinstance(data.get('platformMessageId'), str) and data['platformMessageId'].strip():
                result['platform_message_id'] = data['platformMessageId'].strip()
            extra_ids = [str(v).strip() for v in (data.get('id'), data.get('messageId'), data.get('platformMessageId'))
                         if isinstance(v, str) and v.strip()]
            if extra_ids:
                result['external_ids'] = list(dict.fromkeys(extra_ids))
            if tiktok:
                if not result.get('provider_id'):
                    zernio_tiktok.finish(module.get_db(), key)
                    return dict(result, status='unconfirmed')
                zernio_tiktok.finish(module.get_db(), key, provider_id=result['provider_id'])
        except (requests.RequestException, ValueError, OSError):
            if tiktok:
                zernio_tiktok.finish(module.get_db(), key)
            return dict(result, status='transport_error', message='Zernio delivery could not be confirmed')
    return dict(result, ok=True, status='success')


def _is_recent_bot_text(db, sender_id, text):
    queries = (
        ("""SELECT 1 FROM (SELECT text, raw_payload FROM messages WHERE sender_id=? AND direction='outgoing'
             ORDER BY id DESC LIMIT 10) WHERE TRIM(text)=?
             AND COALESCE(json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{}' END,
                          '$.sender_type'),'ai')<>'staff' LIMIT 1""", (sender_id, text)),
        ("""SELECT 1 FROM (SELECT payload FROM sales_v2_outbox WHERE instr(scope,?)>0 ORDER BY id DESC LIMIT 10)
             WHERE TRIM(json_extract(payload,'$.text'))=? LIMIT 1""", (sender_id, text)),
    )
    for query, params in queries:
        try:
            if db.execute(query, params).fetchone():
                return True
        except sqlite3.Error:
            continue
    return False


def _record_zernio_staff_echo(module, db, store_id, sender_id, account_id, message, occurred_at):
    """Persist an outgoing staff reply from Zernio inbox, deduplicated and excluding bot's own sends."""
    native_id = str(message.get('platformMessageId') or message.get('id') or '').strip()
    if not native_id:
        return False
    if message.get('isAutomated') or message.get('isDeleted') or message.get('deletedAt'):
        return False
    sent_via_raw = str(message.get('sentVia') or '').strip().lower()
    if sent_via_raw in {'api', 'webhook', 'automation', 'bot'}:
        return False
    candidate_ids = [
        str(v).strip() for v in (message.get('id'), message.get('platformMessageId'))
        if isinstance(v, str) and v.strip()
    ]
    # Only record staff echo for an existing conversation/customer; never create phantom customers on test echoes.
    if not db.execute('SELECT 1 FROM customers WHERE sender_id=? LIMIT 1', (sender_id,)).fetchone():
        return False
    dedupe_mid = f'zernio-staff-{account_id}-{native_id}'[:250]
    if db.execute('SELECT 1 FROM processed_messages WHERE mid=?', (dedupe_mid,)).fetchone():
        return False
    # Exclude messages sent by our own bot (already recorded in zernio_message_products or messages).
    for cid in candidate_ids:
        if db.execute(
            """SELECT 1 FROM zernio_message_products
               WHERE store_id=? AND sender_id=? AND external_id=? AND direction='outgoing' LIMIT 1""",
            (store_id, sender_id, cid),
        ).fetchone():
            return False
        if db.execute(
            """SELECT 1 FROM messages
               WHERE sender_id=? AND direction='outgoing'
                 AND (json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{}' END, '$.provider_id')=?
                      OR json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{}' END, '$._platform_message_id')=?)
               LIMIT 1""",
            (sender_id, cid, cid),
        ).fetchone():
            return False
    text = str(message.get('text') or message.get('message') or '').strip()
    attachments = message.get('attachments') if isinstance(message.get('attachments'), list) else []
    first_img = next((a.get('url') for a in attachments if isinstance(a, dict) and a.get('type') == 'image' and a.get('url')), '')
    if not text and not first_img:
        return False
    if text and _is_recent_bot_text(db, sender_id, text):
        # The echo can arrive before our own send is recorded; never mistake the bot for staff.
        return False
    msg_type = 'image' if (first_img and not text) else 'text'
    raw_meta = {
        'sender_type': 'staff',
        'sent_via': 'zernio_inbox',
        'provider_id': str(message.get('id') or native_id),
        '_platform_message_id': str(message.get('platformMessageId') or ''),
        '_delivery_status': 'accepted',
        'occurred_at': occurred_at,
    }
    token = module._current_store_id.set(store_id)
    try:
        module.save_message(db, sender_id, 'outgoing', msg_type, text, first_img or None, raw_payload=raw_meta, commit=False)
        db.execute('INSERT OR IGNORE INTO processed_messages(mid, processed_at) VALUES (?,?)', (dedupe_mid, module.now_baghdad_iso()))
        record_message_product(db, store_id, sender_id, candidate_ids, direction='outgoing', text=text, image_url=first_img, created_at=occurred_at)
        db.commit()
    finally:
        module._current_store_id.reset(token)
    return True


def sync_recent_staff_replies(module, db, store_id, sender_id, *, get=None):
    """Read-only poll of Zernio inbox messages to capture staff replies sent outside webhook echo."""
    token = os.environ.get('ZERNIO_API_KEY', '').strip()
    if not token or not enabled_for_store(store_id):
        return 0
    row = db.execute(
        'SELECT account_id, conversation_id, platform FROM zernio_conversations WHERE sender_id=? AND store_id=?',
        (sender_id, store_id),
    ).fetchone()
    if not row or not row['conversation_id']:
        return 0
    http_get = get or requests.get
    try:
        resp = http_get(
            API_URL + '/inbox/conversations/' + quote(row['conversation_id'], safe='') + '/messages',
            params={'accountId': row['account_id'], 'limit': 20, 'sortOrder': 'desc'},
            headers={'Authorization': 'Bearer ' + token},
            timeout=(2, 4),
            allow_redirects=False,
        )
        if not 200 <= resp.status_code < 300:
            return 0
        body = resp.json()
        items = body.get('messages', body.get('data')) if isinstance(body, dict) else None
        if not isinstance(items, list):
            return 0
    except (sqlite3.Error, ValueError, TypeError, requests.RequestException):
        return 0
    saved = 0
    for msg in items[:20]:
        if not isinstance(msg, dict) or msg.get('direction') not in ('outgoing', 'outbound'):
            continue
        try:
            occurred = event_time(msg.get('createdAt') or msg.get('sentAt') or datetime.now(timezone.utc).isoformat())
        except ValueError:
            occurred = datetime.now(timezone.utc).isoformat()
        if _record_zernio_staff_echo(module, db, store_id, sender_id, row['account_id'], msg, occurred):
            saved += 1
    return saved


def install(module):
    @module.app.post('/zernio/webhook')
    @module.app.post('/zernio/webhook/<store_key>')
    def zernio_webhook(store_key=''):
        if store_key and store_key not in STORE_FLAGS:
            return jsonify(error='Unsupported Zernio store'), 403
        if not (enabled_for_store(store_key) if store_key else any(enabled_for_store(store) for store in STORE_FLAGS)):
            return jsonify(error='Zernio migration is disabled'), 409
        secret = os.environ.get('ZERNIO_WEBHOOK_SECRET', '').strip()
        if not secret:
            return jsonify(error='Configure ZERNIO_WEBHOOK_SECRET'), 503
        expected = hmac.new(secret.encode(), request.get_data(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, request.headers.get('X-Zernio-Signature', '')):
            return jsonify(error='Invalid webhook signature'), 401
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify(error='Expected a JSON object'), 400
        if data.get('event') == 'webhook.test' or data.get('test') is True:
            return jsonify(ok=True, test=True)
        if data.get('event') not in ('message.received', 'message.sent', 'message.echo', 'referral.received'):
            return jsonify(ok=True, ignored=True)
        try:
            if not isinstance(data.get('id'), str) or not data['id'].strip() or len(data['id']) > 250:
                raise ValueError('Missing event identifier')
            occurred_at = event_time(data.get('timestamp'))
            message = data.get('message', {})
            if not isinstance(message, dict):
                raise ValueError('Invalid message')
            metadata = data.get('metadata') or {}
            if not isinstance(metadata, dict):
                raise ValueError('Invalid metadata')
            is_outgoing_echo = (
                data['event'] in ('message.sent', 'message.echo')
                or message.get('direction') in ('outgoing', 'outbound')
            )
            if data['event'] in ('message.received', 'message.sent', 'message.echo'):
                direction = str(message.get('direction') or '').strip().lower()
                if not is_outgoing_echo and direction not in INCOMING_DIRECTIONS:
                    _record_webhook_issue(store_key, 200, f'ignored_direction:{direction}', data)
                    return jsonify(ok=True, ignored=True)
                acct_platform = (data.get('account') or {}).get('platform')
                msg_platform = message.get('platform') or acct_platform or (data.get('conversation') or {}).get('platform')
                if msg_platform not in PLATFORMS:
                    raise ValueError('Unsupported message platform')
                if msg_platform != acct_platform:
                    raise ValueError('Message platform does not match account')
                if not (message.get('platformMessageId') or message.get('id')):
                    raise ValueError('Missing message identifier')
                if not isinstance(message.get('text') or '', str) or not isinstance(message.get('attachments', []), list):
                    raise ValueError('Invalid message content')
                event_time(message.get('sentAt') or data['timestamp'])
            sender_id, account_id, platform = _binding(module, data, store_key, create_customer=not is_outgoing_echo)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            _record_webhook_issue(store_key, 422, str(exc), data)
            return jsonify(error='Invalid or unmapped Zernio event'), 422
        if is_outgoing_echo:
            saved = (
                _record_zernio_staff_echo(
                    module, module.get_db(), sender_store(sender_id), sender_id, account_id, message, occurred_at,
                )
                if sender_id else False
            )
            return jsonify(ok=True, ignored=True, staff_echo=True, saved=saved)
        _save_ad(module, sender_id, data, occurred_at)
        if data['event'] == 'referral.received':
            return jsonify(ok=True, referral=True)
        if platform == 'tiktok':
            zernio_tiktok.record_incoming(module.get_db(), sender_id,
                str(message.get('platformMessageId') or message['id']), event_time(message.get('sentAt') or data['timestamp']))
        # Preserve referrals while another app owns a thread; never auto-take control.
        if metadata.get('standby') is True:
            return jsonify(ok=True, standby=True)
        text = message.get('text') or ''
        attachments = []
        for item in message.get('attachments', []):
            if isinstance(item, dict) and module.ad_attribution.safe_url(item.get('url')):
                kind = item.get('type')
                # Posts/reels may contain image URLs: the existing media resolver classifies files.
                if media.sticker_attachment(item, message.get('metadata')):
                    kind = 'sticker'
                kind = kind if kind in ('image', 'video', 'audio', 'file', 'sticker') else 'file'
                attachments.append({'type': kind, 'payload': {'url': item['url']}})
        if not text.strip() and not attachments:
            return jsonify(ok=True, ignored=True)
        context = _ad_context(module, data, occurred_at)
        native_id = str(message.get('platformMessageId') or message['id'])
        msg_meta = message.get('metadata') if isinstance(message.get('metadata'), dict) else {}
        quote_info = extract_incoming_quote(data)
        quoted_message_id = quote_info['primary_id']
        quoted_message_ids = quote_info['ids']
        quoted_message_inline = quote_info['inline']
        if metadata or msg_meta or quoted_message_ids:
            print(
                f"[ZernioWebhook] store={sender_store(sender_id)} platform={platform} "
                f"quote_ids={len(quoted_message_ids)} data_meta={sorted(metadata.keys())[:12]} "
                f"msg_meta={sorted(msg_meta.keys())[:12]}",
                flush=True,
            )
        provider_ids = [v for v in (message.get('id'), message.get('platformMessageId'))
                        if isinstance(v, str) and v.strip()]
        first_image_url = next((a['payload']['url'] for a in attachments if a.get('type') == 'image'), '')
        try:
            record_message_product(
                module.get_db(), sender_store(sender_id), sender_id, provider_ids,
                direction='incoming', text=text, image_url=first_image_url,
                created_at=event_time(message.get('sentAt') or data['timestamp']),
            )
            module.get_db().commit()
        except sqlite3.Error:
            pass
        preview = module.app.extensions.get('sales_runtime_preview') if module.app.testing else None
        if preview is not None:
            return jsonify(preview.receive('zernio', sender_store(sender_id), account_id, sender_id,
                                           'zernio-' + account_id + '-' + native_id, text, attachments, context))
        incoming_msg_obj = {'mid': 'zernio-' + account_id + '-' + native_id, 'text': text, 'attachments': attachments}
        if quoted_message_id:
            incoming_msg_obj['quoted_message_id'] = quoted_message_id
        if quoted_message_ids:
            incoming_msg_obj['quoted_message_ids'] = quoted_message_ids
        if isinstance(message.get('platformMessageId'), str) and message['platformMessageId'].strip():
            incoming_msg_obj['platform_message_id'] = message['platformMessageId'].strip()[:500]
        body = {'_ad_context': context, 'object': 'page' if platform == 'facebook' else platform,
                'entry': [{'id': 'zernio-' + account_id, '_store_id': sender_store(sender_id), 'messaging': [{
                    'sender': {'id': sender_id}, 'recipient': {'id': 'zernio-' + account_id},
                    'timestamp': int(datetime.fromisoformat(event_time(message.get('sentAt') or data['timestamp'])).timestamp() * 1000),
                    'message': incoming_msg_obj,
                    'referral': {'ad_id': context.get('ad_id'), 'ref': context.get('ref')} if context else {},
                }]}]}
        if quoted_message_id:
            body['_quoted_message_id'] = quoted_message_id
        if quoted_message_ids:
            body['_quoted_message_ids'] = quoted_message_ids
        if quoted_message_inline:
            body['_quoted_message_inline'] = quoted_message_inline
        if isinstance(message.get('platformMessageId'), str) and message['platformMessageId'].strip():
            body['_platform_message_id'] = message['platformMessageId'].strip()[:500]
        if isinstance(message.get('id'), str) and message['id'].strip():
            body['_provider_message_id'] = message['id'].strip()[:500]
        module._process_manychat_webhook_async(body, sender_id, platform, sender_id, background_after_intake=True,
                                              signed_channel=('zernio', account_id))
        return jsonify(ok=True)

    @module.app.get('/api/zernio/diag')
    @module._dash_require
    def zernio_diag():
        activity = module.get_db().execute('''SELECT COUNT(*) received_messages,MAX(i.sent_at) last_incoming_at
            FROM zernio_tiktok_inbound i JOIN zernio_conversations c ON c.sender_id=i.sender_id
            WHERE c.platform='tiktok' AND c.store_id='baraah-kids' ''').fetchone()
        payload = dict(
            configuration(),
            stores={store: configuration(store) for store in STORE_FLAGS},
            tiktok_activity=dict(activity),
            recent_webhook_issues=list(_RECENT_WEBHOOK_ISSUES[-10:]),
        )
        if request.args.get('probe_tiktok') in ('1', 'true', 'yes'):
            token = os.environ.get('ZERNIO_API_KEY', '').strip()
            tt_id = next(
                (aid for aid, cfg in account_bindings().items()
                 if cfg.get('store_id') == 'baraah-kids' and cfg.get('platform') == 'tiktok'),
                '',
            )
            if token and tt_id:
                try:
                    resp = requests.get(
                        API_URL + '/inbox/conversations',
                        params={'accountId': tt_id, 'limit': 5},
                        headers={'Authorization': 'Bearer ' + token},
                        timeout=(4, 8),
                        allow_redirects=False,
                    )
                    probe = {'status_code': resp.status_code, 'account_id': tt_id}
                    try:
                        body = resp.json()
                    except ValueError:
                        body = None
                    if isinstance(body, dict):
                        items = body.get('conversations') or body.get('data')
                        if isinstance(items, list):
                            probe['conversations_count'] = len(items)
                        if body.get('error'):
                            probe['error'] = str(body.get('error'))[:200]
                        if body.get('code'):
                            probe['code'] = str(body.get('code'))[:80]
                        if body.get('message') and not probe.get('error'):
                            probe['message'] = str(body.get('message'))[:200]
                    payload['tiktok_inbox_probe'] = probe
                except requests.RequestException as exc:
                    payload['tiktok_inbox_probe'] = {'status_code': 0, 'error': type(exc).__name__}
            else:
                payload['tiktok_inbox_probe'] = {'status_code': 0, 'error': 'missing_key_or_tiktok_account'}
        return jsonify(payload)

    @module.app.post('/api/zernio/kids-bindings')
    @module._dash_require
    def zernio_kids_bindings():
        # Unlisted mutation endpoints are owner-only through staff_access.
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify(error='Expected verified kids bindings'), 400
        db = module.get_db()
        try:
            count = seed_kids_bindings(db, data.get('bindings'))
            db.commit()
        except ValueError as exc:
            db.rollback()
            return jsonify(error=str(exc)), 400
        return jsonify(ok=True, bound=count)
