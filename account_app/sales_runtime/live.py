"""Production routing through authenticated intake and the existing AI worker."""
import hashlib
import json
import os
import re
from datetime import datetime, timedelta
from functools import partial
from urllib.parse import urlsplit

from .. import ad_attribution, checkout, delivery_state, inbox_queries, product_albums, sales_playbook, variant_inventory, video_frames
from . import checkout_net
from .backup import consultation_markers
from .contracts import DecisionRejected, DecisionUnavailable
from .delivery import deliver_confirmation, deliver_replies
from .entrypoint import Entrypoint
from .gateway import BACKUP_MODEL, BackupGateway, DecisionGateway, WriterGateway
from .intent import purchase_selected
from .known_facts import update_known_facts
from .orders import migrate_tasks
from .purchase_signal import can_auto_resume
from .preview import ImageObserver, media_input
from .references import References
from .runtime import Runtime
from .store import Conflict, Scope, Store, encode, initial_state
from .understanding import ReplyReviewer


PILOT_STORE = 'khuyoot'
JOB_KIND = 'sales_runtime'
FINAL_ORDER_STATUSES = ('cancelled', 'canceled', 'ملغي', 'delivered', 'returned', 'تم التوصيل', 'مرتجع')


def init_db(db):
    Store(db).migrate()
    migrate_tasks(db)
    with Store(db).transaction():
        db.execute('''CREATE TABLE IF NOT EXISTS sales_v2_live_routes (
            sender_id TEXT PRIMARY KEY, store_id TEXT NOT NULL, account_id TEXT NOT NULL,
            first_incoming_id INTEGER NOT NULL, handled_id INTEGER NOT NULL DEFAULT 0,
            control_revision INTEGER NOT NULL DEFAULT 0, channel TEXT NOT NULL DEFAULT 'chatwoot')''')
        if 'channel' not in {row[1] for row in db.execute('PRAGMA table_info(sales_v2_live_routes)')}:
            db.execute("ALTER TABLE sales_v2_live_routes ADD COLUMN channel TEXT NOT NULL DEFAULT 'chatwoot'")
        db.execute('CREATE INDEX IF NOT EXISTS sales_v2_routes_store ON sales_v2_live_routes(store_id)')


def all_stores():
    return os.environ.get('SALES_RUNTIME_MODE', '').strip().lower() == 'all'


def percent(store_id):
    mode = os.environ.get('SALES_RUNTIME_MODE', '').strip().lower()
    if mode == 'all':
        return 100
    if mode == 'off' or store_id != PILOT_STORE:
        return 0
    raw = os.environ.get('SALES_RUNTIME_KHUYOOT_PERCENT', '0')
    try:
        return max(0, min(100, int(raw)))
    except ValueError:
        return 0


def route(db, sender_id):
    if not any(marker in str(sender_id or '') for marker in ('::cw-', '::zn-')):
        return None
    return db.execute('SELECT * FROM sales_v2_live_routes WHERE sender_id=?', (sender_id,)).fetchone()


def scope_for(row):
    return Scope(row['store_id'], row['channel'], row['account_id'], row['sender_id'])


def delete_conversation(db, sender_id):
    """Purge every runtime scope for the sender inside the caller's transaction."""
    scopes = {row[0] for row in db.execute('SELECT scope FROM sales_v2_scopes WHERE sender=?', (sender_id,))}
    existing = route(db, sender_id)
    if existing:
        scopes.add(scope_for(existing).key)
    deleted = {}
    for table in ('sales_v2_events', 'sales_v2_operations', 'sales_v2_evidence',
                  'sales_v2_outbox', 'sales_v2_model_attempts', 'sales_v2_incidents', 'sales_v2_scopes'):
        deleted[table] = db.executemany(f'DELETE FROM {table} WHERE scope=?',
                                        ((scope,) for scope in scopes)).rowcount
    deleted['sales_v2_order_tasks'] = db.executemany("""DELETE FROM sales_v2_order_tasks
        WHERE scope=? AND (kind='confirmation' OR NOT EXISTS
            (SELECT 1 FROM orders WHERE orders.id=sales_v2_order_tasks.order_id))""",
        ((scope,) for scope in scopes)).rowcount
    deleted['sales_v2_live_routes'] = db.execute('DELETE FROM sales_v2_live_routes WHERE sender_id=?',
                                                  (sender_id,)).rowcount
    return deleted


def configured(module, store_id, channel):
    if not percent(store_id) or not module.OPENROUTER_KEY or os.environ.get('ENABLE_BACKGROUND_JOBS', '1') != '1':
        return False
    if channel == 'zernio':
        return module.zernio.configuration(store_id)['ready']
    settings = module.chatwoot.configuration()
    return bool(channel == 'chatwoot' and module.chatwoot.enabled() and not module.zernio.enabled_for_store(store_id)
                and settings['chatwoot_api_url'].startswith('https://') and settings['chatwoot_key_present']
                and settings['chatwoot_webhook_secret_present'])


def rollout_status(module, db):
    stores = []
    for store in module.list_stores(db):
        store_id = store['store_id']
        channel = 'zernio' if module.zernio.enabled_for_store(store_id) else 'chatwoot'
        enabled = module.get_app_setting('ai_enabled', '1', db, store_id) != '0'
        stores.append(dict(store=store_id, channel=channel, percent=percent(store_id),
                           active=bool(store['active'] and enabled and configured(module, store_id, channel))))
    return dict(mode='all' if all_stores() else 'pilot' if percent(PILOT_STORE) else 'off',
                active=any(store['active'] for store in stores), stores=stores)


def terminal_order(status, remote_status=''):
    return any(str(value or '').strip().lower() in FINAL_ORDER_STATUSES for value in (status, remote_status))


def open_order(db, store_id, sender_id, exclude=0):
    """Delivery takes two days; an order still marked new after ten must not block a returning customer."""
    rows = db.execute('''SELECT o.id,o.status,m.remote_status FROM orders o LEFT JOIN menger_deliveries m ON m.order_id=o.id
        WHERE o.store_id=? AND o.sender_id=? AND o.id<>?
        AND (datetime(o.created_at) IS NULL OR datetime(o.created_at)>=datetime('now','-10 days')) ORDER BY o.id DESC''', (store_id, sender_id, exclude))
    return next((row for row in rows if not terminal_order(row['status'], row['remote_status'])), None)


def start_new_purchase(db, scope, incoming_id, text, allowed):
    price_inquiry = bool(re.fullmatch(r'(?:بكم|بشكد|شكد|اشكد|كم|شنو)\s*(?:ال)?سعر(?:ه|ها)?[؟?!. ]*',
                                      checkout.normalized(text).strip()))
    if ((not purchase_selected(text) and not price_inquiry) or checkout.is_existing_order_followup(text)
            or re.search(r'طلبي|حجزي|الطلب\s+(?:السابق|القديم)|استبدال|ارجاع|الغاء|ترجيع|ارجع القطع[ةه]',
                         checkout.normalized(text))):
        return
    store = Store(db)
    snapshot = store.snapshot(scope)
    order_id = snapshot['data'].get('order_id')
    if not order_id or open_order(db, scope.store, scope.sender):
        return

    def reset(state):
        if not allowed(scope) or open_order(db, scope.store, scope.sender):
            raise Conflict('turn_superseded')
        state.update(initial_state())
        for key in ('order_id', 'order_status', 'checkout_prompt', 'contact_events', 'price_request', 'quote_province',
                    'stated_clothing_size', 'focus_source', 'delivery_note'):
            state.pop(key, None)
        return dict(previous_order_id=order_id)

    store.apply(scope, f'new-purchase:{incoming_id}', snapshot['version'], {'order_id': order_id}, reset)


def legacy_context(module, db, store_id, sender_id, incoming_id):
    """Return a settled history for context, or None while the legacy engine owns an active turn."""
    if (db.execute("""SELECT 1 FROM ai_jobs WHERE store_id=? AND sender_id=? AND kind IN ('webhook','resume','link')
                    AND status IN ('queued','running') LIMIT 1""", (store_id, sender_id)).fetchone()
            or open_order(db, store_id, sender_id)
            or module.pending_product_choice(db, sender_id)):
        return None
    rows = db.execute('''SELECT direction,text,raw_payload,created_at FROM messages
        WHERE store_id=? AND sender_id=? AND id<? AND ''' + delivery_state.VISIBLE_SQL + '''
        ORDER BY id DESC LIMIT 16''', (store_id, sender_id, incoming_id)).fetchall()
    # A shipping question can be answered after a checkout prompt. Check older
    # accepted replies too, until the last completed checkout or expiry.
    outgoing = db.execute('''SELECT text,raw_payload,created_at FROM messages
        WHERE store_id=? AND sender_id=? AND direction='outgoing' AND message_type='text' AND id<? AND '''
        + delivery_state.VISIBLE_SQL + ' ORDER BY id DESC LIMIT 24', (store_id, sender_id, incoming_id))
    cutoff = datetime.now(module.BAGHDAD_TZ) - timedelta(hours=24)
    for reply in outgoing:
        stamp = module.sales_engagement.timestamp(reply['created_at'])
        meta = delivery_state.metadata(reply['raw_payload'])
        if not stamp or stamp < cutoff or meta.get('_order_confirmation_id'):
            break
        prompt = re.search(r'(?:دزي|ارسلي|انطي|احتاج|باقي|شنو).{0,30}(?:رقم|موبايل|عنوان)',
                           module.sales_strategy.normalized(reply['text']))
        if meta.get('checkout_draft') or meta.get('checkout_proposal') or prompt:
            return None
    return [dict(actor='customer' if row['direction'] == 'incoming' else 'staff', text=row['text'][:700])
            for row in reversed(rows) if row['text']]


def _platform_ai_enabled(module, db, store_id, sender_id):
    checker = getattr(module, 'is_platform_ai_enabled', None)
    if callable(checker):
        return bool(checker(db, store_id, sender_id=sender_id))
    return bool(module.is_ai_enabled(db))


def enroll(module, db, store_id, sender_id, channel, account_id, incoming_id):
    """Pin a trusted provider and adopt settled threads on their next real message."""
    if not sender_id.startswith(f'{store_id}::'):
        return False
    if channel == 'chatwoot' and not sender_id.startswith(f'{store_id}::cw-{account_id}-'):
        return False
    if channel == 'zernio' and not db.execute('''SELECT 1 FROM zernio_conversations
            WHERE sender_id=? AND store_id=? AND account_id=?''', (sender_id, store_id, account_id)).fetchone():
        return False
    existing = route(db, sender_id)
    if existing:
        if (existing['store_id'], existing['channel'], existing['account_id']) != (store_id, channel, account_id):
            return False
        db.execute('UPDATE sales_v2_scopes SET version=version+1 WHERE scope=?', (scope_for(existing).key,))
        return True
    bucket = int(hashlib.sha256(sender_id.encode()).hexdigest()[:8], 16) % 100
    if not configured(module, store_id, channel) or bucket >= percent(store_id) or not _platform_ai_enabled(module, db, store_id, sender_id):
        return False
    if not module.is_customer_ai_enabled(db, sender_id):
        return False
    # A note saved only because the store's AI was switched off is not a staff
    # case: once the switch is back on, the next message belongs to this engine.
    if db.execute("""SELECT 1 FROM human_reviews WHERE sender_id=? AND status='pending'
                     AND COALESCE(reason,'') NOT LIKE 'AI متوقف (ai_globally_disabled)%' LIMIT 1""",
                  (sender_id,)).fetchone():
        return False
    historical = db.execute('SELECT 1 FROM messages WHERE sender_id=? AND id<? LIMIT 1',
                            (sender_id, incoming_id)).fetchone()
    context = []
    if historical:
        if not all_stores():
            return False
        context = legacy_context(module, db, store_id, sender_id, incoming_id)
        if context is None:
            return False
    elif open_order(db, store_id, sender_id):
        return False
    cur = db.execute('''INSERT OR IGNORE INTO sales_v2_live_routes
        (sender_id,store_id,account_id,first_incoming_id,channel) VALUES(?,?,?,?,?)''',
        (sender_id, store_id, account_id, incoming_id, channel))
    if cur.rowcount and context:
        scope = Scope(store_id, channel, account_id, sender_id)
        Store(db)._ensure(scope)
        db.execute("""UPDATE sales_v2_scopes SET data=json_set(data,'$.prior_conversation',json(?)) WHERE scope=?""",
                   (encode(context), scope.key))
        # «6 سنة» written while the store's AI was off is still today's answer: do not ask it again.
        since = (datetime.now(module.BAGHDAD_TZ) - timedelta(hours=24)).isoformat()
        said = db.execute("""SELECT text FROM messages WHERE sender_id=? AND id<? AND direction='incoming'
                             AND COALESCE(text,'')<>'' AND datetime(created_at)>=datetime(?) ORDER BY id DESC LIMIT 12""",
                          (sender_id, incoming_id, since)).fetchall()
        facts = {}
        for row in reversed(said):
            facts = dict(known_facts=update_known_facts(facts, row['text']))
        children = (facts.get('known_facts') or {}).get('children')
        if children:
            db.execute("""UPDATE sales_v2_scopes SET data=json_set(data,'$.known_facts',json(?)) WHERE scope=?""",
                       (encode(dict(children=children)), scope.key))
    return bool(cur.rowcount)


def invalidate(db, row, mode=None):
    """Run in the same transaction as the dashboard's existing AI switch."""
    scope = scope_for(row)
    db.execute('UPDATE sales_v2_live_routes SET control_revision=control_revision+1 WHERE sender_id=?',
               (scope.sender,))
    if mode is None:
        db.execute('UPDATE sales_v2_scopes SET version=version+1 WHERE scope=?', (scope.key,))
    else:
        db.execute('''UPDATE sales_v2_scopes SET version=version+1,data=json_set(data,'$.control_mode',?)
                      WHERE scope=?''', (mode, scope.key))
    db.execute("UPDATE sales_v2_outbox SET status='superseded' WHERE scope=? AND status='queued'", (scope.key,))


def sync_control(db, sender_id, enabled, *, explicit=False):
    row = route(db, sender_id)
    if row:
        invalidate(db, row, 'active' if enabled else 'human')
        if enabled and explicit:
            scope = scope_for(row)
            db.execute("""UPDATE sales_v2_outbox SET status='superseded'
                          WHERE scope=? AND status='rejected'""", (scope.key,))
            db.execute("""UPDATE sales_v2_order_tasks SET status='superseded'
                          WHERE scope=? AND kind='confirmation' AND status='rejected'""", (scope.key,))


def pause_store(db, store_id):
    db.execute('UPDATE sales_v2_live_routes SET control_revision=control_revision+1 WHERE store_id=?', (store_id,))
    db.execute('''UPDATE sales_v2_scopes SET version=version+1 WHERE store=? AND sender IN
                  (SELECT sender_id FROM sales_v2_live_routes WHERE store_id=?)''', (store_id, store_id))


def pause_store_platform(db, store_id, platform):
    plat = str(platform or '').strip().lower()
    if not plat:
        return pause_store(db, store_id)
    try:
        has_zernio = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='zernio_conversations'"
        ).fetchone() is not None
    except Exception:
        has_zernio = False
    if has_zernio:
        subq = '''SELECT sender_id FROM customers
                  WHERE COALESCE(NULLIF(store_id,''),'default')=? AND LOWER(COALESCE(platform,''))=?
                  UNION
                  SELECT sender_id FROM zernio_conversations
                  WHERE store_id=? AND LOWER(COALESCE(platform,''))=?'''
        params = (store_id, plat, store_id, plat)
    else:
        subq = '''SELECT sender_id FROM customers
                  WHERE COALESCE(NULLIF(store_id,''),'default')=? AND LOWER(COALESCE(platform,''))=?'''
        params = (store_id, plat)
    db.execute(
        f'UPDATE sales_v2_live_routes SET control_revision=control_revision+1 WHERE store_id=? AND sender_id IN ({subq})',
        (store_id, *params),
    )
    db.execute(
        f'UPDATE sales_v2_scopes SET version=version+1 WHERE store=? AND sender IN ({subq})',
        (store_id, *params),
    )


def staff_product(db, sender_id, product_id, resolved_urls=()):
    row = route(db, sender_id)
    if not row:
        return
    scope = scope_for(row)
    Store(db)._ensure(scope)
    invalidate(db, row)
    with db:
        state = Store(db).snapshot(scope)['data']
        state.update(focus_product_id=product_id, focus_source='staff')
        if not resolved_urls:
            # The conversation-level link selects the current product for
            # answers. It does not label individual attachments for training.
            pending_id, _ = Runtime.pending_photo(state)
            if pending_id:
                state['resolved_photo_event'] = pending_id
        for event_id in sorted(state.get('media_observations', ()), key=int, reverse=True):
            refs = Store(db).evidence(scope, int(event_id))['payload'].get('media_ref') or []
            if refs and all(url in resolved_urls for url in refs):
                state['resolved_photo_event'] = max(state.get('resolved_photo_event', 0), int(event_id))
                break
        db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (encode(state), scope.key))


def pending_input(module, db, row, incoming_id, staff_reply_id):
    from .photo_orders import caption_size

    rows = db.execute('''SELECT * FROM messages WHERE sender_id=? AND store_id=? AND direction='incoming'
        AND id>=? AND id>? AND id<=? ORDER BY id''',
        (row['sender_id'], row['store_id'], row['first_incoming_id'],
         max(row['handled_id'], staff_reply_id), incoming_id)).fetchall()
    # Guard against stale unhandled messages (e.g. a 7-day-old photo sent while AI was paused)
    # polluting a brand-new conversation turn or overriding a fresh ad click (CONV #43 Dec 15).
    if len(rows) > 1 and hasattr(module, 'sales_engagement'):
        latest_stamp = module.sales_engagement.timestamp(rows[-1]['created_at'])
        if latest_stamp is not None:
            fresh_rows = []
            for m_row in rows:
                m_stamp = module.sales_engagement.timestamp(m_row['created_at'])
                if m_stamp is None or (latest_stamp - m_stamp) <= timedelta(minutes=30):
                    fresh_rows.append(m_row)
            if fresh_rows:
                rows = fresh_rows
    texts, attachments, seen = [], [], set()
    image_sizes, adjacent_image = {}, None
    photo_sources = {}
    native_reply_supported = False
    if row['channel'] == 'zernio' and hasattr(module, 'zernio'):
        try:
            z_conv = db.execute(
                'SELECT platform FROM zernio_conversations WHERE sender_id=? AND store_id=?',
                (row['sender_id'], row['store_id']),
            ).fetchone()
            native_reply_supported = bool(z_conv and z_conv['platform'] in module.zernio.REPLY_TO_PLATFORMS)
        except Exception:
            native_reply_supported = False
    ad = {}
    audio_pending = False
    for message in rows:
        text = (message['text'] or '').strip()
        shared_post_caption = (row['channel'] == 'chatwoot' and message['image_url']
                               and text.casefold() == 'shared post')
        extracted_ad = ad_attribution.extract(delivery_state.metadata(message['raw_payload']))
        if not extracted_ad:
            fallback_ad = ad_attribution.normalize({'ad_id': message['ad_id'], 'ref': message['ref']})
            if fallback_ad:
                extracted_ad = fallback_ad
        if extracted_ad and extracted_ad.get('ad_id') and extracted_ad.get('ad_id') != (ad or {}).get('ad_id') and attachments:
            # A brand-new ad click supersedes any older unlinked attachment queued earlier in the batch.
            attachments, seen, image_sizes, adjacent_image = [], set(), {}, None
        ad = extracted_ad or ad
        if text and text != message['image_url'] and not shared_post_caption:
            texts.append(text)
        incoming_media = module.message_media(message)
        photos = [item['url'] for item in incoming_media if item['type'] == 'image']
        if photos:
            msg_plat_id = ''
            if row['channel'] == 'zernio' and hasattr(module, 'zernio'):
                msg_plat_id = module.zernio.resolve_reply_to_platform_id(db, row['store_id'], row['sender_id'], message)
            for p_url in photos:
                if p_url not in photo_sources and len(photo_sources) < 8:
                    photo_sources[p_url] = {
                        'local_id': int(message['id']),
                        'platform_id': msg_plat_id,
                        'native_reply': bool(native_reply_supported and msg_plat_id),
                    }
            adjacent_image = photos[0] if len(photos) == 1 else None
            if adjacent_image and (label := caption_size(text)):
                image_sizes[adjacent_image] = label
            elif len(photos) > 1:
                labels = [caption_size(line) for line in text.splitlines() if line.strip()]
                if len(labels) == len(photos) and all(labels):
                    image_sizes.update(zip(photos, labels))
        elif text or incoming_media:
            if adjacent_image and (label := caption_size(text)):
                image_sizes[adjacent_image] = label
            adjacent_image = None
        for item in incoming_media:
            if item['type'] == 'audio':
                interpreted = db.execute('SELECT 1 FROM voice_interpretations WHERE message_id=? AND store_id=?',
                                         (message['id'], row['store_id'])).fetchone()
                audio_pending |= not bool(interpreted)
                if interpreted:
                    continue
            key = (item['type'], item['url'])
            if key not in seen:
                seen.add(key)
                attachments.append(dict(type=item['type'], payload={'url': item['url']}))
    kind, reference = media_input(attachments)
    if not ad:
        scope_key = scope_for(row).key
        scope_row = db.execute('SELECT data FROM sales_v2_scopes WHERE scope=?', (scope_key,)).fetchone()
        has_focus = bool(scope_row and delivery_state.metadata(scope_row[0]).get('focus_product_id'))
        saved = db.execute('SELECT message_id, data FROM conversation_ad_context WHERE sender_id=?',
                           (row['sender_id'],)).fetchone()
        saved_msg_id = (saved['message_id'] or 0) if saved else 0
        new_ad_context = bool(saved_msg_id and saved_msg_id > (row['handled_id'] or 0))
        if not row['handled_id'] or not has_focus or new_ad_context:
            context = delivery_state.metadata(saved['data']) if saved else {}
            stamp = module.sales_engagement.timestamp(context.get('captured_at'))
            if any(context.get(k) for k in ('ad_id', 'ref', 'source_url')) and (
                not stamp or timedelta(0) <= datetime.now(module.BAGHDAD_TZ) - stamp < timedelta(days=7)
            ):
                ad = context
            if not ad:
                ad_msg = db.execute(
                    '''SELECT ad_id, ref, raw_payload, created_at FROM messages
                       WHERE sender_id=? AND store_id=? AND direction='incoming'
                         AND ((ad_id IS NOT NULL AND TRIM(ad_id) != '')
                              OR (ref IS NOT NULL AND TRIM(ref) != ''))
                       ORDER BY id DESC LIMIT 1''',
                    (row['sender_id'], row['store_id']),
                ).fetchone()
                if ad_msg:
                    msg_stamp = module.sales_engagement.timestamp(ad_msg['created_at'])
                    if not msg_stamp or timedelta(0) <= datetime.now(module.BAGHDAD_TZ) - msg_stamp < timedelta(days=7):
                        ad = (ad_attribution.extract(delivery_state.metadata(ad_msg['raw_payload']))
                              or ad_attribution.normalize({'ad_id': ad_msg['ad_id'], 'ref': ad_msg['ref']}))
    # A staff request takes priority even when several messages arrive together.
    text = '\n'.join(texts)
    if any(sales_playbook.human_requested(part) for part in texts):
        text = next(part for part in texts if sales_playbook.human_requested(part))
    quoted_message = None
    if row['channel'] == 'zernio' and hasattr(module, 'zernio'):
        for message in reversed(rows):
            qinfo = module.zernio.extract_stored_quote_info(message['raw_payload'])
            if qinfo['ids'] or qinfo['inline']:
                resolved_q = module.zernio.resolve_quoted_messages(
                    db, row['store_id'], row['sender_id'], qinfo['ids'], inline=qinfo['inline']
                )
                if resolved_q:
                    quoted_message = resolved_q
                    break
    payload = dict(text=text, ad=ad, media_kind=kind, media_ref=reference)
    if quoted_message:
        payload['quoted_message'] = quoted_message
    if kind == 'image' and image_sizes:
        payload['photo_sizes'] = [image_sizes.get(url, '') for url in reference]
    if kind == 'image' and photo_sources:
        payload['photo_sources'] = {url: photo_sources[url] for url in (reference or ()) if url in photo_sources}
    return payload, audio_pending


def open_pasted_link(entry, scope, event):
    """Treat a reel or post pasted as text like a sent video, once its picture can be read.

    A product's own saved link is already exact, and a link that cannot be
    opened never hides the question written beside it.
    """
    links = video_frames.links(event.get('text'))[-2:]
    if event.get('media_kind') != 'text' or not links or entry.media is None:
        return
    catalog = entry.load_catalog(scope.store)
    if References(entry.store, catalog).match_links(links):
        return
    seen = entry.media(scope, 'video', links, list(catalog.products.values()))
    if seen.get('status') in {'matched', 'ambiguous'} or not video_frames.LINK.sub('', event['text']).strip():
        event.update(media_kind='video', media_ref=links)


def recent_staff_stock_conflict(module, db, scope, incoming_id, staff_reply_id):
    if not staff_reply_id:
        return None
    focus = Store(db).snapshot(scope)['data'].get('focus_product_id')
    if not focus:
        binding = module.get_active_product_binding(db, scope.sender)
        focus = binding['product_id'] if binding else None
    if not focus:
        return None
    rows = db.execute("""SELECT text,created_at FROM messages
        WHERE sender_id=? AND store_id=? AND id<? AND direction='outgoing' AND message_type='text'
        AND json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{}' END,
                         '$.sender_type')='staff' AND """ + delivery_state.VISIBLE_SQL + " ORDER BY id DESC LIMIT 12",
        (scope.sender, scope.store, incoming_id))
    cutoff = datetime.now(module.BAGHDAD_TZ) - timedelta(hours=24)
    for row in rows:
        stamp = module.sales_engagement.timestamp(row['created_at'])
        if not stamp or stamp < cutoff:
            break
        clean = checkout.normalized(row['text'])
        if re.search(r'خلصت\s+(?:كل\s+)?الكمي[هة]|ولا\s+قطع[هة]\s+بقت|نفدت\s+(?:كل\s+)?الكمي[هة]', clean):
            return focus
        if re.search(r'(?:رجع|وصل|صار|هسه)\s+متوفر|وصلت\s+كمي[هة]\s+جديد[هة]', clean):
            break
    return None


def finish_order(module, db, scope, order, products, held):
    from .contracts import ServiceRequired
    if open_order(db, scope.store, scope.sender, exclude=order['id']):
        raise ServiceRequired('existing_order_requires_staff')
    customer = db.execute('SELECT name FROM customers WHERE sender_id=? AND store_id=?',
                          (scope.sender, scope.store)).fetchone()
    if not order.get('customer_name') and customer and customer[0]:
        order['customer_name'] = customer[0]
        db.execute('UPDATE orders SET customer_name=? WHERE id=?', (customer[0], order['id']))
    db.execute('''UPDATE customers SET phone=?,address=?,province=?,lead_score=100,lead_stage='booked'
                  WHERE sender_id=? AND store_id=?''',
               (order['phone'], order['address'], order['province'], scope.sender, scope.store))
    db.execute("UPDATE followups SET status='cancelled' WHERE sender_id=? AND status='pending'", (scope.sender,))
    if held:
        return
    telegram_only = scope.store in module.menger.TELEGRAM_ONLY_STORES
    if not telegram_only:
        module.menger.enqueue(db, order['id'], order, products)
    db.execute("""UPDATE sales_v2_order_tasks SET status=?,payload=?
                  WHERE order_id=? AND kind='fulfillment'""",
               ('superseded' if telegram_only else 'prepared', encode(order), order['id']))
    db.execute('''INSERT INTO sales_v2_order_tasks(scope,order_id,kind,payload)
                  VALUES(?,?,'notification',?)''', (scope.key, order['id'], encode(order)))


def notify_orders(module, db, scope):
    tasks = db.execute('''SELECT id,payload FROM sales_v2_order_tasks WHERE scope=? AND kind='notification'
                          AND status='queued' ORDER BY id''', (scope.key,)).fetchall()
    for task in tasks:
        with db:
            claimed = db.execute("""UPDATE sales_v2_order_tasks SET status='sending'
                WHERE id=? AND status='queued' AND payload=? AND EXISTS
                (SELECT 1 FROM orders WHERE id=sales_v2_order_tasks.order_id AND status='new')""",
                (task['id'], task['payload'])).rowcount
        if not claimed:
            continue
        booking = json.loads(task['payload'])
        try:
            module.save_booking_to_file(booking)
            sent = module.send_order_to_telegram(booking)
        except Exception:
            module.app.logger.warning('Sales runtime order notification did not complete')
            sent = False
        with db:
            db.execute('UPDATE sales_v2_order_tasks SET status=? WHERE id=?',
                       ('accepted' if sent else 'unknown', task['id']))


def make_entry(module, db, scope, allow_write, *, use_backup_model=False):
    model = BACKUP_MODEL if use_backup_model else module.get_ai_model(db, 'main_model', module.MAIN_MODEL)
    # Allow 2 fast attempts + automatic multi-model fallback chain on transient 429/502/503 blips.
    post = partial(module.ai_transport.post, max_attempts=2, budget_seconds=55)
    from .. import image_contact, photo_color
    ocr_model = module.get_ai_model(db, 'catalog_match_model', module.CATALOG_MATCH_MODEL)
    extract_contact = partial(
        image_contact.extract_contact_from_image,
        api_key=module.OPENROUTER_KEY,
        model=ocr_model,
        post=post,
    )
    observe = ImageObserver(module.inbound_media.fetch, module.match_customer_image_with_catalog,
                            lambda current, url: module._archived_incoming_image_data(db, current.sender, url),
                            match_album=module.match_customer_album_with_catalog,
                            extract_contact=extract_contact,
                            read_color=partial(photo_color.read, api_key=module.OPENROUTER_KEY, post=post,
                                               model=module.get_ai_model(db, 'main_model', module.MAIN_MODEL)))

    def media(current, kind, references, products):
        from .contracts import DecisionUnavailable
        try:
            res = observe(current, kind, references, products)
        except DecisionUnavailable:
            res = dict(status='unavailable')
        if module.ai_transport.credit_refused() and isinstance(res, dict) and (
                res.get('status') not in {'matched', 'sticker', 'contact_image'} or res.get('unmatched_count')):
            # The credit ran out while reading it: the picture is not «مو واضحة», it was never looked at.
            raise DecisionUnavailable('media_provider_http_402')
        if (current.channel == 'zernio' and isinstance(res, dict) and res.get('status') == 'matched'
                and isinstance(references, list) and len(references) == 1
                and len(res.get('product_ids') or []) == 1
                and hasattr(module, 'zernio')):
            try:
                module.zernio.link_incoming_image_product(
                    db, current.store, current.sender, references[0], res['product_ids'][0],
                )
            except Exception:
                pass
        return res

    def text_reference(current, text, catalog, *, preferred=None):
        if module.is_product_objection(text) or checkout.is_existing_order_followup(text):
            return None
        active = [product for product in catalog.products.values() if product.get('status', 'active') == 'active']
        named = module.first_message_named_products(text, active)
        if named:
            return dict(source='text', product_id=named[0]['product_id']) if len(named) == 1 else None
        if preferred:
            product = next((item for item in active if item['product_id'] == preferred), None)
            if product and module.select_customer_context_product(text, [product]):
                return dict(source='conversation', product_id=preferred)
            return None
        binding = module.get_active_product_binding(db, current.sender)
        if binding:
            product = next((item for item in active if item['product_id'] == binding['product_id']), None)
            if not product and binding['product_id'] in catalog.products:
                return dict(source='conversation', product_id=binding['product_id'])
            if product and module.select_customer_context_product(text, [product]):
                return dict(source='conversation', product_id=product['product_id'])
            return None
        if module.should_use_auto_product(db, current.sender, {'text': text}, 'text', []):
            product_id = module.get_auto_product_settings(db, current.store)['product_id']
            if any(product['product_id'] == product_id for product in active):
                return dict(source='auto_product', product_id=product_id)
        return None

    def product_photos(product, colors, *, include_unavailable=False):
        origin = urlsplit(module.PUBLIC_URL).netloc
        stocked_colors = None
        if product.get('variant_stock') and not include_unavailable:
            if product_albums.stock_state(product) != 'available':
                return []
            stocked_colors = {row['color'] for row in variant_inventory.choices(product)}
            if colors and not stocked_colors.intersection(variant_inventory.color_key(color) for color in colors):
                return []
            colors = [color for color in colors if variant_inventory.color_key(color) in stocked_colors]
        color_by_url = {url: color for color in colors for url in module.select_product_image_urls(product, color)}
        photos = []
        for variant in module.product_image_variants(product):
            url = urlsplit(variant['url'])
            if not origin or url.scheme != 'https' or url.netloc != origin or not url.path.startswith('/product_image/'):
                continue
            if colors and variant['url'] not in color_by_url:
                continue
            if stocked_colors is not None and variant['color'] and variant_inventory.color_key(
                    variant['color']) not in stocked_colors:
                continue
            photos.append(dict(type='image', url=variant['url'], product_id=product['product_id'],
                               color=color_by_url.get(variant['url'], variant['color'])))
        return photos

    def remember_photo_focus(current, product):
        module.remember_customer_product(db, current.sender, product, 'image_recognition',
                                         confidence=100, commit=False)

    page_replies = {}

    def customer_photo(current, event_id):
        """The archived bytes of the photo in this conversation, sized for a model; '' when it was not kept."""
        from .. import vision_payload
        row = db.execute('SELECT payload FROM sales_v2_events WHERE scope=? AND id=?', (current.key, event_id)).fetchone()
        refs = json.loads(row[0]).get('media_ref') if row else None
        refs = refs if isinstance(refs, list) else [refs]
        url = next((ref for ref in reversed(refs) if isinstance(ref, str) and ref), '')
        data = module._archived_incoming_image_data(db, current.sender, url) if url else ''
        return vision_payload.image_url(data) if data else ''

    def conversation_history(current, event_id, *, consultation=False):
        event = db.execute('SELECT external_id FROM sales_v2_events WHERE scope=? AND id=?',
                           (current.key, event_id)).fetchone()
        match = re.fullmatch(r'incoming:(\d+)(?::resume:\d+)?', event[0]) if event else None
        if not match:
            return []
        incoming_id = int(match[1])
        limit = '' if consultation else 'LIMIT 29'
        rows = db.execute(f'''SELECT id,direction,text,raw_payload,image_url,message_type,created_at FROM messages
            WHERE store_id=? AND sender_id=? AND (id<? OR (direction='outgoing' AND {delivery_state.REPLY_TO_SQL}<?))
            AND {delivery_state.VISIBLE_SQL} ORDER BY id DESC {limit}''',
            (current.store, current.sender, incoming_id, incoming_id)).fetchall()
        history = []
        times = []
        for row in reversed(rows):
            text = (row['text'] or '').strip()
            if text == row['image_url'] or (row['image_url'] and text.casefold() == 'shared post'):
                text = ''
            if not text and (not consultation or row['message_type'] == 'text'):
                continue
            meta = delivery_state.metadata(row['raw_payload'])
            actor = ('customer' if row['direction'] == 'incoming' else
                     'staff' if meta.get('sender_type') == 'staff' or meta.get('manual_reply') else 'assistant')
            history.append(dict(actor=actor, message_id=row['id'], text=text, media_kind=row['message_type'])
                           if consultation else dict(actor=actor, text=text[:700]))
            times.append(row['created_at'])
        if current.channel == 'zernio' and current.key == scope.key:
            from .. import zernio
            if incoming_id not in page_replies:
                latest = db.execute('''SELECT created_at FROM messages WHERE store_id=? AND sender_id=?
                    AND id=? AND direction='incoming' ''', (current.store, current.sender, incoming_id)).fetchone()
                page_replies[incoming_id] = zernio.external_page_replies(db, current, latest[0]) if latest else []
            if page_replies[incoming_id]:
                try:
                    timeline = [(datetime.fromisoformat(zernio.event_time(t)).timestamp(), item)
                                for t, item in zip(times, history)]
                except (ValueError, OverflowError, OSError):
                    return history
                for moment, text in page_replies[incoming_id]:
                    if any(abs(t - moment) < 180 and msg['actor'] != 'customer'
                           and msg['text'][:700] == text for t, msg in timeline):
                        continue
                    timeline.append((moment, dict(actor='staff', text=text, source='external_page')))
                history = [item for _, item in sorted(timeline, key=lambda pair: pair[0])]
                if not consultation:
                    history = history[-29:]
        return history

    def record_runtime_usage(purpose, used_model, payload, latency_ms):
        try:
            module.ai_efficiency.record_usage(db, scope.store, purpose, used_model, payload, latency_ms)
        except Exception:
            pass

    def load_store_policy(store):
        delivery = module.get_delivery_settings(db)
        settings = module.get_store_settings(db)
        delivery_time = (delivery.get('delivery_time') or '').strip()
        shop_addr = (settings.get('address') or settings.get('shop_address') or '').strip()
        if not shop_addr:
            window_label = delivery_time or 'من 24 ساعة إلى يومين'
            shop_addr = f'متجرنا إلكتروني (أونلاين فقط) ونوصّل لكل محافظات العراق خلال {window_label} مع حق الفحص قبل الدفع'
        custom = {'shop_address': shop_addr}
        if delivery_time:
            custom['delivery_time'] = delivery_time
        if (delivery.get('inspection_message') or '').strip():
            custom['inspection_policy'] = delivery['inspection_message'].strip()
        # Note: leave delivery_fee to policies.view() so it stays a numeric {province: int} dict (preserving 0 free delivery!)
        return custom

    return Entrypoint(db, lambda store: module.load_products_from_file(store_id=store),
        lambda store, province: module.delivery_fee_for_province(province, db),
        DecisionGateway(model, module.OPENROUTER_KEY, post, on_usage=record_runtime_usage),
        module.get_order_confirmation_text(db),
        media=media, writer=WriterGateway(model, module.OPENROUTER_KEY, post, on_usage=record_runtime_usage),
        backup=None if use_backup_model else BackupGateway(module.OPENROUTER_KEY, post, on_usage=record_runtime_usage),
        policy_loader=load_store_policy,
        allow_write=allow_write, on_booking=partial(finish_order, module, db), text_reference=text_reference,
        product_photos=product_photos, on_photo_focus=remember_photo_focus, history_loader=conversation_history,
        reviewer=ReplyReviewer(model, module.OPENROUTER_KEY, post, on_usage=record_runtime_usage),
        customer_photo=customer_photo)


def _outgoing_product_id(payload, db, scope):
    """Determine the single unambiguous product_id represented by an outgoing message."""
    for key in ('product_id', 'offered_single_product', 'photo_offer_product'):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    upsell = payload.get('post_booking_upsell')
    if isinstance(upsell, dict) and isinstance(upsell.get('product_id'), str) and upsell['product_id'].strip():
        return upsell['product_id'].strip()
    # Never pin a multi-product comparison/album bubble to a single product.
    if payload.get('offered_match_ids') or payload.get('pitched_product_ids') or payload.get('shown_alternatives'):
        return None
    if payload.get('type') == 'text' and payload.get('text'):
        try:
            snap_row = db.execute('SELECT data FROM sales_v2_scopes WHERE scope=?', (scope.key,)).fetchone()
            if snap_row:
                st = json.loads(snap_row[0])
                focus_id = st.get('focus_product_id')
                if isinstance(focus_id, str) and focus_id.strip():
                    return focus_id.strip()
        except Exception:
            pass
    return None


def delivery_callbacks(module, db, scope, incoming_id, enabled):
    last_platform_ids = {}
    last_extra_ids = {}
    last_replied_to = {}
    last_replied_local = {}
    sent_quote_once = False
    auto_reply_to_id = ''
    auto_reply_to_local_id = incoming_id
    if scope.channel == 'zernio' and incoming_id and hasattr(module, 'zernio'):
        try:
            in_row = db.execute(
                'SELECT message_type, image_url, raw_payload FROM messages WHERE id=? AND store_id=? AND sender_id=?',
                (incoming_id, scope.store, scope.sender),
            ).fetchone()
            if in_row:
                qinfo = module.zernio.extract_stored_quote_info(in_row['raw_payload'])
                in_has_quote = bool(qinfo['ids'] or qinfo['inline'])
                in_is_photo = (in_row['message_type'] == 'image' or bool(in_row['image_url']))
                # Quote-reply natively on Messenger/WhatsApp when answering a quoted message or a photo!
                if in_has_quote or in_is_photo:
                    auto_reply_to_id = module.zernio.resolve_reply_to_platform_id(db, scope.store, scope.sender, in_row)
                    auto_reply_to_local_id = incoming_id
            if not auto_reply_to_id:
                # If customer sent a single photo followed quickly by text ("متوفر؟") in the same batch,
                # quote that photo directly on the first reply bubble.
                ev_row = db.execute(
                    "SELECT payload FROM sales_v2_events WHERE scope=? AND (external_id=? OR external_id GLOB ?) ORDER BY id DESC LIMIT 1",
                    (scope.key, f'incoming:{incoming_id}', f'incoming:{incoming_id}:resume:*'),
                ).fetchone()
                if ev_row and ev_row[0]:
                    ev_pl = json.loads(ev_row[0])
                    p_sources = ev_pl.get('photo_sources') if isinstance(ev_pl, dict) else None
                    if isinstance(p_sources, dict) and len(p_sources) == 1:
                        only_src = next(iter(p_sources.values()))
                        if isinstance(only_src, dict) and only_src.get('native_reply') and only_src.get('platform_id'):
                            auto_reply_to_id = str(only_src['platform_id'])
                            if isinstance(only_src.get('local_id'), int):
                                auto_reply_to_local_id = only_src['local_id']
        except Exception:
            auto_reply_to_id = ''

    def send(payload, key):
        nonlocal sent_quote_once
        if not enabled(scope):
            return dict(paused=True)
        part = {'type': 'text', **payload}
        explicit_reply_to = payload.get('reply_to_platform_id')
        explicit_local_id = payload.get('reply_to_local_id')
        target_reply = None
        target_local = None
        using_explicit = False
        if scope.channel == 'zernio' and isinstance(explicit_reply_to, str) and explicit_reply_to.strip():
            target_reply = explicit_reply_to.strip()[:500]
            target_local = explicit_local_id if isinstance(explicit_local_id, int) else incoming_id
            using_explicit = True
        elif scope.channel == 'zernio' and auto_reply_to_id and not sent_quote_once:
            target_reply = auto_reply_to_id
            target_local = auto_reply_to_local_id
        if scope.channel == 'zernio':
            response = module.zernio.send(module, scope.sender, [part], operation_key=key, reply_to=target_reply)
        else:
            response = module.chatwoot.send(module, scope.sender, [part])
        if response.get('ok') and response.get('provider_id'):
            pid_str = str(response['provider_id'])
            if response.get('platform_message_id'):
                last_platform_ids[pid_str] = str(response['platform_message_id'])
            if isinstance(response.get('external_ids'), list) and response['external_ids']:
                last_extra_ids[pid_str] = [str(v) for v in response['external_ids'] if isinstance(v, str) and v.strip()]
            if response.get('replied_to'):
                sent_quote_once = True
                last_replied_to[pid_str] = str(response['replied_to'])
                if isinstance(target_local, int):
                    last_replied_local[pid_str] = target_local
            return dict(accepted=True, provider_id=response['provider_id'])
        if response.get('status_code') in {400, 401, 403, 404, 422} or response.get('status') in {
                'tiktok_reply_limit', 'tiktok_reply_window_closed', 'tiktok_no_customer_message'}:
            return dict(accepted=False)
        return {}

    def record(payload, provider_id, *, order_id=None):
        kind = payload.get('type', 'text')
        text, image_url = payload.get('text'), payload.get('url') if kind == 'image' else None
        meta = dict(sender_type='ai', sales_runtime='v2', provider_id=provider_id,
                    _delivery_status='accepted', _reply_to_message_id=incoming_id)
        if payload.get('reference_clarification'):
            meta['_partial_delivery_reply'] = True
        if order_id is not None:
            meta['_order_confirmation_id'] = order_id
        plat_id = last_platform_ids.pop(str(provider_id), None) if provider_id else None
        extra_ids = last_extra_ids.pop(str(provider_id), None) if provider_id else None
        if plat_id:
            meta['_platform_message_id'] = plat_id
        if extra_ids:
            meta['_extra_provider_ids'] = extra_ids
        replied_ext = last_replied_to.pop(str(provider_id), None) if provider_id else None
        replied_local = last_replied_local.pop(str(provider_id), None) if provider_id else None
        if replied_ext:
            meta['_quoted_message_id'] = replied_ext
            meta['_reply_to_local_id'] = replied_local if isinstance(replied_local, int) else incoming_id
        module.save_message(db, scope.sender, 'outgoing', kind, text, image_url, raw_payload=meta, commit=False)
        if scope.channel == 'zernio' and provider_id and hasattr(module, 'zernio'):
            ext_ids = [str(provider_id)]
            if plat_id and plat_id != str(provider_id):
                ext_ids.append(plat_id)
            for eid in (extra_ids or []):
                if eid not in ext_ids:
                    ext_ids.append(eid)
            module.zernio.record_message_product(
                db, scope.store, scope.sender, ext_ids,
                product_id=_outgoing_product_id(payload, db, scope),
                direction='outgoing',
                text=text or '',
                image_url=image_url or '',
            )
        if text:
            module.save_conversation_message(db, scope.sender, 'assistant', text, commit=False)

    return send, record


def staff_confirmation(module, db, row, task_id):
    scope = scope_for(row)
    latest = module.latest_incoming_message(db, scope.sender)
    allowed = lambda scope: True  # Explicit staff action under the existing sender lock.
    send, record = delivery_callbacks(module, db, scope, latest.get('id'), allowed)
    with db:
        db.execute("""UPDATE sales_v2_order_tasks SET status='queued'
                      WHERE id=? AND scope=? AND kind='confirmation' AND status='rejected'""",
                   (task_id, scope.key))
    return deliver_confirmation(Store(db), scope, task_id, send, allowed, record=record, staff_override=True)


def schedule_live_followup(module, db, scope, entry, action):
    if action in {'withdrawn', 'cancelled', 'human', 'needs_review', 'service_failure'}:
        return None
    scheduler = getattr(module, 'schedule_followup_if_needed', None)
    if not callable(scheduler):
        return None
    store_ctx = getattr(module, '_current_store_id', None)
    token = store_ctx.set(scope.store) if store_ctx is not None else None
    try:
        get_settings = getattr(module, 'get_followup_settings', None)
        if callable(get_settings) and not (get_settings(db) or {}).get('enabled'):
            return None
        state = entry.store.snapshot(scope)['data']
        if state.get('order_id') and state.get('order_status') != 'cancelled':
            return None
        focus_id = state.get('focus_product_id')
        cart = state.get('cart') or []
        contact = state.get('contact') or {}
        has_buying_progress = bool(
            cart or focus_id or state.get('checkout_prompt') or state.get('purchase_event')
            or contact.get('phone') or contact.get('province') or contact.get('address')
        )
        if not has_buying_progress:
            return None
        product = None
        if focus_id:
            try:
                catalog = entry.load_catalog(scope.store)
                product = catalog.products.get(focus_id)
            except Exception:
                product = None
        if state.get('purchase_event') or (cart and state.get('checkout_prompt')) or contact.get('phone') or contact.get('address'):
            stage = 'checkout'
        elif cart or focus_id:
            stage = 'selection'
        else:
            stage = 'conversation'
        if stage in {'checkout', 'selection', 'conversation'}:
            min_score = 80 if stage == 'checkout' else (60 if stage == 'selection' else 40)
            if stage != 'conversation' or focus_id:
                try:
                    db.execute(
                        "UPDATE customers SET lead_score=MAX(COALESCE(lead_score,0), ?) WHERE sender_id=?",
                        (min_score, scope.sender),
                    )
                except Exception:
                    pass
        get_setting = getattr(module, 'get_app_setting', None)
        smart_on = (get_setting('sales_smart_followup_enabled', '1', db, scope.store) != '0') if callable(get_setting) else True
        if smart_on:
            try:
                raw_h = get_setting('sales_smart_followup_hours', '4', db, scope.store) if callable(get_setting) else '4'
                hours = int(str(raw_h or '4').strip())
            except (TypeError, ValueError):
                hours = 4
            hours = max(3, min(6, hours))
            delay_minutes = hours * 60
        else:
            delay_minutes = {'checkout': 20, 'selection': 60, 'conversation': 120}.get(stage)
        # Determine last open point for personalized follow-up wording.
        if contact.get('phone') and not contact.get('address'):
            open_point = 'contact.address'
        elif contact.get('address') and not contact.get('phone'):
            open_point = 'contact.phone'
        elif stage == 'checkout':
            open_point = 'contact.details'
        else:
            open_point = 'confirm'
        meta = {
            'source': 'sales_runtime_v2',
            'store_id': scope.store,
            'smart_followup': smart_on,
            'known_facts': dict(state.get('known_facts') or {}),
            'last_open_point': open_point,
        }
        return scheduler(db, scope.sender, stage=stage, product=product,
                         delay_minutes=delay_minutes, meta=meta)
    except Exception:
        return None
    finally:
        if token is not None:
            store_ctx.reset(token)


def drain(module, db, entry, scope, incoming_id, enabled):
    send, record = delivery_callbacks(module, db, scope, incoming_id, enabled)
    pending = db.execute('''SELECT id FROM sales_v2_order_tasks WHERE scope=? AND kind='confirmation'
                  AND status IN ('queued','sending','unknown','rejected') ORDER BY id LIMIT 1''', (scope.key,)).fetchone()
    if pending:
        status = deliver_confirmation(entry.store, scope, pending[0], send, enabled, record=record)['status']
        if status == 'order_changed':
            with db:
                db.execute("UPDATE sales_v2_order_tasks SET status='superseded' WHERE id=? AND status='queued'", (pending[0],))
            return ['rejected']
        elif status != 'accepted':
            return [status]
    results = deliver_replies(entry, scope, send, enabled, record=record)
    blocked = db.execute('''SELECT status FROM sales_v2_outbox WHERE scope=?
                            AND status IN ('sending','unknown','rejected') ORDER BY id LIMIT 1''', (scope.key,)).fetchone()
    return results or ([blocked[0]] if blocked else [])


def _record_ai_disabled_review(module, db, scope, latest, *, global_off):
    if module.get_app_setting('sales_ai_disabled_review_enabled', '1', db, scope.store) == '0':
        return None
    try:
        ev = dict(
            latest or {},
            sender_id=scope.sender,
            store_id=scope.store,
        )
        reason_code = 'ai_globally_disabled' if global_off else 'ai_disabled_for_conversation'
        return inbox_queries.upsert_ai_disabled_review(
            db,
            ev,
            global_off=global_off,
            reason_fallback=f'AI متوقف ({reason_code}); رسالة جديدة من الزبون تحتاج تدخل بشري',
            now=module.now_baghdad_iso(),
            commit=True,
        )
    except Exception:
        return None


def process(module, db, row, incoming_id, *, staff_retry=False, retry_attempt=0, use_backup_model=False):
    """Called with the existing per-conversation worker lock held."""
    scope = scope_for(row)
    latest = module.latest_incoming_message(db, scope.sender)
    if latest.get('id') != incoming_id:
        return dict(ok=True, reason='conversation_changed')
    if not configured(module, scope.store, scope.channel):
        return dict(ok=True, reason='ai_disabled')
    if not _platform_ai_enabled(module, db, scope.store, scope.sender):
        review_id = None
        if incoming_id > row['handled_id']:
            review_id = _record_ai_disabled_review(module, db, scope, latest, global_off=True)
        return dict(ok=True, reason='ai_disabled', human_review_id=review_id, store_ai_off=True)
    if not module.is_customer_ai_enabled(db, scope.sender):
        snap_data = Store(db).snapshot(scope)['data']
        resume_signal = can_auto_resume(
            db, scope.store, scope.sender, scope.key, snap_data,
            latest.get('text') or '', require_pause_row=True,
        )
        if not resume_signal:
            review_id = None
            if incoming_id > row['handled_id']:
                review_id = _record_ai_disabled_review(module, db, scope, latest, global_off=False)
            return dict(ok=True, reason='ai_disabled', human_review_id=review_id)
        resumed = module.set_customer_ai_enabled(
            db, scope.sender, True, reason='purchase_signal_resume', commit=True,
        )
        if not resumed or not module.is_customer_ai_enabled(db, scope.sender):
            review_id = None
            if incoming_id > row['handled_id']:
                review_id = _record_ai_disabled_review(module, db, scope, latest, global_off=False)
            return dict(ok=True, reason='ai_disabled', human_review_id=review_id)
        row = route(db, scope.sender)
        if not row:
            return dict(ok=True, reason='conversation_changed')
        try:
            snap_after = Store(db).snapshot(scope)
            def _record_resume(st):
                st['control_mode'] = 'active'
                st.pop('pause_reason', None)
                st.setdefault('activity', []).append(
                    dict(reason='purchase_signal_resume', signal=resume_signal, incoming_id=incoming_id)
                )
                st['activity'] = st['activity'][-25:]
                return dict(resumed=True, signal=resume_signal)
            Store(db).apply(
                scope, f'purchase-resume-live:{incoming_id}', snap_after['version'],
                dict(incoming_id=incoming_id, signal=resume_signal), _record_resume,
            )
        except Conflict:
            pass
        print(
            f"[PurchaseSignalResume] store={scope.store} sender={scope.sender} "
            f"incoming_id={incoming_id} signal={resume_signal}",
            flush=True,
        )

    def allowed(_scope):
        current = route(db, scope.sender)
        latest_id = db.execute("SELECT MAX(id) FROM messages WHERE sender_id=? AND direction='incoming'",
                               (scope.sender,)).fetchone()[0]
        return (current and current['control_revision'] == row['control_revision'] and latest_id == incoming_id
                and _platform_ai_enabled(module, db, scope.store, scope.sender)
                and module.is_customer_ai_enabled(db, scope.sender))

    def mark_handled():
        db.execute('UPDATE sales_v2_live_routes SET handled_id=MAX(handled_id,?) WHERE sender_id=?',
                   (incoming_id, scope.sender))

    def review(reason, result=None):
        result = result or {}
        pause = 'customer_requested_human' if result.get('reason') == 'customer_requested_human' else 'sales_runtime_review'
        with Store(db).transaction():
            if not allowed(scope):
                return dict(ok=True, reason='conversation_changed')
            review_id = result.get('review_id')
            if not review_id and result.get('action') == 'human':
                existing = db.execute("""SELECT id,reason FROM human_reviews WHERE sender_id=? AND store_id=?
                    AND status='pending' AND reason NOT LIKE 'تدقيق لون القطعة للطلب %' AND reason<>?
                    ORDER BY id DESC LIMIT 1""", (scope.sender, scope.store, checkout_net.REASON)).fetchone()
                if existing:
                    review_id = existing['id']
                    if 'customer_requested_human' in existing['reason']:
                        pause = 'customer_requested_human'
            if not review_id:
                review_id = module.create_human_review(db, dict(latest, sender_id=scope.sender), reason,
                                                       notify_telegram=False, commit=False)
            db.execute("UPDATE sales_v2_outbox SET status='unknown' WHERE scope=? AND status='sending'", (scope.key,))
            db.execute("""UPDATE sales_v2_order_tasks SET status='unknown'
                          WHERE scope=? AND kind='confirmation' AND status='sending'""", (scope.key,))
            module.set_customer_ai_enabled(db, scope.sender, False, reason=pause, commit=False)
            module.cancel_followups_for_sender(db, scope.sender, pause, commit=False)
            mark_handled()
        return dict(ok=True, needs_human=True, human_review_id=review_id, reason=pause)

    if incoming_id <= row['handled_id'] and not staff_retry:
        return dict(ok=True, reason='already_handled')
    staff_reply_id = db.execute(f"""SELECT COALESCE(MAX(COALESCE({delivery_state.REPLY_TO_SQL},id)),0)
        FROM messages WHERE sender_id=? AND store_id=?
        AND direction='outgoing' AND json_extract(CASE WHEN json_valid(raw_payload) THEN raw_payload ELSE '{{}}' END,
        '$.sender_type')='staff' AND {delivery_state.ANSWERED_SQL}""", (scope.sender, scope.store)).fetchone()[0]
    if staff_reply_id >= incoming_id:
        with db:
            mark_handled()
        return dict(ok=True, reason='already_answered')
    if staff_reply_id > 0:
        # If staff already replied after an older unresolved photo, don't let that
        # stale photo trap later customer messages in product_image_unresolved.
        try:
            snap_row = db.execute('SELECT data FROM sales_v2_scopes WHERE scope=?', (scope.key,)).fetchone()
            if snap_row:
                st = json.loads(snap_row[0])
                pending_id, _ = Runtime.pending_photo(st)
                if pending_id:
                    ev_row = db.execute('SELECT external_id FROM sales_v2_events WHERE scope=? AND id=?',
                                        (scope.key, pending_id)).fetchone()
                    m_ext = re.fullmatch(r'incoming:(\d+)(?::resume:\d+)?', ev_row[0]) if ev_row else None
                    if m_ext and int(m_ext[1]) < staff_reply_id:
                        st['resolved_photo_event'] = max(int(st.get('resolved_photo_event') or 0), pending_id)
                        with db:
                            db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (encode(st), scope.key))
        except Exception:
            pass
    external_id = f'incoming:{incoming_id}'
    prior = db.execute('''SELECT id,payload,external_id FROM sales_v2_events WHERE scope=? AND
                          (external_id=? OR external_id GLOB ?) ORDER BY id DESC LIMIT 1''',
                       (scope.key, external_id, external_id + ':resume:*')).fetchone()
    if (staff_retry or not prior) and delivery_state.answered_turn(db, scope.store, scope.sender, incoming_id):
        with db:
            mark_handled()
        return dict(ok=True, reason='already_answered')
    if module.outage_recovery.credit_out(module, db):
        # Not marked handled: the recovered turn reads everything written meanwhile.
        review_id = module.create_human_review(db, dict(latest, sender_id=scope.sender),
                                               module.outage_recovery.CREDIT_REASON, notify_telegram=False)
        return dict(ok=True, needs_human=True, human_review_id=review_id, reason='ai_credit_out')
    if staff_retry:
        uncertain = db.execute("SELECT 1 FROM sales_v2_outbox WHERE scope=? AND status IN ('sending','unknown')", (scope.key,)).fetchone()
        pending_confirmation = db.execute("""SELECT 1 FROM sales_v2_order_tasks WHERE scope=? AND kind='confirmation'
                                               AND status IN ('queued','sending','unknown','rejected')""", (scope.key,)).fetchone()
        if uncertain or pending_confirmation:
            return dict(ok=True, reason='delivery_needs_check', needs_human=True)
    if staff_retry and prior:
        committed = db.execute('''SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?''',
                               (scope.key, f'turn-v3:{prior["id"]}:done')).fetchone()
        if committed:
            # Resume the reply from the committed basket without replaying cart changes or booking.
            outcome = json.loads(committed[0])['outcome']
            if outcome['action'] != 'continue':
                return dict(ok=True, reason='already_handled')
            entry = make_entry(module, db, scope, allowed)
            snapshot = entry.store.snapshot(scope)
            version = snapshot['version']
            if outcome.get('photo_pending', 0) <= snapshot['data'].get('resolved_photo_event', 0):
                outcome.pop('photo_pending', None)
                outcome.pop('provisional_product', None)
                outcome.pop('latest_verified_image', None)
            try:
                if not allowed(scope):
                    return dict(ok=True, reason='conversation_changed')
                reply = entry.responses.prepare(scope, prior['id'], dict(outcome, state_version=version),
                                                retry_revision=row['control_revision'])
                if reply['action'] == 'missing_fact':
                    return review('معلومات المنتج تحتاج مراجعة', entry.handoff_fact(scope, prior['id'], version, reply))
                if reply['action'] == 'photo_review':
                    return review('تحتاج صورة المنتج إلى مراجعة')
                deliveries = drain(module, db, entry, scope, incoming_id, allowed)
            except (DecisionRejected, DecisionUnavailable) as exc:
                return review('تعذر إكمال الرد بعد إعادة التشغيل: ' + str(exc))
            except Conflict:
                if not allowed(scope):
                    return dict(ok=True, reason='conversation_changed')
                return review('تعذر استكمال الرد من حالة المحادثة الحالية')
            if any(status in {'sending', 'unknown', 'rejected'} for status in deliveries):
                return review('تحقق من قبول الرسالة لدى مزود الإرسال قبل إعادة المحاولة')
            with db:
                mark_handled()
            return dict(ok=True, action='continue', deliveries=deliveries,
                        reason=None if deliveries else 'already_handled')
        if db.execute('SELECT 1 FROM sales_v2_operations WHERE scope=? AND operation_key IN (?,?)',
                      (scope.key, f'turn-v3:{prior["id"]}', f'turn-v3:{prior["id"]}:booking')).fetchone():
            return dict(ok=True, reason='delivery_needs_check', needs_human=True)
        external_id += f':resume:{row["control_revision"]}'
    elif prior:
        external_id = prior['external_id']
    event, audio_pending = ((json.loads(prior['payload']), False) if prior
                            else pending_input(module, db, row, incoming_id, staff_reply_id))
    if staff_retry and not prior and incoming_id <= row['handled_id']:
        return dict(ok=True, reason='already_handled')
    if staff_retry and event['media_kind'] == 'image':
        references = event.get('media_ref') or []
        focus = Store(db).snapshot(scope)['data'].get('focus_product_id')
        if references and focus and all(db.execute('''SELECT 1 FROM manual_image_links WHERE store_id=?
                AND sender_id=? AND image_url=? AND product_id=?''', (scope.store, scope.sender, url, focus)).fetchone()
                for url in references):
            event.update(staff_verified_product=focus)
    if audio_pending and not sales_playbook.human_requested(event['text']):
        customer = db.execute('SELECT * FROM customers WHERE sender_id=? AND store_id=?',
                              (scope.sender, scope.store)).fetchone()
        voice_input = dict(latest, sender_id=scope.sender, text=event['text'])
        _, voice_review = module.inbound_voice.prepare(
            module, db, voice_input, incoming_id, dict(customer) if customer else {},
            module.get_conversation_history(db, scope.sender),
            after_id=max(row['first_incoming_id'] - 1, row['handled_id'], staff_reply_id))
        if voice_review:
            meta = voice_review.get('meta') or {}
            voice_reply = str(voice_review.get('reply') or '').strip()
            if voice_reply:
                send_fn, record_fn = delivery_callbacks(module, db, scope, incoming_id, allowed)
                part = dict(type='text', text=voice_reply)
                res_send = send_fn(part, f'voice-clarify:{incoming_id}')
                if res_send.get('accepted'):
                    with db:
                        record_fn(part, res_send.get('provider_id'))
            if meta.get('human_review_id'):
                with db:
                    mark_handled()
            return dict(ok=True, reason=meta.get('reason'), needs_human=bool(meta.get('human_review_id')),
                        human_review_id=meta.get('human_review_id'), reply=voice_reply)
        if not allowed(scope):
            return dict(ok=True, reason='conversation_changed')
        event, _ = pending_input(module, db, row, incoming_id, staff_reply_id)
    if event['media_kind'] == 'sticker' and not event['text']:
        with db:
            mark_handled()
        return dict(ok=True, reason='sticker')
    if not prior:
        staff_product_id = recent_staff_stock_conflict(module, db, scope, incoming_id, staff_reply_id)
        if staff_product_id:
            event['staff_sold_out_product'] = staff_product_id
    ad_info = event.get('ad') or {}
    if ad_info.get('ad_id') and any(ad_info.get(k) for k in ('image_url', 'video_url', 'source_url')) and hasattr(module, 'auto_link_ad_from_image'):
        try:
            module.auto_link_ad_from_image(scope.store, ad_info)
        except Exception as exc:
            print(f"[AutoAdLink] skipped for {scope.store}/{ad_info.get('ad_id')}: {exc}", flush=True)
    entry = make_entry(module, db, scope, allowed, use_backup_model=use_backup_model)
    try:
        if not prior:
            open_pasted_link(entry, scope, event)
            start_new_purchase(db, scope, incoming_id, event['text'], allowed)
        result = entry.receive(store_id=scope.store, channel=scope.channel, account_id=scope.account,
                               sender_id=scope.sender, message_id=external_id, **event)
        if result['action'] == 'superseded':
            return dict(ok=True, reason='conversation_changed')
        stays_active = result['action'] == 'needs_review' and entry.store.snapshot(scope)['data']['control_mode'] == 'active'
        if stays_active or (result['action'] == 'service_failure' and result.get('retryable')):
            if not stays_active and module.ai_transport.credit_refused():
                # Not marked handled: the outage recovery answers it once the credit is back.
                if not allowed(scope):
                    return dict(ok=True, reason='conversation_changed')
                review_id = module.create_human_review(db, dict(latest, sender_id=scope.sender),
                                                       module.outage_recovery.CREDIT_REASON, notify_telegram=False)
                return dict(ok=True, needs_human=True, human_review_id=review_id, reason='ai_credit_out')
            retry_enabled = module.get_app_setting('sales_service_failure_retry_enabled', '1', db, scope.store) != '0'
            if retry_enabled and retry_attempt < 1 and not stays_active:
                db.commit()
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    # A newer message has its own job; this retry would cancel it and then find
                    # the conversation changed, leaving both messages without an answer.
                    if module.latest_incoming_message(db, scope.sender)['id'] != incoming_id:
                        return dict(ok=True, reason='conversation_changed')
                    module.ai_jobs.enqueue(
                        db, scope.store, scope.sender, JOB_KIND,
                        {'incoming_id': incoming_id, 'retry_attempt': 1, 'use_backup_model': True},
                        f'{incoming_id}:retry1',
                        delay=45, commit=False,
                    )
                return dict(ok=True, retry_scheduled=True, retryable=True,
                            reason='transient_service_failure_retry_scheduled')
            # Second failure (or retries disabled): send ONE local wait message per incoming_id, then review.
            wait_sent = False
            wait_key = f'wait-msg:{incoming_id}'
            already_waited = db.execute(
                'SELECT 1 FROM sales_v2_outbox WHERE scope=? AND reply_key=? LIMIT 1',
                (scope.key, wait_key),
            ).fetchone()
            last_sent = db.execute("SELECT reply_key FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                                   (scope.key,)).fetchone()
            repeated = bool(last_sent and str(last_sent[0]).startswith('wait-msg:'))
            if retry_enabled and not already_waited and not repeated and not module.ai_transport.credit_refused():
                male = bool(entry.responses and entry.responses._customer_gender(scope, event['text']) == 'male')
                wait_part = dict(type='text', text='ثواني أخي وأرجعلك 🌷' if male else 'ثواني حبيبتي وأرجعلج 🌷')
                send_fn, record_fn = delivery_callbacks(module, db, scope, incoming_id, allowed)
                send_res = send_fn(wait_part, wait_key)
                if send_res.get('accepted'):
                    wait_sent = True
                    with Store(db).transaction():
                        snap_w = Store(db).snapshot(scope)
                        db.execute(
                            '''INSERT OR IGNORE INTO sales_v2_outbox
                               (scope,reply_key,part_index,state_version,payload,status,provider_id)
                               VALUES(?,?,0,?,?,'accepted',?)''',
                            (scope.key, wait_key, snap_w['version'], encode(wait_part), send_res.get('provider_id')),
                        )
                        tok_w = module._current_store_id.set(scope.store)
                        try:
                            module.save_message(
                                db, scope.sender, 'outgoing', 'text', wait_part['text'],
                                raw_payload=dict(
                                    sender_type='ai', _delivery_status='accepted',
                                    _partial_delivery_reply=1, _temporary_wait_notice=True,
                                    _reply_to_message_id=incoming_id,
                                    provider_id=send_res.get('provider_id'),
                                ),
                                commit=False,
                            )
                        finally:
                            module._current_store_id.reset(tok_w)
            with Store(db).transaction():
                if not allowed(scope):
                    return dict(ok=True, reason='conversation_changed')
                review_id = result.get('review_id') or module.create_human_review(
                    db, dict(latest, sender_id=scope.sender),
                    'تعذر مؤقت في نموذج الرد (سيُعاد تلقائياً مع رسالة الزبون التالية)',
                    notify_telegram=False, commit=False,
                )
                mark_handled()
            response = dict(ok=True, needs_human=True, retryable=True, wait_message_sent=wait_sent,
                            human_review_id=review_id, reason='transient_service_failure')
        elif result['action'] in {'human', 'needs_review', 'service_failure'}:
            response = review('محرك البيع يحتاج مراجعة الموظف', result)
        else:
            deliveries = drain(module, db, entry, scope, incoming_id, allowed)
            if any(status in {'sending', 'unknown', 'rejected'} for status in deliveries):
                response = review('تحقق من قبول الرسالة لدى مزود الإرسال قبل إعادة المحاولة')
            elif (not deliveries and result.get('action') not in {'already_handled', 'superseded', 'skipped'}
                  and (result.get('reply') or {}).get('action') != 'skipped'
                  and not delivery_state.answered_turn(db, scope.store, scope.sender, incoming_id)):
                response = review('تعذر إرسال رد تلقائي؛ تحويل فوري للموظف: empty_delivery', result)
            else:
                response = dict(ok=True, action=result['action'], deliveries=deliveries)
        notify_orders(module, db, scope)
        if response.get('ok') and not response.get('needs_human') and response.get('deliveries'):
            schedule_live_followup(module, db, scope, entry, result.get('action'))
        with db:
            mark_handled()
        return response
    except Conflict as exc:
        if str(exc) in {'turn_superseded','state_version_changed','reply_superseded_or_paused',
                        'response_superseded','human_control_active'} or not allowed(scope):
            return dict(ok=True, reason='conversation_changed')
        return review('تعذر إكمال خطوة في محرك البيع؛ راجع المحادثة')
