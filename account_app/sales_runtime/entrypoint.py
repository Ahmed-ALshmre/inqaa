"""Explicit integration boundary for normalized Chatwoot/Zernio events.

Channel adapters determine actor/account/store from trusted routing metadata,
never from customer text. Existing webhook processing is not enabled by import.
"""
import json
import re

from .cart import Catalog
from .backup import BackupFailed, BackupSuperseded, failure_code
from .contact import capture as capture_contact, declarations
from .facts import only_same_day_question
from .intent import explicit_cancellation, exchange_or_return_request
from .photo_orders import requests_two_photos
from .orders import Orders, migrate_tasks, CONFIRMATION
from .purchase_signal import can_auto_resume, is_blocked_handoff
from .runtime import Runtime
from .store import Store, Scope, Conflict
from .contracts import DecisionRejected, DecisionUnavailable,ServiceRequired
from .. import checkout, variant_inventory


class Entrypoint:
    def __init__(self, db, load_products, delivery_fee, decide, confirmation=CONFIRMATION,
                 media=None, writer=None,policy_loader=None,backup=None,allow_write=None,on_booking=None,
                 text_reference=None, product_photos=None, on_photo_focus=None, history_loader=None):
        self.store = Store(db)
        from .catalog_answers import enrich
        self.load_catalog = lambda store: Catalog(
            store, variant_inventory.with_stock(db, store, enrich(db, store, load_products(store))))
        from .policies import view
        self.policy_loader=lambda sid:view(sid,confirmation,delivery_fee,policy_loader(sid) if policy_loader else None)
        from .gateway import BACKUP_MODEL, BackupGateway, DecisionGateway
        if backup is None and isinstance(decide, DecisionGateway) and decide.model != BACKUP_MODEL:
            backup = BackupGateway(decide.api_key, decide.post)
        self.runtime = Runtime(self.store, self.load_catalog,
                               Orders(self.store, self.load_catalog, delivery_fee, confirmation,
                                      allow_write=allow_write, on_booking=on_booking),
                               decide,self.policy_loader,backup=backup,text_reference=text_reference,
                               on_photo_focus=on_photo_focus, history_loader=history_loader)
        self.media = media
        from .response import Responses
        self.responses = Responses(self.store,self.load_catalog,writer,self.policy_loader,backup=backup,
                                    product_photos=product_photos, history_loader=history_loader,
                                    allow_write=allow_write) if writer else None

    def migrate(self):
        self.store.migrate()
        migrate_tasks(self.store.db)
        from .. import product_questions
        product_questions.init(self.store.db)
        self.store.db.commit()

    def receive(self, **kwargs):
        try:
            return self._receive(**kwargs)
        except BackupSuperseded:
            return dict(action='superseded', reply='')
        except ServiceRequired as exc:
            scope=Scope(kwargs['store_id'],kwargs['channel'],kwargs['account_id'],kwargs['sender_id'])
            event=self.store.db.execute('SELECT id FROM sales_v2_events WHERE scope=? AND external_id=?',(scope.key,kwargs['message_id'])).fetchone()
            return self.handoff_service(scope,event[0],exc.kind)
        except (DecisionRejected,DecisionUnavailable) as exc:
            scope=Scope(kwargs['store_id'],kwargs['channel'],kwargs['account_id'],kwargs['sender_id'])
            row=self.store.db.execute('SELECT id FROM sales_v2_events WHERE scope=? AND external_id=?',
                                      (scope.key,kwargs['message_id'])).fetchone()
            if not row:raise
            return self.record_failure(scope,row[0],exc)

    def record_failure(self,scope,event_id,error):
        import time
        from datetime import datetime
        from zoneinfo import ZoneInfo
        rejected=isinstance(error,DecisionRejected)
        category='invalid_decision' if rejected else 'provider_unavailable'
        incident_code = failure_code(error)
        if isinstance(error, BackupFailed) and error.__cause__:
            incident_code += ':' + failure_code(error.__cause__)
        snap=self.store.snapshot(scope)
        if not rejected:
            # An outage must not stale an already committed turn/writer input.
            with self.store.transaction():
                self.store.db.execute('''INSERT INTO sales_v2_incidents
                    (scope,event_id,category,error_code,created_at) VALUES(?,?,?,?,?)
                    ON CONFLICT(scope,event_id,category) DO UPDATE SET error_code=excluded.error_code''',
                    (scope.key,event_id,category,incident_code,time.time()))
            return dict(action='service_failure',error_code=str(error),review_id=None,retryable=True,reply='')
        latest=self.store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",(scope.key,)).fetchone()[0]
        if latest!=event_id:return dict(action='superseded',reply='')
        def handle(state):
            if self.runtime.orders.allow_write and not self.runtime.orders.allow_write(scope):
                raise Conflict('turn_superseded')
            review_id=None
            if rejected:
                review_id=self.store.db.execute('''INSERT INTO human_reviews
                    (sender_id,store_id,message_text,reason,status,created_at) VALUES(?,?,?,?,'pending',?)''',
                    (scope.sender,scope.store,self.store.evidence(scope,event_id)['payload'].get('text',''),
                     'مراجعة تقنية بعد استنفاد تصحيح القرار: '+str(error),
                     datetime.now(ZoneInfo('Asia/Baghdad')).isoformat())).lastrowid
                state['control_mode']='human'
            self.store.db.execute('''INSERT INTO sales_v2_incidents
                (scope,event_id,category,error_code,review_id,created_at) VALUES(?,?,?,?,?,?)''',
                (scope.key,event_id,category,incident_code,review_id,time.time()))
            return dict(action='needs_review' if rejected else 'service_failure',error_code=str(error),
                        review_id=review_id,retryable=not rejected,reply='')
        return self.store.apply(scope,f'failure:{event_id}:{category}',snap['version'],
                                dict(category=category),handle)['result']

    def _receive(self, *, store_id, channel, account_id, sender_id, message_id,
                text='', ad=None, media_kind='text', actor='customer', ai_enabled=True, media_ref=None,
                staff_sold_out_product=None, staff_verified_product=None, photo_sizes=None,
                quoted_message=None, photo_sources=None):
        if channel not in {'chatwoot', 'zernio'}:
            raise ValueError('unsupported_channel')
        if media_kind not in {'text', 'image', 'sticker', 'video', 'audio', 'file'}:
            raise ValueError('unsupported_media')
        scope = Scope(store_id, channel, account_id, sender_id)
        payload = dict(text=text, ad=ad or {}, media_kind=media_kind, media_ref=media_ref)
        if media_kind == 'image' and photo_sizes:
            from .photo_orders import caption_size
            payload['photo_sizes'] = [caption_size(label) for label in photo_sizes[:8]]
        if media_kind == 'image' and isinstance(photo_sources, dict) and photo_sources:
            clean_sources = {}
            for p_url, meta in list(photo_sources.items())[:8]:
                if isinstance(p_url, str) and p_url.strip() and isinstance(meta, dict):
                    entry_src = {}
                    if isinstance(meta.get('local_id'), int):
                        entry_src['local_id'] = meta['local_id']
                    if isinstance(meta.get('platform_id'), str) and meta['platform_id'].strip():
                        entry_src['platform_id'] = meta['platform_id'].strip()[:500]
                    if meta.get('native_reply'):
                        entry_src['native_reply'] = True
                    if entry_src:
                        clean_sources[p_url.strip()] = entry_src
            if clean_sources:
                payload['photo_sources'] = clean_sources
        if staff_sold_out_product:
            payload['staff_sold_out_product'] = staff_sold_out_product
        if staff_verified_product:
            payload['staff_verified_product'] = staff_verified_product
        if isinstance(quoted_message, dict) and (quoted_message.get('product_id') or quoted_message.get('text')):
            payload['quoted_message'] = {
                k: quoted_message.get(k)
                for k in ('id', 'product_id', 'direction', 'text', 'image_url')
                if quoted_message.get(k)
            }
        event = self.store.append(scope, message_id, kind='message', actor=actor, payload=payload)
        if event['duplicate']:
            latest = self.store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",
                                           (scope.key,)).fetchone()[0]
            if event['id'] != latest:
                return dict(action='superseded', event_id=event['id'])
        if actor == 'staff':
            self.store.set_control(scope, f"staff:{event['id']}", self.store.snapshot(scope)['version'],
                                   event['id'], 'human')
            return dict(action='human', event_id=event['id'])
        if actor != 'customer' or not ai_enabled:
            return dict(action='skipped', event_id=event['id'])
        state = self.store.snapshot(scope)['data']
        if state['control_mode'] != 'active':
            resume_signal = can_auto_resume(
                self.store.db, store_id, sender_id, scope.key, state, text,
                require_pause_row=False,
            )
            if not resume_signal:
                return dict(action='human', event_id=event['id'])
            snap_now = self.store.snapshot(scope)
            def _resume_control(st):
                st['control_mode'] = 'active'
                st.pop('pause_reason', None)
                if st.get('handoff_reason') and not is_blocked_handoff(st.get('handoff_reason')):
                    st.pop('handoff_reason', None)
                st.setdefault('activity', []).append(
                    dict(reason='purchase_signal_resume', signal=resume_signal, event_id=event['id'])
                )
                st['activity'] = st['activity'][-25:]
                return dict(control_mode='active', reason='purchase_signal_resume', signal=resume_signal)
            self.store.apply(
                scope, f"purchase-resume:{event['id']}", snap_now['version'],
                dict(event_id=event['id'], signal=resume_signal), _resume_control,
            )
            state = self.store.snapshot(scope)['data']
        from .. import conversation_quality,sales_answers,sales_playbook,checkout,product_variants
        import re
        clean=checkout.normalized(text)
        identity_typo=(re.search(r'ذكاء\s*(?:ا?صطناع\w*|صناعي)',clean) and
                       re.search(r'يرد|مخلي|انت|انتي|بوت',clean) and not re.search(r'صور|اعلان|فيديو',clean))
        if sales_playbook.human_requested(text) or identity_typo:
            return self.handoff_service(scope,event['id'],'customer_requested_human')
        meta_prepurchase_return_faq = bool(
            not state.get('order_id')
            and not re.search(
                r'اجاني|وصلني|جاني|جتني|غلط|مبدلين|تالف|مشكوك|طلبي|حجزي|اشتريت|استلمت|رجعيلي|رجعولي',
                clean,
            )
            and (
                re.search(r'هل\s+يمكنن[يى]\s+ارجاع\s+المنتج', clean)
                or (re.search(r'(?:اذا|لو|في حال)\s+(?:ال)?(?:قياس|مقاس)\w*\s+ما\s*(?:ي?رهم|ناسب|يناسب|ضبط|طابق)\w*\s+(?:ا?رجع|يرجع|ترجع)\w*', clean)
                    and not re.search(r'وصلت|استلم|دفعت|بعد\s+الدفع|تبديل|استبدال|بدل|البارح|امس', clean))
                or (
                    (re.search(r'(?:بيد|مع|ويا|وياه|كدام|قدام|بوجود)\s+(?:ال)?مندوب', clean)
                     or re.search(r'(?:بدون|بلا)\s*(?:ما\s*)?(?:ا?دفع|يدفع|ندفع)\s*(?:ال)?توصيل', clean))
                    and re.search(r'اشكال|ما\s*عجب|ماعجب|ما\s*رهم|مارهم|ما\s*يناسب|ما\s*صار|ماصار|صغير|كبير|فحص|قيس|قياس', clean)
                    and not re.search(r'استبدال|تبديل|نبدل|ابدل|تبدل', clean)
                )
            )
        )
        if exchange_or_return_request(text, has_order=bool(state.get('order_id'))) and not meta_prepurchase_return_faq:
            return self.handoff_service(scope, event['id'], 'exchange_or_return')
        prior_order = bool(re.search(
            r'عندي\s+طلب|وين\s+(?:صار(?:و|ت)?|طلبي)|طلع\s+طلب|متابع[ةه]\s+طلب|ما\s*وصل\s+(?:ال)?طلب|تاخر\s+(?:ال)?طلب|'
            r'(?:طلبت|وصيت|حجزت|طلب\s+قبل).{0,35}(?:قبل|يومين|ايام|البارحه|البارحة|بعده)|'
            r'(?:من|يوم)\s+(?:يوم\s+)?(?:السبت|الاحد|الاثنين|الثلاثاء|الاربعاء|الخميس|الجمع[هة])\s+(?:وصيت|حجزت|طلبت)|'
            r'(?:حجزت|طلبت|وصيت)\s+(?:يوم\s+)?(?:السبت|الاحد|الاثنين|الثلاثاء|الاربعاء|الخميس|الجمع[هة])|'
            r'(?:دزيت(?:ي|وا)?|شحنت(?:ي|وا)?|بعثت(?:ي|وا)?)\s+(?:(?:ال)?طلب(?:ي|ج)?|الطلبي[هة])|'
            r'صار.{0,15}(?:يوم|اسبوع).{0,30}(?:ال)?طلب|من\s+(?:طلبن[ا]ها|طلبته|طلبتها)|'
            r'(?:الطلب|الطلبيه|الطلبية)\s+القديم[هة]?|(?:من\s+)?نستونه\s+كل\s+يوم|'
            r'(?:شو\s+|ليش\s+|لحد\s+هسه\s+|لهسه\s+)?(?:ما\s*|م)وصل(?:ت|ن|ني|تني|نا|و|وا)(?!\w)|'
            r'لهسه\s+ماكو\s+(?:ال)?(?:طلب|طلبي|حجز)|ما\s*اج(?:ى|ه|ت|ني|تني)\s+(?:ال)?(?:طلب|طلبي)', clean))
        tracking = checkout.is_existing_order_followup(text) or bool(state.get('order_id') and
            sales_answers.same_day_delivery(text)) or bool(re.search(
            r'(?:شوكت|يمتى|متى)\s+(?:راح\s+)?(?:يوصل|توصل)\s+(?:ال)?طلب(?!\w)', clean))
        has_contact_now = bool(declarations(text, state['contact']))
        sending_checkout = (
            not state.get('order_id') and not prior_order
            and (
                has_contact_now
                or (state['cart'] and (state.get('purchase_event') or state.get('checkout_prompt')))
            )
        )
        if explicit_cancellation(text) and not state.get('order_id'):
            return self.handoff_service(scope, event['id'], 'order_cancellation')
        hypothetical_order = bool(re.search(
            r'(?<!\w)(?:اذا|لو)\s+(?:طلبت|حجزت|اوصي|وصيت|اطلب|احجز)(?!\w)', clean))
        looking_for_order = bool(
            state.get('order_id')
            or (not hypothetical_order and re.search(
                r'(?<!\w)(?:طلبي|حجزي)(?!\w)|'
                r'(?:وين|اين|نسيتون[يى]).{0,18}(?:ال)?طلب|'
                r'(?:ما\s*|م)وصل(?:ني|تني|نا|ت|ن|ل)?(?:\s*(?:ال)?طلب)?(?!\w)|'
                r'لهسه\s+ماكو\s*(?:ال)?(?:طلب|طلبي|حجز)|'
                r'(?:شوكت|اشوكت|يمتى|متى)\s+يجي\s+(?:ال)?طلب|'
                r'حجزت.{0,28}(?:انتظر|يوصل|يمتى|متى|وين)|'
                r'ما\s*(?:راح\s*)?(?:تبعث|تدز|ترسل|توصل)\w*.{0,18}(?:ال)?طلب',
                clean,
            ))
        )
        delay_complaint = bool(not hypothetical_order and re.search(
            r'(?:مو\s+)?صار(?:لي|\s+لي)?\s+(?:.{0,20}\s+)?(?:يومين|يوم(?:ا|اً)?|ايام|اسبوع|اسبوعين)(?!\w)'
            r'|كل\s+مر[هة]\s+(?:ت)?عيدولي\s+نفس\s+الكلام|(?:خوم|معقول)\s+(?:ا)?ضل\s+انتظر'
            r'|نسيتون[يى].{0,18}(?:ال)?طلب|حجزت.{0,28}انتظر\s+يوصل|(?:ما\s*|م)وصل(?:ني|تني|نا|ت|ن|ل)?(?:\s*(?:ال)?طلب)?(?!\w)'
            r'|(?:شوكت|اشوكت|يمتى|متى)\s+(?:يجي|يوصل|يصل|توصل|تصل)\s+(?:ال)?طلب'
            r'|(?:طلبي|حجزي|الطلب)\s+(?:ماكو|ما\s*ا*ج[ىاهة]|ما\s*وصل|وين[هة]?|تاخر|ات[اأ]خر)'
            r'|(?:ماكو|وين|ما\s*ا*ج[ىاهة]|ما\s*وصل)\s+(?:طلبي|حجزي|الطلب)|لهسه\s+ماكو'
            r'|(?:اذا|اذه|لو)\s+(?:ما\s*(?:وصل|جه|اجه|اجاني)).{0,25}(?:ارفض|ارفظ|ماريد|ما\s*اريد|الغي)'
            r'|(?:هسه|صار)\s+(?:اجه\s+)?(?:ليل|الليل)|بعد\s+شوكت\s+يجي|(?:لا\s+)?بعد\s+ما\s*اتصل', clean))
        carrier_request = bool(re.search(
            r'(?:اتصل(?:ي|و|وا)?|بلغ(?:ي|و|وا)?|تواصل(?:ي|و|وا)?)\s+(?:وي[هةا]?|مع|على|ع|ب)?\s*(?:ال)?مندوب|'
            r'(?:لا+[،,]?\s+)?خلي\s+(?:يدز\w*|يوصل\w*|يسلم\w*)\s+ل', clean))
        if (delay_complaint or tracking or carrier_request) and not sending_checkout and not looking_for_order:
            looking_for_order = self.store.db.execute("""SELECT 1 FROM orders
                WHERE store_id=? AND sender_id=? AND julianday(created_at)>=julianday('now','-30 days')
                  AND LOWER(COALESCE(status,'new')) NOT IN ('cancelled','canceled','ملغي','delivered','returned')
                LIMIT 1""", (store_id, sender_id)).fetchone() is not None
        # Immediate post-booking pure delivery-ETA question (e.g., "شوكت يوصل الطلب" right after booking):
        # answer with the store's delivery_time window instead of falsely escalating to order_tracking.
        if (state.get('order_id') and media_kind == 'text'
                and str(state.get('order_status') or 'new').lower() not in {'cancelled', 'canceled', 'ملغي'}
                and not prior_order and not carrier_request and not explicit_cancellation(text)
                and not sales_answers.same_day_delivery(text)
                and re.fullmatch(
                    r'(?:(?:السلام\s+عليكم|سلام\s+عليكم|عيني|حبيبتي|حياتي|بلا\s+زحم[ةه]|لو\s+سمحت(?:ي)?|بس|طيب|زين|اوكي?)\s*)*'
                    r'(?:شوكت|اشوكت|يمت[ىه]|متى|كم\s+يوم|شكد\s+ياخذ|بعد\s+شكد)\s+'
                    r'(?:راح\s+)?(?:يجي|يوصل(?:ني|نا)?|يصل|توصل(?:ني)?|تصل|ويوصل)'
                    r'(?:\s+(?:ال)?(?:طلب|طلبي|طلبي[ةه]|الطلبي[ةه]|حجز|حجزي|توصيل))?'
                    r'(?:\s*(?:عيني|حبيبتي|حياتي|بلا\s+زحم[ةه]|لطفا|شكرا|شكراً|🌸|🌹|🙏))*[؟?!.\s]*',
                    clean,
                )):
            fresh_order = False
            try:
                ord_row = self.store.db.execute(
                    'SELECT created_at FROM orders WHERE id=? AND store_id=?',
                    (state['order_id'], store_id),
                ).fetchone()
                if ord_row and ord_row[0]:
                    from datetime import datetime, timezone
                    raw_ts = str(ord_row[0]).strip().replace('Z', '+00:00')
                    dt = datetime.fromisoformat(raw_ts)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    age_sec = abs((datetime.now(timezone.utc) - dt.astimezone(timezone.utc)).total_seconds())
                    fresh_order = age_sec <= 1800
            except Exception:
                fresh_order = False
            if fresh_order and self.responses and (self.responses.policy_loader(store_id) or {}).get('delivery_time'):
                outcome = dict(action='order_eta', state_version=self.store.snapshot(scope)['version'])
                return dict(action='order_eta', reply=self.responses.prepare(scope, event['id'], outcome))
        if (state.get('order_status') == checkout.COLOR_REVIEW_STATUS and media_kind == 'text'
                and not (prior_order or delay_complaint or carrier_request or explicit_cancellation(text))
                and not re.search(r'طلب|حجز|مندوب|يوصل|شحن|توصيل|تغيير|تبديل|بدلي', clean)
                and re.search(r'شوفني|دزي|ارسل|وين|صور', clean)
                and (product_variants.requested(text)['colors'] or re.search(r'الوان|اللون', clean))
                and self.responses):
            row = self.store.db.execute('SELECT status FROM orders WHERE id=? AND store_id=? AND sender_id=?',
                                        (state['order_id'], store_id, sender_id)).fetchone()
            if row and row[0] == checkout.COLOR_REVIEW_STATUS:
                outcome = dict(action='order_status', state_version=self.store.snapshot(scope)['version'],
                               status=row[0], held_palette=True)
                return dict(action='order_status', reply=self.responses.prepare(scope, event['id'], outcome))
        if prior_order or ((tracking or delay_complaint or carrier_request) and looking_for_order and not sending_checkout
                           and not explicit_cancellation(text)):
            return self.handoff_service(scope,event['id'],'order_tracking')
        if state.get('order_id') and media_kind == 'text' and conversation_quality.booking_status_question(text):
            row = self.store.db.execute('SELECT status FROM orders WHERE id=? AND store_id=? AND sender_id=?',
                                        (state['order_id'], store_id, sender_id)).fetchone()
            if row and self.responses:
                outcome = dict(action='order_status', state_version=self.store.snapshot(scope)['version'],
                               status=row[0])
                return dict(action='order_status', reply=self.responses.prepare(scope, event['id'], outcome))
        if not text.strip() and media_kind == 'text':
            return dict(action='skipped', event_id=event['id'])
        # A sticker is social context, never a request for product recognition.
        # Image/video interpretation must be supplied by an explicit media adapter.
        if media_kind in {'image', 'video', 'audio', 'file'}:
            if media_kind == 'image' and staff_verified_product == state.get('focus_product_id') and staff_verified_product:
                return self.finish_turn(scope, event['id'])
            if self.media is None:
                return dict(action='needs_media_adapter', event_id=event['id'])
            saved = self.store.snapshot(scope)
            observed = saved['data'].get('media_observations', {}).get(str(event['id']))
            if observed is None:
                catalog = self.load_catalog(store_id)
                observed = self.media(scope, media_kind, media_ref, list(catalog.products.values()))
                if not isinstance(observed, dict) or observed.get('status') not in {
                        'matched','ambiguous','unknown','unavailable','sticker','unsupported','contact_image'}:
                    raise ValueError('invalid_media_result')
                candidates = observed.get('product_ids', [])
                if not isinstance(candidates,list) or len(candidates)>10:
                    raise ValueError('invalid_media_candidates')
                for product_id in candidates:
                    if product_id not in catalog.products:
                        raise Conflict('product_not_available_in_store')
                if observed['status']=='matched' and len(candidates)!=1:
                    raise ValueError('media_match_requires_one_product')
                status = observed['status']
                if status == 'unsupported' and media_kind in {'file', 'video'}:
                    status = 'unknown'
                clean = dict(status=status, product_ids=candidates)
                positions = observed.get('positions')
                if (isinstance(positions, list) and isinstance(media_ref, list)
                        and len(positions) == len(media_ref) <= 8 and all(isinstance(item, dict) for item in positions)):
                    clean['positions'] = [
                        dict(sticker=True) if position.get('sticker') else
                        dict(contact_image=True) if position.get('contact_image') else dict(
                            product_id=position.get('product_id'), color=product_variants.single_color(position.get('color')),
                            fingerprint=position.get('fingerprint')) if position.get('product_id') in candidates else {}
                        for position in positions
                    ]
                    clean['product_ids'] = list(dict.fromkeys(
                        [p['product_id'] for p in clean['positions'] if p.get('product_id')] + list(candidates)))
                if observed.get('unmatched_count') and not clean.get('positions'):
                    clean['partial_album'] = True
                if observed.get('verified_pair') is True and clean['status'] == 'ambiguous' and len(set(candidates)) == 2:
                    clean['verified_pair'] = True
                latest = observed.get('latest_match')
                last_position = next((p for p in reversed(clean.get('positions', [])) if not p.get('sticker')), {})
                if clean['status'] == 'ambiguous' and latest in candidates and (
                        candidates == [latest] or last_position.get('product_id') == latest):
                    clean['latest_match'] = latest
                color = product_variants.single_color(observed.get('observed_color'))
                if clean['status'] == 'matched' and color:
                    clean['observed_color'] = color
                img_contact = observed.get('contact')
                if isinstance(img_contact, dict):
                    verified_img_contact = {}
                    if img_contact.get('phone'):
                        ph = checkout.phone_number(img_contact['phone'])
                        if ph:
                            verified_img_contact['phone'] = ph
                    if img_contact.get('province'):
                        verified_img_contact['province'] = str(img_contact['province']).strip()[:80]
                    if img_contact.get('address'):
                        verified_img_contact['address'] = str(img_contact['address']).strip()[:500]
                    if verified_img_contact:
                        clean['contact'] = verified_img_contact
                def remember(state):
                    state.setdefault('media_observations', {})[str(event['id'])] = clean
                    if clean.get('contact'):
                        state.setdefault('contact', {})
                        state.setdefault('contact_events', {})
                        for field, val in clean['contact'].items():
                            if val:
                                state['contact'][field] = val
                                state['contact_events'][field] = event['id']
                    return dict(media=clean)
                self.store.apply(scope,f"media:{event['id']}",saved['version'],dict(event_id=event['id']),remember)
                observed = clean
            if observed['status'] == 'sticker':
                return dict(action='skipped', event_id=event['id'])
            if observed['status'] == 'contact_image':
                return self.finish_turn(scope, event['id'])
            if observed['status'] == 'unsupported':
                return self.handoff_service(scope, event['id'], 'media_type_requires_staff')
            if media_kind == 'image' and isinstance(media_ref, list) and len(media_ref) > 8:
                capture_contact(self.store, scope, event['id'], self.runtime.orders.allow_write)
                return self.clarify_image(scope, event['id'], multiple=True)
            if observed['status'] != 'matched':
                capture_contact(self.store, scope, event['id'], self.runtime.orders.allow_write)
                current = self.store.snapshot(scope)['data']
                reference = self.runtime.reference_for(scope, self.load_catalog(store_id), current,
                                                       dict(text=text, ad=ad, media_kind=media_kind, observation=observed))
                if media_kind == 'image' and only_same_day_question(text):
                    return self.finish_turn(scope, event['id'])
                if (media_kind == 'image' and observed.get('positions')
                        and (requests_two_photos(text) or sum(bool(size) for size in photo_sizes or ()) >= 2)):
                    return self.finish_turn(scope, event['id'])
                if observed.get('verified_pair') and not current.get('order_id') and self.runtime.requested_photo_pair(
                        scope, event['id'], current, checkout.normalized(text)):
                    return self.finish_turn(scope, event['id'])
                obs_matched = list(dict.fromkeys(observed.get('product_ids') or []))
                if (len(obs_matched) >= 2 and not current.get('order_id')
                        and self.runtime.resolved_multi_photo_picks(
                            self.load_catalog(store_id), obs_matched, checkout.normalized(text),
                            has_contact=bool(declarations(text, current.get('contact') or {})),
                            on_photo_turn=True,
                        )):
                    return self.finish_turn(scope, event['id'])
                if reference['status'] in {'known', 'multiple', 'provisional', 'unavailable'}:
                    return self.finish_turn(scope, event['id'])
                previous_image = max((int(key) for key in saved['data'].get('media_observations', {})
                                      if int(key) < event['id']), default=0)
                asked = self.store.db.execute("""SELECT reply.payload FROM sales_v2_outbox AS reply
                    JOIN sales_v2_events AS prior ON prior.scope=reply.scope AND prior.id=?
                    JOIN sales_v2_events AS current ON current.scope=reply.scope AND current.id=?
                    WHERE reply.scope=? AND reply.status='accepted' AND reply.reply_key=?
                    AND current.received_at-prior.received_at<=1800
                    AND json_extract(reply.payload,'$.question_stage') IS NOT NULL ORDER BY reply.id DESC LIMIT 1""",
                    (previous_image, event['id'], scope.key, f'clarify-image:{previous_image}')).fetchone()
                multiple_imgs = isinstance(media_ref, list) and len(media_ref) > 1
                matched_ids = list(dict.fromkeys(observed.get('product_ids') or []))
                asked_stage = json.loads(asked[0]).get('question_stage') if asked else None
                if asked and not matched_ids:
                    if asked_stage == 'product-detail':
                        return self.clarify_image(scope, event['id'], stage='photo-link', unreadable=True)
                    return self.handoff_service(scope, event['id'], 'product_image_unresolved')
                if media_kind in {'file', 'video'}:
                    return self.clarify_image(scope, event['id'], stage='photo-link', unreadable=True)
                if media_kind == 'image' and not multiple_imgs and observed.get('status') == 'unknown':
                    return self.clarify_image(scope, event['id'], stage='product-detail', unreadable=False)
                return self.clarify_image(
                    scope, event['id'], multiple=multiple_imgs or len(matched_ids) >= 2,
                    matched_product_ids=matched_ids or None,
                )
        return self.finish_turn(scope, event['id'])

    def finish_turn(self, scope, event_id):
        outcome = self.runtime.turn(scope, event_id)
        deadlines = [c for c in self.store.snapshot(scope)['data']['conditions'] if c.get('kind') == 'delivery_deadline']
        if deadlines:
            from .. import sales_answers as _sa
            def _is_hard_deadline(cond):
                txt = checkout.normalized(cond.get('text') or '')
                has_hour_slot = bool(re.search(
                    r'الصبح|قبل\s+الظهر|بعد\s*(?:الساع[هة]\s*)?(?:ال)?\s*\d|قبل\s*(?:الساع[هة]\s*)?(?:ال)?\s*\d',
                    txt,
                ))
                if has_hour_slot:
                    return True
                # Same-day delivery conditions (e.g. "أريده بشرط التوصيل اليوم" / "إذا يوصل اليوم") must ALWAYS
                # receive an honest 24h-2d reply (keeping the condition active so auto-booking stays blocked)
                # rather than going silent!
                if self.responses is not None and _sa.same_day_delivery(txt):
                    return False
                return bool(re.search(r'ضروري|لازم', txt))
            hard_deadline = self.responses is None or any(_is_hard_deadline(c) for c in deadlines)
            if hard_deadline:
                return self.handoff_service(scope, event_id, 'delivery_deadline')
            # Soft occasion/same-day request: reply honestly with the 24h-2d window
            # while keeping the condition active so auto-booking stays blocked until customer confirms!
            outcome = dict(outcome, soft_delivery_deadline=True)
        if self.responses:
            reply=self.responses.prepare(scope,event_id,outcome)
            if reply['action']=='missing_fact':
                return self.handoff_fact(scope,event_id,outcome['state_version'],reply)
            if reply['action'] == 'photo_review':
                return self.handoff_service(scope, event_id, 'product_image_unresolved')
            if reply['action'] == 'skipped' and outcome.get('photo_pending'):
                from .contact import contact_only
                text = self.store.evidence(scope, event_id)['payload'].get('text', '')
                if text.strip() and not checkout.is_confirmation(text) and not contact_only(text):
                    return self.handoff_service(scope, event_id, 'product_image_unresolved')
            return dict(outcome,reply=reply)
        return outcome

    def clarify_image(self, scope, event_id, *, multiple=False, stage='product-detail', unreadable=False, matched_product_ids=None):
        """Keep an unresolved picture out of the checkout tools."""
        if not self.responses:
            return dict(action='media_unresolved', event_id=event_id)
        version = self.store.snapshot(scope)['version']
        self.responses.prepare(scope, event_id, dict(
            action='media_unresolved', state_version=version,
            multiple_images=multiple, photo_stage=stage, unreadable_photo=unreadable,
            matched_product_ids=matched_product_ids or [],
        ))
        return dict(action='media_unresolved', event_id=event_id)

    def handoff_fact(self, scope, event_id, version, missing):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from ..product_questions import question_key
        def handle(state):
            if self.runtime.orders.allow_write and not self.runtime.orders.allow_write(scope):
                raise Conflict('turn_superseded')
            question=self.store.evidence(scope,event_id)['payload'].get('text','')
            product=(dict(product_id='@store',product_name='سياسة المتجر') if missing['product_id']=='@store'
                     else self.load_catalog(scope.store).get(missing['product_id']))
            now=datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()
            review=self.store.db.execute('''INSERT INTO human_reviews
                (sender_id,store_id,message_text,reason,status,created_at)
                VALUES(?,?,?,?,'pending',?)''',(scope.sender,scope.store,question,
                    'معلومة منتج ناقصة: '+missing['field'],now)).lastrowid
            self.store.db.execute('''INSERT INTO product_questions
                (store_id,product_id,product_name,topic,question,question_key,sender_id,review_id,created_at,updated_at)
                VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(store_id,product_id,topic,question_key)
                DO UPDATE SET status='pending',updated_at=excluded.updated_at,review_id=excluded.review_id''',
                (scope.store,product['product_id'],product.get('product_name',''),missing['field'],question,
                 question_key(question),scope.sender,review,now,now))
            state['control_mode']='human'
            state['pending_questions'].append(dict(event_id=event_id,review_id=review,**missing))
            return dict(action='human',review_id=review,reply='')
        return self.store.apply(scope,f'handoff:{event_id}',version,dict(missing=missing),handle)['result']

    def handoff_service(self,scope,event_id,kind):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        def handle(state):
            if self.runtime.orders.allow_write and not self.runtime.orders.allow_write(scope):
                raise Conflict('turn_superseded')
            if kind == 'order_cancellation_requires_fulfillment_review' and state.get('order_id'):
                from .amendments import record_request
                record_request(self.store.db, scope, state['order_id'], 'cancel', '')
            review=self.store.db.execute('''INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                VALUES(?,?,?,?,'pending',?)''',(scope.sender,scope.store,self.store.evidence(scope,event_id)['payload'].get('text',''),
                'خدمة مطلوبة: '+kind,datetime.now(ZoneInfo('Asia/Baghdad')).isoformat())).lastrowid
            state.update(control_mode='human',handoff_reason=kind)
            return dict(action='human',review_id=review,reason=kind,reply='')
        return self.store.apply(scope,f'service:{event_id}',self.store.snapshot(scope)['version'],dict(kind=kind),handle)['result']

    def prepare_fulfillment(self, scope, task_id):
        """Transfer a committed task to the existing Menger queue using LOCAL SQL.

        This does not contact Menger. Call only in an enabled delivery worker;
        isolated tests never run the existing external worker.
        """
        import json
        from .. import menger
        if scope.store in menger.TELEGRAM_ONLY_STORES:
            raise Conflict('telegram_only_notification_adapter_required')
        with self.store.transaction():
            row = self.store.db.execute('''SELECT order_id,payload,status FROM sales_v2_order_tasks
                WHERE id=? AND scope=? AND kind='fulfillment' ''', (task_id, scope.key)).fetchone()
            if not row:
                raise Conflict('fulfillment_task_not_in_scope')
            if row[2] == 'prepared':
                return dict(order_id=row[0], replayed=True)
            if row[2] != 'queued':
                raise Conflict('fulfillment_task_not_queued')
            booking = json.loads(row[1])
            order = self.store.db.execute('''SELECT status,phone,province,address,order_items,total_amount
                FROM orders WHERE id=? AND store_id=? AND sender_id=?''',
                                         (row[0], scope.store, scope.sender)).fetchone()
            if not order or order[0] != 'new':
                raise Conflict('order_changed_before_fulfillment')
            if (tuple(order[1:4]) != tuple(booking[f] for f in ('phone','province','address'))
                    or json.loads(order[4]) != booking['items'] or order[5] != booking['total_amount']):
                raise Conflict('order_changed_before_fulfillment')
            menger.enqueue(self.store.db, row[0], booking, list(self.load_catalog(scope.store).products.values()))
            self.store.db.execute("UPDATE sales_v2_order_tasks SET status='prepared' WHERE id=?", (task_id,))
            return dict(order_id=row[0], replayed=False)
