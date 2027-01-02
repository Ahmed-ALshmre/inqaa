"""Explicit integration boundary for normalized Chatwoot/Zernio events.

Channel adapters determine actor/account/store from trusted routing metadata,
never from customer text. Existing webhook processing is not enabled by import.
"""
import time
import json
import re

from .cart import CartService, Catalog
from .checkout_net import CheckoutNet, accepted_line
from .backup import BackupFailed, BackupSuperseded, failure_code
from .contact import capture as capture_contact, declarations
from .facts import only_same_day_question
from .intent import direct_color, explicit_cancellation, exchange_or_return_request, prepurchase_exchange_question, prepurchase_return_question
from .known_facts import detect_post_sale_intent, late_delivery_complaint, asks_for_our_answer, waiting_nudge, is_kurdish, kurdish_instruction, update_known_facts
from .light_turns import build_light_reply, classify_light_turn, offers_viewing
from .photo_orders import requests_two_photos
from .orders import Orders, migrate_tasks, CONFIRMATION
from .purchase_signal import can_auto_resume, is_blocked_handoff
from .runtime import Runtime
from .second_item import accepted_shown_piece, accepted_two_children, no_child_for_it, wants_other_colour
from .settings import get_store_setting, store_flag_enabled
from .store import Store, Scope, Conflict
from .contracts import DecisionRejected, DecisionUnavailable,ServiceRequired
from .. import catalog_profile, checkout, child_size_index, product_albums, product_variants, variant_inventory

# Facebook's ready button under a jacket ad, written by Facebook: no Iraqi customer calls a قمصلة a shirt.
_SHIRTS_BUTTON = re.compile(r'(?m)^\s*كم عدد القمصان المتاحة\s*[؟?]?\s*$')


def courier_took_it_back(clean):
    """«المندوب رجع الطلب بدون ما اشوفه» or «دزوا الطلب مرة ثانية»: a delivery already failed."""
    # «ممكن دزولياه» on one line does not make «المندوب كال رجعته للشركة» on the next one a question.
    clean = '\n'.join(line for line in clean.splitlines()
                      if not re.search(r'(?<!\w)(?:اذا|اذه|لو|هل|يكدر|اكدر|ممكن|بلكي)(?!\w)', line))
    return bool(re.search(
        r'(?<!\w)(?:ال)?(?:مندوب|سايق)\s+(?:\w+\s+)?(?:رجعت|مرجع|رجع)(?:ه|ها)\s+(?:لل|ال[ىي]\s+ال|لا)?(?:شرك[هة]|مخزن|مكتب)'
        r'|'
        r'(?<!\w)(?:ال)?(?:مندوب|سايق)\s+(?:\w+\s+)?(?:رجع|مرجع)(?:ه|ها|هن|هم)?(?:\s+(?:ال)?(?:طلب|حجز|قمصل|بدل|قطع|تراك)\w*|\s+(?:بدون|بلا|من\s+كيف)|\s*$)'
        r'|(?<!\w)(?:ال)?(?:طلب|طلبي|حجز|حجزي)\s+(?:\w+\s+)?(?:دز|ارسل|رسل|بعث|رجع)(?:ي|و|وا)?(?:ه|ها|هن)?\s+مر[هة]\s+(?:ال)?(?:ثاني|لخ|اخرى)', clean))



class Entrypoint:
    def __init__(self, db, load_products, delivery_fee, decide, confirmation=CONFIRMATION,
                 media=None, writer=None,policy_loader=None,backup=None,allow_write=None,on_booking=None,
                 text_reference=None, product_photos=None, on_photo_focus=None, history_loader=None,
                 reviewer=None, customer_photo=None):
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
                                    allow_write=allow_write, reviewer=reviewer,
                                    customer_photo=customer_photo) if writer else None
        self.checkout_net = CheckoutNet(self.store, self.load_catalog,
                                        lambda scope, text: self.responses._customer_gender(scope, text))

    def migrate(self):
        self.store.migrate()
        migrate_tasks(self.store.db)
        from .. import product_questions
        product_questions.init(self.store.db)
        self.store.db.commit()

    def receive(self, **kwargs):
        result = self._answer(**kwargs)
        if self.responses:
            scope = Scope(kwargs['store_id'], kwargs['channel'], kwargs['account_id'], kwargs['sender_id'])
            if store_flag_enabled(self.store.db, scope.store, 'sales_checkout_net_enabled', default=True):
                try:
                    self.checkout_net.after_turn(scope, kwargs['message_id'], result)
                except Conflict:
                    pass  # A newer message or a member of staff took over; the reply itself stands.
                except Exception as exc:  # A fault in the net must not cost the customer the reply already saved.
                    print(f'[CheckoutNet] skipped: {type(exc).__name__}: {exc}', flush=True)
        return result

    def _answer(self, **kwargs):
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
        rejected = isinstance(error, DecisionRejected) and not (
            isinstance(error, BackupFailed) and isinstance(error.__cause__, DecisionUnavailable)
        )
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
                     'مراجعة تقنية بعد استنفاد تصحيح القرار: '+str(error)
                     + (':'+failure_code(error.__cause__) if isinstance(error, BackupFailed) and error.__cause__ else ''),
                     datetime.now(ZoneInfo('Asia/Baghdad')).isoformat())).lastrowid
                if not store_flag_enabled(self.store.db, scope.store, 'sales_failed_turn_stays_active', default=True):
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
        if actor == 'customer' and _SHIRTS_BUTTON.search(text or '') and not any(
                'tops' in catalog_profile.query_types(product.get('product_name'))
                for product in self.load_catalog(store_id).products.values()):
            text = _SHIRTS_BUTTON.sub(lambda hit: hit[0].replace('القمصان', 'القماصل'), text)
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
        failed = self.store.db.execute('SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
                                       (scope.key, f"failure:{event['id']}:invalid_decision")).fetchone()
        if failed:
            return json.loads(failed[0])  # Redelivery of a turn already handed to staff.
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
        # Task 5.2: Maintain structured customer memory (`known_facts`) on every turn.
        if text.strip():
            try:
                snap_kf = self.store.snapshot(scope)
                def _upd_kf(st):
                    update_known_facts(st, text)
                    return dict(known_facts_updated=True)
                self.store.apply(
                    scope, f"known-facts:{event['id']}", snap_kf['version'],
                    dict(event_id=event['id']), _upd_kf,
                )
                state = self.store.snapshot(scope)['data']
            except Conflict:
                state = self.store.snapshot(scope)['data']
        if media_kind == 'text' and self._takes_pictured_model(scope, event['id'], state, text):
            state = self.store.snapshot(scope)['data']
        if media_kind == 'text' and (resent := self._photos_not_received(scope, event['id'], state, text)):
            return resent
        # Task 5.3: Post-sale complaint/tracking detector BEFORE any sales/age logic.
        if text.strip() and media_kind == 'text':
            has_prior_order = bool(state.get('order_id'))
            if not has_prior_order:
                try:
                    has_prior_order = self.store.db.execute(
                        'SELECT 1 FROM orders WHERE store_id=? AND sender_id=? LIMIT 1',
                        (store_id, sender_id),
                    ).fetchone() is not None
                except Exception:
                    has_prior_order = False
            if has_prior_order and not declarations(text, state.get('contact') or {}):
                ps_kind = detect_post_sale_intent(text)
                if ps_kind == 'exchange_or_return' and not self._addon_colour_wish(scope, text):
                    return self.handoff_service(scope, event['id'], 'exchange_or_return')
                if ps_kind == 'order_tracking':
                    # Keep immediate fresh-order pure ETA answers and conditional cancellation for runtime.turn()
                    norm_ps = checkout.mask_mosul(checkout.normalized(text))
                    is_pure_fresh_eta = bool(
                        state.get('order_id')
                        and not re.search(r'(?:ما\s*|م)وصل|تاخر|تأخر|ماكو|وين\s+صار', norm_ps)
                    )
                    is_conditional_cancel = bool(re.search(r'(?:الغ[يى]|الغاء|لغي)\s*(?:ال)?(?:طلب|حجز|طلبي)', norm_ps))
                    if not is_pure_fresh_eta and not is_conditional_cancel:
                        return self.handoff_service(scope, event['id'], 'order_tracking')
        from .. import conversation_quality,sales_answers,sales_playbook,product_variants
        clean=checkout.mask_mosul(checkout.normalized(text))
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
                prepurchase_return_question(text) or prepurchase_exchange_question(text)
                or re.search(r'هل\s+يمكنن[يى]\s+ارجاع\s+المنتج', clean)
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
        if (media_kind == 'text' and (
                waiting_nudge(text) and self._promised_follow_up(scope)
                or asks_for_our_answer(text) and self._promised_follow_up(scope, last=8))):
            return self.handoff_service(scope, event['id'], 'order_follow_up')  # Staff owe this answer; never sell here.
        if media_kind == 'text' and self._accepts_our_swap(scope, text):
            return self.handoff_service(scope, event['id'], 'exchange_or_return')
        if courier_took_it_back(clean):
            return self.handoff_service(scope, event['id'], 'exchange_or_return')  # Only staff can send it again.
        if (exchange_or_return_request(text, has_order=bool(state.get('order_id'))) and not meta_prepurchase_return_faq
                and not self._addon_colour_wish(scope, text)):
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
            (sales_answers.same_day_delivery(text) or sales_answers.arrival_day(text))) or bool(re.search(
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
            r'|(?:ماكو|وين|ما\s*ا*ج[ىاهة]|ما\s*وصل)\s+(?:طلبي|حجزي|الطلب)(?!\w)|لهسه\s+ماكو'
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
                    r'(?:(?:السلام\s+عليكم|سلام\s+عليكم|عيني|حبيبتي|حياتي|بلا\s*زحم[ةه](?:\s+عليكم)?|لو\s+سمحت(?:ي)?|بس|طيب|زين|اوكي?|تمام|ماشي|اخي|شكرا)\s*)*'
                    r'(?:شوكت|اشوكت|يمت[ىه]|متى|كم\s+يوم|شكد\s+ياخذ|بعد\s+شكد)\s+'
                    r'(?:راح\s+)?(?:يجي|يوصل(?:ني|نا)?|يصل|توصل(?:ني)?|تصل|ويوصل)'
                    r'(?:\s+(?:ال)?(?:طلب|طلبي|طلبي[ةه]|الطلبي[ةه]|حجز|حجزي|توصيل))?'
                    r'(?:\s*(?:عيني|حبيبتي|حياتي|بلا\s*زحم[ةه](?:\s+عليكم)?|لطفا|شكرا|شكراً|🌸|🌹|🙏))*[؟?!.\s]*',
                    # «هذا ولادي ما عندي ولد» refuses our add-on; the question under it is still only about arrival.
                    '\n'.join(line for line in clean.split('\n') if not no_child_for_it(line)).strip(),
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
        if prior_order or late_delivery_complaint(text) or ((tracking or delay_complaint or carrier_request) and looking_for_order and not sending_checkout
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
                asked_refs = json.loads(asked[0]).get('asked_photo_refs') if asked else None
                cur_refs = list(dict.fromkeys(media_ref or ())) if isinstance(media_ref, list) else []
                if (asked_refs and cur_refs and asked_refs == cur_refs
                        and store_flag_enabled(self.store.db, store_id, 'sales_image_unresolved_continue', default=True)):
                    before = self.store.evidence(scope, previous_image)['payload'].get('text', '')
                    if (text.strip() and checkout.normalized(text) != checkout.normalized(before)
                            and not checkout.is_confirmation(text)):
                        # The same picture again with «عزيزتي رايده هذا»: our models were not it, so staff look.
                        return self.handoff_service(scope, event['id'], 'product_image_unresolved')
                    return dict(action='skipped', event_id=event['id'])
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
        light_kind = (
            classify_light_turn(text, media_kind)
            if (self.responses and store_flag_enabled(self.store.db, store_id, 'sales_light_turns_enabled', default=True))
            else None
        )
        if light_kind == 'emoji_or_sticker':
            has_ctx = bool(state.get('cart') or state.get('focus_product_id') or (ad and (ad.get('ad_id') or ad.get('ref'))))
            if not has_ctx:
                if media_kind == 'sticker':
                    return dict(action='skipped', event_id=event['id'], light_turn='emoji_or_sticker')
                return dict(action='continue', event_id=event['id'], light_turn='emoji_or_sticker',
                            reply=dict(action='skipped', parts=0))
        if media_kind == 'text' and (shown := self._others_for_booked_piece(scope, event['id'], state, text)):
            return shown
        if light_kind == 'ack' and not state.get('order_id') and (
                accepted_shown_piece(self.store.db, scope, text) if state.get('cart') else
                accepted_two_children(self.store.db, scope, text) or accepted_line(self.store.db, scope, text)):
            return self.finish_turn(scope, event['id'])
        if light_kind in {'greeting', 'thanks', 'ack', 'ping', 'emoji_or_sticker'}:
            return self._finish_light_turn(scope, event['id'], light_kind, ad=ad)
        return self.finish_turn(scope, event['id'])

    def _others_for_booked_piece(self, scope, event_id, state, text):
        """A booked piece ran out, «تحبين أشوفلج غيره؟» «ياريت»: pictures for that child; staff save the choice."""
        from .response import YES_PLEASE
        if (not state.get('order_id') or not self.responses or not self.responses.product_photos
                or not YES_PLEASE.fullmatch(checkout.normalized(text).strip(' .،!'))):
            return None
        last = self.responses._last_reply(scope)
        said = checkout.normalized(' '.join(part.get('text') or '' for part in last))
        gone = {part.get('product_id') for part in last if part.get('product_id')}
        if not gone or not re.search(r'(?<!\w)[ان]?شوفل[جك]\s+غيره(?!\w)', said):
            return None
        row = self.store.db.execute("SELECT order_items FROM orders WHERE id=? AND store_id=? AND sender_id=? AND status='new'",
                                    (state['order_id'], scope.store, scope.sender)).fetchone()
        items = json.loads(row[0]) if row else []
        lines = [item for item in items if item.get('product_id') in gone]
        ages = product_variants.child_ages(str(lines[0].get('size') or '')) if len(lines) == 1 else []
        catalog = self.load_catalog(scope.store)
        piece = catalog.products.get(lines[0]['product_id']) if len(ages) == 1 else None
        if not piece:
            return None
        booked, rows = {item.get('product_id') for item in items}, []
        family = catalog_profile.effective_family(piece)
        for wanted in ('sets', 'tracksuits') if family in {'sets', 'tracksuits'} else (family,):
            for product in child_size_index.rank_alternatives(
                    self.store.db, scope.store, {pid: p for pid, p in catalog.products.items() if pid not in booked},
                    known_facts={}, age_months=round(float(ages[0]) * 12), audience=piece.get('audience'),
                    requested_category=wanted, strict_category=True, limit=3):
                photo = (self.responses.product_photos(product, [])[:1] or [None])[0]
                if photo and product['product_id'] not in {p['product_id'] for p, _ in rows}:
                    rows.append((product, photo))
        if not rows:
            return None
        parts = self.responses._offer_rows(rows[:3], self.responses._customer_gender(scope, text) == 'male')
        snap = self.store.snapshot(scope)
        self.store.enqueue_reply(scope, f'booked-others:{event_id}', snap['version'], parts)
        return dict(action='continue', event_id=event_id, reply=dict(action='queued', parts=len(parts)))

    def _addon_colour_wish(self, scope, text):
        """«بس اريد غير لون» right after we asked the add-on's colour is about the add-on, not a received order."""
        # «رصاصي / واذا مخالف للنشر مرجع»: the add-on's colour, with a condition for the door.
        lines = [line for line in text.splitlines() if line.strip()]
        rest = [line for line in lines if not prepurchase_return_question(line)]
        picks = 0 < len(rest) < len(lines) and direct_color('\n'.join(rest))
        if not wants_other_colour(text) and not picks:
            return False
        row = self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
            (scope.key,)).fetchone()
        if row and json.loads(row[0]).get('post_booking_upsell'):
            return True
        # «اكو بناتي» was answered in between: «غير لون اكو» still asks what the offered add-on comes in.
        if not re.search(r'(?<!\w)(?:و?اكو|متوفر|موجود|عدكم|عندكم)(?!\w)', checkout.normalized(text)):
            return False
        recent = self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 4",
            (scope.key,)).fetchall()
        return any(json.loads(row[0]).get('post_booking_upsell') for row in recent)

    def _leave_unfinished_line(self, scope, event_id):
        """«تمام» to a newly pictured model moves on from the earlier model, whose colour was never chosen."""
        snap = self.store.snapshot(scope)
        state = snap['data']
        cart, focus = state.get('cart') or [], state.get('focus_product_id')
        if (len(cart) != 1 or not focus or cart[0]['product_id'] == focus or state.get('focus_source') != 'image'
                or cart[0].get('color') or state.get('order_id')):
            return
        pictured = max((int(ref) for ref, seen in (state.get('media_observations') or {}).items()
                        if focus in (seen.get('product_ids') or [])), default=0)
        if int(state.get('purchase_event') or 0) >= pictured:
            return
        catalog = self.load_catalog(scope.store)
        old, new = catalog.products.get(cart[0]['product_id']) or {}, catalog.products.get(focus) or {}
        if len(product_variants.colors(old.get('colors'))) < 2 or product_albums.stock_state(new) != 'available':
            return
        service, line = CartService(self.store, catalog), cart[0]
        service.change(scope, f'leave-line:{event_id}', snap['version'], event_id, line_id=line['line_id'], remove=True)
        age = product_variants.child_age(line.get('size') or '')
        if age and new.get('selection_mode') == 'age':
            try:
                service.change(scope, f'take-pictured:{event_id}', self.store.snapshot(scope)['version'], event_id,
                               line_id=f"{line['line_id']}n",
                               values=dict(product_id=focus, quantity=line.get('quantity') or 1, age_months=round(float(age) * 12)))
            except ValueError:
                pass  # The model does not come in that age: its size is still to be settled.

    def _finish_light_turn(self, scope, event_id, light_kind, *, ad=None):
        """Run a light turn without ever triggering needs_review, backup consultation, or silent failure."""
        saved_backup = self.runtime.backup
        saved_resp_backup = self.responses.backup if self.responses else None
        # Light turns must NEVER hit the backup consultation model.
        self.runtime.backup = None
        if self.responses:
            self.responses.backup = None
        try:
            if light_kind == 'ack':
                self._leave_unfinished_line(scope, event_id)
            snap = self.store.snapshot(scope)
            state = snap['data']
            last_row = self.store.db.execute(
                "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                (scope.key,),
            ).fetchone()
            last_reply = None
            if last_row:
                try:
                    last_reply = json.loads(last_row[0])
                except (TypeError, ValueError):
                    last_reply = None
            last_qf = (last_reply or {}).get('question_field')
            last_text = str((last_reply or {}).get('text') or '')
            # When opening greeting comes from a verified ad product, reply directly with product+price+age question.
            back = light_kind == 'greeting' and self._back_from_new_ad(scope, event_id, state, ad)
            if (light_kind == 'greeting' and (back or not state.get('cart') and not state.get('focus_product_id')
                    and not last_reply) and ad and (ad.get('ad_id') or ad.get('ref'))):
                cat_g = self.load_catalog(scope.store)
                ad_id_str = str(ad.get('ad_id') or '')
                has_ad_prod = bool(ad_id_str and any(
                    ad_id_str in [str(a) for a in (p.get('ad_ids') or [])]
                    for p in cat_g.products.values()
                ))
                if has_ad_prod:
                    return self._enqueue_light_fallback(scope, event_id, light_kind, ad=ad, fresh=back)
            # Handle 'ack' after price/checkout prompt directly when contact details are still missing
            # (if phone+address are already present, let finish_turn execute booking!).
            contact_now = state.get('contact') or {}
            contact_complete = bool(contact_now.get('phone') and contact_now.get('address'))
            if (light_kind == 'ack' and not contact_complete and last_qf not in {'alternatives.photos', 'catalog.show_option'}
                    and not offers_viewing(last_text)):
                from .light_turns import _PRICE_MENTION_RE, offers_booking
                price_shown = bool(
                    last_qf in {'price.accept', 'purchase_intent', 'contact.details', 'contact.phone', 'contact.address', 'contact.province'}
                    or _PRICE_MENTION_RE.search(last_text)
                    or offers_booking(last_text)
                    or state.get('checkout_prompt')
                    or state.get('purchase_event')
                )
                if price_shown and (state.get('cart') or state.get('focus_product_id')):
                    return self._enqueue_light_fallback(scope, event_id, light_kind, ad=ad)
            try:
                outcome = self.finish_turn(scope, event_id)
                if outcome.get('action') not in {'human', 'needs_review', 'service_failure', 'skipped'}:
                    reply_info = outcome.get('reply') or {}
                    if reply_info.get('action') == 'queued' or outcome.get('action') == 'booked':
                        return outcome
            except (DecisionUnavailable, DecisionRejected):
                pass
            return self._enqueue_light_fallback(scope, event_id, light_kind, ad=ad)
        finally:
            self.runtime.backup = saved_backup
            if self.responses:
                self.responses.backup = saved_resp_backup

    def _takes_pictured_model(self, scope, event_id, state, text):
        """The navy coat they pictured, «نثبته؟» «تمام»: this morning's unbooked black coat leaves the cart."""
        cart, focus = state.get('cart') or [], state.get('focus_product_id')
        if (state.get('order_id') or state.get('focus_source') != 'image' or len(cart) != 1 or not focus
                or cart[0]['product_id'] == focus or (cart[0].get('quantity') or 1) != 1 or not checkout.is_confirmation(text)):
            return False
        products = self.load_catalog(scope.store).products
        pictured, waiting = products.get(focus), products.get(cart[0]['product_id'])
        rows = self.store.db.execute("""SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' AND reply_key=(
            SELECT reply_key FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1) ORDER BY id""",
                                     (scope.key, scope.key)).fetchall()
        texts = [json.loads(row[0]).get('text') or '' for row in rows]
        said = checkout.normalized(' '.join(texts))
        photo = max((int(key) for key, seen in (state.get('media_observations') or {}).items()
                     if focus in (seen.get('product_ids') or [])), default=0)
        since = [json.loads(row[0]).get('text') or '' for row in self.store.db.execute(
            "SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message' AND id>=?", (scope.key, photo))]
        if (not pictured or not waiting or product_albums.stock_state(pictured) != 'available'
                or catalog_profile.effective_family(pictured) != catalog_profile.effective_family(waiting)
                # Either we offered to book it, or they said «تمام ثبت» under our words about that very colour.
                or not (re.search(r'(?<!\w)[ان](?:ثبت|حجز)\w*', said)
                        or re.search(r'(?<!\w)ثبت\w*', checkout.normalized(text))
                        and set(product_variants.requested(' '.join(texts))['colors']) & set(product_variants.colors(pictured.get('colors'))))
                # Any word for a second piece, from either side, and both stay.
                or re.search(r'(?<!\w)و?(?:ويا\w*|وي|هم|همين|هماتين|الاثنين|الثنين|اثنين\w*|قطعتين|القطعتين|ثاني[هة]?|الثاني[هة]?|ا?ضيف\w*|[ان]ضيف\w*)(?!\w)',
                             said + '\n' + '\n'.join(map(checkout.normalized, since)))
                or len(product_variants.child_ages(' '.join(texts))) > 1
                or set(product_variants.requested(' '.join(texts))['colors']) & set(product_variants.colors(waiting.get('colors')))
                # Naming the piece already in the cart means the question was about that one.
                or checkout.normalized(waiting.get('product_name') or '') in said):
            return False

        def leave(st):
            st.update(cart=[], conditions=[])
            st.pop('checkout_prompt', None)
            return dict(pictured_model=focus)
        try:
            self.store.apply(scope, f'pictured-model:{event_id}', self.store.snapshot(scope)['version'], dict(event_id=event_id), leave)
        except Conflict:
            return False
        return True

    def _back_from_new_ad(self, scope, event_id, state, ad):
        """«سلام» after a day or more, from an ad this chat has never seen: a new visit, not last week's jacket."""
        ad_id = str((ad or {}).get('ad_id') or '')
        if not ad_id or state.get('order_id'):
            return False
        rows = self.store.db.execute(
            '''SELECT old.payload,cur.received_at-old.received_at FROM sales_v2_events old JOIN sales_v2_events cur
               ON old.scope=cur.scope WHERE cur.scope=? AND cur.id=? AND old.id<cur.id AND old.actor='customer'
               ORDER BY old.id DESC LIMIT 40''', (scope.key, event_id)).fetchall()
        return bool(rows and rows[0][1] >= 86400
                    and all(str((json.loads(raw).get('ad') or {}).get('ad_id') or '') != ad_id for raw, _ in rows))

    def _enqueue_light_fallback(self, scope, event_id, light_kind, *, ad=None, fresh=False):
        catalog = self.load_catalog(scope.store)
        snap = self.store.snapshot(scope)
        state = snap['data']
        last_reply = None
        row = self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
            (scope.key,),
        ).fetchone()
        if row:
            try:
                last_reply = json.loads(row[0])
            except (TypeError, ValueError):
                last_reply = None
        ad_product = None
        if ad and (ad.get('ad_id') or ad.get('ref')):
            for prod in catalog.products.values():
                if ad.get('ad_id') and str(ad['ad_id']) in [str(a) for a in (prod.get('ad_ids') or [])]:
                    ad_product = prod
                    break
        gender = self.responses._customer_gender(scope, '', []) if self.responses else 'female'
        parts = build_light_reply(light_kind, state, catalog, last_reply=last_reply, ad_product=ad_product, gender=gender)
        # «تمام» while the model in focus does not come in the child's age: there is nothing to book yet.
        if (light_kind == 'ack' and self.responses and self.responses.product_photos
                and not state.get('cart') and not state.get('order_id')):
            ages, focused = self.responses._known_ages(scope), catalog.products.get(state.get('focus_product_id'))
            if focused and len(ages) == 1 and not child_size_index.available_for_age(focused, ages[0]):
                rows = [(p, ph) for p, ph in self.responses.options_for_need(scope, catalog, '')[0] if ph]
                if rows:
                    parts = self.responses._offer_rows(rows, gender == 'male')
        # «تحب تشوف موديل ثاني؟» «اي»: the pictures, not the phone and address.
        if (light_kind == 'ack' and self.responses and self.responses.product_photos and not state.get('order_id')
                and offers_viewing((last_reply or {}).get('text'))):
            rows = [(p, ph) for p, ph in self.responses.options_for_need(scope, catalog, '')[0] if ph]
            if rows:
                parts = self.responses._offer_rows(rows, gender == 'male')
        if not parts:
            return dict(action='skipped', event_id=event_id, light_turn=light_kind)

        def persist(st):
            if fresh and ad_product:
                st.update(cart=[], conditions=[], purchase_event=None, focus_product_id=None)
                for key in ('checkout_prompt', 'stated_child_age_months', 'price_request'):
                    st.pop(key, None)
            if ad_product and not st.get('focus_product_id'):
                st['focus_product_id'] = ad_product['product_id']
                st['focus_source'] = 'ad'
            if any(p.get('checkout_prompt') for p in parts):
                st['checkout_prompt'] = True
                if not st.get('purchase_event'):
                    st['purchase_event'] = event_id
            return dict(light_turn=light_kind, parts=len(parts))

        rec = self.store.apply(scope, f'light-turn:{event_id}', snap['version'], dict(light_turn=light_kind), persist)['result']
        self.store.enqueue_reply(scope, f'light-reply:{event_id}', rec['state_version'], parts)
        return dict(action='continue', event_id=event_id, light_turn=light_kind, reply=dict(action='queued', parts=len(parts)))

    def finish_turn(self, scope, event_id):
        try:
            outcome = self.runtime.turn(scope, event_id)
        except DecisionUnavailable:
            # General age/gender browsing query ("شنو عندكم لعمر X") or Kurdish product query works even during LLM outage.
            if self.responses:
                from .. import child_size_index, customer_copy, pricing, product_albums, product_variants
                snap_q = self.store.snapshot(scope)
                ev_payload = self.store.evidence(scope, event_id)['payload']
                ev_txt = ev_payload.get('text', '')
                if (store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True)
                        and not snap_q['data'].get('order_id')
                        and (product_variants.child_age(ev_txt) is not None or child_size_index.parse_age_range(ev_txt))):
                    outcome = dict(action='continue', state_version=snap_q['version'])
                    reply = self.responses.prepare(scope, event_id, outcome)
                    if isinstance(reply, dict) and reply.get('action') == 'queued':
                        return dict(outcome, reply=reply)
                if is_kurdish(ev_txt):
                    catalog = self.load_catalog(scope.store)
                    focus_pid = snap_q['data'].get('focus_product_id')
                    prod = catalog.products.get(focus_pid) if focus_pid else None
                    if not prod:
                        ad_id = (ev_payload.get('ad') or {}).get('ad_id')
                        if ad_id:
                            prod = next((p for p in catalog.products.values() if str(ad_id) in [str(a) for a in (p.get('ad_ids') or [])]), None)
                    if not prod:
                        prod = next((p for p in catalog.products.values() if p.get('status', 'active') == 'active' and product_albums.stock_state(p) == 'available'), None)
                    lang = get_store_setting(self.store.db, scope.store, 'sales_kurdish_reply_language', 'arabic').strip().lower()
                    if prod:
                        nm = customer_copy.fact(prod.get('product_name') or '') or 'هالموديل'
                        try:
                            _, pr_k, _ = pricing.terms(prod)
                            pr_txt = customer_copy.chat_amount(pr_k)
                        except Exception:
                            pr_txt = str(prod.get('price') or '')
                        cols = customer_copy.fact(prod.get('colors') or '')
                        szs = customer_copy.fact(prod.get('sizes') or '', 'sizes')
                        if lang == 'kurdish':
                            k_txt = f'سڵاو، {nm} بەردەستە بە نرخی {pr_txt}.' + (f' قیاسەکان: {szs}.' if szs else '') + ' تەمەن یان قیاس چەندە؟'
                        else:
                            k_txt = f'أهلاً بيج، {nm} متوفر وسعره {pr_txt}.' + (f' الألوان: {cols}.' if cols else '') + (f' القياسات: {szs}.' if szs else '') + ' لأي عمر أو قياس تحتاجين؟'
                    else:
                        k_txt = 'سڵاو، وێنەی مۆدێلەکە یان تەمەنی منداڵەکە بنێرە؟' if lang == 'kurdish' else 'أهلاً بيج، دزّيلي صورة الموديل أو العمر المطلوب؟'
                    parts_k = [dict(type='text', text=k_txt, question_field='product', kurdish_fallback=True)]
                    self.store.enqueue_reply(scope, f'kurdish-reply:{event_id}', snap_q['version'], parts_k)
                    return dict(action='continue', event_id=event_id, reply=dict(action='queued', parts=1))
            raise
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
            cached_fact = self.store.db.execute(
                'SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
                (scope.key, f'handoff:{event_id}'),
            ).fetchone()
            if cached_fact:
                rec_f = json.loads(cached_fact[0])
                if rec_f.get('missing_fact'):
                    return dict(rec_f, reply=dict(action='queued', parts=1))
            if self._photo_colour_unknown(scope, event_id):
                return self.handoff_service(scope, event_id, 'photo_colour_unmapped')
            reply=self.responses.prepare(scope,event_id,outcome)
            if reply['action']=='missing_fact':
                return self.handoff_fact(scope,event_id,outcome['state_version'],reply)
            if reply['action'] == 'photo_review':
                if store_flag_enabled(self.store.db, scope.store, 'sales_image_unresolved_continue', default=True):
                    return self._continue_after_unresolved_photo(scope, event_id)
                return self.handoff_service(scope, event_id, 'product_image_unresolved')
            if reply['action'] == 'skipped' and outcome.get('photo_pending'):
                from .contact import contact_only
                text = self.store.evidence(scope, event_id)['payload'].get('text', '')
                if text.strip() and not checkout.is_confirmation(text) and not contact_only(text):
                    if store_flag_enabled(self.store.db, scope.store, 'sales_image_unresolved_continue', default=True):
                        return self._continue_after_unresolved_photo(scope, event_id)
                    return self.handoff_service(scope, event_id, 'product_image_unresolved')
            return dict(outcome,reply=reply)
        return outcome

    def _continue_after_unresolved_photo(self, scope, event_id):
        """Keep text turns alive after an unresolved photo by showing available candidates with prices."""
        from .. import customer_copy, pricing, product_albums, product_variants
        catalog = self.load_catalog(scope.store)
        snap = self.store.snapshot(scope)
        menus = self.store.db.execute('''SELECT COUNT(DISTINCT r.reply_key) FROM sales_v2_outbox r
            JOIN sales_v2_events old ON old.scope=r.scope AND r.reply_key='photo-text-reply:'||old.id
            JOIN sales_v2_events cur ON cur.scope=r.scope AND cur.id=?
            WHERE r.scope=? AND old.id<cur.id AND cur.received_at-old.received_at<3600''',
                                      (event_id, scope.key)).fetchone()[0]
        if menus >= 2:
            # Two general menus did not find the pictured model; a third one only repeats itself.
            return self.handoff_service(scope, event_id, 'product_image_unresolved')
        ev_text = self.store.evidence(scope, event_id)['payload'].get('text', '')
        age = product_variants.child_age(ev_text)
        candidates, need_known = self.responses.options_for_need(scope, catalog, ev_text) if self.responses else ([], False)
        if not candidates and self.responses and age is not None:
            candidates = self.responses._age_matched_photos(catalog, ev_text, [dict(actor='customer', text=ev_text)], limit=3)
        if snap['data'].get('order_id') and need_known and not candidates:
            # «بدلة وفستان كروهات» after booking names pieces for the order; «ما عدنا» would be false.
            return self.handoff_service(scope, event_id, 'booked_cart_requires_order_change_service')
        male = bool(self.responses and self.responses._customer_gender(scope, ev_text) == 'male')
        # Without any stated need a menu of unrelated models is noise: ask instead.
        if not candidates and not need_known and (age is not None or re.search(r'شنو\s+(?:عدكم|عندكم)|موديلات|المتوفر', checkout.normalized(ev_text))):
            declined = self.responses.declined_models(scope, catalog) if self.responses else set()
            for prod in catalog.products.values():
                if (prod.get('status', 'active') != 'active' or product_albums.stock_state(prod) != 'available'
                        or prod['product_id'] in declined):
                    continue
                if age is not None and prod.get('selection_mode') == 'age':
                    age_label = f'{int(age) if float(age).is_integer() else age} سنوات'
                    if product_variants.order_choice_error(prod, 'size', age_label):
                        continue
                photos = self.responses.product_photos(prod, [])[:1] if (self.responses and self.responses.product_photos) else []
                candidates.append((prod, photos[0] if photos else None))
                if len(candidates) >= 3:
                    break
        parts = []
        bits = []
        for prod, ph in candidates:
            if ph and ph.get('url'):
                parts.append(dict(ph))
            name = customer_copy.fact(prod.get('product_name') or '') or 'موديل متوفر'
            try:
                _, amount, _ = pricing.terms(prod)
                bits.append(f'{name} بـ {customer_copy.chat_amount(amount)}')
            except Exception:
                bits.append(name)
        summary = '، '.join(bits)
        if summary:
            text = (f'هذا المتوفر عدنا هسه: {summary}. ياهو يعجبك أكثر؟' if male
                    else f'هذا المتوفر عدنا هسه: {summary}. ياهو يعجبج أكثر؟')
        elif need_known:
            text = ('حالياً ما عدنا موديل متوفر يطابق طلبك. تحب أشوفلك نوع أو عمر ثاني؟' if male
                    else 'حالياً ما عدنا موديل متوفر يطابق طلبج. تحبين أشوفلج نوع أو عمر ثاني؟')
        else:
            text = ('ما گدرت أعرف الموديل من الصورة. گلّي شنو تريد ولأي عمر حتى أشوفلك المتوفر وسعره؟' if male
                    else 'ما گدرت أعرف الموديل من الصورة. گليلي شنو تريدين ولأي عمر حتى أشوفلج المتوفر وسعره؟')
            if catalog.products and all(prod.get('audience') == 'women' for prod in catalog.products.values()):
                text = text.replace(' ولأي عمر', '')  # A women's shop has no ages to ask about.
        parts.append(dict(type='text', text=text, question_field='product',
                          offered_match_ids=[p['product_id'] for p, _ in candidates]))

        def persist(st):
            pending_id, _ = Runtime.pending_photo(st)
            if pending_id:
                st['resolved_photo_event'] = max(int(st.get('resolved_photo_event') or 0), pending_id)
            if candidates and len(candidates) == 1 and not st.get('focus_product_id'):
                st['focus_product_id'] = candidates[0][0]['product_id']
            return dict(continued_after_photo=True, candidates=len(candidates))

        rec = self.store.apply(scope, f'photo-text-continue:{event_id}', snap['version'], dict(event_id=event_id), persist)['result']
        self.store.enqueue_reply(scope, f'photo-text-reply:{event_id}', rec['state_version'], parts[:5])
        return dict(action='continue', event_id=event_id, reply=dict(action='queued', parts=min(5, len(parts))))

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
        from .light_turns import _missing_booking_prompt
        continue_selling = bool(
            self.responses and store_flag_enabled(self.store.db, scope.store, 'sales_missing_fact_continue', default=True)
        )
        asked_before = []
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
            asked_before[:] = [q for q in state['pending_questions'] if q.get('field') == missing['field']
                               and q.get('product_id') == missing['product_id']]
            state['pending_questions'].append(dict(event_id=event_id,review_id=review,**missing))
            if continue_selling:
                state['control_mode'] = 'active'
                return dict(action='continue', review_id=review, missing_fact=True, field=missing['field'], reply='')
            state['control_mode']='human'
            return dict(action='human',review_id=review,reply='')
        res = self.store.apply(scope,f'handoff:{event_id}',version,dict(missing=missing),handle)['result']
        if continue_selling and res.get('action') == 'continue':
            catalog = self.load_catalog(scope.store)
            snap = self.store.snapshot(scope)
            gender = self.responses._customer_gender(scope, '', []) if self.responses else 'female'
            male = gender == 'male'
            honest = 'هاي المعلومة أتأكدلك منها وأرجعلك 🌷' if male else 'هاي المعلومة أتأكدلج منها وأرجعلج 🌷'
            follow_q, qf = _missing_booking_prompt(snap['data'], catalog, gender=gender)
            prod_id = missing.get('product_id')
            prod = catalog.products.get(prod_id) if prod_id and prod_id != '@store' else None
            if not snap['data'].get('cart') and prod:
                if prod.get('selection_mode') == 'age' or prod.get('size_system') == 'age':
                    follow_q, qf = 'وبنفس الوقت گليلي لأي عمر تحتاجينه حتى أتأكدلج من المتوفر؟', 'cart.new.age_months'
                else:
                    follow_q, qf = ('شنو القياس واللون اللي ببالك؟' if male else 'شنو القياس واللون اللي ببالج؟'), 'cart.new.size'
            parts = [dict(type='text', text=f'{honest} {follow_q}', question_field=qf, missing_fact=missing['field'])]
            if snap['data'].get('order_id'):  # Already booked: nothing left to ask for.
                parts = [dict(type='text', text=honest, missing_fact=missing['field'])]
            if asked_before:  # The same question again: the same sentence with another question looks like a machine.
                parts = [dict(type='text', missing_fact=missing['field'], text=(
                    f'سؤال{"ك" if male else "ج"} وصل للموظفين وبعده ما وصلني الجواب، أول ما يجاوبون أكتبل{"ك" if male else "ج"} 🌷'))]
            self.store.enqueue_reply(scope, f'missing-fact-reply:{event_id}', res['state_version'], parts)
            res = dict(res, reply=dict(action='queued', parts=1))
        return res

    def _photos_not_received(self, scope, event_id, state, text):
        """«خل اشوف لسه ماوصلن / صور اقصد ماوصلن» is about our pictures, never the courier: send the last ones again."""
        clean = checkout.normalized(text)
        if (not self.responses or not re.search(r'(?<!\w)(?:ما\s*|م)وصل(?:ت|ن|ني|تني|نا|و|وا)?(?!\w)', clean)
                or re.search(r'طلب|حجز|مندوب|توصيل|بريد|شحن|ايام|يومين|اسبوع', clean)):
            return None
        ordered = bool(state.get('order_id')) or self.store.db.execute(
            'SELECT 1 FROM orders WHERE store_id=? AND sender_id=? LIMIT 1', (scope.store, scope.sender)).fetchone()
        if 'صور' not in clean and (ordered or not any('صور' in checkout.normalized(json.loads(row[0]).get('text') or '')
                for row in self.store.db.execute("""SELECT payload FROM sales_v2_events WHERE scope=? AND id<?
                    AND kind='message' AND actor='customer' ORDER BY id DESC LIMIT 3""", (scope.key, event_id)))):
            return None
        sent = [(key, json.loads(raw)) for key, raw in self.store.db.execute(
            """SELECT reply_key,payload FROM sales_v2_outbox WHERE scope=? AND status='accepted'
               ORDER BY id DESC LIMIT 30""", (scope.key,))]
        latest = next((key for key, part in sent if part.get('type') == 'image'), None)
        if latest is None or latest.startswith('photo-resend:'):
            return self.handoff_service(scope, event_id, 'photos_not_received')  # Staff send them by hand.
        photos = [part for key, part in reversed(sent) if key == latest and part.get('type') == 'image']
        self.store.enqueue_reply(scope, f'photo-resend:{event_id}', self.store.snapshot(scope)['version'],
                                 [*photos[:4], dict(type='text', text='هاي الصور مرة ثانية، وصلن هسه؟ 🌷')])
        return dict(action='continue', event_id=event_id, reply=dict(action='queued', parts=len(photos[:4]) + 1))

    def _photo_colour_unknown(self, scope, event_id):
        """The buyer keeps answering «يا لون؟» with our own picture, and the card never says which colour it shows."""
        state = self.store.snapshot(scope)['data']
        pid = state.get('focus_product_id')
        product = self.load_catalog(scope.store).products.get(pid) if pid else None
        if (not product or state.get('order_id') or product.get('image_colors')
                or any(line.get('product_id') == pid and line.get('color') for line in state.get('cart') or [])):
            return False
        from .. import product_variants
        if any(product_variants.requested(json.loads(row[0]).get('text') or '')['colors'] for row in self.store.db.execute(
                "SELECT payload FROM sales_v2_events WHERE scope=? AND id<=? AND kind='message' AND actor='customer'"
                ' ORDER BY id DESC LIMIT 3', (scope.key, event_id))):
            return False
        asked = [row[0] for row in self.store.db.execute(
            """SELECT MIN(e.id) FROM sales_v2_outbox o JOIN sales_v2_events e
               ON e.scope=o.scope AND o.reply_key LIKE '%:' || e.id
               WHERE o.scope=? AND o.status='accepted' AND e.id<? AND json_extract(o.payload,'$.question_field') LIKE '%.color'
               GROUP BY o.reply_key ORDER BY 1""", (scope.key, event_id))]
        if len(asked) < (1 if (state.get('contact') or {}).get('phone') else 2):
            return False
        # The first such picture is answered with «اكتبيلي اللون»; only a later turn is stuck.
        return any(asked[0] < int(key) < event_id and pid in (seen.get('product_ids') or [])
                   for key, seen in (state.get('media_observations') or {}).items())

    def _accepts_our_swap(self, scope, text):
        """«تحبين نثبت طلب التبديل هسه؟» «اي ثبتوو»: staff send it, the bot has no order to save."""
        row = self.store.db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                                    (scope.key,)).fetchone()
        said = checkout.normalized(json.loads(row[0]).get('text') or '') if row else ''
        answer = checkout.normalized(text).strip()
        return bool(re.search(r'(?<!\w)(?:[ان]ثبت\w*\s+(?:طلب\s+)?(?:ال)?تبديل|[ان]بدل(?:ه|ها|هم)?(?!\w)[^.؟?]*[؟?])', said)
                    and not re.search(r'[؟?]|(?<!\w)(?:لا|ما|مو)(?!\w)', answer)
                    and (any(checkout.is_confirmation(line) for line in answer.splitlines())
                         or re.search(r'(?<!\w)(?:ثبت|بدل)\w*', answer)))

    def _promised_follow_up(self, scope, last=1):
        """Whether our last few words, within a day, promised to follow up a late order."""
        row = next((row for row in self.store.db.execute(
            'SELECT reply_key,payload FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT ?', (scope.key, last)).fetchall()
            if row[0].startswith('service-reassure:') and '"order_tracking"' in row[1]), None)
        if not row:
            return False
        return self.store.db.execute('SELECT 1 FROM sales_v2_events WHERE scope=? AND id=? AND received_at>=?',
                                     (scope.key, row[0].split(':', 1)[1], time.time() - 86400)).fetchone() is not None

    def handoff_service(self,scope,event_id,kind):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        reassure_continue = bool(
            kind in {'order_tracking', 'delivery_deadline', 'address_addition'}
            and self.responses
            and store_flag_enabled(self.store.db, scope.store, 'sales_service_reassure_continue', default=True)
        )
        def handle(state):
            if self.runtime.orders.allow_write and not self.runtime.orders.allow_write(scope):
                raise Conflict('turn_superseded')
            if kind == 'order_cancellation_requires_fulfillment_review' and state.get('order_id'):
                from .amendments import record_request
                record_request(self.store.db, scope, state['order_id'], 'cancel', '')
            review=self.store.db.execute('''INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                VALUES(?,?,?,?,'pending',?)''',(scope.sender,scope.store,self.store.evidence(scope,event_id)['payload'].get('text',''),
                'خدمة مطلوبة: '+kind,datetime.now(ZoneInfo('Asia/Baghdad')).isoformat())).lastrowid
            if reassure_continue:
                state['control_mode'] = 'active'
                return dict(action='continue', review_id=review, reason=kind, service_reassured=True, reply='')
            state.update(control_mode='human',handoff_reason=kind)
            return dict(action='human',review_id=review,reason=kind,reply='')
        res = self.store.apply(scope,f'service:{event_id}',self.store.snapshot(scope)['version'],dict(kind=kind),handle)['result']
        if reassure_continue and res.get('action') == 'continue':
            gender = self.responses._customer_gender(scope, '', []) if self.responses else 'female'
            male = gender == 'male'
            if kind == 'delivery_deadline':
                msg = ('حقك علينا، ما نكدر نضمن موعد ساعة محددة، هسه نتابعها ويا شركة التوصيل ونرجعلك 🌷'
                       if male else 'حقج علينا، ما نكدر نضمن موعد ساعة محددة، هسه نتابعها ويا شركة التوصيل ونرجعلج 🌷')
            elif kind == 'address_addition':
                msg = ('وصلتني أخي 🌷 هسه أبلغ قسم التجهيز يضيفوها لعنوان طلبك.'
                       if male else 'وصلتني عيوني 🌷 هسه أبلغ قسم التجهيز يضيفوها لعنوان طلبج.')
            else:
                msg = ('حقك علينا، هسه نتابع طلبك ويا شركة التوصيل ونرجعلك 🌷'
                       if male else 'حقج علينا، هسه نتابع طلبج ويا شركة التوصيل ونرجعلج 🌷')
            parts = [dict(type='text', text=msg, service_reassurance=kind)]
            self.store.enqueue_reply(scope, f'service-reassure:{event_id}', res['state_version'], parts)
            res = dict(res, reply=dict(action='queued', parts=1))
        return res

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
