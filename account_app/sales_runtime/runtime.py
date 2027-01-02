"""One turn coordinator, usable with recorded or remote structured decisions.

No Flask import, sending, fulfillment, or implicit model choice. Each operation is
replayable and version-checked; a new message supersedes an in-flight decision.
"""
import json
import re
import time
from copy import deepcopy

from .. import catalog_profile, checkout, child_size_index, pricing, product_albums, product_links, product_variants, sales_intelligence, variant_inventory
from ..sales_recovery import alternative_photo_request, clearance_addon_answer
from .backup import BackupFailed, consult, failure_code
from .cart import CartService
from .contact import (adds_to_address, capture as capture_contact, checkout_followup, checkout_inspection_question, contact_only,
                      declined_phone, delivery_note, shipping_selection, stated_checkout_total)
from .references import References
from .checkout_net import accepted_line, agreed_lines, confirmed_stated_line
from .second_item import SecondChildMissing, advised_age_months, accepted_shown_piece, accepted_two_children, is_garment, corrects_booked_age, leaves_upsell, no_child_for_it, only_the_booked_piece, names_piece_and_colour, points_without_naming, missing_second_child, quotes_order_with, wants_other_colour
from .store import Conflict, Store, digest
from .contracts import clean_plan, validate_plan, DecisionRejected, DecisionUnavailable, BusinessChoice,ServiceRequired,message_context
from .facts import resolve as resolve_fact,PRODUCT_FACT_FIELDS,POLICY_FIELDS,requested_fields,only_same_day_question
from .intent import (prepurchase_return_question, accepts_purchase_prompt, recapped_line, largest_age, wants_largest_size, apply_intent, color_availability, color_correction, complete_choice, constraint, direct_clothing_size, direct_color, explicit_color_order,
                     explicit_cancellation, is_just_browsing, is_scope_closed, photo_replaces_selection, preferred_clothing_size, price_labels, purchase_declined, purchase_selected,
                     points_at_photo, referred_photo_color, rejected_colors)
from .orders import only_color_missing, verified_order
from .recovery import (browsing_photo_request, catalog_photo_request, clothing_size_label, grounded_plan,
                       moves_known_age, outage_recoverable_turn, recoverable_turn, skirt_length_request, split_color_photo_request, weight_fit)
from . import photo_orders


class TurnTools(Store):
    """Reuse the cart validators inside one outer transaction and one state copy.

    This deliberately has no nested commits or per-tool operation journals. The
    enclosing Store.apply journals all successful tools as one atomic proposal.
    """
    def __init__(self, store, scope, state, version):
        super().__init__(store.db)
        self.scope,self.state,self.version=scope,state,version

    def apply(self, scope, key, expected_version, command, handler):
        if scope!=self.scope or expected_version!=self.version or not self.db.in_transaction:
            raise Conflict('invalid_turn_tool_transaction')
        return dict(result=handler(self.state),replayed=False)

    def snapshot(self,scope):
        if scope!=self.scope:raise Conflict('invalid_turn_tool_scope')
        return dict(version=self.version,data=deepcopy(self.state))


def resolve_changes(plan, state, scope, event_id):
    """Models refer to existing lines; only the server assigns new identities."""
    commands=[]
    lines=deepcopy(state['cart'])
    for index,change in enumerate(plan.get('changes',[])):
        values=change['values']
        ref=change.get('line_ref')
        legacy=change.get('line_id')
        if ref is None and isinstance(legacy,str) and any(row['line_id']==legacy for row in lines):
            ref=legacy
        if ref:
            selected=[row for row in lines if row['line_id']==ref]
            if len(selected)!=1:raise Conflict('line_ref_not_in_current_cart')
        elif change.get('new_line'):
            selected=[]
        else:
            selected=[row for row in lines if (not values.get('product_id') or row['product_id']==values['product_id'])
                      and (not values.get('wearer_ref') or row.get('wearer_ref')==values['wearer_ref'])]
            if len(selected)>1:raise Conflict('ambiguous_line_reference: copy line_ref or explicitly add new_line')
        if selected:
            line_id=selected[0]['line_id']
        else:
            if change.get('remove'):raise Conflict('cannot_remove_unresolved_line')
            if not values.get('product_id'):raise Conflict('new_line_requires_catalog_product_id')
            line_id='line_'+digest([scope.key,event_id,index])[:20]
        commands.append(dict(line_id=line_id,values=values,remove=change.get('remove',False)))
        if change.get('remove'):
            lines=[row for row in lines if row['line_id']!=line_id]
        elif selected:
            lines[lines.index(selected[0])]=dict(selected[0],**values)
        else:
            lines.append(dict(line_id=line_id,**values))
    return commands


def allocated_color_changes(lines, product, allocation):
    product_id = product['product_id']
    colors = {item['color'] for item in allocation}
    changes = [dict(line_ref=line['line_id'], values={}, remove=True) for line in lines
               if product_variants.single_color(line.get('color')) not in colors]
    weight_mode = product['selection_mode'] == 'weight'
    documented_labels = set(product_variants.garment_labels(product))
    known_weights = {line.get('weight_kg') or line.get('size') for line in lines
                     if line.get('weight_kg') or line.get('size_source_kind') == 'weight'}
    shared_weight = next(iter(known_weights)) if len(known_weights) == 1 else None
    for item in allocation:
        color = item['color']
        old = next((line for line in lines if product_variants.single_color(line.get('color')) == color), None)
        values = dict(product_id=product_id, **item)
        label = item.get('size')
        if weight_mode and label and label not in documented_labels:
            values['size'] = ''
            if product.get('size_system') == 'weight':
                values['weight_kg'] = None
        elif weight_mode and not label and shared_weight and not old:
            values['weight_kg'] = float(shared_weight)
        if old:
            changes.append(dict(line_ref=old['line_id'], values=values))
        else:
            changes.append(dict(new_line=True, values=values))
    return changes


def photographed_colors(plan, state, product, event_id, text):
    """Two pictures of one model and «دزيلي اثنين رقم 4»: one piece in each pictured colour.

    When the pictures do not settle the colours, a colour the customer never wrote is dropped
    so that it is asked for instead of being guessed onto every piece.
    """
    changes = [change for change in plan.get('changes') or [] if not change.get('remove')]
    pid = (product or {}).get('product_id')
    if state.get('order_id') or not pid or len(changes) != 1:
        return []
    values = changes[0].get('values') or {}
    shots = [p for p in ((state.get('media_observations') or {}).get(str(event_id)) or {}).get('positions') or []
             if not p.get('sticker') and not p.get('contact_image')]
    quantity = values.get('quantity') or 0
    palette = product_variants.colors(product.get('colors'))
    if (values.get('product_id') not in (None, pid) or len(shots) < 2 or quantity != len(shots) or len(palette) < 2
            or any(p.get('product_id') != pid for p in shots) or product_variants.requested(text)['colors']):
        return []
    colors = [p.get('color') if p.get('color') in palette else None for p in shots]
    if None in colors:
        values.pop('color', None)
        return []
    if len(set(colors)) != len(colors):
        return []
    shared = {key: value for key, value in values.items() if key not in {'product_id', 'color', 'quantity'}}
    return [dict(shared, color=color, quantity=1) for color in colors]


def question_before_album(store, scope, event_id):
    from .response import question_before_photo
    recent = store.db.execute(
        "SELECT actor,payload FROM sales_v2_events WHERE scope=? AND id<=? AND kind='message' ORDER BY id DESC LIMIT 9",
        (scope.key, event_id)).fetchall()
    return question_before_photo([dict(actor=row[0], **message_context(json.loads(row[1])))
                                  for row in reversed(recent)])


def kept_offer(catalog, replies, text):
    """«ما اريد التراك، بس القمصلة» after we showed one of each: the model that stays."""
    refused, wanted = catalog_profile.excluded_types(text), catalog_profile.query_types(text)
    if not refused or len(wanted) != 1:
        return None
    for reply in reversed(replies):
        offered = [catalog.products[pid] for pid in reply.get('offered_match_ids') or [] if pid in catalog.products]
        if len(offered) < 2:
            continue
        kept = [p for p in offered if catalog_profile.effective_family(p) == wanted[0]
                and product_albums.stock_state(p) == 'available']
        return kept[0]['product_id'] if len(kept) == 1 else None
    return None


class Runtime:
    def __init__(self, store, catalog_loader, orders, decide,policy_loader=None, *, backup=None, text_reference=None,
                 on_photo_focus=None, history_loader=None):
        self.store, self.catalog_loader, self.orders, self.decide = store, catalog_loader, orders, decide
        self.policy_loader=policy_loader or (lambda sid:dict(inspection_policy=orders.confirmation.split('. ',1)[-1]))
        self.backup = backup
        self.text_reference = text_reference
        self.on_photo_focus = on_photo_focus
        self.history_loader = history_loader

    def photo_choice(self, scope, event_id, text, media, reference, state, catalog):
        # Only the current photo or the immediately adjacent customer turn can
        # explain a different name. An old picture cannot override a new choice.
        preceding = self.store.db.execute('''SELECT e.id,e.payload FROM sales_v2_events AS e
            JOIN sales_v2_events AS current ON current.scope=e.scope AND current.id=?
            WHERE e.scope=? AND e.id<? AND e.kind='message' AND e.actor='customer'
            AND current.received_at-e.received_at<=1800 ORDER BY e.id DESC LIMIT 1''',
            (event_id, scope.key, event_id)).fetchone()
        image_ref = reference if media else None
        referring_text = text
        image_event = event_id
        if media and not text.strip() and preceding:
            referring_text = json.loads(preceding[1]).get('text', '')
        elif not media and preceding:
            previous_media = state.get('media_observations', {}).get(str(preceding[0]))
            if previous_media and previous_media['status'] == 'matched':
                image_ref = References(self.store, catalog).resolve(scope, media=previous_media)
                image_event = preceding[0]
                if reference.get('product_id') not in (None, image_ref['product_id']):
                    return None
                named = direct_color(text) or color_availability(text)
                stock = product_variants.colors(catalog.get(image_ref['product_id']).get('colors'))
                if (named in stock and named != image_ref.get('available_photo_color')
                        and not re.search(r'صور[ةه]|^(?:هذا|هاي|هذي|نفس)\s+', text)):
                    return None
            elif not previous_media and points_at_photo(text):
                image_event, image_ref = self.pointed_photo(scope, event_id, reference, state, catalog)
        if not image_ref:
            return None
        caption = referring_text.strip().splitlines()[-1] if referring_text.strip() else ''
        color = referred_photo_color(caption, image_ref.get('available_photo_color'))
        if color:
            return dict(product_id=image_ref['product_id'], color=color, image_event=image_event,
                        availability_question=bool(color_availability(caption)))
        return None

    def pointed_photo(self, scope, event_id, reference, state, catalog):
        """«اريد هذا» two messages after the photo still means it, unless something newer took its place."""
        seen = {int(key): item for key, item in (state.get('media_observations') or {}).items() if int(key) < event_id}
        if not seen:
            return None, None
        source = max(seen)
        kept = self.store.db.execute('''SELECT 1 FROM sales_v2_events AS e JOIN sales_v2_events AS current
            ON current.scope=e.scope AND current.id=? WHERE e.scope=? AND e.id=? AND current.received_at-e.received_at<=3600''',
            (event_id, scope.key, source)).fetchone()
        after = self.store.db.execute('''SELECT payload FROM sales_v2_events WHERE scope=? AND id>? AND id<?
            AND kind='message' AND actor='customer' ''', (scope.key, source, event_id)).fetchall()
        # Our own pictures after it, or a colour the customer named since, are the newer meaning of «هذا».
        ours = self.store.db.execute('''SELECT o.payload FROM sales_v2_outbox AS o WHERE o.scope=? AND o.status='accepted'
            AND json_extract(o.payload,'$.type')='image' AND CAST(substr(o.reply_key,instr(o.reply_key,':')+1) AS INTEGER)>=?
            LIMIT 1''', (scope.key, source)).fetchone()
        if (not kept or ours or len(after) > 6 or seen[source].get('status') != 'matched'
                or any(product_variants.requested(json.loads(row[0]).get('text') or '')['colors'] for row in after)):
            return None, None
        found = References(self.store, catalog).resolve(scope, media=seen[source])
        if (not found.get('available_photo_color')
                or reference.get('product_id') not in (None, found.get('product_id'))
                or state.get('focus_product_id') not in (None, found.get('product_id'))):
            return None, None
        return source, found

    def accept_photo_focus(self, scope, event_id, snap, product, text, *, source='image'):
        product_id = product['product_id']
        state = snap['data']
        old_products = {line['product_id'] for line in state['cart']}
        replacing = bool(old_products and product_id not in old_products)
        changing_focus = state.get('focus_product_id') not in (None, product_id)
        if state.get('order_id'):
            return snap
        corrected = False
        if replacing:
            previous = self.store.db.execute("""SELECT e.payload FROM sales_v2_events AS e
                JOIN sales_v2_events AS current ON current.scope=e.scope AND current.id=?
                WHERE e.scope=? AND e.id<? AND e.kind='message' AND e.actor='customer'
                AND current.received_at-e.received_at<=1800 ORDER BY e.id DESC LIMIT 1""",
                (event_id, scope.key, event_id)).fetchone()
            corrected = photo_replaces_selection(text) or (
                previous and photo_replaces_selection(json.loads(previous[0]).get('text', '')))
            if not corrected and source == 'presentation' and len(old_products) == 1:
                wants_combine = bool(re.search(
                    r'ويا[ها]?|ضيف|اضيف|اضاف[هة]|الاثنين|اثنينه|ثنيهم|ثنتين|سو[ىيةه]|مع\s*(?:ال)?اول|الثاني[ةه]\s*ويا',
                    checkout.normalized(text or ''),
                ))
                if not wants_combine:
                    last_out_row = self.store.db.execute(
                        "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                        (scope.key,),
                    ).fetchone()
                    last_out_txt = json.loads(last_out_row[0]).get('text', '') if last_out_row else ''
                    offered_add_to_first = bool(re.search(r'اضيفه\s+ويا\s+الاول|ويا\s+الاول\s+بنفس\s+الطلب', checkout.normalized(last_out_txt)))
                    if not state.get('purchase_event') or not offered_add_to_first:
                        corrected = True
        # A picture of another model, a day or more after an unfinished selection, starts a new request.
        forgotten = replacing and source == 'image' and self.store.db.execute(
            """SELECT (SELECT received_at FROM sales_v2_events WHERE id=?)-MAX(e.received_at)>86400
                FROM sales_v2_evidence AS v JOIN sales_v2_events AS e ON e.id=v.event_id WHERE v.scope=?""",
            (event_id, scope.key)).fetchone()[0]
        reset_selection = replacing and (corrected and len(old_products) == 1 or forgotten)
        if not reset_selection and not changing_focus and state.get('focus_source') == 'image':
            return snap

        def apply_focus(current):
            if self.orders.allow_write and not self.orders.allow_write(scope):
                raise Conflict('turn_superseded')
            if reset_selection or (changing_focus and not old_products):
                current.update(cart=[], purchase_event=None, conditions=[])
                for field in ('checkout_prompt', 'price_request', 'stated_clothing_size'):
                    current.pop(field, None)
            current.update(focus_product_id=product_id, focus_source='image')
            if self.on_photo_focus:
                self.on_photo_focus(scope, product)
            return dict(product_id=product_id)

        self.store.apply(scope, f'photo-focus:{event_id}', snap['version'], dict(product_id=product_id), apply_focus)
        return self.store.snapshot(scope)

    def decision_call(self,scope,event_id,context,previous=None,error=None,*,advice=None):
        # A duplicate webhook or worker restart cannot reset the model budget.
        with self.store.transaction():
            count=self.store.db.execute("""SELECT COUNT(*) FROM sales_v2_model_attempts WHERE scope=? AND event_id=?
                                           AND stage IN ('decision','repair','consulted_decision')""",
                                       (scope.key,event_id)).fetchone()[0]
            if count >= (3 if advice else 2):
                raise DecisionRejected('decision_budget_exhausted')
            attempt=self.store.db.execute('''INSERT INTO sales_v2_model_attempts
                (scope,event_id,stage,status,created_at) VALUES(?,?,?,'running',?)''',
                (scope.key,event_id,'consulted_decision' if advice else 'repair' if error else 'decision',time.time())).lastrowid
        try:
            if advice:
                result = self.decide.with_advice(context, advice)
            else:
                result=self.decide(context) if error is None else self.decide.repair(context,previous,error)
        except Exception as exc:
            with self.store.transaction():
                self.store.db.execute("UPDATE sales_v2_model_attempts SET status='failed',error_code=? WHERE id=?",
                                      (failure_code(exc),attempt))
            raise
        with self.store.transaction():
            self.store.db.execute("UPDATE sales_v2_model_attempts SET status='returned' WHERE id=?",(attempt,))
        return result

    def recover_decision(self, scope, event_id, version, context, failure, previous=None, reason=None):
        # Try FREE deterministic recovery for simple turns before calling the expensive backup consultant.
        plan = recoverable_turn(context)
        if plan is not None:
            return plan, None
        try:
            advice = consult(self.store, scope, event_id, version, 'decision', self.backup,
                             context, reason or str(failure), previous, history_loader=self.history_loader)
            if advice is not None:
                try:
                    alternate = clean_plan(self.decision_call(scope,event_id,context,advice=advice))
                except (DecisionRejected, DecisionUnavailable, ValueError) as exc:
                    if isinstance(exc, DecisionUnavailable):
                        outage_plan = outage_recoverable_turn(context)
                        if outage_plan is not None:
                            return outage_plan, None
                    raise BackupFailed('primary_decision_failed_after_consultation') from exc
                # An explicit Sol correction still passes the normal cart transaction.
                if advice['changes']:
                    alternate['changes'] = advice['changes']
                return alternate, advice
        except BackupFailed as bf_exc:
            if str(bf_exc) == 'backup_model_failed':
                # «اثبت» or an age needs no model, whichever way the models failed.
                outage_plan = outage_recoverable_turn(context)
                if outage_plan is not None and (isinstance(failure, DecisionUnavailable)
                                                or not moves_known_age(context, outage_plan)):
                    return outage_plan, None
            raise
        if isinstance(failure, DecisionUnavailable):
            outage_plan = outage_recoverable_turn(context)
            if outage_plan is not None:
                return outage_plan, None
        if isinstance(failure, DecisionRejected) and getattr(type(self.decide), 'fallback_allowed', False):
            return grounded_plan(context), None
        raise failure

    def accept_checkout_prompt(self, scope, key, version, outbox_id):
        def handle(state):
            row = self.store.db.execute('SELECT status,payload FROM sales_v2_outbox WHERE id=? AND scope=?',
                                       (outbox_id, scope.key)).fetchone()
            payload = json.loads(row[1]) if row else {}
            if not row or row[0] != 'accepted' or payload.get('purpose') != 'checkout_contacts':
                raise Conflict('checkout_prompt_not_accepted')
            state['checkout_prompt'] = dict(outbox_id=outbox_id)
            return dict(checkout_prompt=outbox_id)
        return self.store.apply(scope, key, version, dict(prompt=outbox_id), handle)

    def past_the_photo(self, scope, state, catalog, pending_id, text):
        """The model an unread picture must no longer hide: the one we just asked about, or a later visit's ad."""
        if re.search(r'صور|هذ[اهيو]|هاي|فيديو', checkout.normalized(text)):
            return None
        last = self.store.db.execute("""SELECT json_extract(payload,'$.question_field') FROM sales_v2_outbox
            WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1""", (scope.key,)).fetchone()
        if state.get('focus_product_id') and last and re.fullmatch(r'cart\..+\.(?:age_months|size|color)', last[0] or ''):
            return state['focus_product_id']
        later = self.store.db.execute(
            """SELECT json_extract(cur.payload,'$.ad') FROM sales_v2_events cur JOIN sales_v2_events old ON old.scope=cur.scope
               WHERE cur.scope=? AND old.id=? AND cur.id>old.id AND cur.actor='customer'
               AND cur.received_at-old.received_at>=86400 AND json_extract(cur.payload,'$.ad.ad_id') IS NOT NULL
               ORDER BY cur.id DESC LIMIT 1""", (scope.key, pending_id)).fetchone()
        found = References(self.store, catalog).resolve(scope, ad=json.loads(later[0])) if later else {}
        return found.get('product_id') if found.get('status') == 'known' else None

    @staticmethod
    def pending_photo(state):
        observations = state.get('media_observations', {})
        last = max((int(key) for key, observation in observations.items()
                    if observation['status'] not in {'sticker', 'unsupported'}), default=0)
        if last > state.get('resolved_photo_event', 0) and observations[str(last)]['status'] != 'matched':
            return last, observations[str(last)]
        return None, None

    def resolve_ordinal_bot_photo(self, scope, text, catalog):
        """Resolve customer choices like 'نريد الصورة الأولى' / 'الصورة الثانية' against recently sent bot photos."""
        clean = checkout.normalized(text or '').strip()
        if not clean or re.search(r'(?:ما|لا)\s*(?:اريد|نريد)', clean):
            return None
        explicit_patterns = (
            (1, r'(?:ال)?صور[هة]\s+(?:ال)?اول[ىيهة]|اول\s+صور[هة]|(?:ال)?موديل\s+(?:ال)?اول|(?:ال)?صور[هة]\s*(?:رقم\s*)?1(?!\d)'),
            (2, r'(?:ال)?صور[هة]\s+(?:ال)?ثاني[هة]?|ثاني\s+صور[هة]|(?:ال)?موديل\s+(?:ال)?ثاني|(?:ال)?صور[هة]\s*(?:رقم\s*)?2(?!\d)'),
            (3, r'(?:ال)?صور[هة]\s+(?:ال)?ثالث[هة]?|ثالث\s+صور[هة]|(?:ال)?موديل\s+(?:ال)?ثالث|(?:ال)?صور[هة]\s*(?:رقم\s*)?3(?!\d)'),
            (4, r'(?:ال)?صور[هة]\s+(?:ال)?رابع[هة]?|رابع\s+صور[هة]|(?:ال)?موديل\s+(?:ال)?رابع|(?:ال)?صور[هة]\s*(?:رقم\s*)?4(?!\d)'),
        )
        short_patterns = (
            (1, r'^(?:(?:اريد|نريد|اختار|ناخذ|اخذ)\s+)?(?:ال)?اول[ىيهة](?:\s+(?:بس|عفي[هة]|حبيبتي|حياتي|عيني))?$'),
            (2, r'^(?:(?:اريد|نريد|اختار|ناخذ|اخذ)\s+)?(?:ال)?ثاني[هة]?(?:\s+(?:بس|عفي[هة]|حبيبتي|حياتي|عيني))?$'),
            (3, r'^(?:(?:اريد|نريد|اختار|ناخذ|اخذ)\s+)?(?:ال)?ثالث[هة]?(?:\s+(?:بس|عفي[هة]|حبيبتي|حياتي|عيني))?$'),
            (4, r'^(?:(?:اريد|نريد|اختار|ناخذ|اخذ)\s+)?(?:ال)?رابع[هة]?(?:\s+(?:بس|عفي[هة]|حبيبتي|حياتي|عيني))?$'),
        )
        chosen_pos = None
        is_explicit = False
        for pos, pat in explicit_patterns:
            if re.search(pat, clean):
                chosen_pos = pos
                is_explicit = True
                break
        if chosen_pos is None:
            for pos, pat in short_patterns:
                if re.fullmatch(pat, clean.strip(' .،!؟?')):
                    chosen_pos = pos
                    break
        if chosen_pos is None:
            return None
        rows = self.store.db.execute(
            "SELECT reply_key, payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 20",
            (scope.key,),
        ).fetchall()
        batch_key = None
        batch_photos = []
        for reply_key, raw_payload in rows:
            try:
                part = json.loads(raw_payload)
            except Exception:
                continue
            base_key = str(reply_key or '').split(':batch:', 1)[0]
            if part.get('type') == 'image' and part.get('product_id'):
                if batch_key is None:
                    batch_key = base_key
                if base_key == batch_key:
                    batch_photos.append(part)
                else:
                    break
            elif batch_key is not None and base_key != batch_key:
                break
        batch_photos.reverse()
        if not batch_photos:
            return None
        distinct_pids = list(dict.fromkeys(p['product_id'] for p in batch_photos))
        # Require at least 2 photos in the sent batch for positional picks >= 2,
        # or at least 2 distinct products for short bare ordinals ("الأولى").
        if not is_explicit and len(distinct_pids) < 2:
            return None
        if chosen_pos > len(batch_photos):
            return None
        picked = batch_photos[chosen_pos - 1]
        pid = picked['product_id']
        prod = catalog.products.get(pid)
        if not prod or prod.get('status', 'active') != 'active':
            return None
        if product_albums.stock_state(prod) != 'available':
            return None
        ref = dict(status='known', source='presentation', product_id=pid)
        if picked.get('color'):
            ref['available_photo_color'] = picked['color']
        return ref

    def answers_details_request(self, scope, state, text):
        """The address we asked for, sent from under another ad: it is still for the piece we asked about."""
        if state.get('order_id') or not {'phone', 'address'} & set(checkout.contact_fields(text, {})):
            return False
        rows = self.store.db.execute("""SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' AND reply_key=(
            SELECT reply_key FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1)""",
                                     (scope.key, scope.key)).fetchall()
        asked = checkout.normalized(' '.join(json.loads(row[0]).get('text') or '' for row in rows))
        return bool(re.search(r'(?<!\w)(?:ال)?(?:عنوان\w*|رقم\s+(?:ال)?(?:موبايل|تلفون|هاتف)\w*)', asked)
                    and not product_variants.child_ages(text) and not product_variants.requested(text)['colors'])

    def reference_for(self, scope, catalog, state, payload):
        text = payload.get('text', '')
        if payload.get('staff_verified_product') == state.get('focus_product_id') and payload.get('staff_verified_product'):
            product_id = payload['staff_verified_product']
            catalog.get(product_id)
            return dict(status='known', source='staff', product_id=product_id)
        # Explicit Reply/Quote (Zernio message.metadata.quotedMessageId):
        # directly identifies the intended product unless a new matched image arrived in the same turn.
        obs_now = payload.get('observation')
        quoted = payload.get('quoted_message')
        if isinstance(quoted, dict) and not (isinstance(obs_now, dict) and obs_now.get('status') == 'matched'):
            q_pid = quoted.get('product_id')
            if not q_pid and isinstance(quoted.get('text'), str) and quoted['text'].strip():
                code_hits = list(dict.fromkeys(
                    code.upper() for code in re.findall(r'\b(P\d{3,4})\b', quoted['text'], re.I)
                    if code.upper() in catalog.products
                ))
                if len(code_hits) == 1:
                    q_pid = code_hits[0]
            if q_pid and q_pid in catalog.products:
                if catalog.products[q_pid].get('status', 'active') != 'active':
                    return dict(status='unavailable', source='quoted_message', product_id=q_pid)
                return dict(status='known', source='quoted_message', product_id=q_pid)
        pending_id, pending = self.pending_photo(state)
        if pending and len(pending.get('product_ids', [])) >= 2 and contact_only(text) and not purchase_selected(text):
            # A school, street colour or district number in the shipping address isn't an album pick.
            return dict(status='none')
        refs = References(self.store, catalog)
        ad = payload.get('ad')
        if not pending:
            reference = refs.resolve(scope, ad=ad, media=payload.get('observation'), text=text)
        else:
            reference = refs.resolve(scope, media=payload.get('observation'), text=text)
        if pending and len(pending.get('positions', [])) >= 2 and not state.get('order_id'):
            positions = pending.get('positions') or []
            # Standalone product noun in reply to an album ("التراك"). Do not
            # conflate suits with tracksuits when both are in the same album.
            noun = re.fullmatch(r'(?:ال)?(تراك|سوت|تنور[هة]|قميص|فستان|قمصل[هة]|جاكيت|دشداش[هة]|بنطلون|طقم)',
                                checkout.normalized(text).strip(' .،!'))
            if noun and not payload.get('observation') and all(positions):
                matching = {p['product_id'] for p in positions if p.get('product_id') and re.search(
                    r'(?<!\w)(?:ال)?' + re.escape(noun[1]) + r'(?!\w)',
                    checkout.normalized(catalog.products.get(p['product_id'], {}).get('product_name') or ''))}
                if len(matching) == 1:
                    chosen_pid = next(iter(matching))
                    catalog.get(chosen_pid)
                    return dict(status='known', source='image', product_id=chosen_pid)
            ordinal_text = text
            if re.fullmatch(r'[1-8]', checkout.normalized(text).strip()):
                previous = self.store.db.execute("""SELECT payload FROM sales_v2_outbox
                    WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1""", (scope.key,)).fetchone()
                if previous and json.loads(previous[0]).get('question_stage') == 'photo-number':
                    ordinal_text = 'الصورة رقم ' + text
            chosen = self.album_ordinals(ordinal_text, positions)
            if chosen is not None:
                if not chosen:
                    return dict(status='none')
                if any(catalog.products.get(pid, {}).get('status') not in {None, 'active'} for pid in chosen):
                    return dict(status='none')
                if len(chosen) == 1:
                    return dict(status='known', source='image', product_id=chosen[0])
                return dict(status='multiple', source='image', product_ids=chosen)
        if reference['status'] == 'none' and not payload.get('observation') and payload.get('media_kind', 'text') == 'text':
            ordinal_ref = self.resolve_ordinal_bot_photo(scope, text, catalog)
            if ordinal_ref:
                reference = ordinal_ref
        if reference['status'] == 'unavailable':
            return reference
        if reference['status'] == 'known':
            if (state.get('focus_source') == 'image' and reference['source'] == 'ad'
                    and reference['product_id'] != state.get('focus_product_id')):
                # Ignore a stale repeated ad_id from earlier in the same chat,
                # but honor a brand-new ad click for a different product.
                current_ad_id = (ad or {}).get('ad_id') if isinstance(ad, dict) else (ad if isinstance(ad, str) else None)
                seen_ad = False
                if current_ad_id and self.answers_details_request(scope, state, text):
                    return dict(status='none')
                if current_ad_id:
                    prior_ads = self.store.db.execute(
                        # A click a day later is a new visit, even from an ad this chat came from before.
                        # A click whose turn a second message cut short was never answered, so it is still new.
                        """SELECT e.payload FROM sales_v2_events e WHERE scope=? AND actor='customer' AND received_at>
                           (SELECT MAX(received_at) FROM sales_v2_events WHERE scope=? AND actor='customer')-86400
                           AND (id=(SELECT MAX(id) FROM sales_v2_events WHERE scope=e.scope AND actor='customer')
                                OR id<=COALESCE((SELECT MAX(a.id) FROM sales_v2_events a JOIN sales_v2_outbox r
                                                 ON r.scope=a.scope AND r.status='accepted' AND r.reply_key LIKE '%:'||a.id
                                                 WHERE a.scope=? AND a.actor='customer'),e.id))
                           ORDER BY e.id DESC LIMIT 30""",
                        (scope.key, scope.key, scope.key),
                    ).fetchall()
                    # Skip the very latest event (which is the current turn itself).
                    for (raw_p,) in prior_ads[1:]:
                        try:
                            p_ad = (json.loads(raw_p) or {}).get('ad')
                        except Exception:
                            p_ad = None
                        p_ad_id = p_ad.get('ad_id') if isinstance(p_ad, dict) else (p_ad if isinstance(p_ad, str) else None)
                        if p_ad_id and str(p_ad_id) == str(current_ad_id):
                            seen_ad = True
                            break
                if seen_ad or not current_ad_id:
                    return dict(status='none')
            return reference
        if pending and reference['status'] == 'none':
            ad = ad or self.store.evidence(scope, pending_id)['payload'].get('ad')
            if ad:
                reference = refs.resolve(scope, ad=ad)

        old_context = state.get('focus_product_id')
        if not old_context and len({line['product_id'] for line in state['cart']}) == 1:
            old_context = state['cart'][0]['product_id']
        if state.get('order_id'):
            return dict(status='none') if pending else reference
        if not pending and old_context and catalog.products.get(old_context, {}).get('status', 'active') != 'active':
            return dict(status='unavailable', source='conversation', product_id=old_context)
        if not pending and (old_context or state['cart'] or payload.get('media_kind') != 'text'):
            return reference
        if (reference.get('source') == 'product_link' and reference['status'] != 'known'
                or pending and state['cart'] and not old_context):
            return reference
        if pending and old_context and checkout.explicit_purchase(text):
            named_item = re.search(r'(?:ثبت\s*لي|ثبتي\s*لي|احجزي\s*لي)\s+(?:(?:الحجز|حجز|الطلب|على)\s+)*([^\n،.!?؟]{1,45})',
                                   checkout.normalized(text))
            family = catalog_profile.query_type(named_item[1]) if named_item else None
            if family and family == catalog_profile.effective_family(catalog.get(old_context)):
                return dict(status='known', source='explicit_existing_product', product_id=old_context)

        hint = (self.text_reference(scope, text, catalog, preferred=old_context if pending else None)
                if self.text_reference else None)
        unavailable = catalog.products.get(old_context) or (catalog.products.get(hint['product_id']) if hint else None)
        if not pending and unavailable and unavailable.get('status', 'active') != 'active':
            return dict(status='unavailable', source='conversation', product_id=unavailable['product_id'])
        if hint and hint['source'] == 'text':
            catalog.get(hint['product_id'])
            return dict(hint, status='known')
        if not pending:
            if hint and (reference['status'] == 'none' or reference == {'status': 'unknown', 'source': 'ad'}):
                catalog.get(hint['product_id'])
                return dict(hint, status='known')
            return reference
        latest_match = pending.get('latest_match')
        fields = set(requested_fields(text))
        refers_to_other_image = re.search(r'(?<!\w)(?:الاول[ىيهة]?|قبلها|السابق[هة]?)(?!\w)',
                                          checkout.normalized(text))
        safe_fields = (fields and fields <= {'price', 'sizes', 'wholesale', 'delivery_fee', 'delivery_time',
                                             'payment', 'inspection_policy', 'fabric', 'fabric_feel',
                                             'cut', 'width', 'length', 'stretch', 'season'})
        plural_reference = re.search(r'ثنتين|ثنين|صورتين|هذني|كلهن|كلهم|كل\s+(?:صور[ةه]|وحد[ةه])', checkout.normalized(text))
        new_photo_only = payload.get('media_kind') in {'image', 'video'} and not text.strip()
        if (latest_match and not refers_to_other_image and not plural_reference
                and (len(pending.get('product_ids', [])) < 2
                     or (new_photo_only and question_before_album(self.store, scope, pending_id))
                     or (not new_photo_only and payload.get('media_kind') in {'image', 'video'} and safe_fields
                         and re.search(r'(?:قماش|لون|سعر|قياس|طول|خام)(?:ه|ها)(?!\w)', checkout.normalized(text))))
                and not purchase_selected(text) and not catalog_photo_request(text)
                and (safe_fields or new_photo_only or not fields and product_variants.weight_answer(text))):
            if catalog.products.get(latest_match, {}).get('status', 'active') != 'active':
                return dict(status='unavailable', source='latest_verified_image', product_id=latest_match)
            catalog.get(latest_match)
            return dict(status='provisional', source='latest_verified_image', product_id=latest_match,
                        photo_event=pending_id)
        candidate = reference if reference['status'] == 'known' else hint
        if not candidate or pending['status'] == 'ambiguous' or reference.get('status') == 'ambiguous':
            return dict(status='none')

        product_id = candidate['product_id']
        catalog.get(product_id)
        if checkout.is_confirmation(text):
            last_reply = self.store.db.execute(
                "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                (scope.key,)).fetchone()
            confirmation = json.loads(last_reply[0]).get('confirm_photo_product') if last_reply else None
            if confirmation == {'event': pending_id, 'product_id': product_id}:
                return dict(status='known', source='confirmed_photo_context', product_id=product_id)
        # An unresolved photo is never evidence for a cart change. The candidate
        # can still answer questions about the campaign in the meantime.
        return dict(candidate, status='provisional', photo_event=pending_id)

    @staticmethod
    def album_ordinals(text, positions):
        """None: no ordinal. Empty: the requested position is not verified."""
        if not positions:
            return None
        clean = checkout.normalized(text)
        if re.search(r'(?<!\w)(?:مو|ما\s*اريد|لا\s*اريد|غير|لو|او|عدا|الا)(?!\w)', clean):
            return None
        labels = ['اول', 'ثاني', 'ثالث', 'رابع', 'خامس', 'سادس', 'سابع', 'ثامن']
        indexes = []
        for m in re.finditer(r'(?<!\w)و?(?:(?:ال)?صور[هة]\s+(?:رقم\s*)?([1-8])|'
                             r'(?:ال)?(اول|ثاني|ثالث|رابع|خامس|سادس|سابع|ثامن)[ىيهة]?)(?!\w)', clean):
            if re.search(r'(?:ولد|طفل|بنت|عمر|قياس|لون|واحد)\s*$', clean[:m.start()]):
                continue
            indexes.append(int(m[1])-1 if m[1] else labels.index(m[2]))
        if not indexes:
            return None
        photos = [p for p in positions if not p.get('sticker') and not p.get('contact_image')]
        if any(i >= len(photos) or not photos[i].get('product_id') for i in indexes):
            return []
        return list(dict.fromkeys(photos[i]['product_id'] for i in indexes))

    @staticmethod
    def resolved_multi_photo_picks(catalog, candidate_ids, text, *, has_contact=False, on_photo_turn=False):
        """Resolve explicit customer picks from a 2-4+ matched photo batch so long multi-photo
        conversations flow straight into multi-item cart/checkout instead of looping on photo_pending."""
        valid = list(dict.fromkeys(candidate_ids or []))
        if any(pid not in catalog.products or catalog.products[pid].get('status', 'active') != 'active' for pid in valid):
            return []
        if len(valid) < 2:
            return []
        clean = checkout.normalized(text or '').strip()
        if not clean or (contact_only(text) and not purchase_selected(text)):
            return []
        # Pure browsing/availability questions on the photo turn itself (e.g. "ذني الاربع موديلات متوفرات عمر 10 وبشكد كل واحد؟")
        # should still use clarify_image so the customer sees every model's photo + price first.
        is_pure_question = bool(
            re.search(r'[؟?]|شكد|بشكد|كم\s+سعر|بكم|متوفر(?:ات|ه|ة)?|موجود(?:ات|ه|ة)?|السعر', clean)
            and not has_contact
            and not re.search(r'(?:اريد|نريد|اثبت|ثبت|احجز|حجز|خل(?:ي|يلي)|اوصي|هس[هة]\s+عرفتي)', clean)
        )
        if on_photo_turn and is_pure_question:
            return []
        # 1) Collective / multi-item assignment signals ("ثنينهم", "ثنيهم", "اثنيهن", "ثنيناتهم", "ثلاثتهم", "كلهم", "الأول ... والثاني ...", "اثنين ... ووحدة ...")
        collective = bool(
            re.search(
                r'(?<!\w)(?:ثنينهم|ثنيهم|اثنينهم|اثنيهم|تنينهم|ثنتينهم|اثنتينهم|اثنينهن|اثنيهن|ثنينهن|ثنينات(?:هم|هن)?|ثلاثتهم|اربعتهم|كلهم|كلهن|'
                r'الموديلين|الموديلان|اريدهم|اريدهن|اثبتهم|ثبتيهم|ثبتيهن|احجزيهم|اخذهم|ناخذهم)(?!\w)',
                clean,
            )
            or re.search(r'(?:الاول|اول\s+واحد).{0,35}(?:والثاني|ثاني\s+واحد)', clean)
            or re.search(r'(?:اثنين|ثنين|2).{0,45}(?:و+حد[هة]|واحد[هة]?|1)', clean)
        )
        # 2) Direct matching against the candidate products by name words, family, audience, or unique color
        picked = []
        stop = {'اطفال', 'ولادي', 'بناتي', 'موديل', 'قطعة', 'قطعه', 'قياس', 'خاص', 'شتوي', 'صيفي', 'من', 'الى', 'مع'}
        asked_fams = set(catalog_profile.query_types(clean))
        if asked_fams & {'sets', 'tracksuits'}:
            asked_fams |= {'sets', 'tracksuits'}
        asked_colors = set(product_variants.requested(clean)['colors'])
        # A named piece among previously displayed alternatives beats a
        # shared family synonym (تراك/بدلة) or a color both pieces have.
        if (not collective and not on_photo_turn and len(asked_colors) == 1
                and purchase_selected(clean) and not re.search(r'(?<!\w)(?:مو|غير|ولا|لو|او|وال\w+)(?!\w)', clean)):
            words = {re.sub(r'^ال', '', w) for w in re.findall(r'\w+', clean)}
            matches = []
            for pid in valid:
                p = catalog.products[pid]
                names = {re.sub(r'^ال', '', w) for w in checkout.normalized(p.get('product_name') or '').split()}
                if ((names - stop) & words and asked_colors <= set(product_variants.colors(p.get('colors')))
                        and product_albums.stock_state(p) == 'available'):
                    matches.append(pid)
            if len(matches) == 1 and len(asked_fams) <= 2:
                return matches
        fam_counts = {}
        aud_map = {}
        price_map = {}
        for pid in valid:
            p_meta = catalog.products[pid]
            pf = catalog_profile.effective_family(p_meta)
            fam_counts[pf] = fam_counts.get(pf, 0) + 1
            aud_map[pid] = product_links._audience(p_meta) or ''
            try:
                _, pr_v, _ = pricing.terms(p_meta)
                price_map[pid] = pr_v
            except Exception:
                price_map[pid] = None
        asked_aud = catalog_profile.query_audience(clean)
        asked_prices = set()
        for m_pr in re.finditer(r'(?:بـ?\s*|ابو\s*|ام\s*|سعر\s*)?(\d{1,3})\s*(?:الف|الاف|ألف|آلاف)\b|(?:بـ?\s*)(\d{4,6})(?!\d)', clean):
            raw_n = int(m_pr.group(1)) * 1000 if m_pr.group(1) else int(m_pr.group(2))
            if 1000 <= raw_n <= 500000:
                asked_prices.add(raw_n)
        # «ام 18» names the offered model that costs 18 thousand.
        asked_prices |= price_labels(clean) & set(price_map.values())
        if not collective and not on_photo_turn and (asked_aud or asked_prices):
            aud_price_hits = [
                pid for pid in valid
                if product_albums.stock_state(catalog.products[pid]) == 'available'
                and (not asked_aud or aud_map.get(pid) == asked_aud)
                and (not asked_prices or price_map.get(pid) in asked_prices)
            ]
            if len(aud_price_hits) == 1 and (asked_prices or purchase_selected(clean) or re.search(r'اريد|نريد|اختار|احجز|ثبت|هذا|هاي', clean)):
                return aud_price_hits
        for pid in valid:
            prod = catalog.products[pid]
            pname = checkout.normalized(prod.get('product_name') or '').strip()
            tokens = [t for t in re.split(r'\s+', pname) if len(t) >= 3 and t not in stop]
            name_hit = bool(pname and len(pname) >= 4 and pname in clean)
            if not name_hit and tokens:
                # Match distinctive stem (e.g. "جنز", "صوف", "فرو", "مدرسة", "بيبي", "بنفسجي", "كروهات")
                # ignoring leading "ال"
                stripped_clean = re.sub(r'(?<!\w)ال(?=[\u0621-\u064a]{3,})', '', clean)
                hits = sum(1 for t in tokens if re.sub(r'^ال', '', t) in stripped_clean)
                if hits >= min(2, len(tokens)) or (len(tokens) >= 2 and any(
                        re.sub(r'^ال', '', t) in stripped_clean and re.sub(r'^ال', '', t) not in {'طقم', 'تراك', 'قمصلة', 'قمصله', 'جاكيت', 'فستان', 'بدلة', 'بدله'}
                        for t in tokens)):
                    name_hit = True
            pf = catalog_profile.effective_family(prod)
            unique_fam_hit = bool(pf and pf in asked_fams and fam_counts.get(pf) == 1)
            prod_colors = set(product_variants.colors(prod.get('colors')))
            unique_color_hit = bool(
                asked_colors and prod_colors and (asked_colors & prod_colors)
                and not any(pid2 != pid and (asked_colors & set(product_variants.colors(catalog.products[pid2].get('colors')))) for pid2 in valid)
            )
            unique_aud_hit = bool(
                asked_aud and aud_map.get(pid) == asked_aud
                and sum(1 for pid2 in valid if aud_map.get(pid2) == asked_aud) == 1
            )
            unique_price_hit = bool(
                asked_prices and price_map.get(pid) in asked_prices
                and sum(1 for pid2 in valid if price_map.get(pid2) in asked_prices) == 1
            )
            if name_hit or unique_fam_hit or unique_color_hit or unique_aud_hit or unique_price_hit:
                picked.append(pid)
        has_action = bool(
            has_contact
            or collective
            or purchase_selected(clean)
            or re.search(r'(?:اريد|نريد|خل(?:ي|يلي)|اثبت|ثبت|احجز|حجز|هس[هة]\s+عرفتي)', clean)
            or (not on_photo_turn and (
                product_variants.child_ages(clean) or asked_colors
                or re.search(r'ب\s*\d+|ع\s*\d+|على\s*\d+|يصير|تحسب|خصم|تخفيض|كامل|مفرد|بس\s+قمصل', clean)
            ))
        )
        if not has_action:
            return []
        if collective:
            count_given = re.search(r'ثنين|ثنيهم|ثنيهن|تنين|ثنتين|ثلاثتهم|اربعتهم|موديلين|قطعتين', clean)
            if not count_given and re.search(r'(?<!\w)(?:كلهم|كلهن|اريدهم|اريدهن|احجزيهم|ثبتيهن)(?!\w)', clean):
                return valid
            expected = 3 if 'ثلاثتهم' in clean else 4 if 'اربعتهم' in clean else 2
            return valid if len(valid) == expected else picked if len(picked) == expected else []
        if picked:
            if on_photo_turn and len(picked) < 2 and not has_contact:
                return []
            return picked
        return []

    def models_by_price_label(self, scope, catalog, state, text):
        labels = price_labels(text)
        if not labels:
            return []
        recent = [text] + [json.loads(row[0]).get('text') or '' for row in self.store.db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
               ORDER BY id DESC LIMIT 8""", (scope.key,))]
        quoted = ' '.join(checkout.normalized(json.loads(row[0]).get('text') or '') for row in self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 4",
            (scope.key,)))
        facts = state.get('known_facts') or {}
        families = next(filter(None, map(catalog_profile.query_types, recent)), None) or facts.get('category_interest') or []
        # A number alone is not a price: it was quoted by us, or names a garment here.
        labels = {n for n in labels if re.search(rf'(?<!\d){n // 1000}\s*(?:الف|الاف)', quoted)
                  or catalog_profile.query_types(text)}
        audience = (next(filter(None, map(catalog_profile.query_audience, recent)), '')
                    or child_size_index.child_audience(facts))
        age = next((a for a in map(product_variants.child_age, recent) if a), None)
        found = []
        for pid, product in catalog.products.items():
            if product.get('status', 'active') != 'active' or product_albums.stock_state(product) != 'available':
                continue
            try:
                price = pricing.terms(product)[1]
            except Exception:
                continue
            if (price not in labels or (families and catalog_profile.effective_family(product) not in families)
                    or (audience and not catalog_profile.compatible_audience(product_links._audience(product), audience))
                    or (age and not child_size_index.available_for_age(product, round(float(age) * 12)))):
                continue
            found.append(pid)
        return found

    def requested_photo_pair(self, scope, event_id, state, text):
        clean_p = checkout.normalized(text or '').strip(' .،!؟?')
        bare_both = bool(re.fullmatch(
            r'(?:(?:اي|أي|نعم|اريد|نريد|اخذ|ناخذ|ثبت(?:ي|يلي)?|احجز(?:ي|يلي)?)\s+)*'
            r'(?:ال)?(?:ثنينهم|ثنيهم|اثنينهم|اثنيهم|تنينهم|ثنتينهم|اثنتينهم|اثنينهن|اثنيهن|ثنينهن|ثنينات(?:هم|هن)?|كلاهما|كلهم|كلهن)',
            clean_p,
        ))
        if not bare_both and (not purchase_selected(text) or not re.search(
                r'(?<!\w)(?:الموديلين|الموديلان|(?:هذن|هذني|هذول|هاي)\s*(?:ال)?(?:ثنين|اثنين|تنين)(?:هن|هم)?)(?!\w)', text)):
            return ()
        recent = self.store.db.execute("""SELECT photo.id FROM sales_v2_events AS photo
            JOIN sales_v2_events AS current ON current.scope=photo.scope AND current.id=?
            WHERE photo.scope=? AND photo.id<=current.id AND current.received_at-photo.received_at<=1800
              AND photo.kind='message' AND photo.actor='customer'
              AND json_extract(photo.payload,'$.media_kind')='image' ORDER BY photo.id DESC LIMIT 2""",
            (event_id, scope.key)).fetchall()
        observations = state.get('media_observations', {})
        products = [observations.get(str(row[0]), {}) for row in recent]
        if products and products[0].get('verified_pair') and not (products[0].get('partial_album')
                or any(not p for p in products[0].get('positions', []))):
            return tuple(products[0]['product_ids'])
        if products and products[0].get('status') == 'ambiguous' and len(products[0].get('product_ids', [])) >= 2:
            return ()
        if len(recent) < 2:
            return (None,) if products and products[0].get('status') == 'ambiguous' else ()
        if not all(item.get('status') == 'matched' for item in products):
            return (None,)
        # Both photos may be different colors of the same item.
        return tuple(dict.fromkeys(item['product_ids'][0] for item in reversed(products)))

    def turn(self, scope, event_id):
        key = f'turn-v3:{event_id}'
        done = self.store.db.execute('SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
                                    (scope.key, key + ':done')).fetchone()
        if done:
            return json.loads(done[0])['outcome']
        # An amendment and its writer record commit together. On redelivery,
        # recover that exact reply even if the worker died before enqueueing it.
        written = self.store.db.execute(
            'SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
            (scope.key, f'writer-v3:{event_id}')).fetchone()
        if written:
            record = json.loads(written[0])
            if record.get('amendment'):
                return dict(action='continue', state_version=record['state_version'])
        booking = self.store.db.execute(
            'SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
            (scope.key, key + ':booking')).fetchone()
        if booking:
            # The order and its pending tasks already committed. A restarted
            # worker may have lost only the final turn marker.
            return dict(action='booked', **json.loads(booking[0]))
        # All cart/contact/intent changes and the accepted decision share one
        # transaction. Failed proposals leave no partial state or evidence.
        prior = self.store.db.execute('SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
                                     (scope.key, key)).fetchone()
        catalog = self.catalog_loader(scope.store)
        policy=self.policy_loader(scope.store)
        cart = CartService(self.store, catalog)
        evidence = self.store.evidence(scope, event_id)
        if evidence['actor'] != 'customer':
            raise Conflict('customer_turn_required')
        snap_now=self.store.snapshot(scope)
        text_now=checkout.normalized(evidence['payload'].get('text',''))
        checkout_text, _ = delivery_note(text_now)
        text_lines = [line for line in checkout_text.splitlines() if line.strip()]
        stated_totals = {amount for line in text_lines if (amount := stated_checkout_total(line)) is not None}
        image_only = evidence['payload'].get('media_kind') in {'image', 'video'} and (
            not text_lines or checkout.is_confirmation(text_now))
        photo_text, other_text = split_color_photo_request(text_now)
        photo_request = bool(photo_text) or catalog_photo_request(text_now)
        if snap_now['data'].get('order_id') and explicit_cancellation(text_now):
            result=self.orders.cancel(scope,key+':cancel',snap_now['version'],event_id)['result']
            outcome=dict(result,action='cancelled',state_version=result['state_version']+1)
            self.store.apply(scope,key+':done',result['state_version'],dict(event_id=event_id),lambda state:dict(outcome=outcome))
            return outcome
        if (snap_now['data'].get('order_status') == checkout.COLOR_REVIEW_STATUS
                and evidence['payload'].get('media_kind') == 'text'
                and (color := self.orders.selected_color(scope, event_id, snap_now['data']['order_id']))
                and not re.search(r'قياس|مقاس|سايز', text_now)):
            missing = [line for line in snap_now['data']['cart'] if not line.get('color')
                       and catalog.products.get(line['product_id'], {}).get('colors')]
            # «واحد رصاصي واحد نيلي» for two children: whose is which is still open, until they say yes to ours.
            per_child = (len(missing) == color.count('|') + 1 == 2 and all(line['quantity'] == 1 for line in missing)
                         and missing[0]['product_id'] == missing[1]['product_id'])
            if per_child and not checkout.is_confirmation(text_now):
                return dict(action='order_status', status=checkout.COLOR_REVIEW_STATUS, state_version=snap_now['version'],
                            held_split=color)
            if (missing and len({line['product_id'] for line in missing}) == 1
                    and ('|' not in color or per_child or len(missing) == 1 and missing[0]['quantity'] == color.count('|') + 1)
                    and not any(product_variants.order_choice_error(catalog.get(missing[0]['product_id']), 'color', one)
                                for one in color.split('|'))):
                result = self.orders.complete_color(scope, key+':booking', snap_now['version'], event_id, color)
                return dict(action='booked', **result['result'])
            return dict(action='order_status', status=checkout.COLOR_REVIEW_STATUS, state_version=snap_now['version'])
        if prior:
            saved = json.loads(prior[0])
            plan, version = saved['plan'], saved['state_version']
        else:
            captured = capture_contact(self.store, scope, event_id, self.orders.allow_write)
            snap = self.store.snapshot(scope)
            if snap['data']['control_mode'] != 'active':
                raise Conflict('human_control_active')
            latest = self.store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",
                                           (scope.key,)).fetchone()[0]
            if latest != event_id:
                raise Conflict('turn_superseded')
            state = snap['data']
            media = state.get('media_observations', {}).get(str(event_id))
            album_changes, album_ids, album_offer = None, set(), None
            album_purchase = False
            wants_pair = False
            if not state.get('order_id') and not purchase_declined(text_now):
                wants_pair = photo_orders.requests_two_photos(text_now)
                reminds_choices = photo_orders.refers_to_sent_choices(text_now)
                labeled_batch = sum(bool(label) for label in evidence['payload'].get('photo_sizes', ())) >= 2
                pending_order = next((c for c in state['conditions'] if c.get('kind') == 'photo_selection'), None)
                if (pending_order and not wants_pair and pending_order.get('cart_key') != digest(state['cart'])
                        and sum(line.get('quantity') or 1 for line in state['cart']) >= len(pending_order['choices'])
                        and {c['product_id'] for c in pending_order['choices'] if c.get('product_id')}
                        <= {line['product_id'] for line in state['cart']}
                        and not any(field.startswith('cart.') for field in cart.readiness(scope)['missing_fields'])):
                    # «اريد اللونين» named both pieces after we asked for a clearer picture: that request is over,
                    # and it must not hold the booking once the address arrives.
                    self.store.apply(scope, f'photo-selection-done:{event_id}', snap['version'], dict(event_id=event_id),
                                     lambda values: values.update(conditions=[
                                         c for c in values['conditions'] if c['kind'] != 'photo_selection']) or dict(done=True))
                    snap = self.store.snapshot(scope)
                    state, pending_order = snap['data'], None
                if wants_pair or reminds_choices or labeled_batch or pending_order:
                    photos = photo_orders.recent_choices(self.store, scope, event_id, state, catalog)
                    replace_cart = False
                    if labeled_batch:
                        ordered = [photo for photo in photos if photo['event'] == event_id]
                    elif wants_pair:
                        latest_batch = [p for p in photos if p['event'] == photos[-1]['event']]
                        ordered = photos[-2:] if len(latest_batch) <= 2 else []
                    elif reminds_choices:
                        ordered = [photo for photo in photos if photo['size']]
                    else:
                        last_reply = self.store.db.execute("""SELECT payload FROM sales_v2_outbox
                            WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1""", (scope.key,)).fetchone()
                        marker = json.loads(last_reply[0]).get('photo_order_gap') if last_reply else None
                        ordered, replace_cart = photo_orders.followup(
                            pending_order, photos, event_id, text_now, marker, digest(state['cart']))
                        if not ordered and contact_only(evidence['payload'].get('text', '')):
                            return dict(action='continue', state_version=snap['version'],
                                        photo_order_gap=pending_order['gap'])
                    if len(ordered) >= 2 and any(photo['evidence'] for photo in ordered):
                        lines, gaps = photo_orders.checkout_lines(ordered, catalog)
                        album_purchase = wants_pair or bool(pending_order and pending_order['purchase'])
                        if gaps or (album_changes := photo_orders.cart_changes(lines, state['cart'],
                                                                              replace=replace_cart)) is None:
                            gap = (gaps or [dict(field='cart', number=1)])[0]
                            gap['source_event'] = ordered[gap['number'] - 1]['event']
                            def remember_selection(values):
                                values['conditions'] = [c for c in values['conditions'] if c['kind'] != 'photo_selection']
                                values['conditions'].append(dict(kind='photo_selection', status='pending', choices=ordered,
                                    gap=gap, purchase=album_purchase, cart_key=digest(state['cart'])))
                                return dict(photo_order_gap=gap)
                            saved_selection = self.store.apply(scope, f'photo-selection:{event_id}', snap['version'],
                                dict(event_id=event_id), remember_selection)['result']
                            return dict(action='continue', **saved_selection)
                        album_ids = {line['product_id'] for line in lines}
                        album_offer = photo_orders.stated_offer(self.store, scope, ordered, event_id)
            pair = self.requested_photo_pair(scope, event_id, state, text_now) if not state.get('order_id') and not album_ids else ()
            if pair == (None,):
                return dict(action='media_unresolved', state_version=snap['version'], multiple_images=True)
            pending_id, pending = self.pending_photo(state)
            reference = self.reference_for(scope, catalog, state, dict(evidence['payload'], observation=media))
            # Explicit customer pivot ("دااقصد على طقم الجينز الولادي" / "اقصد طقم الجنز"):
            # honor the explicitly intended product even when an earlier product was also mentioned.
            if not media and not state.get('order_id') and text_now:
                norm_intent = re.sub(r'جينز', 'جنز', checkout.normalized(text_now))
                m_intent = re.search(r'(?:دا?اقصد|اقصد|قصدي)\s*(?:على|ع|عن)?\s*(.+)', norm_intent)
                if m_intent:
                    clause = m_intent.group(1)
                    clause_words = {re.sub(r'^(?:وال|بال|لل|ال)(?=.{2})', '', w) for w in re.findall(r'[\w]+', clause)}
                    intended_hits = []
                    generic_aud = {'ولادي', 'بناتي', 'اطفال', 'نسائي', 'رجالي', 'بيبي', 'محير'}
                    for pid_i, prod_i in catalog.products.items():
                        if prod_i.get('status', 'active') != 'active':
                            continue
                        p_norm = re.sub(r'جينز', 'جنز', checkout.normalized(prod_i.get('product_name') or ''))
                        p_words = [re.sub(r'^(?:وال|بال|لل|ال)(?=.{2})', '', w) for w in re.findall(r'[\w]+', p_norm) if len(w) >= 2]
                        if len(p_words) >= 2 and all(w in clause_words for w in p_words[:2]):
                            spec_score = sum(1 for w in p_words if w in clause_words and w not in generic_aud)
                            intended_hits.append((spec_score, pid_i))
                    if intended_hits:
                        top_score = max(s for s, _ in intended_hits)
                        best_hits = [pid_i for s, pid_i in intended_hits if s == top_score]
                        if len(best_hits) == 1:
                            reference = dict(status='known', source='text', product_id=best_hits[0])
            # Auto-transition from an out-of-stock / unavailable product to a single offered available alternative
            # once the customer engages with size, color, price, fit, or booking (prevents 16k<->19k flip-flop & photo loops).
            if (not media and not state.get('order_id') and not purchase_declined(text_now)
                    and not alternative_photo_request(text_now, True)
                    and not re.search(r'غير\s*موديل|موديل\s*ثاني|لا\s*اريد|ما\s*اريد', checkout.normalized(text_now))):
                cur_focus_id = state.get('focus_product_id')
                cur_focus_prod = catalog.products.get(cur_focus_id) if cur_focus_id else None
                stuck_on_unavail = (
                    reference.get('status') == 'unavailable'
                    or (cur_focus_prod is not None and product_albums.stock_state(cur_focus_prod) == 'out'
                        and reference.get('product_id') in (None, cur_focus_id))
                )
                if stuck_on_unavail:
                    last_out_row = self.store.db.execute(
                        "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                        (scope.key,),
                    ).fetchone()
                    last_out = json.loads(last_out_row[0]) if last_out_row else {}
                    single_alt = last_out.get('offered_single_product')
                    if not single_alt:
                        shown_list = [pid for pid in (last_out.get('shown_alternatives') or last_out.get('offered_match_ids') or [])
                                      if pid in catalog.products and catalog.products[pid].get('status', 'active') == 'active'
                                      and product_albums.stock_state(catalog.products[pid]) == 'available']
                        if len(shown_list) == 1:
                            single_alt = shown_list[0]
                    if (single_alt and single_alt in catalog.products
                            and catalog.products[single_alt].get('status', 'active') == 'active'
                            and product_albums.stock_state(catalog.products[single_alt]) == 'available'):
                        def _adopt_single_alt(cur_st):
                            cur_st['focus_product_id'] = single_alt
                            cur_st['focus_source'] = 'presentation'
                            cur_st['cart'] = [ln for ln in (cur_st.get('cart') or [])
                                              if ln.get('product_id') == single_alt
                                              or product_albums.stock_state(catalog.products.get(ln.get('product_id')) or {}) == 'available']
                            return {'product_id': single_alt}
                        self.store.apply(scope, f'adopt-single-alt:{event_id}', snap['version'],
                                         dict(product_id=single_alt), _adopt_single_alt)
                        snap = self.store.snapshot(scope)
                        state = snap['data']
                        reference = dict(status='known', source='presentation', product_id=single_alt)
            # Retain actual offered alternatives across short follow-ups. An age or
            # price question on its own must not select the first photo.
            can_pick_offered = (not state.get('cart')) or (not state.get('purchase_event') and len(state.get('cart') or []) == 1)
            if (not media and not pending and can_pick_offered and not state.get('order_id')
                    and not evidence['payload'].get('ad') and not purchase_declined(text_now)
                    and not constraint(text_now)):
                row = self.store.db.execute("""SELECT payload FROM sales_v2_outbox
                    WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1""", (scope.key,)).fetchone()
                last_out_alt = json.loads(row[0]) if row else {}
                offered = last_out_alt.get('shown_alternatives') or last_out_alt.get('offered_match_ids') or []
                offered = [pid for pid in offered if pid in catalog.products
                           and catalog.products[pid].get('status', 'active') == 'active']
                requested_families = set(catalog_profile.query_types(text_now))
                offered_families = {catalog_profile.effective_family(catalog.get(pid)) for pid in offered}
                same_family = not requested_families or bool(requested_families & offered_families)
                if (len(offered) > 1 and same_family
                        and reference.get('source') not in {'product_link', 'staff', 'ad'}
                        and (reference.get('product_id') not in offered or purchase_selected(text_now))):
                    picks = self.resolved_multi_photo_picks(
                        catalog, offered, text_now, has_contact=bool(captured.get('fields'))
                    )
                    # «احجزلي الكوت الاسود» under two alternatives still names the black coat they came for.
                    if (len(picks) == 1 and state.get('focus_product_id') not in {None, *offered}
                            and names_piece_and_colour(text_now, catalog.products.get(state['focus_product_id']))
                            and not names_piece_and_colour(text_now, catalog.products[picks[0]])):
                        picks = [state['focus_product_id']]
                    if len(picks) == 1:
                        reference = dict(status='known', source='presentation', product_id=picks[0])
                    elif (not picks and not captured.get('fields') and not state.get('cart')
                          and last_out_alt.get('shown_alternatives')
                          and reference.get("product_id") not in offered and reference.get('source') not in {'keyword', 'product_link', 'staff', 'ad'}
                          and not re.search(r'غير موديل|موديل ثاني|غير هذ', checkout.normalized(text_now))):
                        return dict(action='continue', state_version=snap['version'],
                                    shown_alternatives=offered)
            label_named = False
            # «ام ١٨» after a price was quoted without attached models: find it in
            # the stocked catalogue for the garment and child already discussed.
            if (not media and not pending and not state.get('cart') and not state.get('order_id')
                    and not evidence['payload'].get('ad') and not purchase_declined(text_now)
                    and reference.get('source') not in {'product_link', 'staff', 'ad', 'presentation'}):
                named = self.models_by_price_label(scope, catalog, state, text_now)
                if len(named) == 1:
                    label_named = True
                    reference = dict(status='known', source='presentation', product_id=named[0])
                elif 2 <= len(named) <= 4:
                    return dict(action='continue', state_version=snap['version'], shown_alternatives=named)
            add_media = media
            if (state.get('order_id') and not media and not evidence['payload'].get('ad')
                    and re.search(r'(?<!\w)(?:هذا|هذي|هاي|هاذا|الصوره|الصورة)(?!\w)', text_now)):
                previous = self.store.db.execute("""SELECT prev.id,prev.actor,cur.received_at-prev.received_at
                    FROM sales_v2_events prev JOIN sales_v2_events cur ON prev.scope=cur.scope
                    WHERE cur.scope=? AND cur.id=? AND prev.id<cur.id AND prev.kind='message'
                    ORDER BY prev.id DESC LIMIT 1""", (scope.key, event_id)).fetchone()
                if previous and previous[1] == 'customer' and 0 <= previous[2] <= 600:
                    add_media = state.get('media_observations', {}).get(str(previous[0]))
            if (state.get('order_id') and add_media and add_media.get('status') == 'matched'
                    and len(add_media.get('product_ids', [])) == 1 and not constraint(text_now)
                    and not any(not pos for pos in add_media.get('positions', []))
                    and not re.search(r'[؟?]|(?:سعر|شكد|بكم|ارخص|تبديل|بدل|ما\s*(?:اريد|رايد)|لا\s*تضيف|صورت|صور|متوفر|موجود|يمكن|اذا|الغاء|الغي|اشوف|اعرف|انتظر|عرض|خصم|(?<!\w)لو(?!\w))', text_now)
                    and re.search(r'(?<!\w)و?(?:اريد|رايد|ضيف|ضيفي|ضيفلي|ضيفيلي|اضيفي|(?:ا|ن)?ثبت(?:ي|لي|يلي|ها|يها|ه|يه)?|(?:ا|ن)?حجز(?:ي|لي|يلي|ها|يها|ه|يه)?)(?!\w)', text_now)):
                pid = add_media['product_ids'][0]
                if pid in catalog.products and not any(row['product_id'] == pid for row in state['cart']):
                    return dict(action='continue', state_version=snap['version'], post_booking_upsell_reply=dict(
                        order_id=state['order_id'], product_id=pid, from_photo=True, explicit=True))
            if reference.get('status') == 'unavailable':
                if state['cart']:
                    has_complete_selection = any(
                        line.get('color') and (line.get('size') or line.get('weight_kg') or line.get('age_months'))
                        for line in state['cart']
                    )
                    if state.get('order_id') or state.get('purchase_event') or has_complete_selection:
                        raise ServiceRequired('cart_catalog_changed')
                    def prune_unavailable(cur_state):
                        cur_state['cart'] = []
                        cur_state['purchase_event'] = None
                        cur_state.pop('checkout_prompt', None)
                        return dict(pruned=True)
                    self.store.apply(scope, f'prune-unavailable-cart:{event_id}', snap['version'],
                                     dict(event_id=event_id), prune_unavailable)
                    snap = self.store.snapshot(scope)
                return dict(action='continue', state_version=snap['version'], unavailable_product=reference['product_id'])
            if len(pair) == 2 and pending:
                reference = dict(status='multiple', source='image', product_ids=list(pair))
            # Resolve 2-4+ matched multi-photo batches when customer names specific items, assigns
            # ages/colors across them ("الاول عمر 8-9 والثاني 3", "اثنين مالات ولد 8 و5 ووحدة لبنت 6",
            # "اريد طقم الجنز عمر 10 والجاكيت الصوف رصاصي"). Contact alone is not a selection.
            if pending and reference['status'] not in {'known', 'multiple'} and len(pair) != 2 and not album_ids and not state.get('order_id'):
                pending_matched = list(dict.fromkeys(pending.get('product_ids') or []))
                if len(pending_matched) >= 2 and self.album_ordinals(text_now, pending.get('positions')) is None:
                    multi_picks = self.resolved_multi_photo_picks(
                        catalog, pending_matched, text_now,
                        has_contact=bool(captured.get('fields')),
                        on_photo_turn=(pending_id == event_id),
                    )
                    if (pending.get('partial_album') or any(not p for p in pending.get('positions', []))) and re.search(
                            r'كلهم|كلهن|ثنينهم|اثنينهن|ثلاثتهم|اربعتهم|اريدهم|اريدهن|احجزيهم|ثبتيهن', checkout.normalized(text_now)):
                        multi_picks = []
                    if len(multi_picks) == 1:
                        reference = dict(status='known', source='image', product_id=multi_picks[0])
                    elif len(multi_picks) >= 2:
                        reference = dict(status='multiple', source='image', product_ids=multi_picks)
                    elif (not multi_picks and pending_id != event_id
                          and not pending.get('partial_album')
                          and all(pending.get('positions') or ())
                          and not purchase_declined(text_now)
                          and not re.search(r'ثنينهم|ثنيهم|اثنينهم|كلهم|كلهن|قطعتين|موديلين', checkout.normalized(text_now))):
                        # PDF Page 1/3/9: When 2+ photos were sent, 1+ are sold out, and ONLY ONE remains
                        # available (matching any stated age), a singular follow-up ("شكد سعره؟") pivots directly to it!
                        avail_only = []
                        recent_age_txt = text_now
                        if product_variants.child_age(recent_age_txt) is None:
                            for row_m in self.store.db.execute(
                                "SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message' ORDER BY id DESC LIMIT 6",
                                (scope.key,),
                            ).fetchall():
                                t_m = json.loads(row_m[0]).get('text', '')
                                if product_variants.child_age(t_m) is not None:
                                    recent_age_txt = t_m
                                    break
                        pivot_age = product_variants.child_age(recent_age_txt)
                        pivot_age_lbl = (f'{int(pivot_age) if float(pivot_age).is_integer() else pivot_age} سنوات'
                                         if pivot_age is not None else '')
                        for pid_av in pending_matched:
                            prod_av = catalog.products.get(pid_av)
                            if not prod_av or prod_av.get('status', 'active') != 'active':
                                continue
                            if product_albums.stock_state(prod_av) != 'available':
                                continue
                            if pivot_age_lbl and prod_av.get('selection_mode') == 'age':
                                if product_variants.order_choice_error(prod_av, 'size', pivot_age_lbl):
                                    continue
                            avail_only.append(pid_av)
                        if len(avail_only) == 1:
                            reference = dict(status='known', source='image', product_id=avail_only[0])
            # An address/phone can finish the explicitly selected order even
            # if the intervening turn asked a question about a different photo.
            cart_products = {line['product_id'] for line in state['cart']}
            if (not pending and not media and captured.get('fields') and cart_products
                    and state.get('focus_source') in {'image', 'staff'} and state.get('focus_product_id') not in cart_products
                    and (state.get('purchase_event') or state.get('checkout_prompt'))
                    and contact_only(evidence['payload'].get('text', ''))):
                reference = dict(status='known', source='checkout', product_id=state['cart'][0]['product_id'])
            # If the customer sends complete booking contact (phone + address) while a
            # known product is already in focus or cart, proceed to checkout instead of
            # stalling on an older unresolved photo.
            is_contact_image = bool(media and media.get('status') == 'contact_image')
            booking_contact_now = bool(
                (captured.get('fields') or is_contact_image)
                and state['contact'].get('phone')
                and state['contact'].get('address')
            )
            confirming_active_cart = bool(cart_products and checkout.is_confirmation(text_now))
            if ((pending or is_contact_image) and (booking_contact_now or confirming_active_cart or is_contact_image)
                    and reference['status'] not in {'known', 'multiple'}
                    and len((pending or {}).get('product_ids', [])) < 2
                    and (state.get('focus_product_id') or cart_products)):
                fallback_pid = state.get('focus_product_id') or state['cart'][0]['product_id']
                reference = dict(status='known', source='checkout', product_id=fallback_pid)
            elif (pending and not media and reference['status'] not in {'known', 'multiple'}
                    and len(pending.get('product_ids', [])) < 2
                    and (moved_to := self.past_the_photo(scope, state, catalog, pending_id, text_now))):
                reference = dict(status='known', source='ad' if moved_to != state.get('focus_product_id') else 'checkout',
                                 product_id=moved_to)
            decline = bool(pending and purchase_declined(text_now))
            # If the AI just offered alternative models/photos and the customer says
            # "أي شوفيلي" / "دزيلي" / "اشوف", serve alternatives instead of trapping on an old pending photo!
            if pending and evidence['payload'].get('media_kind') == 'text' and not decline:
                last_out_row = self.store.db.execute(
                    "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 1",
                    (scope.key,),
                ).fetchone()
                last_out = json.loads(last_out_row[0]) if last_out_row else {}
                offered_alt_now = bool(
                    last_out.get('question_field') in {'alternatives.photos', 'inventory.alternative'}
                    or re.search(
                        r'(?:موديل(?:ات)?\s+(?:ثاني|بديل|غير)|اشوفل[جك]\s+موديل|تحب(?:ين)?\s+اشوف|ادزل[جك]\s+(?:صور|موديل)|اعرضل[جك])',
                        checkout.normalized(last_out.get('text', '')),
                    )
                )
                if offered_alt_now and alternative_photo_request(text_now, True):
                    return dict(action='continue', state_version=snap['version'], alternatives_requested=True)
            if pending and reference['status'] not in {'known', 'multiple'} and len(pair) != 2 and not album_ids and not decline:
                return dict(action='continue', state_version=snap['version'], photo_pending=pending_id,
                            album_gap=bool(pending.get('partial_album') or any(not p for p in pending.get('positions', []))),
                            unclear_album_choice=(self.album_ordinals(text_now, pending.get('positions')) == []
                                or (len(pending.get('product_ids', [])) >= 2 and not contact_only(text_now)
                                    and (purchase_selected(text_now) or wants_pair))),
                            provisional_product=reference.get('product_id') if reference['status']=='provisional' else None,
                            pending_matched_ids=list(dict.fromkeys(pending.get('product_ids') or [])),
                            latest_verified_image=reference.get('source') == 'latest_verified_image',
                            active_cart=bool(state['cart']))
            photo_choice = self.photo_choice(scope, event_id, text_now, media, reference, state, catalog)
            if photo_choice:
                reference = dict(status='known', source='image', product_id=photo_choice['product_id'],
                                 available_photo_color=photo_choice['color'], photo_event=photo_choice['image_event'])
            verified_image = reference.get('source') == 'image' and reference['status'] == 'known'
            if verified_image or (reference.get('source') == 'presentation' and reference['status'] == 'known'):
                snap = self.accept_photo_focus(scope, event_id, snap, catalog.get(reference['product_id']), text_now,
                                               source=reference.get('source', 'image'))
                state = snap['data']
            wanted_pid = reference.get('product_id') if reference.get('status') == 'known' else state.get('focus_product_id')
            if (state.get('order_id') and wanted_pid and checkout.PHONE.search(checkout.normalized(text_now))
                    and re.search(r'(?<!\w)و?(?:اريد|رايد|احجز|ثبت)', checkout.normalized(text_now))
                    and not checkout.is_existing_order_followup(text_now)
                    and all(line['product_id'] != wanted_pid for line in state['cart'])):
                # A whole second order in one message («اريد هاي قياس 6، دهوك 07…»): staff must open it.
                raise ServiceRequired('booked_cart_requires_order_change_service')
            try:initial_readiness=cart.readiness(scope, keep_booked=True)
            except Conflict as exc:
                if isinstance(exc,BusinessChoice) or str(exc)=='product_not_available_in_store':
                    switched_product = bool(
                        verified_image
                        or (reference.get('status') == 'known' and reference.get('product_id')
                            and all(line.get('product_id') != reference.get('product_id')
                                    for line in (state.get('cart') or [])))
                    )
                    has_complete_selection = any(
                        line.get('color') and (line.get('size') or line.get('weight_kg') or line.get('age_months'))
                        for line in (state.get('cart') or [])
                    )
                    if not state.get('order_id') and (
                        switched_product or isinstance(exc, BusinessChoice)
                        or (not state.get('purchase_event') and not has_complete_selection)
                    ):
                        def prune_stale_cart(cur_state):
                            kept = []
                            for line in cur_state.get('cart') or []:
                                pid = line.get('product_id')
                                prod = catalog.products.get(pid) if pid else None
                                if prod and prod.get('status', 'active') == 'active':
                                    try:
                                        catalog.validate(line)
                                        kept.append(line)
                                    except Conflict:
                                        pass
                            cur_state['cart'] = kept
                            if not kept:
                                cur_state['purchase_event'] = None
                                cur_state.pop('checkout_prompt', None)
                            return dict(pruned=True)
                        self.store.apply(scope, f'prune-stale-cart:{event_id}', snap['version'],
                                         dict(event_id=event_id), prune_stale_cart)
                        snap = self.store.snapshot(scope)
                        state = snap['data']
                        initial_readiness = cart.readiness(scope)
                    else:
                        raise ServiceRequired('cart_catalog_changed') from None
                else:
                    raise
            # Post-booking cross-category upsell response (CONV #39 Dec 15):
            # When the bot offered a cross-category add-on right after booking ("تحب نضيفه ويا طلبك؟")
            # and the customer replies positively or gives age/size/color (e.g. "عمر 6" / "اي ضيفه"),
            # handle it cleanly WITHOUT crashing CartService on booked_cart_requires_order_change_service!
            if (state.get('order_id') and not media and text_now
                    and str(state.get('order_status') or '').lower() not in {'cancelled', 'canceled', 'ملغي'}
                    and not explicit_cancellation(text_now)
                    and not checkout.is_existing_order_followup(text_now)):
                if adds_to_address(text_now, state['contact'].get('address') or '') and self.store.db.execute(
                        "SELECT 1 FROM orders WHERE id=? AND status='new' AND julianday('now')-julianday(created_at)<1",
                        (state['order_id'],)).fetchone():
                    raise ServiceRequired('address_addition')
                upsell_rows = self.store.db.execute(
                    "SELECT payload,reply_key FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 12",
                    (scope.key,),
                ).fetchall()
                active_upsell, upsell_text, upsell_key = None, '', None
                for raw_u, key_u in upsell_rows:
                    try:
                        pu = json.loads(raw_u)
                    except Exception:
                        continue
                    u_meta = pu.get('post_booking_upsell')
                    if isinstance(u_meta, dict) and u_meta.get('order_id') == state.get('order_id') and u_meta.get('product_id'):
                        active_upsell, upsell_text, upsell_key = u_meta, pu.get('text') or '', key_u
                        break
                    if pu.get('post_booking_upsell_done_order_id') == state.get('order_id'):
                        active_upsell = None
                        break
                offered_at = re.search(r':(\d+)', upsell_key or '')
                if active_upsell and offered_at and self.store.db.execute(
                        '''SELECT 1 FROM sales_v2_events old JOIN sales_v2_events cur ON old.scope=cur.scope
                           WHERE cur.scope=? AND cur.id=? AND old.id=? AND cur.received_at-old.received_at>?''',
                        (scope.key, event_id, int(offered_at[1]), 2 * 86400)).fetchone():
                    active_upsell = None  # Back after days, «اريد هاي» is a new piece, never last week's add-on.
                # A picture of a third model came after our offer: «ثبتيها» is about that picture.
                pictured_other = bool(
                    active_upsell and state.get('focus_source') == 'image' and state.get('focus_product_id')
                    and state['focus_product_id'] != active_upsell['product_id']
                    and state['focus_product_id'] not in {row['product_id'] for row in state['cart']})
                # We talked about something else since the offer: «تمام» answers that, not the add-on.
                moved_on = bool(active_upsell and upsell_rows[0][1] != upsell_key
                                and not re.search(r'(?:ا|ن)ضيف|اضاف', checkout.normalized(
                                    json.loads(upsell_rows[0][0]).get('text') or ''))
                                # «والجاكيت؟» «... المجموع الكلي 34 ألف» «تمام»: our last words were the order plus this very add-on.
                                and not quotes_order_with(json.loads(upsell_rows[0][0]).get('text'),
                                                          verified_order(self.store.db, scope, state['order_id']), active_upsell))
                if active_upsell and not pictured_other and corrects_booked_age(text_now, upsell_text):
                    raise ServiceRequired('booked_cart_requires_order_change_service')
                if (active_upsell and active_upsell['product_id'] in catalog.products and not pictured_other
                        and not leaves_upsell(text_now, catalog.products[active_upsell['product_id']], upsell_text)):
                    clean_u = checkout.normalized(text_now)
                    declines_u = bool(re.search(
                        r'^(?:لا|لا\s*شكراً?|لا\s*حبيبتي|لا\s*عيني|ما\s*اريد|ماريد|كافي|يكفي|بس\s*هذا|بس\s*الطلب)'
                        r'|ما\s*عندي\s*(?:اطفال|جهال|اولاد)|رايدت(?:ه|ها)\s*هدي[هة]|بس\s*هدي[هة]|ما\s*احتاج|مو\s*الي|مو\s*النا',
                        clean_u,
                    ))
                    offered_u = catalog.products[active_upsell['product_id']]
                    declines_u = declines_u or no_child_for_it(text_now) or only_the_booked_piece(text_now, state['cart'], offered_u)
                    if points_without_naming(text_now) and not moved_on:
                        return dict(action='continue', state_version=snap['version'], post_booking_upsell_reply=dict(
                            active_upsell, order_id=state['order_id'], unclear=True))
                    # «لا هذا المعروض نفسه» answers «يا لون»: the piece in the picture we sent, not a refusal.
                    if re.search(r'^(?:لا\s+)?(?:اريد\s+|خلي\w*\s+)?(?:نفس\s+)?(?:هذا|هاي|هذي)?\s*(?:ال)?معروض[هة]?(?!\w)(?!\s*(?:ما|مو)\s)', clean_u):
                        declines_u = False
                        pictured = {part.get('color') for part in (json.loads(row[0]) for row in self.store.db.execute(
                            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 12",
                            (scope.key,)).fetchall()) if part.get('type') == 'image'
                            and part.get('product_id') == active_upsell['product_id']} - {None, ''}
                        if len(pictured) == 1 and not active_upsell.get('selected_color'):
                            active_upsell = dict(active_upsell, selected_color=pictured.pop())
                    gives_choice_u = bool(
                        not declines_u and (
                            product_variants.child_age(text_now) is not None
                            or direct_color(text_now)
                            or active_upsell.get('selected_color') and 'معروض' in clean_u
                            or direct_clothing_size(text_now)
                            or active_upsell.get('colors_asked') and re.search(r'كل\s*(?:لون|وحد)|[ثت]نين|قطعتين', clean_u)
                            or product_variants.weight_answer(text_now)
                            or product_variants.requested(text_now)['colors']
                            or product_variants.requested(text_now)['sizes']
                            or checkout.is_confirmation(text_now) and not moved_on
                            or not moved_on and re.search(r'(?<!\w)(?:نعم|اي|اوكي?|تمام)(?!\w)', clean_u)
                            or re.search(
                                r'(?:ضيف|اضيف|اضاف[هة]|(?<!\w)(?:اريد[هها]?|خلي[هها]?|دز(?:لي|يلي|ه|ها))(?!\w)|وي[اه]?\s+(?:ال)?طلب'
                                + ('' if moved_on else r'|نفس\s+(?:ال)?صور[هة]') + r'|اللون\s+(?:اللي|الي)\s+بالصور[هة]|(?:هذا|هاي)\s+(?:ال)?لون)',
                                clean_u,
                            )
                        )
                    )
                    add_now = bool(re.search(
                        r'(?<!\w)(?:و?ضيف\w*|اضيف\w*|اريد\w*|وي[اه]?\s+(?:ال)?طلب|نفس\s+(?:ال)?صور[هة]|(?:هذا|هاي)\s+(?:ال)?لون\s+(?:اللي|الي)\s+بالصور[هة])',
                        clean_u,
                    ))
                    # «رصاصي / واذا مخالف للنشر مرجع»: the condition is our own door policy, not a question that holds the add-on.
                    asked_u = checkout.normalized('\n'.join(
                        line for line in text_now.splitlines() if not prepurchase_return_question(line)))
                    if declines_u or (gives_choice_u and not re.search(
                            r'[؟?]|(?:سعر|شكد|بكم|متوفر|موجود|(?:دز|ارسل|شوف|ورين|ممكن)\w*\s*صور|بشرط|اذا|شنو|شلون|تفسر|افتهم|القياس\s+شلون|اشوف|اعرف|انتظر|خصم|ما\s*اريد|لا\s*تضيف|بدل|(?<!\w)لو(?!\w))', asked_u)):
                        return dict(
                            action='continue',
                            state_version=snap['version'],
                            post_booking_upsell_reply=dict(
                                order_id=state['order_id'],
                                product_id=active_upsell['product_id'],
                                price_iqd=active_upsell.get('price_iqd'),
                                selected_size=active_upsell.get('selected_size'),
                                selected_color=active_upsell.get('selected_color'),
                                colors_asked=active_upsell.get('colors_asked'),
                                explicit=add_now or bool(active_upsell.get('explicit')) or bool(
                                    active_upsell.get('awaiting_consent') and checkout.is_confirmation(clean_u)),
                                declined=declines_u,
                            ),
                        )
                    if (wants_other_colour(text_now) and not active_upsell.get('selected_color')
                            and len(product_variants.colors(offered_u.get('colors'))) > 1):
                        # «غير لون اكو» about the add-on: name its colours again.
                        return dict(action='continue', state_version=snap['version'], post_booking_upsell_reply=dict(
                            active_upsell, order_id=state['order_id'], explicit=False))
            # Zero-risk post-booking pure courtesy/thanks fast-path (skips DecisionGateway -> 0 tokens!)
            if (state.get('order_id') and not media and text_now
                    and str(state.get('order_status') or '').lower() not in {'cancelled', 'canceled', 'ملغي'}
                    and len(text_now) <= 36 and '?' not in text_now and '؟' not in text_now):
                norm_thanks = checkout.normalized(text_now)
                if (re.fullmatch(
                        r'(?:شكرا|شكران|مشكور[ةه]?|يسلمو|تسلم(?:ين|ي)?|عاشت\s*ايد(?:ك|ج)|'
                        r'رحم\s*الله\s*والدي(?:ك|ج|كم)|بارك\s*الله\s*(?:بيك|بيج|فيك|فيج)|'
                        r'ان\s*شاء\s*الله|تمام|اوكي?|ماشي|ممنون[ةه]?|يعطيك[م]?\s*العافي[ةه]|'
                        r'الله\s*يرزقك[م]?|حبيبتي|عمري|عيوني|🌸|🌹|❤️|🤍|👍|🙏|😊|😍|😂|🥰|\s|[.!،])+',
                        norm_thanks)
                        and re.search(r'[\u0600-\u06ff🌸🌹❤️🤍👍🙏😊😍🥰]', norm_thanks)):
                    return dict(action='continue', state_version=snap['version'], intent='continue',
                                facts=[], question_field=None, goal=None)
            active_products=[p for p in catalog.products.values() if p.get('status','active')=='active']
            relevant_ids = {line['product_id'] for line in state.get('cart', []) if line.get('product_id')}
            for pid in (reference.get('product_id'), *(reference.get('product_ids') or ()),
                        state.get('focus_product_id'), *(album_ids or ())):
                if pid:
                    relevant_ids.add(pid)
            for obs in list((state.get('media_observations') or {}).values())[-6:]:
                for pid in (obs.get('product_ids') or ()):
                    if pid:
                        relevant_ids.add(pid)
            for item in ((media or {}).get('matched_products') or []):
                if isinstance(item, dict) and item.get('product_id'):
                    relevant_ids.add(item['product_id'])
            # Strip URLs/media/empty metadata so DecisionGateway focuses cleanly with ~70% fewer tokens
            drop_fields = {
                'image_url', 'image_urls', 'image_colors', 'images', 'photos', 'attachments',
                'video_url', 'ad_id', 'ad_ids', 'ref', 'visual_description', 'real_photo_notes',
            }
            compact_fields = (
                'product_id', 'product_name', 'price', 'stock', 'colors', 'sizes', 'size_system',
                'selection_mode', 'audience', 'product_type', 'product_type_label', 'product_family',
                'weight_min_kg', 'weight_max_kg', 'age_min_months', 'age_max_months', 'category', 'offer',
            )
            text_products = []
            for product in active_products:
                pid = product.get('product_id')
                if not relevant_ids or pid in relevant_ids:
                    slim = {k: v for k, v in product.items() if k not in drop_fields and v not in (None, '', [], {})}
                else:
                    slim = {k: product[k] for k in compact_fields if product.get(k) not in (None, '', [], {})}
                text_products.append(slim)
            context = dict(state=snap['data'], event=message_context(evidence['payload']), reference=reference,policies=policy,
                           products=text_products, readiness=initial_readiness,
                           contact_received=captured.get('fields', []),
                           available_fact_fields={p['product_id']:[f for f in PRODUCT_FACT_FIELDS if resolve_fact(catalog,p['product_id'],f,policy)] for p in active_products})
            quoted_ev = evidence['payload'].get('quoted_message')
            if isinstance(quoted_ev, dict) and (quoted_ev.get('text') or quoted_ev.get('image_url') or quoted_ev.get('product_id')):
                q_ctx = {k: quoted_ev.get(k) for k in ('direction', 'text', 'image_url', 'product_id') if quoted_ev.get(k)}
                if q_ctx.get('product_id') and q_ctx['product_id'] in catalog.products:
                    q_ctx['product_name'] = catalog.products[q_ctx['product_id']].get('product_name') or ''
                context['quoted_message'] = q_ctx
            recent=self.store.db.execute("SELECT actor,payload FROM sales_v2_events WHERE scope=? AND kind='message' ORDER BY id DESC LIMIT 14",
                                         (scope.key,)).fetchall()
            context['recent_messages']=(snap['data'].get('prior_conversation', []) +
                [dict(actor=row[0], **message_context(json.loads(row[1]))) for row in reversed(recent)])[-14:]
            if self.history_loader:
                context['recent_messages'] = [*self.history_loader(scope, event_id),
                                              dict(actor='customer', **context['event'])][-14:]
            replies=self.store.db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 10",
                                          (scope.key,)).fetchall()
            context['recent_replies']=[json.loads(row[0]) for row in reversed(replies)]
            last_reply = context['recent_replies'][-1] if context['recent_replies'] else {}
            recovered=False;used_backup=None;business_feedback=None
            quoted_total = None
            province = state['contact'].get('province')
            if stated_totals and state['cart'] and province:
                try:
                    quoted_total = cart.quote(scope, self.orders.delivery_fee(scope.store, province))['total']
                except (Conflict, ValueError):
                    pass
            contact_turn = bool(state['cart'] and not state.get('order_id')
                and (state.get('purchase_event') or state.get('checkout_prompt')
                     or (accepts_purchase_prompt(state, last_reply) or complete_choice(state))
                        and all(state['contact'].get(field) for field in ('phone', 'address', 'province')))
                and (captured.get('fields') and contact_only(text_now, quoted_total=quoted_total)
                     or initial_readiness['ready'] and text_lines
                     and all(checkout_followup(line, quoted_total=quoted_total) for line in text_lines)))
            # Clear stale delivery_deadline conditions once a staff member already replied
            # after the deadline was raised (e.g. khuyoot::cw-184605-25039), so customer can book!
            if (not state.get('order_id') and not constraint(text_now)
                    and any(c.get('kind') == 'delivery_deadline' for c in (state.get('conditions') or []))):
                had_staff_reply = any(m.get('actor') == 'staff' for m in context['recent_messages'][-6:-1])
                if not had_staff_reply:
                    had_staff_reply = bool(self.store.db.execute(
                        "SELECT 1 FROM sales_v2_events WHERE scope=? AND actor='staff' AND id<? ORDER BY id DESC LIMIT 1",
                        (scope.key, event_id),
                    ).fetchone())
                if had_staff_reply:
                    def _clear_resolved_deadline(cur_state):
                        cur_state['conditions'] = [c for c in (cur_state.get('conditions') or []) if c.get('kind') != 'delivery_deadline']
                        return {'cleared_deadline': True}
                    self.store.apply(scope, f'clear-deadline:{event_id}', snap['version'],
                                     dict(event_id=event_id), _clear_resolved_deadline)
                    snap = self.store.snapshot(scope)
                    state = snap['data']
                    context['state'] = state
            # If the bot just showed a SINGLE alternative model photo and asked for its age/size
            # (e.g. "هذا هو قمصلة بـ15 ألف... شكد العمر؟"), switch focus to THAT offered product when
            # the customer replies with an age/size/color instead of applying it to the old focus!
            offered_single_pid = last_reply.get('offered_single_product')
            is_text_payload = evidence['payload'].get('media_kind', 'text') == 'text'
            kept_pid = None if state['cart'] else kept_offer(catalog, context['recent_replies'], text_now)
            offered_single_pid = kept_pid or offered_single_pid
            if (offered_single_pid and offered_single_pid != state.get('focus_product_id')
                    and offered_single_pid in catalog.products
                    and not state.get('order_id') and is_text_payload and not decline
                    and not reference.get('product_id')
                    and (kept_pid or product_variants.child_age(text_now) is not None
                         or direct_color(text_now) or direct_clothing_size(text_now)
                         or product_variants.requested(text_now)['sizes'])):
                def _focus_offered_single(cur_state):
                    cur_state['focus_product_id'] = offered_single_pid
                    cur_state['focus_source'] = 'presentation'
                    return {'product_id': offered_single_pid}
                self.store.apply(scope, f'offered-single-focus:{event_id}', snap['version'],
                                 dict(product_id=offered_single_pid), _focus_offered_single)
                snap = self.store.snapshot(scope)
                state = snap['data']
                context['state'] = state
                reference = dict(status='known', source='presentation', product_id=offered_single_pid)
                context['reference'] = reference
            focus = reference.get('product_id') or state.get('focus_product_id') or (
                state['cart'][0]['product_id'] if len({line['product_id'] for line in state['cart']}) == 1 else None)
            focus_product = catalog.products.get(focus) or {}
            shipping_choices = [choice for line in text_lines if (choice := shipping_selection(line)[0])]
            declared_choice = (reference.get('status') != 'provisional' and focus
                and not self.pending_photo(state)[1] and len(shipping_choices) == 1
                and len(state['cart']) <= 1 and all(line['product_id'] == focus for line in state['cart'])
                and not state.get('order_id') and {'phone', 'address'} <= set(captured.get('fields', ()))
                and contact_only(text_now, quoted_total=quoted_total))
            incomplete_fit_cart = (not state['cart'] or len(state['cart']) == 1
                and state['cart'][0]['product_id'] == focus and not state['cart'][0].get('color'))
            contact_after_fit = bool(focus and incomplete_fit_cart and not state.get('order_id')
                and not pending and state.get('focus_product_id') == focus
                and {'phone', 'address', 'province'} <= set(state['contact'])
                and captured.get('fields') and contact_only(text_now, quoted_total=quoted_total))
            discussed_size = None
            if contact_after_fit and focus_product.get('selection_mode') not in {'age', 'weight'}:
                previous = next((message.get('text', '') for message in reversed(context['recent_messages'][:-1])
                                 if message['actor'] == 'customer' and message.get('text')
                                 and not contact_only(message['text'])), '')
                if set(requested_fields(previous)) == {'sizes'} and not re.search(r'(?<!\w)(?:لو|او)(?!\w)', previous):
                    discussed_size = clothing_size_label(previous)
            order_confirmed = sales_intelligence.confirmation_accepted(self.store.db, scope, state)
            market = sales_intelligence.relevant(self.store.db, catalog, state, focus, text_now,
                order_confirmed=order_confirmed, history=context['recent_messages'][:-1],
                already_suggested=sales_intelligence.already_suggested(self.store.db, scope, state.get('order_id')))
            context['catalog_memory'] = market
            context['learned_sales_tactics'] = sales_intelligence.learned_tactics(
                self.store.db, scope.store, text_now, bool(market['matches']))
            text_turn = evidence['payload'].get('media_kind', 'text') == 'text'
            # Collect ALL consecutive trailing assistant/staff bubbles from the last bot turn
            # (e.g. bubble 1 "عندي موديلات ثانية..." + bubble 2 "تحبين تشوفيهن عيوني؟").
            trailing_staff_parts = []
            for m in reversed(context['recent_messages'][:-1]):
                if m['actor'] in {'assistant', 'staff'}:
                    if m.get('text'):
                        trailing_staff_parts.append(m['text'])
                else:
                    break
            trailing_staff_parts.reverse()
            last_staff = '\n'.join(trailing_staff_parts)
            clean_confirm_now = checkout.normalized(text_now).strip(' .،!؟?')
            iraqi_alt_yes = bool(
                checkout.is_confirmation(text_now)
                or re.fullmatch(
                    r'(?:اي|ايه|أي|أيه|نعم|بلي|طيب|تمام|اوكي?|ماشي)'
                    r'(?:\s+(?:كلبي|قلبي|گلبي|حبيبتي|حياتي|عيوني|عمري|عيني|اخي|اختي|والله|عادي|يلا|دز(?:ي|يلي)?|ارسل(?:ي|يلي)?|شوف(?:ي|يني|يلي)?|وريني)){0,3}',
                    clean_confirm_now,
                )
            )
            accepted_alternatives = bool(text_turn and iraqi_alt_yes and re.search(
                r'(?:اقترح|أقترح|دز|ارسل|أرسل|اور[يی]|أور[يی]).{0,45}(?:موديل|بديل)|'
                r'(?:موديل|موديلات).{0,18}(?:ثاني|بديل|مشابه)|'
                r'تحب(?:ين)?\s+تشوف(?:ين|يه|يها|يهم|يهن|ه|ها|هم|هن)', last_staff))
            all_models = bool(text_turn and re.search(r'(?<!\w)(?:كل|جميع)(?!\w).{0,20}(?:موديل|تناني|تنانير)', text_now))
            if accepted_alternatives or all_models:
                return dict(action='continue', state_version=snap['version'], alternatives_requested=True,
                            all_models_requested=all_models)
            # Explicit category switch / multi-category photo browse (e.g. "اريد تراك مو كوت",
            # "روب اسود قديفه ممكن صوره اله", "سنه بناتي فستان أو بدله دز صور وسعر", "اريد السوت", "الاتراكات"):
            # route to matching products in the requested category instead of sending stale focus photos!
            if text_turn and not state.get('order_id') and not ({'phone', 'address'} & set(captured.get('fields') or ())):
                clean_now = checkout.normalized(text_now).replace('ؤ', 'و')
                clean_now_cat = re.sub(r'(?<!\w)الاتراك', 'التراك', clean_now)
                asked_cats = catalog_profile.query_types(clean_now_cat)
                excluded_cats = set(catalog_profile.excluded_types(clean_now_cat)) | set(state.get('rejected_categories') or ())
                newly_excluded_cats = set(catalog_profile.excluded_types(clean_now_cat))
                focus_cat = catalog_profile.effective_family(focus_product) if focus_product else ''
                focus_name_cat = catalog_profile.query_type(focus_product.get('product_name', '')) if focus_product else ''
                focus_cats = {c for c in (focus_cat, focus_name_cat) if c}
                is_price_only_excl = bool(re.search(r'ثبت|احجز', clean_now))
                if newly_excluded_cats and not asked_cats and not is_price_only_excl:
                    # Explicit negative category exclusion (e.g. "أريد غير القماصل" / "ما أريد قماصل"):
                    # clear any rejected focus/cart item in that excluded category and show ONLY non-excluded items!
                    age_years_ex = product_variants.child_age(text_now)
                    if age_years_ex is None:
                        for msg in reversed(context['recent_messages'][-8:]):
                            if msg.get('actor') == 'customer':
                                age_years_ex = product_variants.child_age(msg.get('text', ''))
                                if age_years_ex is not None:
                                    break
                    recent_cust_ex = '\n'.join(
                        m.get('text', '') for m in context['recent_messages'][-8:] if m.get('actor') == 'customer'
                    )
                    asked_aud_ex = catalog_profile.query_audience(text_now) or catalog_profile.query_audience(recent_cust_ex)
                    has_rejected_cart = any(
                        (catalog_profile.effective_family(catalog.products.get(ln['product_id']) or {}) in excluded_cats
                         or catalog_profile.query_type((catalog.products.get(ln['product_id']) or {}).get('product_name', '')) in excluded_cats)
                        for ln in (state.get('cart') or [])
                    )
                    if (focus_cats & excluded_cats) or has_rejected_cart:
                        def _clear_excluded_cat(cur_state):
                            kept_lines = [
                                ln for ln in (cur_state.get('cart') or [])
                                if (catalog_profile.effective_family(catalog.products.get(ln['product_id']) or {}) not in excluded_cats
                                    and catalog_profile.query_type((catalog.products.get(ln['product_id']) or {}).get('product_name', '')) not in excluded_cats)
                            ]
                            cur_state['cart'] = kept_lines
                            if not kept_lines:
                                cur_state['purchase_event'] = None
                                cur_state.pop('checkout_prompt', None)
                            if focus_cats & excluded_cats:
                                cur_state['focus_product_id'] = None
                                cur_state.pop('focus_source', None)
                            cur_state['rejected_categories'] = sorted(set(cur_state.get('rejected_categories') or ()) | excluded_cats)
                            return {'cleared_excluded': sorted(excluded_cats)}
                        self.store.apply(scope, f'clear-excluded-cat:{event_id}', snap['version'],
                                         dict(event_id=event_id, excluded=sorted(excluded_cats)), _clear_excluded_cat)
                        snap = self.store.snapshot(scope)
                        state = snap['data']
                    # «اريد غير لون، تراك ماريده»: another colour of the garment under discussion.
                    unwanted = rejected_colors(text_now)
                    same_garment = (sorted(focus_cats) if re.search(r'(?<!\w)(?:ال)?لون(?!\w)', clean_now_cat)
                                    and not focus_cats & excluded_cats else [])
                    return dict(
                        action='continue',
                        state_version=snap['version'],
                        browsing_photos=dict(
                            category='',
                            categories=same_garment,
                            rejected_colors=unwanted,
                            excluded_categories=sorted(excluded_cats),
                            audience=asked_aud_ex,
                            occasions=catalog_profile.query_occasions(text_now),
                            colors=[c for c in product_variants.colors(text_now) if c not in unwanted],
                            age_years=age_years_ex,
                            include_caption=True,
                            include_prices=True,
                            exclude_product_id=focus,
                        ),
                    )
                # Iraqi buyers use "سوت" and "تراك" interchangeably for the same tracksuit/set item unless negating focus.
                explicit_negation = bool(re.search(r'(?:مو|ما\s*اريد|بدل|غير)\s+\S+', clean_now))
                if not explicit_negation and focus_cats & {'sets', 'tracksuits'}:
                    focus_cats |= {'sets', 'tracksuits'}
                    # Asking about a component/lining/fabric of a 2-piece set (e.g. "هو الجاكيت كلة فرو واكدر اشوف البطانة مالتة"
                    # on طقم جنز) is a question about the current set, NEVER a request to switch to coats/trousers!
                    asking_set_component = bool(re.search(
                        r'(?:(?:ال)?(?:جاكيت|بنطرون|بنطلون|بلوز|قميص).{0,28}(?:فرو|مبطن|بطان[هة]|قماش|خام[هة]|كل[هة]|مالت[هة]|بي[هة]|شلون|نوع))'
                        r'|(?:(?:بطان[هة]|فرو|قماش|خام[هة]).{0,28}(?:الجاكيت|البنطرون|البلوز|مالت[هة]))'
                        r'|(?:هو\s+الجاكيت|الجاكيت\s+مالت[هة])',
                        clean_now,
                    ))
                    if asking_set_component:
                        focus_cats |= {'outerwear', 'trousers', 'tops'}
                disjoint_cats = [c for c in asked_cats if c not in focus_cats]
                has_other_cat_match = bool(
                    disjoint_cats and any(
                        p.get('product_id') != focus and p.get('status', 'active') == 'active'
                        and product_albums.stock_state(p) == 'available'
                        and (catalog_profile.effective_family(p) in disjoint_cats
                             or catalog_profile.query_type(p.get('product_name', '')) in disjoint_cats)
                        for p in catalog.products.values()
                    )
                )
                wants_cat_photos = bool(
                    catalog_photo_request(clean_now_cat)
                    or re.search(
                        r'(?:مو|ما\s*اريد|بدل|غير)\s+\S+'
                        r'|(?:دز(?:ي|يلي|لي|هم|يهم)?|ارسل(?:ي|يلي|هم)?|شوف(?:ي|يني|يلي|و|وا)?|وريني|راويني|اشوف|وين(?:ه|ها|هم)?|ممكن\s+صور|صور[هة]?\s+(?:ال[هة]|وسعر)|صورهم)'
                        r'|(?:اريد|رايد[هة]?|عدكم|عندكم|اكو)\s+(?:ال)?(?:تراك|فستان|دشداش|روب|سوت|طقم|بدل[هة]|قمصل|كوت|جاكيت|تنور|كيلوت|كيلووات|عباي|عباء|بنطرون|قميص)'
                        r'|^(?:ال)?(?:تراكات|فساتين|قماصل|اطقم|سوتات|بدلات|تنانير|كيلوتات)$',
                        clean_now_cat,
                    )
                )
                is_price_only_switch = bool(
                    re.search(r'ثبت|احجز', clean_now)
                    or (re.search(r'بشكد|شكد\s*سعر|سعر[هة]|كم\s*سعر', clean_now)
                        and not re.search(r'صور|دز|ارسل|اشوف|وريني|شوفيني|راويني', clean_now))
                )
                if focus_product and disjoint_cats and (has_other_cat_match or explicit_negation) and wants_cat_photos and not is_price_only_switch:
                    age_years = product_variants.child_age(text_now)
                    if age_years is None:
                        for msg in reversed(context['recent_messages'][-8:]):
                            if msg.get('actor') == 'customer':
                                age_years = product_variants.child_age(msg.get('text', ''))
                                if age_years is not None:
                                    break
                    recent_cust_joined = '\n'.join(
                        m.get('text', '') for m in context['recent_messages'][-8:] if m.get('actor') == 'customer'
                    )
                    asked_aud = catalog_profile.query_audience(text_now) or catalog_profile.query_audience(recent_cust_joined)
                    if not state['cart']:
                        def _clear_rejected_focus(cur_state):
                            cur_state['focus_product_id'] = None
                            cur_state.pop('focus_source', None)
                            return {'cleared': True}
                        self.store.apply(scope, f'clear-rejected-focus:{event_id}', snap['version'],
                                         dict(event_id=event_id, switched_cat=disjoint_cats[0]), _clear_rejected_focus)
                        snap = self.store.snapshot(scope)
                    return dict(
                        action='continue',
                        state_version=snap['version'],
                        browsing_photos=dict(
                            category=disjoint_cats[0],
                            categories=disjoint_cats,
                            audience=asked_aud,
                            length=skirt_length_request(text_now) if 'skirts' in disjoint_cats else None,
                            occasions=catalog_profile.query_occasions(text_now),
                            colors=product_variants.colors(text_now),
                            age_years=age_years,
                            include_caption=True,
                            include_prices=True,
                            exclude_product_id=focus,
                        ),
                    )
                if not focus and catalog_photo_request(text_now) and not re.search(r'ثبت|احجز', clean_now):
                    # No focus product yet (e.g. customer asked about "كيلووات", bot confirmed availability,
                    # then customer asks "ممكن صورته"): send photos of the discussed category instead of empty text!
                    inferred_cats = asked_cats[:]
                    if not inferred_cats:
                        for msg in reversed(context['recent_messages'][-6:]):
                            inferred_cats = catalog_profile.query_types(msg.get('text', ''))
                            if inferred_cats:
                                break
                    if inferred_cats:
                        return dict(
                            action='continue',
                            state_version=snap['version'],
                            browsing_photos=dict(
                                category=inferred_cats[0],
                                categories=inferred_cats,
                                colors=product_variants.colors(text_now),
                                include_caption=True,
                                include_prices=True,
                            ),
                        )
            selected_known_variant = bool(focus and purchase_selected(text_now)
                                          and (product_variants.child_age(text_now) is not None
                                               or product_variants.requested(text_now)['colors']))
            if (text_turn and market['browse'] and not decline and not selected_known_variant
                    and not checkout.is_existing_order_followup(text_now)):
                # Catalog browsing supplies a reply, never a different cart reference.
                return dict(action='continue', state_version=snap['version'], alternatives_requested=True)
            if labels := product_variants.garment_labels(focus_product):
                context['available_garment_labels'] = labels
            separate_product = bool(focus and state['cart'] and all(
                line['product_id'] != focus for line in state['cart']) and
                (reference.get('source') in {'image', 'confirmed_photo_context'}
                 or evidence['payload'].get('staff_verified_product') == focus
                 or state.get('focus_source') in {'image', 'staff'}))
            if separate_product:
                context['separate_photo_product'] = focus
            if len(pair) == 2:
                context['requested_photo_products'] = list(pair)
            if reference.get('status') == 'multiple':
                context['requested_photo_products'] = list(reference['product_ids'])
            if album_ids:
                context['requested_photo_products'] = sorted(album_ids)
            skirt_context = (catalog_profile.effective_family(focus_product) == 'skirts' or
                             any(catalog_profile.query_type(message.get('text')) == 'skirts'
                                 for message in context['recent_messages'][-8:] if message['actor'] == 'customer'))
            length_only = bool(skirt_context and skirt_length_request(text_now) and not product_variants.weight_answer(text_now))
            if length_only:
                context['selection_guidance'] = 'تسعيني بطلب التنورة يعني طول 90 سم. لا تسجليه كوزن أو قياس جسم.'
            if evidence['payload'].get('media_kind') == 'text' and not state.get('order_id'):
                browsing = browsing_photo_request(text_now, context['recent_messages'])
                if browsing and (not state.get('purchase_event') or not state['cart'] or re.search(
                        r'ما\s*عندي\s+موديل\s+معين|مو\s+(?:ال)?قياس', '\n'.join(
                            message.get('text', '') for message in context['recent_messages'][-8:]
                            if message['actor'] == 'customer'))):
                    return dict(action='continue', state_version=snap['version'], browsing_photos=browsing)
            offered_option = last_reply.get('catalog_photo_offer')
            addon_offer = last_reply.get('clearance_addon')
            addon_reply = clearance_addon_answer(text_now) if addon_offer and text_turn and not state.get('order_id') else None
            if addon_offer and text_turn and not addon_reply and captured.get('fields') and not state.get('order_id'):
                # Consecutive customer messages can be combined with their contact details.
                first, _, details = text_now.partition('\n')
                if details and contact_only(details):
                    addon_reply = clearance_addon_answer(first)
            addon_values = sales_intelligence.clearance_addon_values(catalog, state, addon_offer) if addon_reply == 'add' else None
            if addon_reply == 'add' and not addon_values:
                return dict(action='continue', state_version=snap['version'], clearance_unavailable=True)
            if offered_option and text_turn and alternative_photo_request(text_now, True):
                return dict(action='continue', state_version=snap['version'], catalog_option_photo=offered_option)
            recent_pitched_ids = []
            for rep in reversed(context['recent_replies'][-4:]):
                if not isinstance(rep, dict):
                    continue
                for pid in (rep.get('pitched_product_ids') or []):
                    if pid and pid != focus and pid not in recent_pitched_ids:
                        recent_pitched_ids.append(pid)
                for pid in (rep.get('offered_match_ids') or []):
                    if pid and pid != focus and pid not in recent_pitched_ids:
                        recent_pitched_ids.append(pid)
                if (rep.get('clearance_addon') or {}).get('product_id'):
                    cpid = rep['clearance_addon']['product_id']
                    if cpid != focus and cpid not in recent_pitched_ids:
                        recent_pitched_ids.append(cpid)
                if recent_pitched_ids:
                    break
            last_staff_clean = checkout.normalized(last_staff).replace('ؤ', 'و')
            text_now_norm_w = checkout.normalized(text_now).replace('ؤ', 'و')
            # Bind focus when buyer confirms ("اي نعم" / "اوك") a single model the bot just explicitly named
            # (CONV #10: bot asked "قصدج تراك الطباقات الأحمر؟" -> customer "اي نعم" -> must NOT ask for photo again!)
            if (not focus and not state.get('order_id') and text_turn and not decline
                    and (checkout.is_confirmation(text_now) or iraqi_alt_yes) and last_staff_clean):
                named_in_staff = []
                for pid_c, p_c in catalog.products.items():
                    if p_c.get('status', 'active') != 'active' or product_albums.stock_state(p_c) != 'available':
                        continue
                    pn = checkout.normalized(p_c.get('product_name') or '').strip()
                    if len(pn) >= 5 and (pn in last_staff_clean or any(
                        tok in last_staff_clean for tok in (pn.replace('بناتي ', ''), pn.replace('ولادي ', '')) if len(tok) >= 6
                    )):
                        named_in_staff.append(pid_c)
                if len(named_in_staff) == 1:
                    confirmed_pid = named_in_staff[0]
                    def _focus_confirmed_named(cur_state):
                        cur_state['focus_product_id'] = confirmed_pid
                        cur_state['focus_source'] = 'presentation'
                        return {'product_id': confirmed_pid}
                    self.store.apply(scope, f'confirmed-named-focus:{event_id}', snap['version'],
                                     dict(product_id=confirmed_pid), _focus_confirmed_named)
                    snap = self.store.snapshot(scope)
                    state = snap['data']
                    context['state'] = state
                    focus = confirmed_pid
                    focus_product = catalog.products.get(focus) or {}
                    reference = dict(status='known', source='presentation', product_id=confirmed_pid)
                    context['reference'] = reference
            staff_pitched_other = bool(
                re.search(
                    r'(?:موديل(?:ات)?\s+(?:ثاني|بديل|غير)|اشوفل[جك]\s+موديل|تحب(?:ين)?\s+(?:اشوف|تشوف)|ادزل[جك]\s+(?:صور|موديل)|اعرضل[جك]'
                    r'|تصفي[هة].{0,25}بـ?\s*\d|اذا\s+ضفتي[هة]|تضيفين[هة]\s+ويا|قمصل[هة]\s+ثاني[هة]'
                    r'|(?:عندي|عندنا|عدنا|متوفر[هة]?\s+(?:عندنا|عدنا))\s+(?:تراك|اطقم|طقم|فستان|فساتين|قماصل|قمصل|موديل))',
                    last_staff_clean,
                )
            )
            alt_question_active = bool(
                last_reply.get('photo_offer_product') == focus
                or last_reply.get('question_field') in {'alternatives.photos', 'inventory.alternative'}
            )
            offered_alternatives = bool(
                alt_question_active
                or last_reply.get('offered_match_ids')
                or recent_pitched_ids
                or staff_pitched_other
            )
            explicit_alt_models_words = bool(re.search(
                r'(?:الموديلات|موديل(?:ات)?\s*(?:ثاني|غير|بديل)|غير\s*موديل|وريني|راويني|شوفيني|شوفيلي|شوفو|دوريلي|دورلي|دوري|اشوف|وينهم|صورهم)',
                text_now_norm_w,
            ))
            refers_to_current_item = bool(re.search(r'(?<!\w)(?:بيه|بيها|منه|منها|هذا|هاي|هذي)(?!\w)', text_now_norm_w))
            focus_in_stock = bool(focus_product and product_albums.stock_state(focus_product) == 'available')
            req_v_now = product_variants.requested(text_now)
            same_item_variant_available = False
            if focus_in_stock and (req_v_now['sizes'] or req_v_now['colors']) and not explicit_alt_models_words:
                sz_probe = req_v_now['sizes'][0] if len(req_v_now['sizes']) == 1 else ''
                col_probe = req_v_now['colors'][0] if len(req_v_now['colors']) == 1 else ''
                if focus_product.get('variant_stock'):
                    inv_sz_p = variant_inventory.size_key(focus_product, sz_probe) if sz_probe else ''
                    if variant_inventory.choices(focus_product, color=col_probe, size=inv_sz_p):
                        same_item_variant_available = True
                else:
                    sz_ok = not sz_probe or not product_variants.order_choice_error(focus_product, 'size', sz_probe)
                    col_ok = not col_probe or col_probe in product_variants.colors(focus_product.get('colors'))
                    if sz_ok and col_ok:
                        same_item_variant_available = True
            alt_filter_reply = bool(
                alt_question_active and not decline and not captured.get('fields')
                and not (focus_in_stock and (refers_to_current_item or same_item_variant_available) and not explicit_alt_models_words)
                and (
                    skirt_length_request(text_now)
                    or explicit_alt_models_words
                    or (not focus_in_stock and (
                        req_v_now['colors']
                        or req_v_now['sizes']
                        or re.search(r'(?:بس\s+عفي[ةه]|اريد|اكو|عندكم|عدكم|متوفر|طول\s*\d{2,3})', text_now_norm_w)
                    ))
                )
            )
            pitched_photo_want = bool(
                # «تراكات بس اشوفهم»: a garment named in the plural means its models, not the current one.
                (recent_pitched_ids or staff_pitched_other or re.search(
                    r'(?<!\w)(?:ال)?(?:تراكات|قماصل|قمصلات|فساتين|اطقم|جاكيتات|بدلات|سوتات)(?!\w)', text_now_norm_w))
                and not decline and not captured.get('fields')
                and re.search(
                    r'(?<!\w)(?:وين[هة]|وينها|وينهم|اشوف[هة]?|اشوفها|اشوفهم|شوفو|شوفوا|اريد\s+اشوف|ممكن\s+اشوف|صورهم|(?:دز|دزي|دزيلي|دزلي|دزهم|دزيهم|ارسل|ارسلي|ارسلهم)\s*(?:ال)?صور[هة]?|ممكن\s+صورهم|وريني|راويني|شوفيني|الموديل\s+الثاني)(?!\w)',
                    text_now_norm_w,
                )
            )
            # «نعم» to «تحبين أضيفه للطلب؟» adds that piece; it does not ask for more pictures.
            adds_shown = bool(text_turn and len(state['cart']) == 1 and not state.get('order_id')
                              and accepted_shown_piece(self.store.db, scope, text_now))
            alternatives_requested = bool(text_turn and focus and not label_named and not adds_shown and (
                alternative_photo_request(text_now, offered_alternatives) or alt_filter_reply or pitched_photo_want))
            if alternatives_requested and recent_pitched_ids and not decline and not captured.get('fields'):
                return dict(
                    action='continue',
                    state_version=snap['version'],
                    alternatives_requested=True,
                    pitched_product_ids=recent_pitched_ids,
                )
            if alternatives_requested:
                photo_request = True
            explicit_photo = photo_request and bool(focus) and not (photo_text and other_text)
            photo_and_inspection = bool(focus and photo_text and other_text and not captured.get('fields')
                and checkout_inspection_question(other_text) and set(requested_fields(other_text)) <= {*POLICY_FIELDS, 'sizes'})
            fields = set(requested_fields(text_now))
            verified_fit = (not separate_product and focus and state.get('focus_source') == 'image'
                            and weight_fit(focus_product, text_now)
                            and fields <= {'sizes'} and not purchase_selected(text_now))
            verified_price = (focus and state.get('focus_source') == 'image' and fields == {'price'}
                              and not state.get('price_request') and not purchase_selected(text_now)
                              and not re.search(r'خصم|تخفيض|ميزاني|ارخص|غالي', text_now))
            points_to_item = re.search(r'(?<!\w)(?:هذا|هاي|هذي)\s+(?:ال)?(?:موديل|قطع[هة]|اعلان)(?!\w)', text_now)
            pending_choice = bool(image_only and any(
                message.get('text', '').strip()
                for message in context['recent_messages'][:-1] if message['actor'] == 'customer'))
            mismatch_soft_pivot = False
            if (not state.get('order_id') and text_now
                    and (decline or re.search(r'لا\s*شكرا|ما\s*اريد|مو\s*اللي|مو\s*نفس', checkout.normalized(text_now)))
                    and re.search(r'عبالي|فكرت|حسبالي|ظنيت', checkout.normalized(text_now))
                    and re.search(r'بينصل|بشت|طقم|سوت|قطعتين|بناتي|ولادي|شتوي|صيفي|طويل|قصير', checkout.normalized(text_now))):
                has_pivot_cand = any(
                    pid_p != focus and p_p.get('status', 'active') == 'active'
                    and product_albums.stock_state(p_p) == 'available'
                    and catalog_profile.effective_family(p_p) != catalog_profile.effective_family(focus_product or {})
                    for pid_p, p_p in catalog.products.items()
                )
                if has_pivot_cand:
                    decline = False
                    mismatch_soft_pivot = True
            # Rejecting an offered secondary/add-on item ("لا ما أريده مو راح آخذ هذه") must NOT cancel
            # an existing item already chosen in state['cart'] (PDF Page 33-34).
            rejected_secondary_offer = False
            if (decline or purchase_declined(text_now)) and state['cart'] and not state.get('order_id') and not explicit_cancellation(text_now):
                cart_pids_now = {ln['product_id'] for ln in state['cart']}
                secondary_target = bool(
                    (focus and focus not in cart_pids_now)
                    or last_reply.get('offered_match_ids')
                    or last_reply.get('offered_single_product')
                    or last_reply.get('clearance_addon')
                    or last_reply.get('question_stage') in {'alternatives', 'visual-age-browse', 'stock-alternatives'}
                )
                if secondary_target and not re.search(r'(?:ال)?(?:طلب|حجز|اثنين|قطعتين|كل[ههم])', checkout.normalized(text_now)):
                    decline = False
                    rejected_secondary_offer = True
            just_browsing = bool(text_turn and not state.get('order_id') and is_just_browsing(text_now))
            scope_closed_now = bool(text_turn and not state.get('order_id') and is_scope_closed(text_now))
            newly_rejected_colors = rejected_colors(text_now) if text_turn and not state.get('order_id') else []
            newly_rejected_cats = catalog_profile.excluded_types(text_now) if text_turn and not state.get('order_id') else []
            pair_lines = (accepted_two_children(self.store.db, scope, text_now) or accepted_line(self.store.db, scope, text_now)
                          or agreed_lines(self.store.db, scope, catalog, text_now)
                          or confirmed_stated_line(self.store.db, scope, catalog, state, text_now)
                          if text_turn and not state['cart'] and not state.get('order_id') else
                          accepted_shown_piece(self.store.db, scope, text_now)
                          if text_turn and len(state['cart']) == 1 and not state.get('order_id') else [])
            if album_ids:
                raw = dict(intent='buy' if photo_orders.requests_two_photos(text_now) else 'continue', changes=album_changes)
            elif addon_values:
                raw = dict(intent='buy', changes=[dict(new_line=True, values=addon_values)])
            elif (text_turn and not state.get('order_id') and len(state['cart']) == 1 and not state['cart'][0].get('color')
                  and (told := confirmed_stated_line(self.store.db, scope, catalog, state, text_now))
                  and told[0].get('color') and told[0]['product_id'] == state['cart'][0]['product_id']):
                # «أثبت» with the address: the colour they named earlier completes the waiting piece.
                raw = dict(intent='buy', changes=[dict(line_ref=state['cart'][0]['line_id'], values=dict(color=told[0]['color']))])
            elif pair_lines:
                raw = dict(intent='buy', changes=[dict(new_line=True, values=values) for values in pair_lines])
            elif addon_reply == 'keep' or rejected_secondary_offer or just_browsing:
                raw = dict(intent='continue')
            elif mismatch_soft_pivot:
                raw = dict(intent='continue')
            elif decline:
                raw = dict(intent='withdraw')
            elif declared_choice:
                raw = dict(intent='buy', changes=[dict(values=dict(product_id=focus, **shipping_choices[0]))])
            elif contact_after_fit:
                raw = dict(intent='continue', changes=[dict(values=dict(product_id=focus, size=discussed_size))]
                           if discussed_size else [])
            elif contact_turn or alternatives_requested or photo_and_inspection:
                raw = dict(intent='continue')
            elif verified_image and image_only and not pending_choice:
                # No preceding customer text needs interpreting. If there is
                # prior text, the decision model must preserve its choices,
                # including colloquial quantities not covered by a regex.
                raw = dict(intent='continue')
            elif only_same_day_question(evidence['payload'].get('text', '')):
                raw = dict(intent='continue', answer=dict(facts=[dict(product_id='@store', field='delivery_time')]))
            elif (len(pair) != 2 and reference['status'] not in {'known', 'multiple'} and (reference['status'] != 'none' or points_to_item)
                    and not snap['data'].get('focus_product_id') and not snap['data']['cart']):
                # An unresolved referral or "this item" supplies no evidence for a catalog choice.
                raw=grounded_plan(context);recovered=True
            else:
                try:raw=self.decision_call(scope,event_id,context)
                except (DecisionRejected, DecisionUnavailable) as exc:
                    if explicit_photo or verified_price or (verified_image and image_only):
                        # The relation to the catalog is already verified.
                        raw = dict(intent='continue')
                    elif verified_fit:
                        raw = grounded_plan(context)
                    else:
                        raw,used_backup=self.recover_decision(scope,event_id,snap['version'],context,exc)
                    recovered=True
            correction = color_correction(text_now)
            label = clothing_size_label(text_now)
            size_mode = focus_product.get('selection_mode')
            uses_weight = size_mode == 'weight'
            documented_labels = set(product_variants.garment_labels(focus_product)) if uses_weight else set()
            free_size = product_variants.is_free_size_product(focus_product)
            numeric_purchase = label and label.isdigit() and purchase_selected(text_now)
            size_label_for = focus if (label and uses_weight and not free_size
                                       and not numeric_purchase and label not in documented_labels) else None
            previous_weight_question = (last_reply.get('text', '')
                if last_reply.get('question_key') == f'product.{focus}.weight_kg' else '')
            measured = product_variants.weight_answer(text_now, previous_weight_question) if uses_weight else None
            weight = (measured or {}).get('value')
            saved_weights = {line.get('weight_kg') or line.get('size') for line in state['cart']
                             if line['product_id'] == focus and (line.get('weight_kg') or line.get('size_source_kind') == 'weight')}
            same_product = not state['cart'] or (len(state['cart']) == 1 and state['cart'][0]['product_id'] == focus)
            single_product_cart = all(line['product_id'] == focus for line in state['cart'])
            accept_pair = bool(state.get('purchase_event') and all(line['quantity'] == 1 for line in state['cart']))
            allocation = (explicit_color_order(text_now, accept_pair=accept_pair) if focus and single_product_cart and
                          (state.get('purchase_event') or purchase_selected(text_now)) else [])
            if allocation and (any(item['color'] not in product_variants.colors(focus_product.get('colors')) for item in allocation)
                               or len({line.get('color') for line in state['cart']}) != len(state['cart'])):
                allocation = []
            chosen_color = direct_color(text_now)
            confirmed_color_correction = False
            if not chosen_color and same_product and state.get('purchase_event'):
                correction_lines = text_now.strip().splitlines()
                correction_text = correction_lines[0] if correction_lines else ''
                if re.match(r'^لا[،,]?\s+اريد\s+', correction_text):
                    corrected_color = direct_color(re.sub(r'^لا[،,]?\s+', '', correction_text))
                    offered_colors = product_variants.colors(last_reply.get('text'))
                    if corrected_color and offered_colors and corrected_color not in offered_colors:
                        chosen_color = corrected_color
                        confirmed_color_correction = True
            if not chosen_color and (purchase_selected(text_now) or bool({'phone', 'address'} & set(captured.get('fields') or ()))) and not re.search(
                    r'(?<!\w)لو(?!\w)|[؟?]|(?:موجود|متوفر)', text_now):
                named_colors = product_variants.requested(text_now)['colors']
                if len(named_colors) == 1:
                    chosen_color = named_colors[0]
            explicit_size = direct_clothing_size(text_now) if size_mode in {'clothing', 'shoe'} else ''
            if size_mode == 'clothing' and (state['cart'] or state.get('purchase_event') or purchase_selected(text_now) or bool(captured.get('fields'))):
                explicit_size = preferred_clothing_size(text_now) or explicit_size
            if (uses_weight and label in documented_labels and not product_variants.is_lookup(text_now)
                    and focus_product.get('size_system') in (None, '', 'legacy') and not weight and not saved_weights):
                explicit_size = label
            if not explicit_size and size_mode in {'clothing', 'shoe'} and photo_choice and direct_color(text_now):
                sizes = product_variants.requested(text_now)['sizes']
                if len(sizes) == 1:
                    explicit_size = sizes[0]
            # All-in-one booking message size capture (Conv #10 fix):
            # When the customer sends product + color + size + phone + address in one message,
            # deterministically extract any single valid explicit size so the bot never re-asks for size.
            if (not explicit_size and focus and size_mode in {'clothing', 'shoe', 'legacy', '', None}
                    and not uses_weight and size_mode != 'age'
                    and (purchase_selected(text_now) or bool(captured.get('fields'))
                         or bool(state.get('purchase_event')) or bool(state['cart']))):
                req_sizes = product_variants.requested(text_now)['sizes']
                if len(req_sizes) == 1 and not product_variants.order_choice_error(focus_product, 'size', req_sizes[0]):
                    explicit_size = req_sizes[0]
            # Deterministic single child-age extraction for age-mode products (CONV #26 Kirkuk 1-msg booking):
            # When the buyer gives a single clear age alongside purchase/contact (e.g. "دزلي نفس هاي عمرها 3 سنوات عنوان كركوك ... 077..."),
            # ensure age_months is captured into the cart even if the decision model forgot to emit changes!
            explicit_age_months = None
            has_age_bounds = (
                focus_product.get('size_system') != 'age'
                or (focus_product.get('age_min_months') is not None and focus_product.get('age_max_months') is not None)
            )
            age_resolved_text = product_variants.age_choice_text(text_now)
            if (size_mode == 'age' and focus and same_product and not state.get('order_id')
                    and not re.search(r'(?:من\s+\d+\s+(?:الى|إلى|لـ?|ل)\s*\d+|\d+\s*[-–]\s*\d+)', age_resolved_text)
                    and len(re.findall(r'(?:عمر[هها]?\s*)?\d+\s*(?:سن[هة]|سنوات|سنين|شهر|اشهر|أشهر)', age_resolved_text)) <= 1):
                parsed_age = product_variants.child_age(text_now)
                if parsed_age is not None and (
                        purchase_selected(text_now)
                        or bool(captured.get('fields'))
                        or bool(state.get('purchase_event'))
                        or bool(state['cart'])
                ):
                    if has_age_bounds:
                        explicit_age_months = round(float(parsed_age) * 12)
                    elif not explicit_size and focus_product.get('size_system') != 'age':
                        age_lbl = f'{int(parsed_age) if float(parsed_age).is_integer() else parsed_age} سنوات'
                        if not product_variants.order_choice_error(focus_product, 'size', age_lbl):
                            explicit_size = age_lbl
                elif parsed_age is None and wants_largest_size(text_now):
                    largest = largest_age(focus_product)
                    if largest and focus_product.get('size_system') == 'age':
                        explicit_age_months = largest * 12
                    elif largest:
                        explicit_size = f'{largest} سنوات'
            stated_photo_age_months, age_settled = None, False
            if size_mode == 'age' and focus and not state.get('order_id'):
                photo_parsed_age = product_variants.child_age(text_now)
                if photo_parsed_age is not None and len(product_variants.child_ages(text_now)) == 1:
                    stated_photo_age_months = round(float(photo_parsed_age) * 12)
                elif same_product and wants_largest_size(text_now) and largest_age(focus_product):
                    # The size chosen replaces the child's age, or checkout would go back to the age.
                    stated_photo_age_months = largest_age(focus_product) * 12
                elif (explicit_age_months is None and same_product
                      and (chosen_color or photo_choice or purchase_selected(text_now) or bool(captured.get('fields')))):
                    saved_age_rec = state.get('stated_child_age_months')
                    if isinstance(saved_age_rec, dict) and saved_age_rec.get('product_id') == focus and saved_age_rec.get('age_months'):
                        if has_age_bounds:
                            explicit_age_months = int(saved_age_rec['age_months'])
                    elif {'phone', 'address'} <= set(captured.get('fields') or ()) and has_age_bounds and not state['cart']:
                        # Live Bug #1 (rev#18837): Customer gave age on prior turn ("عمر5\nسنه") then sent full
                        # address+phone without repeating age -> recover single valid age from recent customer turns!
                        for prev_m in reversed(context['recent_messages'][:-1][-4:]):
                            if prev_m.get('actor') == 'customer':
                                p_age = product_variants.child_age(prev_m.get('text', ''))
                                if p_age is not None and len(product_variants.child_ages(prev_m.get('text', ''))) == 1:
                                    explicit_age_months = round(float(p_age) * 12)
                                    break
                advised = advised_age_months(context['recent_replies'], state, focus_product)
                age_settled = bool(advised and stated_photo_age_months is not None)  # Their own age after our advice wins.
                if (advised and same_product and not decline and not age_settled
                        and not product_variants.child_ages(text_now) and not product_variants.requested(text_now)['sizes']):
                    # «ناخذله قياس 3 سنوات» for a big two-year-old stands until the customer says otherwise.
                    stated_photo_age_months = advised
                    if explicit_age_months is not None or any(
                            line['product_id'] == focus and line.get('size_source_kind') == 'age' for line in state['cart']):
                        explicit_age_months = advised
            for attempt in range(45):  # Bounded local stripping of unavailable choices, never 45 model calls.
                try:
                    plan=clean_plan(raw)
                    if album_ids:
                        # Per-image evidence already built the lines. Single-item heuristics
                        # and model guesses must not overwrite their sizes or colors.
                        allocation = []
                        photo_choice = None
                        explicit_size = chosen_color = size_label_for = weight = None
                        separate_product = False
                    if order_confirmed and (market['requested'] or market['opportunity']):
                        # An enquiry about another model cannot rewrite a confirmed cart.
                        plan = dict(intent='continue', contact={}, answer={})
                    elif market['opportunity'] == 'price_hesitation' and market['matches'] and not purchase_selected(text_now):
                        plan = dict(intent='continue', contact={}, answer=plan.get('answer', {}))
                    if length_only:
                        for change in plan.get('changes', []):
                            values = change['values']
                            values.pop('weight_kg', None)
                            if values.get('size') == '90':
                                values.pop('size')
                    if explicit_photo:
                        # A photo-only turn cannot change the basket or the checkout fields.
                        quote = plan.get('answer', {}).get('catalog_photos')
                        plan = dict(intent='continue', contact={}, answer=dict(catalog_photos=quote))
                    answer = plan.get('answer', {})
                    multi_item_explicit_order = (
                        reference.get('status') == 'multiple'
                        or (purchase_selected(text_now) and len(plan.get('changes', [])) >= 2)
                    )
                    if separate_product and len(pair) < 2 and not multi_item_explicit_order and not pair_lines:
                        # A question about a second product does not authorize an edit
                        # or confirmation of a pending order for the first product.
                        changes = plan.get('changes', []) if purchase_selected(text_now) else []
                        plan['changes'] = [dict(change, new_line=True) for change in changes if not change.get('line_ref')
                                           and not change.get('remove') and change['values'].get('product_id') == focus]
                    multiple_ids = reference.get('product_ids') if reference.get('status') == 'multiple' else []
                    photo_products = album_ids or set(multiple_ids) or (set(pair) if len(pair) == 2 else {focus})
                    if (verified_image or len(pair) == 2 or multiple_ids) and any(change.get('values', {}).get('product_id') is not None
                                              and change['values']['product_id'] not in photo_products
                                              for change in plan.get('changes', [])):
                        raise Conflict('photo_selection_requires_verified_product')
                    photo_evidence = checkout.normalized(answer.get('catalog_photos'))
                    if photo_evidence and not (
                            focus and not decline and plan['intent']=='continue'
                            and evidence['payload'].get('media_kind','text')=='text'
                            and photo_evidence in text_now and not plan.get('changes') and not plan['contact']
                            and not checkout.is_confirmation(text_now)
                            and not requested_fields(text_now)
                            and not re.search(r'(?:ما|لا)\s*(?:اريد|تدز|ترسل)|\bمو\s+(?:ال)?صور', text_now)):
                        answer.pop('catalog_photos', None)
                    if photo_choice and same_product and not state.get('order_id'):
                        if plan['intent'] == 'withdraw':
                            plan['intent'] = 'continue'
                        changes = plan.setdefault('changes', [])
                        kept_color = next((row.get('color') for row in state['cart'] if row.get('color')), None)
                        # Asking whether another photographed color is in stock
                        # doesn't replace a color the customer already chose.
                        choice_color = kept_color if photo_choice['availability_question'] and kept_color else photo_choice['color']
                        if not changes and not business_feedback and choice_color != kept_color:
                            changes.append(dict(values=dict(product_id=focus, color=choice_color)))
                        elif (len(changes) == 1 and not changes[0].get('remove')
                              and changes[0]['values'].get('product_id') in (None, focus)
                              and not (business_feedback or {}).get('field') == 'color'):
                            changes[0]['values']['color'] = choice_color
                    if explicit_size and same_product and not state.get('order_id') and (business_feedback or {}).get('field') != 'size':
                        changes = plan.setdefault('changes', [])
                        if not changes:
                            changes.append(dict(values=dict(product_id=focus, size=explicit_size)))
                        elif (len(changes) == 1 and not changes[0].get('remove')
                              and changes[0]['values'].get('product_id') in (None, focus)):
                            values = changes[0]['values']
                            values.pop('weight_kg', None)
                            values.pop('age_months', None)
                            values['size'] = explicit_size
                    if size_label_for and same_product:
                        for change in plan.get('changes', []):
                            values = change['values']
                            if values.get('product_id') in (None, size_label_for):
                                values.pop('weight_kg', None)
                                values.pop('size', None)
                    if uses_weight and not free_size:
                        for change in plan.get('changes', []):
                            values = change['values']
                            supplied = values.get('size', '')
                            if values.get('product_id') in (None, focus):
                                if label and product_variants.SIZE_RE.fullmatch(label) and not weight:
                                    values.pop('weight_kg', None)
                                    if saved_weights or product_variants.is_lookup(text_now) or supplied.upper() != label:
                                        values.pop('size', None)
                                elif product_variants.SIZE_RE.fullmatch(supplied) and supplied.upper() not in documented_labels:
                                    values.pop('size')
                    if weight and same_product and not business_feedback and not state.get('order_id'):
                        changes = plan.setdefault('changes', [])
                        if not changes:
                            changes.append(dict(values=dict(product_id=focus, weight_kg=float(weight))))
                        elif (len(changes) == 1 and not changes[0].get('remove')
                              and changes[0]['values'].get('product_id') in (None, focus)):
                            changes[0]['values'].pop('size', None)
                            changes[0]['values']['weight_kg'] = float(weight)
                    if explicit_age_months is not None and same_product and not business_feedback and not state.get('order_id'):
                        changes = plan.setdefault('changes', [])
                        if not changes:
                            changes.append(dict(values=dict(product_id=focus, age_months=explicit_age_months)))
                        elif (len(changes) == 1 and not changes[0].get('remove')
                              and changes[0]['values'].get('product_id') in (None, focus)
                              and changes[0]['values'].get('age_months') is None
                              and not changes[0]['values'].get('size')):
                            changes[0]['values']['age_months'] = explicit_age_months
                    # All-in-one booking message (product + variant + phone + address in one turn):
                    # ensure purchase intent is set so the order books immediately without re-asking.
                    if (plan['intent'] == 'continue' and focus and same_product and not state.get('order_id')
                            and not business_feedback and not constraint(text_now) and not decline
                            and {'phone', 'address'} <= set(captured.get('fields') or ())
                            and (explicit_size or explicit_age_months is not None or weight or chosen_color or plan.get('changes') or state['cart'])):
                        plan['intent'] = 'buy'
                    if correction and not separate_product and not business_feedback and not state.get('order_id') and len(state['cart']) == 1:
                        line = state['cart'][0]
                        if product_variants.single_color(line.get('color')) == correction[1]:
                            color = photo_choice['color'] if photo_choice and same_product else correction[0]
                            plan['changes'] = [dict(line_ref=line['line_id'], values=dict(color=color))]
                    if chosen_color and same_product and focus and not photo_choice and not business_feedback and not state.get('order_id'):
                        changes = plan.setdefault('changes', [])
                        if not changes:
                            changes.append(dict(values=dict(product_id=focus, color=chosen_color)))
                        elif len(changes) == 1 and not changes[0].get('remove') and changes[0]['values'].get('product_id') in (None, focus):
                            values = changes[0]['values']
                            if product_variants.single_color(values.get('color')) != chosen_color:
                                values['color'] = chosen_color
                    elif (not photo_choice and not business_feedback and not state.get('order_id')
                            and len(state['cart']) == 1 and not state['cart'][0].get('color')
                            and not plan.get('changes')):
                        # SIM 1 T07 fix: customer specifies color ("القطعه الرصاصي 8-9") for the item in cart
                        # after browsing other photos (so focus moved away, but the single cart line still needs its color!)
                        req_cols = product_variants.requested(text_now)['colors']
                        if len(req_cols) == 1:
                            c_line = state['cart'][0]
                            c_prod = catalog.products.get(c_line['product_id']) or {}
                            if req_cols[0] in product_variants.colors(c_prod.get('colors')):
                                plan.setdefault('changes', []).append(
                                    dict(line_ref=c_line['line_id'], values=dict(color=req_cols[0]))
                                )
                    pictured = photographed_colors(plan, state, focus_product, event_id, text_now)
                    if pictured and not allocation and single_product_cart and not business_feedback:
                        allocation = pictured
                    if allocation and not business_feedback and not state.get('order_id'):
                        plan['changes'] = allocated_color_changes(state['cart'], focus_product, allocation)
                    # Never pollute the active cart with a brand-new line for a completely SOLD-OUT product
                    # when the customer also chose an in-stock item (prevents OOS lines from blocking booking!).
                    if plan.get('changes') and not state.get('order_id'):
                        existing_pids = {row['product_id'] for row in state['cart']}
                        kept_changes = []
                        for ch in plan['changes']:
                            pid_c = (ch.get('values') or {}).get('product_id')
                            if (not ch.get('remove') and not ch.get('line_ref') and pid_c
                                    and pid_c not in existing_pids and pid_c in catalog.products
                                    and product_albums.stock_state(catalog.products[pid_c]) == 'out'):
                                continue
                            kept_changes.append(ch)
                        plan['changes'] = kept_changes
                    def apply_proposal(state):
                        if self.orders.allow_write and not self.orders.allow_write(scope):
                            raise Conflict('turn_superseded')
                        tools=TurnTools(self.store,scope,state,snap['version'])
                        session_cart=CartService(tools,catalog)
                        commands=resolve_changes(plan,state,scope,event_id)
                        invalid_fields=[]
                        for index,command in enumerate(commands):
                            session_cart.change(scope,str(index),snap['version'],event_id,**command)
                        if len(pair) == 2 and not set(pair).issubset({line['product_id'] for line in state['cart']}):
                            raise Conflict('photo_pair_requires_both_verified_products')
                        hinted_contacts = {field: value for field, value in plan.get('contact', {}).items()
                                           if field not in captured.get('fields', ()) and not state['contact'].get(field)
                                           and not (field == 'phone' and declined_phone(text_now))}
                        if hinted_contacts:
                            contact_result=session_cart.contact(scope,'contact',snap['version'],event_id,**hinted_contacts)
                            invalid_fields=contact_result['result']['invalid_fields']
                        for fact in plan.get('answer',{}).get('facts',[]):
                            if fact['product_id']!='@store':catalog.get(fact['product_id'])
                        price=None
                        from .negotiation import destination,offer_signature,settle
                        province_hint=destination(evidence['payload'].get('text',''))
                        if province_hint:state['quote_province']=province_hint
                        recent_replies = [json.loads(row[0]) for row in self.store.db.execute(
                            """SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted'
                               ORDER BY id DESC LIMIT 24""", (scope.key,))]
                        last_reply = recent_replies[0] if recent_replies else {}
                        if state['cart']:
                            try:
                                province=state['contact'].get('province') or state.get('quote_province')
                                price=session_cart.quote(scope,self.orders.delivery_fee(scope.store,province) if province else None)
                            except ValueError:pass  # A partial package needs quantity clarification.
                        if pair_lines:
                            # «اي» took both quoted pieces: a colour missing from the first model alone no longer matters.
                            state['conditions'] = [c for c in state['conditions'] if c.get('kind') not in {'palette', 'choice'}]
                        elif (text_turn and checkout.is_confirmation(text_now) and complete_choice(state)
                              and (accepts_purchase_prompt(state, last_reply) or recapped_line(state, last_reply))):
                            # «أثبتلج الكوت الأسود هسه؟» «تمام»: the colour we did not have is settled by this very cart.
                            state['conditions'] = [c for c in state['conditions'] if c.get('kind') not in {'palette', 'choice'}]
                        # «أثبتلك كوت نيلي هسه؟» «تمام ثبت»: the answer is for the piece we named, not the last photo.
                        named_yes = bool(text_turn and checkout.is_confirmation(text_now) and accepts_purchase_prompt(state, last_reply))
                        keep_draft = separate_product and not commands and not purchase_declined(text_now) and not named_yes
                        withdrawn = False if keep_draft or addon_reply == 'keep' or mismatch_soft_pivot or rejected_secondary_offer or just_browsing else apply_intent(
                            state,plan,event_id,evidence,price,last_reply,
                            confirmed_color_correction=confirmed_color_correction)
                        if rejected_secondary_offer and state['cart']:
                            state['focus_product_id'] = state['cart'][0]['product_id']
                        if scope_closed_now:
                            state['upsell_closed'] = True
                        if newly_rejected_colors:
                            state['rejected_colors'] = sorted(set(state.get('rejected_colors') or ()) | set(newly_rejected_colors))
                        if newly_rejected_cats:
                            state['rejected_categories'] = sorted(set(state.get('rejected_categories') or ()) | set(newly_rejected_cats))
                        if stated_photo_age_months is not None and focus:
                            state['stated_child_age_months'] = dict(product_id=focus, age_months=stated_photo_age_months,
                                                                    **({'settled': True} if age_settled else {}))
                        fit_checkout = bool(discussed_size and commands and not business_feedback and not withdrawn)
                        if fit_checkout:
                            state['purchase_event'] = event_id
                        if addon_values and commands:
                            state['purchase_event'] = event_id
                        if album_ids:
                            state['conditions'] = [c for c in state['conditions'] if c['kind'] != 'photo_selection']
                            if album_purchase and not withdrawn:
                                state['purchase_event'] = event_id
                        if state['cart'] and not keep_draft:
                            try:
                                province=state['contact'].get('province') or state.get('quote_province')
                                price=session_cart.quote(scope,self.orders.delivery_fee(scope.store,province) if province else None)
                                settle(state,price,recent_replies,evidence['payload'].get('text',''),event_id)
                            except ValueError:pass
                        if album_offer:
                            state['conditions'] = [c for c in state['conditions'] if c['kind'] != 'photo_quote']
                            state['conditions'].append(dict(kind='photo_quote', status='pending', **album_offer))
                        expected_offer = next((c for c in state['conditions'] if c['kind'] == 'photo_quote'), None)
                        if expected_offer and price and price.get('total') is not None:
                            matches_offer = (expected_offer['total'] in (None, price['total'])
                                             and (not expected_offer['free'] or price['delivery_fee'] == 0))
                            accepts_quote = (checkout.is_confirmation(text_now)
                                             and last_reply.get('question_field') == 'price.accept'
                                             and last_reply.get('quote_key') == offer_signature(price))
                            if matches_offer or accepts_quote:
                                state['conditions'].remove(expected_offer)
                        if business_feedback and state['cart']:
                            state['conditions']=[c for c in state['conditions'] if c.get('kind')!='choice']+[dict(kind='choice',status='pending',event_id=event_id,**business_feedback)]
                        elif plan.get('changes'):
                            changed_fields={f for c in plan['changes'] for f in c.get('values',{})}
                            if changed_fields & {'age_months','weight_kg'}:changed_fields.add('size')
                            state['conditions']=[c for c in state['conditions'] if c.get('kind')!='choice' or c.get('field') not in changed_fields]
                        if reference.get('status')=='known':
                            same_verified_focus = (state.get('focus_source') == 'image'
                                                   and state.get('focus_product_id') == reference['product_id'])
                            aged = state.get('stated_child_age_months')
                            if reference['source'] == 'presentation' and aged and not state['cart'] and not state.get('order_id'):
                                # Chosen from models shown for the same child.
                                state['stated_child_age_months'] = dict(aged, product_id=reference['product_id'])
                            state['focus_product_id'] = reference['product_id']
                            if not same_verified_focus:
                                state['focus_source'] = reference['source']
                        kinds = [] if media or state.get('order_id') or keep_draft else catalog_profile.query_types(text_now)
                        in_focus = catalog.products.get(state.get('focus_product_id'))
                        if kinds and in_focus and not is_garment(in_focus, kinds):
                            # «نعم تراك بناتي» while an advertised jacket is in focus: follow the model just put in the cart.
                            picked = {line['product_id'] for line in state['cart']}
                            chosen = {(c.get('values') or {}).get('product_id') for c in plan.get('changes') or []} & picked
                            if len(picked) == len(chosen) == 1 and is_garment(catalog.products.get(min(chosen)) or {}, kinds):
                                state.update(focus_product_id=min(chosen), focus_source='presentation')
                        if pending_id and (reference['status'] in {'known', 'multiple'} or len(pair) == 2 or album_ids):
                            state['resolved_photo_event'] = pending_id
                        if size_label_for:
                            state['stated_clothing_size'] = dict(product_id=size_label_for, label=label)
                        if allocation and uses_weight:
                            preferences = {item['color']: item['size'] for item in allocation
                                           if item.get('size') and item['size'] not in documented_labels}
                            if preferences:
                                state['stated_clothing_size'] = dict(product_id=focus, by_color=preferences)
                        if not withdrawn and not media and not captured.get('fields'):
                            from .intent import check_palette
                            check_palette(state, catalog.products.get(focus), text_now, event_id)
                        if not state.get('order_id') and re.search(
                                r'(?<!\w)(?:بس|خلي|خليني)\s+ا(?:ش|س)وف\s+(?:اختي|امي|زوجي|بنتي|صديقتي)|'
                                r'(?<!\w)(?:انتظري|انتظريني|تمهلي|تريثي|لا\s+تثبتي)(?!\w)', text_now):
                            state.update(purchase_event=None)
                            state.pop('checkout_prompt', None)
                            withdrawn = True
                        return dict(plan=plan,invalid_fields=invalid_fields,business_feedback=business_feedback,
                                    quote=None if keep_draft else price,recovered=recovered,withdrawn=withdrawn,
                                    separate_photo_product=keep_draft,contact_turn=contact_turn,
                                    fit_checkout=fit_checkout, just_browsing=just_browsing,
                                    photo_choice=photo_choice, alternatives_requested=alternatives_requested,
                                    consultant_guidance=used_backup)
                    saved=self.store.apply(scope,key,snap['version'],dict(event_id=event_id),apply_proposal)['result']
                    break
                except BusinessChoice as exc:
                    business_feedback=exc.feedback
                    repaired=clean_plan(raw)
                    for change in repaired.get('changes',[]):
                        if change['values'].get('product_id') in (None,exc.feedback['product_id']):
                            field=exc.feedback['field']
                            change['values'].pop(field,None)
                            if field=='size':
                                change['values'].pop('age_months',None);change['values'].pop('weight_kg',None)
                    raw=repaired
                    if attempt==44:raise
                except ValueError as exc:
                    if isinstance(exc,ServiceRequired):raise
                    if str(exc) in {'state_version_changed','human_control_active','turn_superseded'}:
                        raise
                    repair=getattr(type(self.decide),'repair',None)
                    if recovered:
                        if used_backup:
                            # Live Bug #1 (rev#18837): If customer already supplied complete contact info
                            # (phone+address) for a clear focused item with known age/size, never drop the sale
                            # on a malformed backup change — fall back to a clean grounded plan!
                            if ({'phone', 'address'} <= set(captured.get('fields') or ())
                                    and focus and same_product and not state.get('order_id')
                                    and (explicit_age_months is not None or explicit_size or weight or state['cart'])):
                                raw = dict(intent='buy', changes=[], contact={}, answer={})
                                used_backup = None
                                continue
                            raise BackupFailed('backup_plan_invalid') from exc
                        raise DecisionRejected('decision_tools_invalid_after_repair') from None
                    if repair is None and not self.backup:
                        raise
                    if attempt or repair is None:
                        raw,used_backup=self.recover_decision(scope,event_id,snap['version'],context,
                            DecisionRejected('decision_tools_invalid_after_repair'),raw,str(exc))
                        recovered=True
                        continue
                    # No SQL transaction is held across a model call.
                    current=self.store.snapshot(scope)
                    if current['version']!=snap['version']:
                        raise Conflict('state_version_changed') from None
                    try:raw=self.decision_call(scope,event_id,context,raw,str(exc))
                    except (DecisionRejected, DecisionUnavailable) as failure:
                        raw,used_backup=self.recover_decision(scope,event_id,snap['version'],context,failure,raw,str(exc))
                        recovered=True
            version = saved['state_version']
        try:ready = cart.readiness(scope, keep_booked=True)
        except BusinessChoice as exc:
            ready=dict(ready=False,missing_fields=[f'product.{exc.feedback["product_id"]}.{exc.feedback["field"]}'],conditions=[],version=version)
            saved['business_feedback']=exc.feedback
        photo_request = photo_request or saved.get('alternatives_requested') or bool(plan.get('answer', {}).get('catalog_photos'))
        # Only specific requested facts block booking; an optional empty description is not a gap.
        requested=set(requested_fields(checkout_text))
        state=self.store.snapshot(scope)['data']
        focus=state.get('focus_product_id') or (state['cart'][0]['product_id'] if len(state['cart'])==1 else None)
        staff_stock_conflict = bool(evidence['payload'].get('staff_sold_out_product') and
            (evidence['payload']['staff_sold_out_product'] == focus or
             any(line['product_id'] == evidence['payload']['staff_sold_out_product'] for line in state['cart'])))
        unavailable_cart = any(product_albums.stock_state(catalog.get(line['product_id'])) == 'out'
                               for line in state['cart'])
        missing_fact = any(fact['product_id'] in (focus, '@store') and fact['field'] in requested
                           and resolve_fact(catalog,fact['product_id'],fact['field'],policy) is None
                           for fact in plan.get('answer',{}).get('facts',[]))
        for field in requested:
            pid='@store' if field in POLICY_FIELDS else focus
            if pid and resolve_fact(catalog,pid,field,policy) is None:missing_fact=True
        new_contact = event_id in state.get('contact_events', {}).values()
        direct_purchase = purchase_selected(evidence['payload'].get('text', ''))
        hold_color = only_color_missing(ready) and (new_contact or direct_purchase)
        tracked_cart = any(catalog.get(line['product_id']).get('variant_stock') for line in state['cart'])
        if tracked_cart and not state.get('order_id') and not saved.get('separate_photo_product'):
            complete = [line for line in state['cart'] if not any(
                field.startswith(f"cart.{line['line_id']}.") for field in ready['missing_fields'])]
            try:
                variant_inventory.reservation_changes(self.store.db, None, scope.store, complete, catalog.products.values())
            except variant_inventory.StockError as error:
                ready['ready'] = False
                saved['variant_stock_feedback'] = error.feedback()
        waiting_for_color = False
        if hold_color:
            # The customer may still be answering the bot's explicit color choice.
            latest_choice = self.store.db.execute("""SELECT payload FROM sales_v2_outbox
                WHERE scope=? AND status='accepted' AND json_extract(payload,'$.question_field') IS NOT NULL
                ORDER BY id DESC LIMIT 8""", (scope.key,)).fetchall()
            line_keys = {field.rsplit('.', 1)[0] for field in ready['missing_fields']}
            waiting_for_color = any(
                payload.get('question_field', '').rsplit('.', 1)[0] in line_keys
                and payload.get('question_field', '').endswith('.color')
                for payload in (json.loads(row[0]) for row in latest_choice))
            hold_color = not waiting_for_color and not tracked_cart and not saved.get('fit_checkout', False)
        booking_outcome = None
        confirmed_total = not stated_totals or stated_totals == {(saved.get('quote') or {}).get('total')}
        if ((ready['ready'] or hold_color) and not image_only and not photo_request
                and confirmed_total
                and not saved.get('separate_photo_product')
                and not (saved.get('photo_choice') or {}).get('availability_question')
                and not missing_fact and not staff_stock_conflict and not unavailable_cart and not state.get('order_id')):
            two_children = missing_second_child(self.store.db, scope, state, catalog)
            if two_children and two_children.get('staff'):
                raise ServiceRequired('two_children_order_incomplete')
            try:
                if two_children:
                    raise SecondChildMissing
                booking = self.orders.commit(scope, f'{key}:booking', version, allow_color_hold=hold_color)
            except SecondChildMissing:
                ready['ready'] = False
                saved['two_children_missing'] = two_children
            except variant_inventory.StockError as error:
                ready['ready'] = False
                saved['variant_stock_feedback'] = error.feedback()
            else:
                booking_outcome = dict(action='booked', **booking['result'])
                version = booking['result']['state_version']
        outcome = booking_outcome or dict(action='continue', readiness=ready, answer_plan=plan.get('answer', {}),
                           invalid_fields=saved.get('invalid_fields',[]),business_feedback=saved.get('business_feedback'),
                           quote=saved.get('quote'),recovered=saved.get('recovered',False),
                           withdrawn=saved.get('withdrawn',False),contact_turn=saved.get('contact_turn',False),
                           separate_photo_product=saved.get('separate_photo_product',False),
                           photo_choice=saved.get('photo_choice'), alternatives_requested=saved.get('alternatives_requested'),
                           consultant_guidance=saved.get('consultant_guidance'),
                           staff_stock_conflict=staff_stock_conflict, waiting_for_color=waiting_for_color,
                           variant_stock_feedback=saved.get('variant_stock_feedback'),
                           two_children_missing=saved.get('two_children_missing'),
                           mismatch_soft_pivot=mismatch_soft_pivot,
                           just_browsing=saved.get('just_browsing', False),
                           state_version=version)
        outcome['state_version'] = version + 1
        self.store.apply(scope, key + ':done', version, dict(event_id=event_id), lambda state: dict(outcome=outcome))
        return outcome

    apply_intent=staticmethod(apply_intent)
    validate_plan = staticmethod(validate_plan)
