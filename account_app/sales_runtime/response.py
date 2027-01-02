"""Ground the writer in the committed state and authoritative product facts."""
import json
import os
import re

import sqlite3
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from .. import child_fit
from .. import catalog_profile, checkout, child_size_index, customer_copy, owner_sales, pricing, product_albums, product_links, product_variants, reply_layout, sales_answers, sales_intelligence, sales_playbook, sales_strategy, sales_voice, variant_inventory
from ..sales_recovery import real_photo_request
from . import consistency, hybrid_playbook, reply_style, understanding
from .checkout_net import ASKS_IF_GIFT, add_on_cost, fur_is_recorded, honest_booking, honest_change, one_of_two_sizes, pictured_instead, swap_answer, swap_question
from .backup import BackupFailed, consult
from .cart import CartService
from .store import Conflict, digest
from .contracts import DecisionRejected, DecisionUnavailable, FACT_FIELDS, message_context
from .copy_guard import (
    ROOMY_FIT, enforce_single_question, has_verified_low_stock, is_repetitive_reply,
    mirror_short_customer_bubbles, moderate_pet_names_and_emojis, strip_fake_scarcity,
    validate_copy, validate_fulfillment, validate_material, validate_no_bare_oos, validate_order_claims, without_refusal_fee,
)
from . import objections
from .known_facts import (
    extract_answer_first_topics, is_kurdish, kurdish_instruction,
    missing_answer_topics, reasked_known_fact, update_known_facts,
)
from .second_item import (
    agreed_pair_fields, offered_addition_fields, build_second_item_offer_parts, cart_with_shown_piece, is_garment, build_two_children_parts, coloured_ages,
    declined_second_item, no_child_for_it, pieces_label, real_two_piece_offer, second_item_already_offered, two_children_check_part, wants_other_colour, pair_sold_out_part,
    without_unfillable_bundles,
)
from .settings import get_store_setting, store_flag_enabled
from .orders import only_color_missing, verified_order
from .facts import resolve as resolve_fact,requested_fields,POLICY_FIELDS,alternatives,choice_alternatives,only_same_day_question,quoted_offer_quantity,weight_limit_question
from .intent import constraint, direct_clothing_size, direct_color, prepurchase_exchange_question, prepurchase_return_question, purchase_selected, will_return
from .negotiation import destination, offer_signature, price_disclosure, pushback, quantity_pushback, request as price_request
from .recovery import catalog_photo_request, clothing_size_label, skirt_length_request, split_color_photo_request, weight_fit
from .wording import checkout_question, fact_recovery_parts, format_delivery_time, mentions_free_size, natural_weight_wording, next_options, quote_amounts, render_amounts, validate_next_step


def refused_order_complaint(messages):
    """The size complaint answering our «بلغونا رفضتوا الطلب» follow-up."""
    said = []
    for message in reversed(messages):
        if message.get('actor') != 'customer':
            break
        said.append(str(message.get('text') or ''))
    else:
        return False
    text = checkout.normalized('\n'.join(reversed(said))).replace('چ', 'ج')
    asked = 'رفضتوا الطلب' in checkout.normalized(message.get('text') or '')
    # «القياس» alone names the reason; it does not ask which sizes we have.
    if asked and re.fullmatch(r'\s*(?:و?عليكم\s+السلام\s+)?(?:(?:ب?سبب|من)\s+)?(?:ال)?(?:قياس|مقاس|حجم|قماش|نوعي[هة]|خام[هة])(?:ه|ها)?[\s.،]*', text):
        return True
    return bool(asked
                and re.search(r'(?<!\w)(?:ال)?(?:كبير|جبير|صغير|زغير)(?:[هة]|ا)?(?!\w)', text)
                and not re.search(r'[؟?]|(?<!\w)(?:اريد|رايد[هة]?|ممكن|شكد|شنو|شوكت|احجز\w*|ثبت\w*|ابدل\w*|دز\w*|عندكم|عدكم)(?!\w)', text))


def refused_for_mourning(messages):
    """«والله صارت عدنه فاتحه» answering our «بلغونا رفضتوا الطلب»: condolences, never more models."""
    said = []
    for message in reversed(messages):
        if message.get('actor') != 'customer':
            text = checkout.normalized(' '.join(reversed(said)))
            return 'رفضتوا الطلب' in checkout.normalized(message.get('text') or '') and bool(re.search(
                r'(?<!\w)(?:صار\w*|عد?ن\w*|عند\w*)\s+(?:\w+\s+)?(?:ال)?فاتح[هة](?!\w)|(?<!\w)(?:وفا[هة]|توف[يىه]\w*|المرحوم\w*)(?!\w)', text)
                and not re.search(r'[؟?]|(?<!\w)(?:اريد|رايد[هة]?|شكد|احجز\w*|ثبت\w*)(?!\w)', text))
        said.append(str(message.get('text') or ''))
    return False


def question_before_photo(messages):
    """Recover the question a new photo answers, stopping at a real prior answer."""
    for message in reversed(messages[:-1][-8:]):
        previous = message.get('text', '')
        if message['actor'] != 'customer':
            if re.search(r'صور[ةه]|سكرين|اسم\s+(?:الموديل|القطع[ةه])', checkout.normalized(previous)):
                continue
            break
        if message.get('media_kind') in {'image', 'video'}:
            break
        if not previous.strip() or checkout.is_confirmation(previous):
            continue
        return previous if requested_fields(previous) or 'availability' in sales_answers.topics(previous) else ''
    return ''


def photo_stock(product, lines, text):
    """Filter the photo view only. Keep the full catalog for validation and future corrections."""
    if not product or not product.get('variant_stock'):
        return product
    _, size = variant_inventory.target(text)
    age = product_variants.child_age(text) if product.get('size_system') == 'age' else None
    key = variant_inventory.size_key(product, size, round(age * 12) if age is not None else None) if size or age is not None else ''
    if not key:
        selected = {variant_inventory.size_key(product, line.get('size'), line.get('age_months'))
                    for line in lines if line['product_id'] == product['product_id']}
        if len(selected) == 1:
            key = selected.pop()
    if not key:
        return product
    rows = variant_inventory.choices(product, size=key)
    # An empty list would turn detailed inventory into legacy (all colours) mode.
    return dict(product, variant_stock=rows) if rows else None


_SHOW = r'(?:ا?دز(?:لي|يلي)|ارسل(?:ي|لي|يلي)|اشوف(?:هم|هن|ها|ه)?|شوفيني|وريني|راويني|صورهم|صورهن)'
SHOW_ME = re.compile(r'(?:(?:اي|نعم|انت|انتي|زين|طيب|بس|هم|ممكن|اريد|خل|خلي|خليني)\s+)*' + _SHOW
                     + r'(?:\s+(?:(?:خل|خلي|اريد)\s+)?(?:هم|هن|' + _SHOW + r'))*')

# «اكدر اشوف القطع» / «صور مالتهن بلا زحمه» / «اريد اشوف كلشي اول»: any of our pictures, no model named.
SEE_ANY = re.compile(
    r'(?:(?:اكدر|اگدر|اقدر|ممكن|اريد|عيني|حبيبتي|بس|خل|خلي|اي|زين|طيب)\s+)*'
    r'(?:' + _SHOW + r'|(?=(?:ال)?صور(?:\s|$)))(?:\s*(?:ال)?(?:قطع|صور|موديلات|موديلاتكم|كلشي|كلهن|متوفر))?'
    r'(?:\s+(?:مالتهن|مالتكم|اول|كلهن|عدكم|عندكم|رجاء|لو\s+سمحت(?:ي)?|بلا\s+زحم[هة]|بدون\s+زحم[هة]))*')


# «ممكن دزيه صوره» / «ممكن صورة التراك»: a picture request and nothing else.
NAMED_PHOTO = re.compile(r'(?=.*(?:صور|اشوف(?:ه|ها)(?!\w)|وين(?:ه|ها)(?!\w)))(?:(?:ممكن|وين(?:ه|ها)|اريد|بس|اي|نعم|زين|عيني|حبيبتي|دزي?(?:ه|ها|لي|يلي)?|ارسلي?(?:ه|ها|لي)?|(?:دز|ارسل)ول(?:ي|نا)|اشوف(?:ه|ها)?'
                         r'|(?:ال)?صور(?:[هة]|ته|تها)?|(?:ال)?(?:تراك|قمصل[هة]|فستان|طقم|جاكيت|بدل[هة]|موديل))(?:\s+|$))+')


SEND_IT = re.compile(r'(?:(?:ابعث|دز|ارسل)(?:ي|لي|يلي)?|(?:دزي|دزلي|دزيلي|ابعثي|ارسلي)\s+صورت[هة])')
YES_PLEASE = re.compile(r'(?:اي|نعم|تمام|اوكي?|يا ?ريت|اكيد|ممكن)(?: (?:و ?الله|ولله|يا ?ريت|عيني|عيوني|حبيبتي|عفي[هة]|فدو[هة]|اكيد|رجاء|بلا زحم[هة]))*')
# «بس هذني موديلات عدكم؟»: asks whether anything beyond the shown pictures exists.
ONLY_THESE = re.compile(r'(?<!\w)بس\s+(?:هذني|هذنه|ذني|هذول|هاي|هذي|هذن)(?!\w).{0,12}(?:موديل|مديل|مودل|مدل|عدكم|عندكم|موجود|متوفر)')
ALBUM_TOTAL = re.compile(r'مجموع|حساب(?:هم|هن)|(?:شكد|اشكد|كم|بيش)\s+(?:يصيرن|يصيرون|يطلعن|كلهن|كلهم)|(?:يصيرن|يصيرون|كلهن|كلهم)\s+(?:ال)?(?:حساب|شكد|بيش|بكم)')
STATED_TOTAL = re.compile(r'(?:يعني |اي |زين )?(?:(?:المجموع|الحساب|كله|كلها) )?(?:هو )?(?:يعني |يصير |تصير |صير |يطلع |تطلع |المجموع |الحساب )'
                          r'(?:عليه |علي |كله |كلها |المجموع |الحساب )?(?:(?:مع|ويا|ويه) (?:ال)?توصيل )?(?:ب ?)?(\d{2,3})(?: ?الف)?'
                          r'(?: (?:مع|ويا|ويه) (?:ال)?توصيل)?'
                          r'|(?:يعني |اذا )(?:هي |هو |القطعه )?(?:و|مع |ويا |ويه |وي )(?:ال)?توصيل (?:ب ?)?(\d{2,3})(?: ?الف)?'
                          r'(?: (?:اريد\w*|اخذ\w*)(?: وحد[هة]| قطع[هة])?)?')


_FOLLOW_UP_PROMISE_RE = re.compile(
    r'(?<!\w)(?:حولت|حولنا|بلغت|بلغنا|رفعت)\s.{0,30}(?:متابع[هة]|ادار[هة]|القسم|لقسم|المختص|المندوب|التوصيل)'
    r'|(?<!\w)و?راح\s+(?:نرجع\s+)?(?:نرتب|نتابع|نبلغ|نحجي|نتواصل|نتصل)\w*\s.{0,20}(?:مندوب|شرك[هة]|ادار[هة]|القسم|متابع[هة])'
    r'|(?<!\w)تحت\s+متابع[هة]\s+(?:ال)?ادار[هة]|(?<!\w)ملاحظت(?:ج|ك)\s+وصلت\s+للموظفين')
# «سجلت ملاحظتج», «سجلت يمي يجيبلج ياها», «التبديل راح يوصلج»: a refused piece only staff can send again.
_RESEND_PROMISE_RE = re.compile(
    r'(?<!\w)سجلت\s+(?:ملاحظت(?:ج|ك)|يمي|عندي)(?!\w)|(?<!\w)طلب\s+(?:ال)?تبديل(?!\w)|(?<!\w)(?:ال)?تبديل\s.{0,30}(?<!\w)(?:ي|ت)وصل(?:ج|ك)(?!\w)')
_CANCEL_PROMISE_RE = re.compile(r'(?<!\w)(?:(?:دا?|راح|هس[هة])\s+)?(?:[ان]لغي|(?:ال|ل)غيت|لغينا|الغينا)(?:لج|لك|ه)?\s+(?:ال)?(?:طلب|حجز)\w*(?![^.؟?\n]*[؟?])')
_ORDER_TOTAL_RE = re.compile(
    r'(?<!\w)(?:(?:شكد|اشكد|كم|بيش|بكم|شنو|ايش\s*قد|اعرف|اجمالي|مجموع)\s+)+(?:هو\s+|يصير\s+|صار\s+)?'
    r'(?:(?:ال)?(?:اجمالي|سعر|حساب|مجموع|مبلغ)\s+)*(?:ال)?(?:طلب|حجز|طلبيت?)(?:ي|نا|يتي|ي[هة])?(?!\w)')
# The bot cannot call a customer or the courier company: these acts never happened.
_INVENTED_CONTACT_RE = re.compile(
    r'(?<!\w)رفع(?:ت|نا)\w*\s.{0,25}(?:اشعار|استعجال|بلاغ)|(?<!\w)(?:دقايق|دقائق)(?!\w).{0,25}(?:(?:ا|ن)رجعل|(?:ا|ن)تواصل|(?:ا|ن)تصل)'
    r'|(?<!\w)(?:د|دا|راح\s+)?\s*(?:ا|ن)(?:ستعجل|تواصل|تصل)\s.{0,30}(?:شحن|توصيل|شرك[هة])|(?<!\w)(?:ن|ا)تصل\s+بي(?:ج|ك)(?!\w)'
    r'|(?<!\w)(?:ال)?مندوب\s+راح\s+يعاود'
    # «هسة خابرت مسؤول الشحن مباشرة وبنفسي دا اشوف شحنتج».
    r'|(?<!\w)(?:و|ف)?(?:خابر|كلم|راجع|اتصل|تواصل)(?:ت|نا)\s.{0,20}(?:مسؤول|شحن|توصيل|مندوب|شرك[هة]|قسم)'
    r'|(?<!\w)(?:دا?|راح)\s*(?:ا|ن)شوف\s+(?:وين\s+)?(?:شحنت|طلب)(?:ج|ك)'
    r'|(?<!\w)(?:دا?|راح)\s*(?:ا|ن)شوف\s+(?:مسار|وضع|حال[هة])\s+(?:ال)?(?:شحن|طلب)'
    # «هسه دا أضغط مباشرة على إدارة التوصيل حتى يحرك المندوب طلبج اليوم».
    r'|(?<!\w)(?:دا?|راح)?\s*(?:ا|ن)(?:ضغط|لح)\s.{0,20}(?:ادار[هة]|توصيل|شحن|مندوب|شرك[هة])')


_BOOKING_NOW_RE = re.compile(r'(?<!\w)هس[هةا]\s+(?:راح\s+)?(?:ا|ن)ثبت\w*\s+(?:ال)?(?:طلب|حجز)\w*(?![^.؟?\n]*[؟?])')
_MODELS_NOW_RE = re.compile(r'(?:هس[هةا]|الحين|الان)\s+(?:اشوف|ادز|ارسل|جهز|اجهز|ادور)\w*.{0,20}(?:موديلات|بدائل|خيارات)'
                            r'|(?<!\w)جهزت(?:لك|لج)\s+(?:ال)?(?:موديلات|بدائل|خيارات|صور)')


def age_is_sold(product, years, cmap=None):
    """The booking rule: «من 8 إلى 13» takes age 12 even when only the neighbouring sizes are counted."""
    months = round(years * 12)
    if child_size_index.available_for_age(product, months, cm_map=cmap):
        return True
    bounds = child_size_index.product_age_range(product, cm_map=cmap or child_size_index.DEFAULT_CHILD_CM_AGE_MAP)
    return bool(product.get('variant_stock') and bounds and bounds[0] <= months <= bounds[1]
                and str(product.get('sizes') or '').startswith('من ')
                and not product_variants.order_choice_error(product, 'size', product_variants.age_text(years)))


def honest_follow_up(parts, context):
    """«رفعت إشعار لشركة الشحن، دقايق ونتصل بيج»: say what really happens, staff get the note."""
    if context.get('mode') != 'continue':
        return parts
    end, result, told = 'ك' if context.get('customer_gender') == 'male' else 'ج', [], False
    for part in parts:
        if not isinstance(part, dict) or part.get('type') != 'text' or not isinstance(part.get('text'), str):
            result.append(part)
            continue
        kept = []
        for sentence in re.findall(r'[^.!؟?\n]+[.!؟?\n]*', part['text']) or [part['text']]:
            if not _INVENTED_CONTACT_RE.search(checkout.normalized(sentence)):
                kept.append(sentence.strip())
            elif not told:
                told = True
                kept.append(f'ملاحظت{end} وصلت للموظفين حتى يتابعون طلب{end} ويا شركة التوصيل 🌷')
        if kept:
            result.append(dict(part, text=' '.join(kept)) if told else part)
    return result


def deny_unsold_age(parts, context, catalog, cmap=None):
    """The draft says this model exists for an age outside its sizes: state the real sizes instead."""
    state = context.get('state') or {}
    pid = state.get('focus_product_id')
    product = catalog.products.get(pid) if pid and catalog else None
    if (not product or context.get('mode') != 'continue' or context.get('attached_alternative_products')
            or product.get('selection_mode', 'age') != 'age' or not product_variants.size_data(product.get('sizes'))['years']
            or any(line['product_id'] != pid for line in state.get('cart') or ())
            or any(not isinstance(p, dict) or p.get('type') != 'text' or not isinstance(p.get('text'), str) for p in parts)):
        return parts
    bounds = child_size_index.product_age_range(product, cm_map=cmap or child_size_index.DEFAULT_CHILD_CM_AGE_MAP)
    if not bounds:
        return parts
    own = set(checkout.normalized(product['product_name']).split())
    others = {word for other in catalog.products.values() if other['product_id'] != pid
              for word in checkout.normalized(other['product_name']).split() if len(word) > 2} - own
    for index, part in enumerate(parts):
        for sentence in re.findall(r'[^.!؟?\n]+[.!؟?]*', part['text']):
            clean = checkout.normalized(sentence)
            words = {re.sub(r'^(?:وال|بال|لل|ال)(?=.{2})', '', word) for word in re.findall(r'\w+', clean)}
            ages = product_variants.child_ages(sentence)
            if (len(ages) != 1 or re.search(r'[؟?]', sentence) or words & others
                    or not re.search(r'(?<!\w)(?:متوفر|موجود)[هة]?(?!\w)', clean)
                    or re.search(r'(?<!\w)(?:ما|مو|غير|ماكو|لو|اذا|بس|ثاني\w*|بديل\w*|بدائل|موديلات|الي|لحد)(?!\w)', clean)
                    or bounds[0] <= round(ages[0] * 12) <= bounds[1] or age_is_sold(product, ages[0], cmap)):
                continue
            prices = [p for p in parts[:index] + parts[index + 1:]
                      if re.search(r'\d\s*(?:الف|الاف)', checkout.normalized(p['text']))
                      and not product_variants.child_ages(p['text'])]
            sizes = str(product['sizes'])
            return [dict(type='text', text=f'للأسف هالموديل ما متوفر لعمر {product_variants.age_text(ages[0])}، '
                                           f'قياساته {sizes}.')] + prices
    return parts


class Responses:
    def __init__(self, store, catalog_loader, writer,policy_loader=None, *, backup=None, product_photos=None,
                 history_loader=None, allow_write=None, reviewer=None, customer_photo=None):
        self.reviewer, self.customer_photo = reviewer, customer_photo
        self.store, self.catalog_loader, self.writer = store, catalog_loader, writer
        self.policy_loader=policy_loader or (lambda sid:{})
        self.backup = backup
        self.product_photos = product_photos
        self.history_loader = history_loader
        self.allow_write = allow_write

    def asked_size_is_missing(self, scope, product, text):
        ages = product_variants.child_ages(text)
        if not ages and product.get('selection_mode', 'age') == 'age':
            numbers = re.findall(r'(?:قياس|مقاس|سايز|رقم)\s*(\d{1,2})(?!\d)', checkout.normalized(text).translate(checkout.DIGITS))
            ages = [int(n) for n in numbers if 1 <= int(n) <= 16]
        if len(ages) != 1 or not product.get('sizes') or product.get('selection_mode', 'age') != 'age':
            return False
        return not age_is_sold(product, ages[0], child_size_index.load_cm_age_map(self.store.db, scope.store))

    def booked_total_part(self, scope, state, event):
        """«بس الطلب الي ب 25 ثبتي» after booking names the saved order; answer with it, not with a piece price."""
        text = checkout.normalized(event.get('text') or '')
        if event.get('media_kind', 'text') != 'text' or not re.search(r'ثبت|طلب|حجز|توصيل', text) or re.search(
                r'[؟?]|(?<!\w)(?:شكد|بيش|كم|غير|بدل|الغ|لغي|ضيف|زيد|قطع[هة]\s+ثاني)', text):
            return None
        order = verified_order(self.store.db, scope, state['order_id'])
        row = order and self.store.db.execute('SELECT total_amount,order_items FROM orders WHERE id=? AND store_id=?',
                                              (state['order_id'], scope.store)).fetchone()
        if not row or type(row[0]) is not int:
            return None
        named = {int(n) for n in re.findall(r'(?<!\d)(\d{2,3})(?!\d)', text.translate(checkout.DIGITS))}
        if row[0] % 1000 or named != {row[0] // 1000}:
            return None
        pieces = '، '.join(
            ' '.join(str(bit) for bit in (item.get('product_name') or 'القطعة', item.get('color') or '',
                                          f"قياس {item['size']}" if item.get('size') else '',
                                          f"عدد {item['quantity']}" if (item.get('quantity') or 1) > 1 else '') if bit)
            for item in json.loads(row[1]))
        male = self._customer_gender(scope, event.get('text') or '') == 'male'
        return dict(type='text', text=f"{'طلبك مثبت أخي' if male else 'طلبج مثبت عيوني'}: {pieces}، "
                                      f"المجموع {row[0] // 1000} ألف مع التوصيل 🌷")

    def _customer_gender(self, scope, current, messages=()):
        """Resolve addressing gender from explicit state, messages, or profile name (never persists)."""
        name, explicit = '', ''
        try:
            row = self.store.db.execute(
                'SELECT name, gender FROM customers WHERE sender_id=?', (scope.sender,)
            ).fetchone()
            if row:
                name = row[0] or ''
                explicit = row[1] or ''
        except Exception:
            pass
        # The whole conversation counts, not only the messages this caller happened to load.
        said = [m.get('text') for m in messages if m.get('actor') == 'customer']
        said += reversed(consistency.customer_texts(self.store.db, scope.key))
        history = [dict(role='user', text=text) for text in said if text]
        return (owner_sales.address_gender(name, explicit, text=current, history=history, store_id=scope.store)
                or consistency.thanks_hint([current, *reversed(said)])
                or consistency.established_address(self.store.db, scope.key))

    @staticmethod
    def _held_piece_question(catalog, state, gender):
        """Nothing else exists: «تحبين أشوفلج شي ثاني» then «نعم» asked for the address. Ask about the held piece."""
        lines = state.get('cart') or []
        if state.get('order_id') or not lines:
            return ''
        names = {customer_copy.fact((catalog.products.get(line['product_id']) or {}).get('product_name') or '') for line in lines}
        end = 'ك' if gender == 'male' else 'ج'
        if len(lines) == 1 and '' not in names:
            return f'نكمّلل{end} حجز {names.pop()} وحدها؟'
        return f'نكمّلل{end} حجز القطع اللي اختر{"ت" if gender == "male" else "تي"}ها؟'

    def _known_ages(self, scope):
        state = self.store.snapshot(scope)['data']
        if state.get('order_id') and state.get('purchase_event'):
            # The booked child is served: an age named since then is the one being shopped for now.
            for row in self.store.db.execute(
                    """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
                       AND id>? ORDER BY id DESC LIMIT 12""", (scope.key, state['purchase_event'])):
                if ages := product_variants.child_ages(json.loads(row[0]).get('text') or ''):
                    return list(dict.fromkeys(round(float(age) * 12) for age in ages))
        return consistency.known_ages(state.get('known_facts'),
                                      consistency.customer_texts(self.store.db, scope.key, 12))

    def _size_is_told(self, scope, state, pid):
        """The cart holds a size for this model, or the customer already wrote a weight."""
        return any(line.get('product_id') == pid and (line.get('size') or line.get('weight_kg'))
                   for line in state.get('cart') or []) or any(
            (product_variants.weight_answer(text) or {}).get('value')
            for text in consistency.customer_texts(self.store.db, scope.key, 12))

    @staticmethod
    def _generic_name(catalog, pid):
        """A model called just «قمصلة»: that word in our reply may mean any jacket."""
        name = checkout.normalized(catalog.products[pid].get('product_name') or '').strip()
        return ' ' not in name and any(
            other != pid and p.get('status', 'active') == 'active'
            and name in checkout.normalized(p.get('product_name') or '').split()
            for other, p in catalog.products.items())

    def _just_named_model(self, catalog, focus, current, messages, accepted):
        """The one other model our last reply named, when the customer asks for its picture."""
        # «ممكن اشوفه» then «وكم قطعة وشنو قماشه» on the next line is still about the model we named.
        whole = checkout.normalized(current).strip()
        first, _, more = whole.partition('\n')
        words = next((w for w in (re.sub(r'[\s،,.؟?!]+', ' ', text).strip() for text in (
            whole, first if requested_fields(more) and not catalog_profile.query_types(more) else ''))
            if NAMED_PHOTO.fullmatch(w)), '')
        if not words:
            return None
        turn = []
        for message in reversed(messages):
            if message.get('actor') == 'customer':
                if turn:
                    break
                continue
            turn.append(message.get('text') or '')
        turn = turn or [part.get('text') or '' for part in accepted[-2:]]
        said = checkout.normalized('\n'.join(turn))
        asked = set(catalog_profile.query_types(words))
        hits = [p for pid, p in catalog.products.items()
                if pid != focus and p.get('status', 'active') == 'active' and product_albums.stock_state(p) == 'available'
                and not self._generic_name(catalog, pid)
                and (name := checkout.normalized(p.get('product_name') or '').strip())
                and re.search(rf'(?<!\w){re.escape(name)}(?!\w)', said)
                and (not asked or catalog_profile.effective_family(p) in asked)]
        return hits[0] if len(hits) == 1 else None

    @staticmethod
    def _asks_what_to_send(state, focus, lines, current):
        """«دز رقم وعنوان» about a piece whose size is known: ready to book, not asking for the shop's address."""
        aged = state.get('stated_child_age_months')
        sized = [line for line in lines if line.get('size') or line.get('age_months') is not None or line.get('weight_kg')]
        ready = len(sized) == len(lines) if lines else isinstance(aged, dict) and aged.get('product_id') == focus
        return bool(ready and len(current.split()) <= 6 and re.search(
            r'(?<!\w)(?:دز|ارسل)\w*\s+(?:ال)?رقم\s+و?\s*(?:ال)?عنوان(?!\w)', checkout.normalized(current)))

    @staticmethod
    def _last_named_garment(messages):
        """Garment families the customer last named; a picture sent after that replaces them."""
        for message in reversed(messages[-12:]):
            if message.get('actor') != 'customer':
                continue
            if kinds := catalog_profile.query_types(message.get('text') or ''):
                return kinds
            if message.get('media_kind') in {'image', 'video'}:
                break
        return []

    @staticmethod
    def _priced_alternative(catalog, focus, current, messages, accepted):
        """The single other model pictured in our last reply, when the customer only asks «شكد سعره»."""
        if set(requested_fields(current)) != {'price'} or len(current.split()) > 4 or catalog_profile.query_types(current):
            return None
        if messages and messages[-1].get('media_kind') in {'image', 'video'}:
            return None  # The price asked for is the one of the picture just sent.
        run = []
        for message in reversed(messages):
            if message.get('actor') == 'customer':
                if run:
                    break
                continue
            run.append(message.get('text') or '')
        pictured = set()
        for part in reversed(accepted):
            if part.get('type') == 'image':
                pictured.add(part.get('product_id'))
            elif pictured or (run and (part.get('text') or '') not in run):
                break
        pid = pictured.pop() if len(pictured) == 1 else None
        product = catalog.products.get(pid) if pid and pid != focus else None
        return product if product and product_albums.stock_state(product) == 'available' else None

    def _age_step(self, product, months, gender):
        """The next question once the child's age is known: book it, or say it does not fit."""
        male, label = gender == 'male', consistency.ages_label(months)
        if all(child_size_index.available_for_age(product, month) for month in months):
            return f'تحب نثبتلك إياه لعمر {label}؟' if male else f'تحبين نثبتلج إياه لعمر {label}؟'
        return (f'بس ما متوفر لعمر {label}، تحب أشوفلك غيره؟' if male
                else f'بس ما متوفر لعمر {label}، تحبين أشوفلج غيره؟')

    def _refused_focus_reply(self, data, catalog, current):
        """Alternatives when the focused model only comes in colours the customer refuses now."""
        facts = data.get('known_facts') or {}
        focus = data.get('focus_product_id')
        product = catalog.products.get(focus) if focus else None
        if (not product or data.get('cart') or data.get('order_id') or not self.product_photos
                or child_size_index.allowed_for_customer(product, facts)):
            return []
        said = checkout.normalized(current)
        if not any(checkout.normalized(color) in said for color in facts.get('colors_rejected') or []):
            return []
        others = [p for pid, p in catalog.products.items()
                  if pid != focus and p.get('status', 'active') == 'active']
        photos = []
        for item in child_size_index.rank_for_customer(others, facts, limit=3):
            photos.extend(self.product_photos(item, [])[:1])
        if not photos:
            return []
        return [*photos, dict(type='text', question_field='product',
                              text='تدللين، هاي موديلات بغير هاللون 🌷 يا موديل عجبج منهم؟')]

    def declined_models(self, scope, catalog):
        """Models refused by name («ماريد الكاروهات»), until the customer names them again."""
        words = {}
        for pid, product in catalog.products.items():
            for word in set(re.findall(r'\w{4,}', checkout.normalized(product.get('product_name') or ''))):
                words.setdefault(word, set()).add(pid)
        names = {word: next(iter(pids)) for word, pids in words.items() if len(pids) == 1}
        declined = set()
        for row in reversed(self.store.db.execute("""SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer'
                AND kind='message' ORDER BY id DESC LIMIT 40""", (scope.key,)).fetchall()):
            for clause in re.split(r'[.\n؟?!،]', checkout.normalized(json.loads(row[0]).get('text') or '')):
                # «ماريد الكاروهات اريد الخضره»: only the words up to the next wish are refused.
                refused = re.search(r'(?<!\w)(?:ما\s*(?:اريد|رايد)\w*|ماريد\w*|لا\s+اريد)(?!\w)(.*?)(?=(?<!\w)(?:اريد|رايد)|$)', clause)
                named = lambda text: {names[w] for token in re.findall(r'\w+', text)
                                      for w in (token, token.removeprefix('ال')) if w in names}
                gone = named(refused[1]) if refused and not re.search(r'(?<!\w)(?:بس|غير|الا)(?!\w)', clause) else set()
                declined = (declined - named(clause)) | gone
        return declined

    def _keep_model_promise(self, scope, turn_id, parts):
        """«هسه جهزتلج الموديلات» with no picture is an empty promise: show what fits, or say nothing does."""
        said = checkout.normalized(' '.join(p.get('text') or '' for p in parts))
        if (not self.product_photos or any(p.get('type') != 'text' for p in parts) or re.search(r'[؟?]', said)
                or not _MODELS_NOW_RE.search(said) or self.store.snapshot(scope)['data'].get('order_id')):
            return parts
        row = self.store.db.execute('SELECT payload FROM sales_v2_events WHERE scope=? AND id=?',
                                    (scope.key, turn_id)).fetchone()
        current = (json.loads(row[0]).get('text') or '') if row else ''
        rows, known = self.options_for_need(scope, self.catalog_loader(scope.store), current)
        rows = [(p, ph) for p, ph in rows if ph]
        male = self._customer_gender(scope, current) == 'male'
        if rows:
            return self._offer_rows(rows, male)
        if not known:
            return parts
        return [dict(type='text', question_field='product', question_stage='nothing-fits',
                     text='حالياً ما عندي موديل متوفر يناسب طلب' + ('ك أخي، تحب أشوفلك نوع ثاني لنفس العمر؟' if male
                                                                   else 'ج عيوني، تحبين أشوفلج نوع ثاني لنفس العمر؟'))]

    def options_for_need(self, scope, catalog, text, *, limit=3):
        """Available models for what this customer asked for: garment, child, age and colours.

        Returns (rows, known). `known` is False when nothing was stated yet, and
        an empty list with known=True means no stocked model fits.
        """
        facts = self.store.snapshot(scope)['data'].get('known_facts') or {}
        recent = [text or ''] + [json.loads(row[0]).get('text') or '' for row in self.store.db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
               ORDER BY id DESC LIMIT 8""", (scope.key,))]
        latest = lambda read: next((value for value in map(read, recent) if value), None)
        families = latest(catalog_profile.query_types) or list(facts.get('category_interest') or [])[-1:]
        if set(families) & {'sets', 'tracksuits'}:
            families = list(dict.fromkeys([*families, 'sets', 'tracksuits']))
        audience = latest(catalog_profile.query_audience) or child_size_index.child_audience(facts)
        # "ما اريد فستان" rules a garment out until the customer asks for it again.
        refused = set()
        for said in recent:
            refused |= set(catalog_profile.excluded_types(said)) - set(families)
        families = [family for family in families if family not in refused]
        age = latest(product_variants.child_age)
        children = facts.get('children') or []
        months = round(float(age) * 12) if age else (children[-1].get('age_months') if children else None)
        if not (families or audience or months):
            return [], False
        declined = self.declined_models(scope, catalog)
        wanted = {pid: p for pid, p in catalog.products.items() if pid not in declined}
        rows, seen = [], set()
        for family in families or ['']:
            for product in child_size_index.rank_alternatives(
                    self.store.db, scope.store, wanted, known_facts=facts, age_months=months,
                    audience=audience, requested_category=family, strict_category=bool(family),
                    excluded_categories=refused, limit=limit):
                photo = (self.product_photos(product, [])[:1] or [None])[0] if self.product_photos else None
                key = (photo or {}).get('url') or product['product_id']
                if key not in seen:
                    seen.add(key)
                    rows.append((product, photo))
        return rows[:limit], True

    def _women_models(self, scope, catalog, *, limit=3):
        """Stocked women's models that suit the weight already written; children need an age first."""
        weight = next((float(told['value']) for text in consistency.customer_texts(self.store.db, scope.key, 12)
                       if (told := product_variants.weight_answer(text)) and told.get('value')), None)
        declined, rows = self.declined_models(scope, catalog), []
        for product in child_size_index.rank_alternatives(self.store.db, scope.store, {
                pid: p for pid, p in catalog.products.items() if pid not in declined and p.get('audience') == 'women'}, limit=12):
            bounds = product_variants.weight_only_ranges(product)
            if weight and bounds and not any(low <= weight <= high for low, high in bounds):
                continue
            if photo := (self.product_photos(product, [])[:1] or [None])[0]:
                rows.append((product, photo))
        return rows[:limit]

    @staticmethod
    def _offer_rows(rows, male):
        """Pictures of the fitting models, then one line naming them with their prices."""
        bits = []
        for item, _ in rows:
            name = customer_copy.fact(item.get('product_name') or '')
            try:
                bits.append(f'{name} ({customer_copy.chat_amount(pricing.terms(item)[1])})')
            except Exception:
                bits.append(name)
        lead, tail = (('تدلل أخي', 'يا موديل عجبك؟') if male else ('تدللين حياتي', 'يا موديل عجبج؟'))
        return [photo for _, photo in rows] + [dict(
            type='text', text=f'{lead}، هذا المتوفر: ' + '، '.join(bits) + f' 🌷 {tail}',
            question_field='product', question_key='product', question_stage='alternatives',
            offered_match_ids=[p['product_id'] for p, _ in rows])]

    def _refit_shown(self, scope, catalog, current, messages, shown):
        """Search again when the customer now wants another child or age than the shown models suit.

        Discussing only the shown pictures made us claim nothing else exists.
        """
        if not self.product_photos:
            return []
        audience, age = catalog_profile.query_audience(current), product_variants.child_age(current)
        more = ONLY_THESE.search(checkout.normalized(current))
        if not (audience or age or more):
            return []

        def suits(product):
            if audience and not catalog_profile.compatible_audience(product_links._audience(product), audience):
                return False
            if not age:
                return True
            if product.get('variant_stock'):
                size = variant_inventory.size_key(product, age_months=round(float(age) * 12))
                return bool(variant_inventory.choices(product, size=size))
            return not product_variants.order_choice_error(product, 'size', product_variants.age_text(age))

        if not more and any(suits(catalog.products[pid]) for pid in shown):
            return []
        rows = self.options_for_need(scope, catalog, current, limit=8)[0]
        rows = [(p, photo) for p, photo in rows if photo and p['product_id'] not in shown][:4]
        if not rows:
            return []
        parts = self._offer_rows(rows, self._customer_gender(scope, current, messages) == 'male')
        parts[-1]['shown_alternatives'] = parts[-1]['offered_match_ids']
        return parts

    @staticmethod
    def _stock_answer(product, color, months, male):
        """What the counted stock holds for this child, as a customer-ready line."""
        size = variant_inventory.size_key(product, age_months=months)
        rows = variant_inventory.choices(product, size=size) if size else []
        label, dear = product_variants.age_text(months / 12), 'أخي' if male else 'عيوني'
        colors = list(dict.fromkeys(row['color'] for row in rows if row.get('color')))
        gone = [variant_inventory.color_key(c) for c in ([color] if isinstance(color, str) else color or []) if c]
        gone = [c for c in gone if c not in colors]
        field = f"product.{product['product_id']}.color"
        if not rows:
            return dict(type='text', question_field='alternatives.photos', question_key='alternatives.photos',
                        text=f'هالموديل لعمر {label} مخلص حالياً {dear}. '
                             + ('تحب أشوفلك موديل ثاني لهالعمر؟ 🌷' if male else 'تحبين أشوفلج موديل ثاني لهالعمر؟ 🌷'))
        if not colors:
            return None
        if gone:
            names = ' و'.join(c if c.startswith('ال') else 'ال' + c for c in gone)
            text = f'{names} لعمر {label} مخلص {dear}، والمتوفر لهالعمر: {"، ".join(colors)} 🌷 '
            text += ('يعجبك واحد منهم؟' if male else 'يعجبج واحد منهم؟') if len(colors) > 1 else ('يعجبك؟' if male else 'يعجبج؟')
        else:
            text = f'لعمر {label} متوفر {"، ".join(colors)} {dear} 🌷 '
            text += 'يا لون نثبت؟' if len(colors) > 1 else 'نثبته؟'
        return dict(type='text', text=text, question_field=field, question_key=field)

    def _color_gone(self, scope, product, current, male):
        """The customer insists on a colour that is sold out for the child's age."""
        if not product.get('variant_stock') or product.get('selection_mode') != 'age':
            return None
        clean = checkout.normalized(current)
        colors = product_variants.requested(current)['colors']
        from .contact import declarations
        if not colors and declarations(current, {}):
            # The address arrives for colours asked earlier and never answered: say which is gone
            # instead of a vague «لون ثاني؟». Once told, the address is their answer.
            told = self.store.db.execute("""SELECT 1 FROM sales_v2_outbox WHERE scope=? AND payload LIKE '%مخلص%'
                LIMIT 1""", (scope.key,)).fetchone()
            asked = [] if told else [product_variants.requested(text)['colors']
                                     for text in consistency.customer_texts(self.store.db, scope.key, 6)]
            colors = next((found for found in asked if found), [])
        families = catalog_profile.query_types(current)
        if (not colors or re.search(r'(?<!\w)(?:غير|بدل|مو|ما|لا|عدا)(?!\w)', clean)
                or (families and not is_garment(product, families))):
            return None
        counted = {row.get('color') for row in product['variant_stock']}
        colors = [color for color in dict.fromkeys(map(variant_inventory.color_key, colors)) if color in counted]
        ages = [round(float(age) * 12) for age in product_variants.child_ages(current)] or self._known_ages(scope)
        if len(ages) != 1:
            return None
        months = ages[0]
        size = variant_inventory.size_key(product, age_months=months)
        if not size or not variant_inventory.choices(product, size=size):
            return None
        # «اريد الاحمر والاسود»: one of the two being sold out is said now, not after the address.
        gone = [color for color in colors if not variant_inventory.choices(product, color=color, size=size)]
        return self._stock_answer(product, gone, months, male) if gone else None

    def _only_colour_left(self, scope, product, accepted, male):
        """«المتوفر لعمر 13 سنة بس فستقي»: said once, before asking for the address."""
        if not (product or {}).get('variant_stock') or product.get('selection_mode') != 'age':
            return ''
        ages = self._known_ages(scope)
        size = variant_inventory.size_key(product, age_months=ages[0]) if len(ages) == 1 else ''
        left = {row['color'] for row in variant_inventory.choices(product, size=size) if row.get('color')} if size else set()
        if len(left) != 1 or len({row.get('color') for row in product['variant_stock']}) < 2:
            return ''
        color = left.pop()
        if any(color in map(variant_inventory.color_key, product_variants.colors(part.get('text') or ''))
               for part in accepted[-6:]):
            return ''
        return f"المتوفر لعمر {product_variants.age_text(ages[0] / 12)} بس {color} {'أخي' if male else 'عيوني'}. "

    @staticmethod
    def _confirmed_total(catalog, product, state, policy, current):
        """«يعني يصير ب ١٥»: say yes when that is exactly the price with delivery."""
        said = STATED_TOTAL.fullmatch(re.sub(r'[\s،,.؟?!]+', ' ', checkout.normalized(current)).strip())
        if not said:
            return None
        lines = state.get('cart') or [dict(product_id=product['product_id'], quantity=pricing.terms(product)[0])]
        fees = policy.get('delivery_fee')
        fee = None
        if isinstance(fees, dict) and fees:
            fee = fees.get(state['contact'].get('province') or state.get('quote_province'))
            if fee is None and len(set(fees.values())) == 1:
                fee = next(iter(fees.values()))
        try:
            quote = pricing.quote(lines, [catalog.products[pid] for pid in dict.fromkeys(l['product_id'] for l in lines)], fee)
        except (KeyError, ValueError):
            return None
        delivery = quote['delivery_fee']
        total = quote['product_total'] + (delivery or 0)
        one = sum(line['quantity'] for line in lines) == 1
        stated = int(said[1] or said[2]) * 1000
        if delivery and one and stated < total and checkout.normalized(current).strip().startswith(('يعني', 'اذا')):
            # «يعني والتوصيل ١٥» when it is 17: say the real total, or the customer refuses at the door.
            return dict(type='text', text=f'المجموع مع التوصيل {customer_copy.chat_amount(total)}: القطعة '
                                          f'{customer_copy.chat_amount(total - delivery)} والتوصيل {customer_copy.chat_amount(delivery)} 🌷')
        if not delivery or total != stated:
            return None
        goods = 'القطعة' if one else 'القطع'
        return dict(type='text', text=f'إي نعم، {customer_copy.chat_amount(total)} واصل لباب البيت: {goods} '
                                      f'{customer_copy.chat_amount(total - delivery)} والتوصيل {customer_copy.chat_amount(delivery)} 🌷')

    def _age_matched_photos(self, catalog, text, messages, *, exclude_id=None, limit=3):
        """Find up to `limit` available catalog items with real photos matching the child's age, category, color, and live warehouse stock."""
        if not self.product_photos:
            return []
        text = re.sub(r'الاتراك', 'التراك', str(text or '').replace('ؤ', 'و'))
        joined = '\n'.join([text] + [m.get('text', '') for m in messages[-6:] if m.get('actor') == 'customer'])
        age_years = product_variants.child_age(text)
        if age_years is None:
            for m in reversed(messages[-6:]):
                if m.get('actor') == 'customer':
                    age_years = product_variants.child_age(m.get('text', ''))
                    if age_years is not None:
                        break
        if age_years is None:
            return []
        profile = update_known_facts({}, joined)
        audience = (catalog_profile.query_audience(text) or catalog_profile.query_audience(joined)
                    or child_size_index.child_audience(profile))
        asked_cats = catalog_profile.query_types(text or '')
        excluded_cats = set(catalog_profile.excluded_types(text or ''))
        asked_colors = product_variants.requested(text or '')['colors']
        age_months = round(float(age_years) * 12)
        age_label = f'{int(age_years) if float(age_years).is_integer() else age_years} سنوات'
        scored = []
        seen_urls = set()
        for pid, prod in catalog.products.items():
            if pid == exclude_id or prod.get('status', 'active') != 'active':
                continue
            if (product_albums.stock_state(prod) != 'available'
                    or not child_size_index.allowed_for_customer(prod, profile)):
                continue
            if prod.get('selection_mode') != 'age':
                continue
            pf = catalog_profile.effective_family(prod)
            nf = catalog_profile.query_type(prod.get('product_name', ''))
            if excluded_cats and (pf in excluded_cats or nf in excluded_cats):
                continue
            if asked_cats:
                # Iraqi shoppers treat سوت and تراك interchangeably, otherwise strictly honor the asked garment category!
                allowed_fams = set(asked_cats)
                if allowed_fams & {'sets', 'tracksuits'}:
                    allowed_fams |= {'sets', 'tracksuits'}
                if pf not in allowed_fams and nf not in allowed_fams:
                    continue
            if audience and not catalog_profile.compatible_audience(product_links._audience(prod), audience):
                continue
            if prod.get('variant_stock'):
                inv_sz = variant_inventory.size_key(prod, age_months=age_months)
                if not variant_inventory.choices(prod, size=inv_sz):
                    continue
            elif product_variants.order_choice_error(prod, 'size', age_label):
                continue
            color_hit = False
            if asked_colors:
                if prod.get('variant_stock'):
                    inv_sz = variant_inventory.size_key(prod, age_months=age_months)
                    avail_c = {r['color'] for r in variant_inventory.choices(prod, size=inv_sz) if r.get('color')}
                else:
                    avail_c = set(product_variants.colors(prod.get('colors')))
                color_hit = bool(avail_c and any(c in avail_c for c in asked_colors))
            photos = self.product_photos(prod, asked_colors if color_hit else [])[:1]
            if not photos or photos[0].get('url') in seen_urls:
                continue
            seen_urls.add(photos[0]['url'])
            # Prefer exact category + requested color matches first!
            exact_cat = 0 if (not asked_cats or catalog_profile.effective_family(prod) in asked_cats) else 1
            scored.append(((0 if (asked_colors and color_hit) else 1, exact_cat), prod, photos[0]))
        scored.sort(key=lambda item: item[0])
        return [(prod, ph) for _, prod, ph in scored[:limit]]

    def _fit_context(self, product, current, known_facts):
        """Recorded cut facts for an off-range or body-dependent age. Never invents a cut."""
        if not product or product.get('selection_mode') != 'age':
            return {}
        children = (known_facts or {}).get('children') or []
        child = children[-1] if children else {}
        age = product_variants.child_age(current)
        months = round(float(age) * 12) if age is not None else child.get('age_months')
        bounds = child_size_index.product_age_range(product)
        extra = {}
        note = child_fit.flex_note(product, months, bounds) if age is not None else ''
        if note:
            extra['fit_note'] = note
        advice = child_fit.advice(product, months, child.get('build') or '', bounds)
        if advice:
            extra['fit_advice'] = advice
        return extra

    def _saved_fit_context(self, scope, turn_id):
        try:
            current = self.store.evidence(scope, turn_id)['payload'].get('text', '')
            if product_variants.child_age(current) is None:
                return {}
            state = self.store.snapshot(scope)['data']
            product = self.catalog_loader(scope.store).products.get(state.get('focus_product_id'))
            return self._fit_context(product, current, state.get('known_facts'))
        except (Conflict, KeyError, TypeError, ValueError):
            return {}

    def _register_fit_question(self, scope, product, question):
        """Ask staff once about this model's cut without pausing the conversation."""
        from .. import product_questions
        now = datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()
        db = self.store.db
        try:
            product_questions.init(db)
            if db.execute("""SELECT 1 FROM product_questions WHERE store_id=? AND product_id=?
                    AND topic='fit' AND status='pending'""", (scope.store, product['product_id'])).fetchone():
                return
            review_id = db.execute("""INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                VALUES(?,?,?,?,'pending',?)""", (scope.sender, scope.store, question,
                                               'سؤال قياس يحتاج جواب الموظفة', now)).lastrowid
            db.execute("""INSERT OR IGNORE INTO product_questions(store_id,product_id,product_name,topic,question,
                question_key,sender_id,review_id,created_at,updated_at) VALUES(?,?,?,'fit',?,?,?,?,?,?)""",
                (scope.store, product['product_id'], product.get('product_name', ''), question,
                 product_questions.question_key(question), scope.sender, review_id, now, now))
            db.commit()
        except sqlite3.Error as exc:
            print(f'[FitQuestion] {exc}', flush=True)

    def _post_booking_cross_category_upsell(self, scope, snap, turn_id):
        """Strictly POST-BOOKING visual upsell from a STRICTLY DIFFERENT product category
        (e.g. bought jacket -> suggest tracksuit/dress/set for same child gender & age; NEVER jacket->jacket!)."""
        if not self.product_photos:
            return []
        state_up = (snap or {}).get('data') or {}
        if state_up.get('upsell_closed'):
            return []
        state = snap['data']
        order_id = state.get('order_id')
        cart = state.get('cart') or []
        if not order_id or len(cart) != 1:
            return []
        # Never pitch an upsell if the customer's current message is a complaint, delay, cancellation, or return!
        try:
            cur_ev_txt = checkout.mask_mosul(checkout.normalized(self.store.evidence(scope, turn_id)['payload'].get('text') or ''))
            if re.search(r'ماكو\s+(?:ال)?طلب|موصل|ما\s*وصل|تاخر|ات[اأ]خر|وين\s+(?:ال)?طلب|شنو\s+الوضع|الغي|الغاء|تبديل|استبدال|ارجاع|ترجيع', cur_ev_txt):
                return []
        except Exception:
            pass
        # Fire at most ONCE per order
        already = self.store.db.execute(
            """SELECT 1 FROM sales_v2_outbox WHERE scope=? AND status='accepted'
               AND json_extract(payload, '$.post_booking_upsell_order_id')=? LIMIT 1""",
            (scope.key, order_id),
        ).fetchone()
        if already:
            return []
        catalog = self.catalog_loader(scope.store)
        ordered_line = cart[0]
        ordered_pid = ordered_line.get('product_id')
        ordered_prod = catalog.products.get(ordered_pid)
        if not ordered_prod:
            return []
        ordered_fam = catalog_profile.effective_family(ordered_prod)
        ordered_mode = ordered_prod.get('selection_mode') or 'legacy'
        if not ordered_fam:
            return []
        # Determine target audience: explicit gender from customer conversation first, else ordered product audience
        recent_rows = self.store.db.execute(
            "SELECT actor, payload FROM sales_v2_events WHERE scope=? AND kind='message' ORDER BY id DESC LIMIT 12",
            (scope.key,),
        ).fetchall()
        recent_msgs = [dict(actor=row[0], **message_context(json.loads(row[1]))) for row in reversed(recent_rows)]
        cust_blob = '\n'.join(m.get('text', '') for m in recent_msgs if m.get('actor') == 'customer' and m.get('text'))
        target_aud = catalog_profile.query_audience(cust_blob) or product_links._audience(ordered_prod)
        if target_aud == 'women' and ordered_mode == 'age':
            target_aud = 'girls'
        # Fit constraints from the booked line
        req_size = ordered_line.get('size') or ''
        req_age_months = ordered_line.get('age_months')
        req_weight = ordered_line.get('weight_kg')
        age_years = (req_age_months / 12.0) if req_age_months is not None else (
            product_variants.child_age(req_size) if req_size else None
        )
        if req_age_months is None and age_years is not None:
            req_age_months = round(float(age_years) * 12)
        age_label = (f'{int(age_years) if float(age_years).is_integer() else age_years} سنوات'
                     if age_years is not None else '')
        ordered_groups = set(ordered_prod.get('recommendation_groups') or [])
        preferred_fams = {
            'outerwear': ('tracksuits', 'dresses', 'sets', 'tops'),
            'dresses': ('tracksuits', 'outerwear', 'sets'),
            'sets': ('tracksuits', 'outerwear', 'dresses'),
            'tracksuits': ('outerwear', 'sets', 'dresses'),
            'dishdasha': ('tracksuits', 'sets', 'robes'),
            'skirts': ('trousers', 'sets', 'tops'),
            'trousers': ('sets', 'tops', 'skirts'),
        }.get(ordered_fam, ())

        candidates = []
        for pid, prod in catalog.products.items():
            if pid == ordered_pid or prod.get('status', 'active') != 'active':
                continue
            if prod.get('recommendation_enabled') is False:
                continue
            if product_albums.stock_state(prod) != 'available':
                continue
            cand_fam = catalog_profile.effective_family(prod)
            # STRICTLY DIFFERENT CATEGORY: never suggest outerwear on outerwear, dress on dress,
            # or tracksuit/set on tracksuit/set!
            if not cand_fam or cand_fam == ordered_fam or {cand_fam, ordered_fam} <= {'sets', 'tracksuits'}:
                continue
            if (prod.get('selection_mode') or 'legacy') != ordered_mode:
                continue
            if target_aud:
                cand_aud = product_links._audience(prod)
                if cand_aud and not catalog_profile.compatible_audience(cand_aud, target_aud):
                    continue
            # Verify fit for the booked age / size / weight against LIVE warehouse variant_stock FIRST!
            is_age_item = bool(ordered_mode == 'age' or prod.get('selection_mode') == 'age' or scope.store in ('baraah-kids', 'nasmat-tifl'))
            if req_age_months is not None and is_age_item:
                if prod.get('variant_stock'):
                    inv_sz = variant_inventory.size_key(prod, age_months=req_age_months)
                    if not variant_inventory.choices(prod, size=inv_sz):
                        continue
                else:
                    a_min, a_max = prod.get('age_min_months'), prod.get('age_max_months')
                    if (a_min is not None and req_age_months < a_min) or (a_max is not None and req_age_months > a_max):
                        continue
                    if a_min is None and a_max is None and age_label and product_variants.order_choice_error(prod, 'size', age_label):
                        continue
            elif req_weight is not None and ordered_mode == 'weight':
                ranges = product_variants.weight_only_ranges(prod)
                w_min, w_max = prod.get('weight_min_kg'), prod.get('weight_max_kg')
                if ranges:
                    if not any(lo <= float(req_weight) <= hi for lo, hi in ranges):
                        continue
                elif (w_min is not None and float(req_weight) < float(w_min)) or (w_max is not None and float(req_weight) > float(w_max)):
                    continue
            elif req_size and ordered_mode in {'clothing', 'shoe', 'legacy'}:
                if prod.get('variant_stock'):
                    if not variant_inventory.choices(prod, size=req_size):
                        continue
                elif product_variants.order_choice_error(prod, 'size', req_size):
                    continue
            try:
                units, unit_price, _ = pricing.terms(prod)
                if units != 1 or not unit_price:
                    continue
            except Exception:
                continue
            photo_colors = []
            if prod.get('variant_stock') and (req_size or (is_age_item and req_age_months is not None)):
                sz = (variant_inventory.size_key(prod, age_months=req_age_months)
                      if is_age_item and req_age_months is not None else req_size)
                photo_colors = list(dict.fromkeys(r['color'] for r in variant_inventory.choices(prod, size=sz)
                                                  if r.get('color')))
            photos = self.product_photos(prod, photo_colors)[:1]
            if not photos:
                continue
            is_wh = bool((prod.get('_warehouse_live') or {}).get('enabled'))
            is_clear = bool(prod.get('clearance') is True or is_wh)
            addon_disc = pricing.clearance_addon_discount(prod) if is_clear else 0
            same_grp = bool(ordered_groups and ordered_groups.intersection(prod.get('recommendation_groups') or []))
            fam_rank = preferred_fams.index(cand_fam) if cand_fam in preferred_fams else len(preferred_fams)
            candidates.append((
                (0 if is_clear else 1, 0 if is_wh else 1, 0 if same_grp else 1, fam_rank, unit_price),
                prod, photos[0], unit_price, is_clear, addon_disc,
            ))
        if not candidates:
            return []
        candidates.sort(key=lambda item: item[0])
        _, best_prod, best_photo, unit_price, is_clear, addon_disc = candidates[0]
        label = customer_copy.reply_category(best_prod) or 'هالموديل'
        price_txt = customer_copy.chat_amount(unit_price)
        gender = self._customer_gender(scope, cust_blob, recent_msgs)
        # Extract verified live colors for the customer's exact age/size so they can pick in 1 turn!
        up_colors = []
        if best_prod.get('variant_stock'):
            if req_age_months is not None and (ordered_mode == 'age' or best_prod.get('selection_mode') == 'age' or scope.store in ('baraah-kids', 'nasmat-tifl')):
                up_sz = variant_inventory.size_key(best_prod, age_months=req_age_months)
                up_colors = list(dict.fromkeys(r['color'] for r in variant_inventory.choices(best_prod, size=up_sz) if r.get('color')))
            elif req_size:
                up_colors = list(dict.fromkeys(r['color'] for r in variant_inventory.choices(best_prod, size=req_size) if r.get('color')))
            if not up_colors:
                up_colors = list(dict.fromkeys(r['color'] for r in variant_inventory.choices(best_prod) if r.get('color')))
        else:
            up_colors = product_variants.colors(best_prod.get('colors'))
        colors_bit = f" بلون ({'، '.join(up_colors[:3])})" if up_colors else ''
        ask_tail_m = 'تحب أضيفه ويا شحنتك ويا لون تفضل؟' if len(up_colors) >= 2 else 'تحب أضيفه ويا شحنتك قبل التجهيز؟'
        ask_tail_f = 'تحبين أضيفه ويا شحنتج ويا لون تفضلين؟' if len(up_colors) >= 2 else 'تحبين أضيفه ويا شحنتج قبل التجهيز؟'
        if is_clear and addon_disc > 0:
            new_price_txt = customer_copy.chat_amount(max(0, unit_price - addon_disc))
            disc_txt = ('ألف دينار' if addon_disc == 1000
                        else 'ألفين دينار' if addon_disc == 2000
                        else customer_copy.chat_amount(addon_disc))
            if gender == 'male':
                upsell_txt = (
                    f'وبمناسبة تثبيت طلبك أخي 🌷 مادام التوصيل محسوب مرة وحدة، شوف وياك ({label}) متوفر لنفس القياس{colors_bit} '
                    f'وعليه خصم تصفية خاص {disc_txt} (يصير بـ{new_price_txt} بدل {price_txt}) وعلى نفس التوصيل بدون أي أجرة إضافية، {ask_tail_m}'
                )
            else:
                upsell_txt = (
                    f'وبمناسبة تثبيت طلبج عيوني 🌷 مادام التوصيل محسوب مرة وحدة، شوفي وياج ({label}) متوفر لنفس القياس{colors_bit} '
                    f'وعليه خصم تصفية خاص {disc_txt} (يصير بـ{new_price_txt} بدل {price_txt}) وعلى نفس التوصيل بدون أي أجرة إضافية، {ask_tail_f}'
                )
        else:
            if gender == 'male':
                upsell_txt = (
                    f'وبمناسبة تثبيت طلبك أخي 🌷 مادام التوصيل محسوب مرة وحدة، شوف وياك ({label}) متوفر لنفس القياس{colors_bit} '
                    f'بـ{price_txt} فقط وعلى نفس التوصيل بدون أي أجرة إضافية، {ask_tail_m}'
                )
            else:
                upsell_txt = (
                    f'وبمناسبة تثبيت طلبج عيوني 🌷 مادام التوصيل محسوب مرة وحدة، شوفي وياج ({label}) متوفر لنفس القياس{colors_bit} '
                    f'بـ{price_txt} فقط وعلى نفس التوصيل بدون أي أجرة إضافية، {ask_tail_f}'
                )
        photo_part = dict(best_photo, post_booking_upsell_order_id=order_id)
        text_part = dict(
            type='text',
            text=upsell_txt,
            post_booking_upsell_order_id=order_id,
            post_booking_upsell=dict(order_id=order_id, product_id=best_prod['product_id'], price_iqd=unit_price),
            pitched_product_ids=[best_prod['product_id']],
        )
        ask = ask_tail_m if gender == 'male' else ask_tail_f
        text_part['text'] = ask
        description = upsell_txt.removesuffix(ask).rstrip('، ')
        return [photo_part, dict(type='text', text=description, post_booking_upsell_order_id=order_id), text_part]

    def prepare(self, scope, turn_id, outcome, *, retry_revision=None):
        mode = 'withdrawn' if outcome.get('withdrawn') else outcome['action']
        booking_eta = None
        post_upsell_parts = []
        if mode == 'booked' and not outcome.get('held_for_color'):
            message = self.store.evidence(scope, turn_id)['payload'].get('text', '')
            if 'delivery_time' in requested_fields(message):
                window = self.policy_loader(scope.store).get('delivery_time')
                if window:
                    booking_eta = (sales_answers.same_day_reply(window) if sales_answers.same_day_delivery(message)
                                   else format_delivery_time(window))
            snap_booked = self.store.snapshot(scope)
            if snap_booked['version'] == outcome['state_version']:
                post_upsell_parts = self._post_booking_cross_category_upsell(scope, snap_booked, turn_id)
        color_hold = mode == 'booked' and outcome.get('held_for_color')
        if not color_hold and not booking_eta and not post_upsell_parts and mode not in {'continue', 'withdrawn', 'cancelled', 'media_unresolved', 'order_status', 'order_eta'}:
            # Order confirmations use durable order tasks, never model rewriting.
            return dict(action=outcome['action'])
        reply_key = {
            'continue': f'answer:{turn_id}',
            'withdrawn': f'answer:{turn_id}',
            'cancelled': f'cancellation:{turn_id}',
            'media_unresolved': f'clarify-image:{turn_id}',
            'order_status': f'order-status:{turn_id}',
            'order_eta': f'order-eta:{turn_id}',
            'booked': f'booking-eta:{turn_id}',
        }[mode]
        key = reply_key if mode == 'media_unresolved' else f'writer-v3:{turn_id}'
        if retry_revision is not None:
            suffix = f':resume:{retry_revision}'
            key, reply_key = key + suffix, reply_key + suffix
        saved = self.store.db.execute('SELECT result FROM sales_v2_operations WHERE scope=? AND operation_key=?',
                                     (scope.key,key)).fetchone()
        if saved:
            record=json.loads(saved[0])
            self.enqueue_parts(scope, reply_key, record['state_version'], record['parts'])
            return dict(action='queued',parts=len(record['parts']))
        if mode == 'cancelled' and self.store.db.execute(
            'SELECT 1 FROM sales_v2_outbox WHERE scope=? AND reply_key=?', (scope.key, reply_key),
        ).fetchone():
            return dict(action='queued',parts=1)
        snap = self.store.snapshot(scope)
        if snap['version'] != outcome['state_version']:
            raise Conflict('response_superseded')
        if mode == 'continue' and snap['data'].get('order_id'):
            said = self.store.evidence(scope, turn_id)['payload']
            kept = self.booked_total_part(scope, snap['data'], said)
            if kept:
                return self.save(scope, key, reply_key, turn_id, snap['version'], [kept])
        if mode == 'continue' and outcome.get('two_children_missing'):
            said = self.store.evidence(scope, turn_id)['payload'].get('text', '')
            return self.save(scope, key, reply_key, turn_id, snap['version'], [two_children_check_part(
                outcome['two_children_missing'], gender=self._customer_gender(scope, said, []))])
        if color_hold or (mode == 'order_status' and outcome.get('status') == checkout.COLOR_REVIEW_STATUS):
            products = self.catalog_loader(scope.store).products
            missing = [line for line in snap['data']['cart'] if not line.get('color')
                       and products.get(line['product_id'], {}).get('colors')]
            prod = products.get(missing[0]['product_id']) if missing else None
            label = customer_copy.reply_category(prod) if prod else ''
            colors = product_variants.colors(prod.get('colors')) if prod else []
            options = ' لو '.join(colors[:4])
            pieces = {2: 'القطعتين ', 3: 'القطع الثلاث '}.get(len(missing), 'القطع ' if len(missing) > 1 else '')
            ask = f'عيوني، باقي لون {pieces}{label or ("" if pieces else "القطعة")} حتى نكمّل الحجز، {options or "يا لون تختارين"}؟'
            split = (outcome.get('held_split') or '').split('|')
            if len(split) == len(missing) == 2 and prod and not any(
                    product_variants.order_choice_error(prod, 'color', color) for color in split):
                sizes = [line.get('size') or (product_variants.age_text(line['age_months'] / 12) if line.get('age_months') else '')
                         for line in missing]
                if all(sizes) and sizes[0] != sizes[1]:
                    return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                        type='text', text=f'عيوني، ال{split[0]} قياس {sizes[0]} وال{split[1]} قياس {sizes[1]}، هيج أثبتهم؟',
                        held_color_offer=dict(turn=turn_id, color=outcome['held_split'], order_id=snap['data']['order_id']))])
            if outcome.get('held_palette') and len(missing) == 1 and prod and self.product_photos:
                raw = self.store.evidence(scope, turn_id)['payload']['text']
                wanted = product_variants.requested(raw)['colors']
                allowed = [c for c in colors if not wanted or c in wanted]
                photos = [p for p in self.product_photos(prod, allowed) if p.get('color') in allowed] if allowed else []
                if photos:
                    prompt = dict(type='text', text=ask)
                    if len(allowed) == 1:
                        prompt.update(text=f'هذا {allowed[0]} عيوني، أعتمده للحجز؟',
                                      held_color_offer=dict(turn=turn_id, color=allowed[0], order_id=snap['data']['order_id']))
                    return self.save(scope, key, reply_key, turn_id, snap['version'], photos[:4] + [prompt])
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=ask)])
        if mode == 'continue' and (outcome.get('readiness') or {}).get('missing_fields') and only_color_missing(outcome['readiness']):
            event = self.store.evidence(scope, turn_id)['payload']
            fields = outcome['readiness']['missing_fields']
            line = next((l for l in snap['data']['cart'] if fields == [f"cart.{l['line_id']}.color"]), None)
            prod = self.catalog_loader(scope.store).products.get(line['product_id']) if line else None
            colors = product_variants.colors(prod.get('colors')) if prod else []
            if event.get('media_kind') == 'image' and not (event.get('text') or '').strip() and len(colors) > 1:
                # Only the colour is left and the answer was a picture: «وصلت، تدللين» closed the talk with no order.
                male = self._customer_gender(scope, '', []) == 'male'
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', question_field=fields[0], question_key=fields[0], text=(
                        f"وصلت الصورة عيوني، حتى أثبت{'لك' if male else 'لج'} الحجز صح "
                        f"{'اكتبلي' if male else 'اكتبيلي'} اللون: {' لو '.join(colors[:4])}؟"))])
        if booking_eta or post_upsell_parts:
            booked_parts = ([dict(type='text', text=booking_eta)] if booking_eta else []) + post_upsell_parts
            return self.save(scope, key, reply_key, turn_id, snap['version'], booked_parts[:5])
        if mode == 'order_status':
            status = (outcome['status'] or '').lower()
            text = ('الحجز المسجل عدنا ملغي.' if status in {'cancelled', 'canceled', 'ملغي'}
                    else 'الطلب اللي حجزتيه مسجل عدنا.')
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=text)])
        if mode == 'order_eta':
            window = (self.policy_loader(scope.store) or {}).get('delivery_time') or ''
            ev_payload = self.store.evidence(scope, turn_id)['payload']
            eta_gender = self._customer_gender(scope, ev_payload.get('text', ''))
            salutation = 'أخي' if eta_gender == 'male' else 'عيوني'
            text = (f'{format_delivery_time(window, suffix=salutation)} 🌷' if window
                    else f'التوصيل خلال 24 إلى 48 ساعة {salutation} 🌷')
            refused = (dict(post_booking_upsell_done_order_id=snap['data'].get('order_id'))
                       if snap['data'].get('order_id') and no_child_for_it(ev_payload.get('text') or '') else {})
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=text, **refused)])
        swap = (self._add_on_cost(scope, turn_id, snap['data'])
                or self._booked_total(scope, turn_id, snap['data'])
                or self._other_piece_after_booking(scope, turn_id, snap['data'])) if mode == 'continue' else None
        if swap:
            return self.save(scope, key, reply_key, turn_id, snap['version'], [swap])
        # Post-booking cross-category upsell reply handler (CONV #39 Dec 15):
        # Never crash or pause silently when a booked customer accepts our own upsell!
        if mode == 'continue' and outcome.get('post_booking_upsell_reply'):
            up = outcome['post_booking_upsell_reply']
            from .contracts import ServiceRequired
            if not verified_order(self.store.db, scope, up['order_id']):
                raise ServiceRequired('order_change_requires_lookup')
            catalog_u = self.catalog_loader(scope.store)
            ev_payload = self.store.evidence(scope, turn_id)['payload']
            raw_u_txt = (ev_payload.get('text') or '').strip()
            g_u = self._customer_gender(scope, raw_u_txt)
            up_prod = catalog_u.products.get(up['product_id']) or {}
            up_name = customer_copy.fact(up_prod.get('product_name') or '') or 'الموديل'
            if up.get('unclear'):
                pieces = ' و'.join(f"{i.get('product_name') or 'القطعة'} {i.get('color') or ''}".strip()
                                   for i in verified_order(self.store.db, scope, up['order_id'])['items'])
                you = ('تقصد', 'تريد') if g_u == 'male' else ('تقصدين', 'تريدين')
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f'{you[0]} بس {pieces} المسجل، لو {you[1]} نضيف وياه {up_name}؟',
                    post_booking_upsell={k: v for k, v in up.items() if k != 'unclear'})])
            if up.get('declined'):
                txt = ('ولا يهمك أخي، طلبك الأول مثبت كما هو وبالعافية مقدماً 🌷'
                       if g_u == 'male'
                       else 'ولا يهمج حبيبتي، طلبج الأول مثبت كما هو وبالعافية مقدماً 🌷')
                return self.save(scope, key, reply_key, turn_id, snap['version'], [
                    dict(type='text', text=txt, post_booking_upsell_done_order_id=up['order_id'])
                ])
            req_age = product_variants.child_age(raw_u_txt)
            req_sizes = product_variants.requested(raw_u_txt)['sizes']
            req_colors = product_variants.requested(raw_u_txt)['colors']
            chosen_color = req_colors[0] if req_colors else up.get('selected_color') or ''
            both = [c for c in dict.fromkeys(variant_inventory.color_key(c) for c in req_colors)
                    if c in {variant_inventory.color_key(a) for a in product_variants.colors(up_prod.get('colors'))}]
            if (len(both) > 1 and len(both) == len(req_colors) and len(req_sizes) < 2 and not up.get('colors_asked')
                    and len(product_variants.child_ages(raw_u_txt)) < 2
                    and (sales_playbook.requested_quantity(raw_u_txt) or 1) == 1
                    and up_prod.get('status', 'active') == 'active' and product_albums.stock_state(up_prod) == 'available'):
                # «رصاصي.اسود» repeats the choice we gave: ask once which one, or one of each.
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f"{'تريد' if g_u == 'male' else 'تريدين'} {up_name} {' لو '.join(both)}، لو قطعة من كل لون؟ 🌷",
                    post_booking_upsell=dict(up, colors_asked=True))])
            each_colour = bool(up.get('colors_asked') and not req_colors and re.search(
                r'كل\s*(?:لون|وحد)|(?:ال)?[ثت]نين|اثنين|قطعتين', checkout.normalized(raw_u_txt)))  # Staff add two pieces.
            if (each_colour or len(req_colors) > 1 or len(req_sizes) > 1 or len(product_variants.child_ages(raw_u_txt)) > 1
                    or (sales_playbook.requested_quantity(raw_u_txt) or 1) > 1
                    or up_prod.get('status', 'active') != 'active' or product_albums.stock_state(up_prod) != 'available'):
                raise ServiceRequired('order_addition_needs_selection')
            avail_colors = (
                list(dict.fromkeys(r['color'] for r in variant_inventory.choices(up_prod) if r.get('color')))
                if up_prod.get('variant_stock')
                else product_variants.colors(up_prod.get('colors'))
            )
            if chosen_color and not any(variant_inventory.color_key(c) == variant_inventory.color_key(chosen_color)
                                        for c in avail_colors):
                chosen_color = ''
            elif not chosen_color and len(avail_colors) == 1:
                chosen_color = avail_colors[0]
            # Infer default size/age from the booked order's line if customer simply replied "اي ضيفه"
            booked_line = {} if up.get('from_photo') else (snap['data'].get('cart') or [{}])[0]
            chosen_size = up.get('selected_size') or ''
            if up_prod.get('selection_mode') == 'age':
                if req_age is not None:
                    chosen_size = f'{int(req_age) if float(req_age).is_integer() else req_age} سنوات'
                elif not chosen_size and booked_line.get('age_months') is not None:
                    yr = booked_line['age_months'] / 12.0
                    chosen_size = f'{int(yr) if float(yr).is_integer() else yr} سنوات'
                elif not chosen_size and booked_line.get('size'):
                    chosen_size = booked_line['size']
            elif req_sizes:
                chosen_size = req_sizes[0]
            elif not chosen_size and booked_line.get('size'):
                chosen_size = booked_line['size']
            if not chosen_size and up_prod.get('selection_mode') == 'age':
                known_u = self._known_ages(scope)
                if len(known_u) == 1 and not child_size_index.available_for_age(up_prod, known_u[0]):
                    # Say the known age is not made in this model instead of asking an age we already have.
                    chosen_size = consistency.ages_label(known_u)
            # Validate requested size/color against the upsell product
            size_err = False
            if chosen_size:
                if up_prod.get('variant_stock'):
                    inv_sz = (variant_inventory.size_key(up_prod, age_months=round(float(req_age) * 12))
                              if (up_prod.get('selection_mode') == 'age' and req_age is not None)
                              else variant_inventory.size_key(up_prod, chosen_size))
                    if not variant_inventory.choices(up_prod, color=chosen_color, size=inv_sz):
                        size_err = True
                elif product_variants.order_choice_error(up_prod, 'size', chosen_size):
                    size_err = True
            if size_err:
                if up_prod.get('variant_stock'):
                    live_szs = list(dict.fromkeys(r['size'] for r in variant_inventory.choices(up_prod) if r.get('size')))
                    human_szs = []
                    for sz in live_szs:
                        if str(sz).endswith(' شهر'):
                            try:
                                human_szs.append(product_variants.age_text(int(str(sz).split()[0]) / 12))
                            except ValueError:
                                human_szs.append(sz)
                        else:
                            human_szs.append(sz)
                    avail_sz_txt = '، '.join(dict.fromkeys(s for s in human_szs if s))
                    range_bit = f' (المتوفر حالياً: {avail_sz_txt})' if avail_sz_txt else ''
                else:
                    avail_sz_txt = customer_copy.fact(up_prod.get('sizes') or '', 'sizes')
                    range_bit = f' (قياساته {avail_sz_txt})' if avail_sz_txt else ''
                txt = (f'حبيبي قياس {chosen_size} ما متوفر حالياً بـ{up_name}{range_bit}، تحب أضيفلك قياس ثاني منه ويا طلبك لو نخلي طلبك الأول كما هو؟ 🌷'
                       if g_u == 'male'
                       else f'حبيبتي قياس {chosen_size} ما متوفر حالياً بـ{up_name}{range_bit}، تحبين أضيفلج قياس ثاني منه ويا طلبج لو نخلي طلبج الأول كما هو؟ 🌷')
                # Keep post_booking_upsell OPEN so if customer replies with a valid age (e.g. "5 سنوات" / "دزلي وي الطلب"),
                # it records cleanly instead of crashing booked_cart_requires_order_change_service (CONV #8 Dec 16)!
                return self.save(scope, key, reply_key, turn_id, snap['version'], [
                    dict(type='text', text=txt, post_booking_upsell=dict(
                        order_id=up['order_id'], product_id=up['product_id'], price_iqd=up.get('price_iqd'),
                    ))
                ])
            up_ages = (self._known_ages(scope) if not chosen_size and up_prod.get('selection_mode') == 'age' else [])
            if len(up_ages) == 1 and child_size_index.available_for_age(up_prod, up_ages[0]):
                # The child's age is known: confirm it instead of asking for it again.
                verb = 'تحب' if g_u == 'male' else 'تحبين'
                size_u = consistency.ages_label(up_ages)
                if chosen_color or not avail_colors:
                    return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                        type='text', text=f'{verb} نطلب إضافة {up_name} لعمر {size_u} ويا نفس التوصيل؟',
                        post_booking_upsell=dict(up, selected_color=chosen_color, selected_size=size_u,
                                                 awaiting_consent=True))])
                chosen_size = size_u
            if len(up_ages) > 1:
                options = ' لو '.join(consistency.ages_label([month]) for month in up_ages[:3])
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f'{up_name} تريده لعمر {options}؟' if g_u == 'male'
                    else f'{up_name} تريدينه لعمر {options}؟',
                    post_booking_upsell=dict(up, selected_color=chosen_color))])
            if not chosen_size and up_prod.get('size_system') != 'none':
                ask_sz = (f'من عيوني أخي، بس گوللي شكد العمر أو القياس المطلوب لـ{up_name} حتى أضيفه ويا طلبك؟ 🌷'
                          if g_u == 'male'
                          else f'من عيوني حياتي، بس گوليلي شكد العمر أو القياس المطلوب لـ{up_name} حتى أضيفه ويا طلبج؟ 🌷')
                return self.save(scope, key, reply_key, turn_id, snap['version'], [
                    dict(type='text', text=ask_sz, post_booking_upsell=dict(
                        selected_color=chosen_color, explicit=up.get('explicit'),
                        order_id=up['order_id'], product_id=up['product_id'], price_iqd=up.get('price_iqd'),
                    ))
                ])
            if not chosen_color and avail_colors:
                cols_txt = ' لو '.join(avail_colors[:3])
                ask_c = (f'من عيوني أخي، يا لون تختار لـ{up_name} ({cols_txt})؟ 🌷'
                         if g_u == 'male'
                         else f'من عيوني حياتي، يا لون تختارين لـ{up_name} ({cols_txt})؟ 🌷')
                if wants_other_colour(raw_u_txt):
                    ask_c = (f'{up_name} متوفر بس بـ{" و".join(avail_colors[:3])}، '
                             + ('يا لون تختار أخي؟ 🌷' if g_u == 'male' else 'يا لون تختارين عيوني؟ 🌷'))
                return self.save(scope, key, reply_key, turn_id, snap['version'], [
                    dict(type='text', text=ask_c, post_booking_upsell=dict(
                        selected_size=chosen_size, explicit=up.get('explicit'),
                        order_id=up['order_id'], product_id=up['product_id'], price_iqd=up.get('price_iqd'),
                    ))
                ])
            details_bits = [b for b in (chosen_color, chosen_size) if b]
            details_str = ' / '.join(details_bits)
            note_reason = f"طلب إضافة بعد الحجز للطلب #{up['order_id']}: {up_name} ({up['product_id']}) - {details_str}"
            detail_phrase = f' ({details_str})' if details_str else ''
            if not up.get('explicit'):
                # A size by itself can be a fit enquiry. It is not permission to edit an order.
                verb = 'تحب' if g_u == 'male' else 'تحبين'
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f'{verb} نطلب إضافة {up_name}{detail_phrase} ويا نفس التوصيل؟',
                    post_booking_upsell=dict(up, selected_color=chosen_color, selected_size=chosen_size,
                                             awaiting_consent=True))])
            line = dict(line_id=f'addition-{turn_id}', product_id=up['product_id'], quantity=1,
                        color=chosen_color, size=chosen_size, size_system=up_prod.get('size_system') or 'legacy')
            if line['size_system'] == 'age':
                age = product_variants.child_age(chosen_size)
                if age is None:
                    raise ServiceRequired('order_addition_age_unclear')
                line.update(size='', age_months=round(age * 12))
            if line['size_system'] == 'weight':
                raise ServiceRequired('order_addition_weight_check')
            from .amendments import apply_addition
            lead = 'من عيوني أخي' if g_u == 'male' else 'من عيوني حياتي'
            target = 'طلبك' if g_u == 'male' else 'طلبج'
            amend = dict(up, line=line, text=raw_u_txt, details=f"{up['product_id']} {details_str}",
                         reason=note_reason, explicit=bool(up.get('explicit')),
                         confirmed=f'{lead}، انضاف {up_name}{detail_phrase} لنفس {target} 🌷',
                         pending=f'{lead}، خليت طلب إضافة {up_name}{detail_phrase} للقسم المختص، بعده يحتاج تأكيد منهم 🌷')
            record = self.store.apply(scope, key, snap['version'], dict(turn_id=turn_id),
                lambda state: apply_addition(self.store.db, scope, state, turn_id, self.catalog_loader(scope.store),
                                             amend, allow_write=self.allow_write))['result']
            self.enqueue_parts(scope, reply_key, record['state_version'], record['parts'])
            return dict(action='queued', parts=len(record['parts']))
        # Zero-risk post-booking pure courtesy/thanks fast-path (0 tokens, authentic Iraqi warmth)
        state_snap = snap['data']
        if (mode == 'continue' and state_snap.get('order_id')
                and str(state_snap.get('order_status') or '').lower() not in {'cancelled', 'canceled', 'ملغي'}):
            ev_payload = self.store.evidence(scope, turn_id)['payload']
            raw_txt = (ev_payload.get('text') or '').strip()
            has_media = (ev_payload.get('media_kind') not in (None, '', 'text')) or bool(ev_payload.get('media_ref'))
            if raw_txt and not has_media and len(raw_txt) <= 36 and '?' not in raw_txt and '؟' not in raw_txt:
                norm_thanks = checkout.normalized(raw_txt)
                pure_thanks_re = re.compile(
                    r'^(?:شكرا|شكران|مشكور[ةه]?|يسلمو|تسلم(?:ين|ي)?|عاشت\s*ايد(?:ك|ج)|'
                    r'رحم\s*الله\s*والدي(?:ك|ج|كم)|بارك\s*الله\s*(?:بيك|بيج|فيك|فيج)|'
                    r'ان\s*شاء\s*الله|تمام|اوكي?|ماشي|ممنون[ةه]?|يعطيك[م]?\s*العافي[ةه]|'
                    r'الله\s*يرزقك[م]?|حبيبتي|عمري|عيوني|🌸|🌹|❤️|🤍|👍|🙏|😊|😍|😂|🥰|\s|[.!،])+$'
                )
                if pure_thanks_re.fullmatch(norm_thanks) and re.search(r'[\u0600-\u06ff🌸🌹❤️🤍👍🙏😊😍🥰]', norm_thanks):
                    thanks_gender = self._customer_gender(scope, raw_txt)
                    if self._last_reply_was_service(scope):
                        # «ماشي» to an apology for a late order: «ملبوس العافية» would mock them.
                        return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=(
                            'تدلل 🌷 وإذا احتجت أي شي راسلنا.' if thanks_gender == 'male'
                            else 'تدللين 🌷 وإذا احتجتي أي شي راسلينا.'))])
                    thanks_pool = (
                        (
                            'بالعافية أخي 🌸 نورتنا بأي وقت.',
                            'تدلل عيني 🤍 بالخدمة بأي وقت.',
                            'ملبوس العافية أستاذ 🌸 نورت المتجر.',
                        ) if thanks_gender == 'male' else (
                            'بالعافية حياتي 🌸 نورتينا بأي وقت.',
                            'يدللون عيوني 🤍 بالخدمة بأي وقت.',
                            'ملبوس العافية حبيبتي 🌸 نورتي المتجر.',
                        )
                    )
                    reply_txt = thanks_pool[hash(f'{scope.key}:{turn_id}') % len(thanks_pool)]
                    return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=reply_txt)])
        catalog = without_unfillable_bundles(self.catalog_loader(scope.store), snap['data'])
        policy=self.policy_loader(scope.store)
        recent=self.store.db.execute("SELECT actor,payload FROM sales_v2_events WHERE scope=? AND kind='message' ORDER BY id DESC LIMIT 12",
                                     (scope.key,)).fetchall()
        messages=(snap['data'].get('prior_conversation', []) +
                  [dict(actor=row[0], **message_context(json.loads(row[1]))) for row in reversed(recent)])[-12:]
        if self.history_loader and messages:
            messages = [*self.history_loader(scope, turn_id), messages[-1]][-12:]
        replies=self.store.db.execute("SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 10",
                                      (scope.key,)).fetchall()
        accepted=[json.loads(row[0]) for row in reversed(replies)]
        sent_img_rows = self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 30",
            (scope.key,),
        ).fetchall()
        sent_image_urls = set()
        for (raw_img_row,) in sent_img_rows:
            try:
                p_row = json.loads(raw_img_row)
            except Exception:
                continue
            if isinstance(p_row, dict) and p_row.get('type') == 'image' and isinstance(p_row.get('url'), str):
                sent_image_urls.add(p_row['url'])
        recent_cust_text_all = '\n'.join(
            m.get('text', '') for m in messages[-8:] if m.get('actor') == 'customer' and m.get('text')
        )
        current=messages[-1].get('text','') if messages else ''
        if (not current.strip() and messages and messages[-1].get('media_kind') in {'image', 'video'}
                and snap['data'].get('media_observations', {}).get(str(turn_id), {}).get('status') == 'matched'):
            current = question_before_photo(messages)
        clean = checkout.normalized(current).strip(' .،!؟?')
        if mode in {'continue', 'media_unresolved'} and refused_for_mourning(messages):
            male = self._customer_gender(scope, current, messages) == 'male'
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=(
                f'البقاء لله، الله يرحمه ويصبركم. ولا يهم{"ك أخي" if male else "ج عيوني"} أبد بخصوص الطلب.'))])
        if mode == 'continue' and refused_order_complaint(messages):
            # Why the order was sent back, not a price or size question about a new one.
            g_ref = self._customer_gender(scope, current, messages)
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=(
                'حقك علينا أخي ونعتذر منك، سجلت ملاحظتك عن القياس 🌸 وإذا تحب قياس أصغر أو أكبر گلي العمر.' if g_ref == 'male' else
                'حقج علينا عيوني ونعتذر منج، سجلت ملاحظتج عن القياس 🌸 وإذا تحبين قياس أصغر أو أكبر گوليلي العمر.'))])
        if mode == 'continue':
            fees_pair = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            pair_gone = pair_sold_out_part(
                catalog.products.get(snap['data'].get('focus_product_id')), current, snap['data'],
                gender=self._customer_gender(scope, current, messages),
                delivery_fee=next(iter(fees_pair.values())) if len(set(fees_pair.values())) == 1 else None)
            if pair_gone:
                return self.save(scope, key, reply_key, turn_id, snap['version'], [pair_gone])
        # Pre-purchase Meta Ad FAQ button ("هل يمكنني إرجاع المنتج؟") OR pre-delivery courier-refusal question
        # ("اكو ترجيع بيد مندوب في حال اكو اشكال") when customer has NO existing order:
        # answer directly with the owner's zero-risk door-inspection policy (no post-delivery return/exchange)
        # plus focus product price & next step instead of pausing silently (CONV #5 Dec 15, CONV #22 Dec 16).
        is_door_refusal_faq = bool(
            (re.search(r'(?:بيد|مع|ويا|وياه|كدام|قدام|بوجود)\s+(?:ال)?مندوب', clean)
             or re.search(r'(?:بدون|بلا)\s*(?:ما\s*)?(?:ا?دفع|يدفع|ندفع)\s*(?:ال)?توصيل', clean))
            and re.search(r'اشكال|ما\s*عجب|ماعجب|ما\s*رهم|مارهم|ما\s*يناسب|ما\s*صار|ماصار|صغير|كبير|فحص|قيس|قياس', clean)
            and not re.search(r'استبدال|تبديل|نبدل|ابدل|تبدل', clean)
        )
        exchange_faq = prepurchase_exchange_question(current)
        if (mode == 'continue' and not snap['data'].get('order_id')
                and (re.search(r'هل\s+يمكنن[يى]\s+ارجاع\s+المنتج', clean) or is_door_refusal_faq or exchange_faq
                     or (prepurchase_return_question(current) and not re.search(r'قياس|مقاس|صور', clean)))
                and not re.search(r'اجاني|وصلني|جاني|جتني|غلط|مبدلين|تالف|مشكوك|طلبي|حجزي|اشتريت|استلمت|رجعيلي|رجعولي', clean)):
            g_faq = self._customer_gender(scope, current, messages)
            focus_faq_id = snap['data'].get('focus_product_id')
            focus_faq_prod = catalog.products.get(focus_faq_id) if focus_faq_id else None
            if exchange_faq:
                # Owner's wording, Dec 24: inspect with the courier present, send it back for any reason.
                policy_line = (
                    'اطمئن أخي، تگدر تفحص الطلب كدام المندوب قبل الدفع، وإذا ما عجبك لأي سبب ترجع القطعة وياه '
                    'بدون أي رسوم وبدون أي مشكلة 🌸' if g_faq == 'male' else
                    'اطمئني عيوني، تگدرين تفحصين الطلب كدام المندوب قبل الدفع، وإذا ما عجبج لأي سبب ترجع القطعة وياه '
                    'بدون أي رسوم وبدون أي مشكلة 🌸'
                )
            elif g_faq == 'male':
                policy_line = (
                    'اطمئن أخي، شرط عالفحص كدام المندوب قبل الدفع 🌸 تفتح القطعة وتفحصها براحتك، '
                    'وإذا ما عجبتك أو ما ناسب القياس ترجع ويه المندوب بدون ما تدفع ولا دينار حتى أجور التوصيل '
                    '(علماً ماكو استبدال أو إرجاع بعد الاستلام).'
                )
            else:
                policy_line = (
                    'اطمئني عيوني، شرط عالفحص كدام المندوب قبل الدفع 🌸 تفتحين القطعة وتفحصينها براحتج، '
                    'وإذا ما عجبتج أو ما ناسب القياس ترجع ويه المندوب بدون ما تدفعين ولا دينار حتى أجور التوصيل '
                    '(علماً ماكو استبدال أو إرجاع بعد الاستلام).'
                )
            if any(part.get('policy_stage') == 'door-return' for part in accepted):
                # Asked again to be sure: confirm it, never paste the same paragraph.
                policy_line = ('إي أخي صحيح، تفحصها كدام المندوب وإذا ما ناسبتك ترجع وياه وما تدفع شي، حتى التوصيل 🌷'
                               if g_faq == 'male' else
                               'إي عيوني صحيح، تفحصيها كدام المندوب وإذا ما ناسبتج ترجع وياه وما تدفعين شي، حتى التوصيل 🌷')
            if 'delivery_time' in requested_fields(current) and policy.get('delivery_time'):
                policy_line = f"{format_delivery_time(policy['delivery_time'])} {policy_line}"
            # The advert's ready questions arrive together: answer the fee and the fabric as well.
            fees_faq = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            if 'delivery_fee' in requested_fields(current) and len(set(fees_faq.values())) == 1:
                policy_line += f'\nالتوصيل {customer_copy.chat_amount(next(iter(fees_faq.values())))} لكل المحافظات.'
            if focus_faq_prod and re.search(r'(?<!\w)(?:ال)?مواد\s+(?:ال)?مستخدم[هة]|(?<!\w)(?:ال)?(?:قماش|خام[هة])(?!\w)', clean):
                fabric_faq = re.sub(r'^(?:ال)?(?:قماش|خام[هة])\s+', '', customer_copy.fact(focus_faq_prod.get('fabric') or ''))
                if fabric_faq:
                    policy_line += f'\nالقماش {fabric_faq}.'
            faq_parts = [dict(type='text', text=policy_line, policy_stage='door-return')]
            if focus_faq_prod and product_albums.stock_state(focus_faq_prod) == 'available':
                nm_faq = customer_copy.fact(focus_faq_prod.get('product_name') or '') or 'الموديل'
                try:
                    _, pr_faq, _ = pricing.terms(focus_faq_prod)
                    pr_faq_txt = customer_copy.chat_amount(pr_faq)
                except Exception:
                    pr_faq_txt = ''
                price_bit = f'سعر {nm_faq} {pr_faq_txt} والدفع عند الاستلام. ' if pr_faq_txt else 'والدفع عند الاستلام. '
                next_q_faq = str((outcome or {}).get('question') or '').strip()
                if next_q_faq in {'contact.details', 'contact.phone', 'contact.address', 'contact.province'}:
                    q_txt = f'{price_bit}{checkout_question(next_q_faq, g_faq, final_detail=next_q_faq != "contact.details")}'
                    q_f = next_q_faq
                elif next_q_faq.endswith('.color'):
                    q_txt = f'{price_bit}شنو اللون اللي تحب{"ه أخي" if g_faq == "male" else "يه حياتي"}؟'
                    q_f = next_q_faq
                elif focus_faq_prod.get('selection_mode') == 'age' or scope.store in ('baraah-kids', 'nasmat-tifl'):
                    faq_ages = self._known_ages(scope)
                    q_txt = (f'{price_bit}{self._age_step(focus_faq_prod, faq_ages, g_faq)}' if faq_ages
                             else f'{price_bit}شكد عمر الطفل {"أخي" if g_faq == "male" else "حياتي"}؟')
                    q_f = 'purchase_intent' if faq_ages else f'product.{focus_faq_id}.size'
                elif focus_faq_prod.get('size_system') != 'none' and not self._size_is_told(scope, snap['data'], focus_faq_id):
                    q_txt = f'{price_bit}شنو القياس اللي يناسب{"ك أخي" if g_faq == "male" else "ج حياتي"}؟'
                    q_f = f'product.{focus_faq_id}.size'
                else:
                    q_txt = f'{price_bit}تحب{"ين" if g_faq != "male" else ""} نثبت{"لج" if g_faq != "male" else "لك"} الطلب؟'
                    q_f = 'purchase_intent'
                faq_parts.append(dict(type='text', text=q_txt, question_field=q_f, question_key=q_f))
            else:
                q_txt = ('والدفع عند الاستلام 🌷 دزّلي صورة الموديل اللي عجبك حتى أشوفلك سعره وتوفره فوراً؟'
                         if g_faq == 'male'
                         else 'والدفع عند الاستلام 🌷 دزّيلي صورة الموديل اللي عجبج حتى أشوفلج سعره وتوفره فوراً؟')
                faq_parts.append(dict(type='text', text=q_txt, question_field='product', question_key='product'))
            return self.save(scope, key, reply_key, turn_id, snap['version'], faq_parts)
        new_salam = bool(re.match(r'(?:ال)?سلام\s+عليكم(?!\w)|(?:و\s*)?عليكم\s+السلام(?!\w)', clean))
        new_welcome = bool(re.match(r'(?:هلو|هلا|اهلا|مرحبا|صباح الخير|مساء الخير)(?!\w)', clean))
        greeting = dict(
            omit_return_salam=not new_salam,
            omit_welcome=bool(accepted or snap['data'].get('order_id') or
                              any(message['actor'] in {'staff', 'assistant'} for message in messages))
                         and not (new_salam or new_welcome),
        )
        if mode == 'media_unresolved':
            parts = self.ask_about_photo(scope, turn_id, snap['version'], catalog, current, messages, accepted,
                                         greeting, outcome.get('photo_stage', 'product-detail'),
                                         multiple=bool(outcome.get('multiple_images')),
                                         unreadable=bool(outcome.get('unreadable_photo')),
                                         matched_product_ids=outcome.get('matched_product_ids') or [])
            if not parts:
                return dict(action='skipped')
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if outcome.get('browsing_photos') and self.product_photos:
            parts = self.browsing_photos(catalog, self._browse_request(scope, outcome['browsing_photos']),
                                         self._customer_gender(scope, current, messages))
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if outcome.get('clearance_unavailable'):
            parts = [dict(type='text', text='عرض القطعة الثانية تغيّر هسه، ونكدر نكمّل على الأولى اللي اخترتيها.')]
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if gap := outcome.get('photo_order_gap'):
            if accepted and accepted[-1].get('photo_order_gap') == gap:
                return dict(action='skipped')
            question = {'photo': 'photo.reference', 'size': 'photo.selection.size' if not gap.get('size') else None,
                        'cart': 'purchase_intent'}.get(gap['field'])
            context = dict(mode='continue', customer_message=current, recent_messages=messages,
                           recent_replies=accepted, question_field=question, next_step=dict(field=question, options=[]),
                           copy_budget=145, amounts={}, greeting=greeting, action_results={},
                           photo_order_gap={name: value for name, value in gap.items() if name != 'source_event'})
            parts = self.write(context, catalog, scope, turn_id, snap['version'])
            parts[-1]['photo_order_gap'] = gap
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        from .contact import declarations as _pair_contact
        if mode == 'continue' and coloured_ages(current) and not snap['data'].get('order_id') and not _pair_contact(current, snap['data']['contact']):
            fees = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            known = snap['data']['contact'].get('province') or snap['data'].get('quote_province')
            pair = build_two_children_parts(
                self.store.db, scope.store, catalog, catalog.products.get(snap['data'].get('focus_product_id')), current,
                product_photos=self.product_photos,
                delivery_fee=fees.get(known, next(iter(fees.values())) if len(set(fees.values())) == 1 else None),
                gender=self._customer_gender(scope, current, messages), wanted=self._last_named_garment(messages),
                shown={snap['data'].get('focus_product_id'),
                       *(pid for p in accepted for pid in p.get('shown_alternatives') or [])})
            if pair:
                return self.save(scope, key, reply_key, turn_id, snap['version'], pair[:5])
        if outcome.get('shown_alternatives'):
            parts = self._refit_shown(scope, catalog, current, messages, outcome['shown_alternatives'])
            if not parts:
                parts = self.album_followup(scope, turn_id, outcome, catalog, policy, current, messages,
                                            accepted, greeting, outcome['shown_alternatives'])
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if outcome.get('photo_pending'):
            result = self.answer_pending_photo(scope, turn_id, outcome, catalog, policy, current, messages,
                                               accepted, greeting, snap['data']['contact'])
            if isinstance(result, dict):
                return result
            return self.save(scope, key, reply_key, turn_id, snap['version'], result)
        if outcome.get('catalog_option_photo') and self.product_photos:
            option = outcome['catalog_option_photo']
            source_event = option['source_event']
            source = self.store.evidence(scope, source_event)['payload'].get('text', '')
            history = self.history_loader(scope, source_event) if self.history_loader else []
            market = sales_intelligence.relevant(self.store.db, catalog, snap['data'], option['focus'], source,
                order_confirmed=sales_intelligence.confirmation_accepted(self.store.db, scope, snap['data']), history=history)
            match = next((item for item in market['matches'] if item['product_id'] == option['product_id']), None)
            photos = self.product_photos(catalog.get(match['product_id']), match['colors'] or [])[:4] if match else []
            if photos:
                return self.save(scope, key, reply_key, turn_id, snap['version'], photos)
            context = dict(mode='continue', question_field=None, next_step=dict(field=None, options=[]),
                customer_message=current, recent_messages=messages, amounts={}, greeting=greeting, action_results={},
                missing_catalog_photos=dict(colors=[], product_unavailable=match is None), copy_budget=145)
            parts = self.write(context, catalog, scope, turn_id, snap['version'])
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if mode != 'continue':
            question = None
            context = dict(mode=mode, question_field=question, next_step=dict(field=question, options=[]),
                           recent_messages=messages, amounts={}, greeting=greeting,
                           customer_message=current, copy_budget=230,
                           action_results=dict(order_changed=mode == 'cancelled'))
            parts = self.write(context, catalog, scope, turn_id, snap['version'])
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
        if not current.strip() and messages and messages[-1].get('media_kind', 'text') == 'text':
            return dict(action='skipped')
        if refused := self._refused_focus_reply(snap['data'], catalog, current):
            return self.save(scope, key, reply_key, turn_id, snap['version'], refused)
        if unavailable_id := outcome.get('unavailable_product'):
            source = catalog.products[unavailable_id]
            age_years = product_variants.child_age(current)
            age_months = round(float(age_years) * 12) if age_years is not None else None
            if store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True):
                candidates = child_size_index.rank_alternatives(
                    self.store.db, scope.store, catalog.products, known_facts=snap['data'].get('known_facts'),
                    source_product=source, age_months=age_months, limit=3,
                )
            else:
                family = catalog_profile.effective_family(source)
                candidates = [p for p in catalog.products.values() if p.get('status', 'active') == 'active'
                              and product_albums.stock_state(p) == 'available'
                              and family and catalog_profile.effective_family(p) == family]
            photos = [photo for p in candidates for photo in
                      (self.product_photos(p, [])[:1] if self.product_photos else [])
                      if photo.get('url') and photo['url'] not in sent_image_urls]
            if not candidates and store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True):
                g_no = self._customer_gender(scope, current, messages)
                nearest = child_size_index.closest_available_age_hint(catalog.products, age_months) if age_months is not None else ''
                near_bit = f' أقرب عمر متوفر عدنا حالياً هو {nearest}.' if nearest else ''
                src_name = customer_copy.fact(source.get('product_name') or '') or 'هالموديل'
                q_no = 'تحب أشوفلك شي ثاني لهالعمر؟' if g_no == 'male' else 'تحبين أشوفلج شي ثاني لهالعمر؟'
                txt_no = f'{src_name} حالياً غير متوفر.{near_bit} {q_no}'
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=txt_no, question_field='product')])
            context = dict(mode='continue', customer_message=current, recent_messages=messages,
                recent_replies=accepted, question_field='product' if (photos or candidates) else None,
                next_step=dict(field='product' if (photos or candidates) else None, options=[]), greeting=greeting,
                amounts={}, action_results=dict(photos_attached=bool(photos), attached_alternative_photos=bool(photos)), copy_budget=230,
                unavailable_product=dict(product_id=unavailable_id, available=False),
                available_alternative_photos=len(photos),
                attached_alternative_products=[
                    dict(product_id=p['product_id'], product_name=p.get('product_name') or '')
                    for p in candidates[:len(photos)]
                ] if photos else [])
            try:
                parts = self.write(context, catalog, scope, turn_id, snap['version'])
            except (DecisionRejected, DecisionUnavailable):
                bits_u = []
                for cand in candidates[:3]:
                    nm = customer_copy.fact(cand.get('product_name') or '') or cand['product_id']
                    try:
                        _, pr_u, _ = pricing.terms(cand)
                        bits_u.append(f'{nm} ({customer_copy.chat_amount(pr_u)})')
                    except Exception:
                        bits_u.append(nm)
                summary_u = '، '.join(bits_u)
                src_name = customer_copy.fact(source.get('product_name') or '') or 'هالموديل'
                parts = [dict(type='text', text=f'{src_name} حالياً مخلص، بس عدنا بدائل متوفرة: {summary_u} 🌷 يا واحد يعجبج أكثر؟')]
            if parts and candidates:
                cand_ids = [p['product_id'] for p in candidates[:4]]
                parts[-1]['shown_alternatives'] = cand_ids
                parts[-1]['offered_match_ids'] = cand_ids
                if len(cand_ids) == 1:
                    parts[-1]['offered_single_product'] = cand_ids[0]
            return self.save(scope, key, reply_key, turn_id, snap['version'], [*photos, *parts][:5])
        readiness = CartService(self.store,catalog).readiness(scope, keep_booked=True)
        plan = outcome.get('answer_plan', {})
        question = plan.get('question_field')
        # A writer cannot request a field that is already known.
        if question and question not in readiness['missing_fields']:
            question = None
        if question and question.startswith('contact.') and (not snap['data'].get('purchase_event') or
                readiness['conditions'] or any(f.startswith('cart') for f in readiness['missing_fields'])):
            question=None
        if question=='purchase_intent' and readiness['conditions']:question=None
        state = snap['data']
        lines = state['cart']
        focus=state.get('focus_product_id')
        if not focus and len({r['product_id'] for r in lines})==1:focus=lines[0]['product_id']
        product = catalog.get(focus) if focus else None
        # Contact-image phone rescue (7ade3e57): if address is saved and customer sent an image
        # during checkout but phone is still missing, ask for phone in text directly instead of
        # congratulating them without booking!
        if (messages and messages[-1].get('media_kind') in {'image', 'video'}
                and state.get('media_observations', {}).get(str(turn_id), {}).get('status') in {'contact_image', 'unknown'}
                and state.get('purchase_event') and not state.get('order_id')
                and state['contact'].get('address') and not state['contact'].get('phone')):
            g_phone = self._customer_gender(scope, current, messages)
            ask_phone = (
                'بس اكتبلي رقم الموبايل كتابةً أخي لأن ما يظهر واضح بالصورة حتى أثبتلك الطلب مباشرةً 🌷'
                if g_phone == 'male'
                else 'بس اكتبيلي رقم الموبايل كتابةً عيوني لأن ما يظهر واضح بالصورة حتى أثبتلج الطلب مباشرةً 🌷'
            )
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                type='text', text=ask_phone, purpose='checkout_contacts',
                question_field='contact.phone', question_key='contact.phone', question_stage='contact',
            )])
        photo_text, other_text = split_color_photo_request(current)
        photo_prefix = []
        attached_alt_products = []
        wants_real_photo = real_photo_request(current)
        focus_cat_now = catalog_profile.effective_family(product) if product else ''
        focus_name_cat_now = catalog_profile.query_type(product.get('product_name', '')) if product else ''
        focus_cats_now = {c for c in (focus_cat_now, focus_name_cat_now) if c}
        if focus_cats_now & {'sets', 'tracksuits'}:
            focus_cats_now |= {'sets', 'tracksuits'}
        asked_cats_now = catalog_profile.query_types(current)
        other_cats_now = [c for c in asked_cats_now if c not in focus_cats_now]
        asked_other_category = bool(
            product and other_cats_now and (
                re.search(r'(?:مو|ما\s*اريد|بدل|غير)\s+\S+', clean)
                or any(
                    p.get('product_id') != focus and p.get('status', 'active') == 'active'
                    and product_albums.stock_state(p) == 'available'
                    and (catalog_profile.effective_family(p) in other_cats_now
                         or catalog_profile.query_type(p.get('product_name', '')) in other_cats_now)
                    for p in catalog.products.values()
                )
            )
        )
        asked_second_model = bool(
            re.search(r'(?:ال|هال)?موديل\s+الثاني|البديل|(?:سوت|طقم|تراك|موديل).{0,18}تصفي[هة]', clean)
        )
        turn1_no_ad_photo_match = False
        photo_view = photo_stock(product, lines, current) if self.product_photos else None

        def choice_photos(colors):
            return self.product_photos(photo_view, colors) if photo_view else []

        if self.product_photos and product and photo_text and other_text and not wants_real_photo and not asked_other_category:
            colors = product_variants.requested(photo_text)['colors']
            photo_prefix = choice_photos(colors) or [self.no_photo(colors)]
            current = other_text
            clean = checkout.normalized(current).strip(' .،!؟?')
        elif (not photo_text and self.product_photos and product and product_albums.stock_state(product) == 'available'
                and not wants_real_photo and not asked_other_category and not asked_second_model
                and not re.search(r'(?:ما|لا)\s*(?:اريد|تدز|ترسل).{0,10}صور', clean)):
            # Mixed request (e.g. "دزي الصور واللوان واريد اكس لارج" or "مكن الالوان لي عندج"):
            # attach available product/color photos alongside the AI text reply so the buyer SEES colors immediately!
            mixed_photo_want = bool(
                re.search(
                    r'(?:دز(?:ي|يلي)?|ارسل(?:ي|يلي)?|ورين(?:ي|ا)|شوفين(?:ي|ا)|راوين(?:ي|ا)).{0,24}(?:صور|الوان|الون|لون)'
                    r'|(?:صور|الوان).{0,14}(?:دز(?:ي|يلي)?|ارسل(?:ي|يلي)?|متوفر)'
                    r'|(?:مكن|ممكن)\s+(?:ال)?(?:الوان|صور)'
                    r'|(?:بس\s+)?(?:اريد|ريد)\s+(?:ال)?(?:الوان|صور)'
                    r'|(?:باقي|صور\s+كل)\s+(?:ال)?الوان',
                    clean,
                )
            )
            if mixed_photo_want and not catalog_photo_request(current) and not plan.get('catalog_photos'):
                wanted_c = product_variants.requested(current)['colors']
                if not wanted_c and product.get('selection_mode') == 'age' and product.get('variant_stock'):
                    cur_age_y = product_variants.child_age(current)
                    age_m_mix = (round(float(cur_age_y) * 12) if cur_age_y is not None
                                 else (state.get('stated_child_age_months') or {}).get('age_months')
                                 if (state.get('stated_child_age_months') or {}).get('product_id') == focus else None)
                    if age_m_mix is not None:
                        inv_sz_mix = variant_inventory.size_key(product, age_months=int(age_m_mix))
                        wanted_c = list(dict.fromkeys(
                            r['color'] for r in variant_inventory.choices(photo_view, size=inv_sz_mix) if r.get('color')
                        ))
                rej_cols_mix = set(state.get('rejected_colors') or ())
                if rej_cols_mix and wanted_c:
                    wanted_c = [c for c in wanted_c if c not in rej_cols_mix]
                attached = choice_photos(wanted_c)
                if attached:
                    photo_prefix = attached
                    if (question is None and product.get('colors')
                            and not product_variants.requested(current)['colors']
                            and not any(line.get('color') for line in lines)
                            and not state.get('order_id')):
                        question = f'product.{focus}.color'
            # No-ad, no-photo Turn 1 where DecisionGateway inferred a catalog product by text
            # (e.g. "أريد اثنين تراكات عمر ثلاث سنوات لون وردي"): attach its photo so the buyer SEES it!
            elif (not accepted and not state.get('order_id') and not sent_image_urls
                  and not state.get('focus_source')
                  and messages and len(messages) == 1
                  and messages[-1].get('media_kind', 'text') == 'text'
                  and not messages[-1].get('ad')):
                wanted_c = product_variants.requested(current)['colors']
                attached = choice_photos(wanted_c)[:1]
                if attached:
                    photo_prefix = attached
                    turn1_no_ad_photo_match = True
        selected_size = direct_clothing_size(current)
        if not selected_size and purchase_selected(current) and not re.search(r'[؟?]|موجود|متوفر|يناسب|يرهم', current):
            sizes = product_variants.requested(current)['sizes']
            selected_size = sizes[0] if len(sizes) == 1 else ''
        if not selected_size and product and accepted and re.fullmatch(r'\d{2,3}(?:\.5)?|[2-6]xl|xl|xs|[sml]', clean):
            last_question = accepted[-1].get('question_key', '')
            if last_question == f'product.{focus}.size':
                selected_size = clean.upper()
        single_line = lines[0] if len(lines) == 1 else {}
        selected_color = direct_color(current)
        has_measurement = bool(single_line.get('size') or single_line.get('age_months') is not None or single_line.get('weight_kg'))
        age_just_provided = bool(product_variants.child_age(current) is not None and has_measurement)
        weight_just_provided = bool(product_variants.weight_answer(current) and single_line.get('weight_kg'))
        selection_completed = (
            (selected_size and single_line.get('size') == selected_size)
            or (selected_color and single_line.get('color') == selected_color and has_measurement)
            or age_just_provided
            or weight_just_provided
        )
        # Proactive basket enlargement happens STRICTLY AFTER BOOKING (mode == 'booked', cross-category).
        # Never distract the buyer with extra models before their first order is booked!
        repeat_offer = sales_intelligence.already_suggested(self.store.db, scope, state.get('order_id'))
        market = sales_intelligence.relevant(self.store.db, catalog, state, focus, current,
            order_confirmed=sales_intelligence.confirmation_accepted(self.store.db, scope, state),
            requested=bool(outcome.get('alternatives_requested')), history=messages[:-1],
            already_suggested=repeat_offer, offer_clearance=False, offer_basket_addon=False)
        matched_photo_only = bool(product and state.get('focus_source') == 'image'
                                  and messages[-1].get('media_kind') in {'image', 'video'}
                                  and (not current.strip() or checkout.is_confirmation(current)))
        if outcome.get('alternatives_requested') and self.product_photos:
            if outcome.get('all_models_requested'):
                search = current + '\n' + '\n'.join(m.get('text', '') for m in messages[-8:])
                matches = alternatives(catalog, focus, search, requested=True, limit=None, history_text=recent_cust_text_all)['matches']
                photos = [photo for match in matches for photo in
                          self.product_photos(catalog.get(match['product_id']), [])[:1]]
                context = dict(mode='continue', customer_message=current, recent_messages=messages,
                    recent_replies=accepted, question_field='product' if photos else None,
                    next_step=dict(field='product' if photos else None, options=[]), greeting=greeting,
                    amounts={}, action_results=dict(photos_attached=bool(photos)), copy_budget=145,
                    available_alternative_photos=len(photos))
                parts = self.write(context, catalog, scope, turn_id, snap['version'])
                return self.save(scope, key, reply_key, turn_id, snap['version'], [*photos, *parts])
            pitched_ids = [
                pid for pid in (outcome.get('pitched_product_ids') or [])
                if pid and pid != focus and pid in catalog.products
                and catalog.products[pid].get('status', 'active') == 'active'
                and product_albums.stock_state(catalog.products[pid]) == 'available'
                and (not asked_cats_now or is_garment(catalog.products[pid], asked_cats_now))
            ]
            if pitched_ids:
                matches = [dict(product_id=pid, colors=[]) for pid in pitched_ids[:4]]
            else:
                if market['offer_kind']:
                    parts = self.catalog_offer_parts(catalog, state, market)
                    return self.save(scope, key, reply_key, turn_id, snap['version'], parts)
                matches = (alternatives(catalog, focus, current, requested=True, history_text=recent_cust_text_all)['matches']
                           if product and not market['matches'] and not market['browse']
                           and accepted and accepted[-1].get('photo_offer_product') == focus
                           else market['matches'])
            if not matches:
                # 1) Remember models just offered in recent accepted replies (e.g. customer says "اريد صورهم")
                remembered_ids = []
                for prev in reversed(accepted[-5:]):
                    for pid in ((prev.get('pitched_product_ids') or []) + (prev.get('offered_match_ids') or [])):
                        if pid and pid != focus and pid not in remembered_ids and pid in catalog.products:
                            prod_c = catalog.products[pid]
                            if prod_c.get('status', 'active') == 'active' and product_albums.stock_state(prod_c) == 'available':
                                remembered_ids.append(pid)
                    if remembered_ids:
                        break
                if not remembered_ids:
                    recent_bot_text = checkout.normalized(' '.join(
                        p.get('text', '') for p in accepted[-3:] if p.get('type') == 'text'
                    ))
                    if recent_bot_text:
                        for pid, prod_c in catalog.products.items():
                            if pid == focus or prod_c.get('status', 'active') != 'active' or product_albums.stock_state(prod_c) != 'available':
                                continue
                            pname = checkout.normalized(prod_c.get('product_name') or '').strip()
                            if (len(pname) >= 5 and pname in recent_bot_text and pid not in remembered_ids
                                    and not self._generic_name(catalog, pid)):
                                remembered_ids.append(pid)
                if remembered_ids:
                    matches = [dict(product_id=pid, colors=[]) for pid in remembered_ids[:4]]
            if not matches:
                # 2) Re-run age/audience search across recent customer turns (plus what the bot just pitched!)
                # so short "ممكن صؤرهم" / "ؤينهم" keeps prior age/gender AND pitched category (e.g. تراكات وأطقم)
                recent_cust_text = '\n'.join(
                    m.get('text', '') for m in messages[-6:] if m.get('actor') == 'customer' and m.get('text')
                )
                recent_asst_text = '\n'.join(
                    m.get('text', '') for m in messages[-4:] if m.get('actor') == 'assistant' and m.get('text')
                )
                norm_cur = re.sub(r'الاتراك', 'التراك', (current or '').replace('ؤ', 'و'))
                pitch_query = norm_cur if catalog_profile.query_types(norm_cur) else f'{norm_cur}\n{recent_asst_text}'.strip()
                if recent_cust_text and recent_cust_text.strip() != current.strip():
                    re_market = sales_intelligence.relevant(
                        self.store.db, catalog, state, focus, recent_cust_text,
                        requested=True, history=messages[:-1],
                    )
                    matches = re_market.get('matches') or []
                if not matches and pitch_query and pitch_query != recent_cust_text:
                    re_market2 = sales_intelligence.relevant(
                        self.store.db, catalog, state, focus, pitch_query,
                        requested=True, history=messages[:-1],
                    )
                    matches = re_market2.get('matches') or []
                if not matches and scope.store in ('baraah-kids', 'nasmat-tifl'):
                    age_hits = self._age_matched_photos(catalog, pitch_query or recent_cust_text, messages, exclude_id=focus, limit=3)
                    if age_hits:
                        matches = [dict(product_id=p['product_id'], colors=[]) for p, _ in age_hits]
                if not matches and focus:
                    matches = alternatives(catalog, focus, recent_cust_text or current, requested=True, history_text=recent_cust_text_all)['matches']
            if asked_cats_now and matches:
                # «دزيلي قمصله» is never answered with the tracksuit we offered a moment ago.
                matches = [m for m in matches if is_garment(catalog.get(m['product_id']), asked_cats_now)] or [
                    dict(product_id=p['product_id'], colors=[])
                    for p, _ in self.options_for_need(scope, catalog, current, limit=4)[0] if p['product_id'] != focus]
            pictured = []
            for match in matches:
                photos = self.product_photos(catalog.get(match['product_id']), match.get('colors') or [])[:1]
                if photos:
                    pictured.append((match, photos[0]))
            parts = [photo for _, photo in pictured[:4]]
            if pictured and pictured[0][0].get('clearance'):
                match, photo = pictured[0]
                offer = self.addon_reference(catalog, state, match, photo) if len(pictured) == 1 else None
                caption = self.clearance_caption(match, add_to_order=bool(offer))
                if offer:
                    caption['clearance_addon'] = offer
                parts.insert(1, caption)
            if len(pictured) > 1 and len(lines) == 1 and state.get('purchase_event') and not state.get('order_id'):
                parts.append(dict(type='text', text='إذا عجبج واحد من هذني، گوليلي ياهو وأضيفه ويا الأول بنفس الطلب.'))
            elif pictured and not any(p.get('type') == 'text' for p in parts):
                alt_gender = self._customer_gender(scope, current, messages)
                if len(pictured) == 1:
                    single_prod = catalog.get(pictured[0][0]['product_id']) or {}
                    single_name = customer_copy.fact(single_prod.get('product_name') or '')
                    single_colors = customer_copy.fact(single_prod.get('colors') or '')
                    try:
                        _, single_pr, _ = pricing.terms(single_prod)
                        single_price = customer_copy.chat_amount(single_pr)
                    except Exception:
                        single_price = ''
                    color_bit = f'، الألوان المتوفرة: {single_colors}' if (single_colors and re.search(r'الوان|لون', clean)) else ''
                    price_bit = f' بـ{single_price}' if single_price else ''
                    label_bit = f'هذا هو {single_name}{price_bit}{color_bit}. ' if single_name else ''
                    if len(lines) == 1 and state.get('purchase_event') and not state.get('order_id'):
                        ask_txt = (f'{label_bit}تحب أضيفه ويا الأول بنفس الطلب أخي؟ 🌷'
                                   if alt_gender == 'male'
                                   else f'{label_bit}تحبين أضيفه ويا الأول بنفس الطلب حياتي؟ 🌷')
                    else:
                        is_age_prod = (single_prod.get('size_system') == 'age'
                                       or single_prod.get('audience') in {'boys', 'girls', 'children'})
                        known_ages = self._known_ages(scope) if is_age_prod else []
                        if known_ages:
                            ask_txt = f'{label_bit}{self._age_step(single_prod, known_ages, alt_gender)} 🌷'
                        elif is_age_prod:
                            ask_txt = (f'{label_bit}تحب نثبتلك هالموديل أخي، بس گوللي شكد العمر اللي يناسبك؟ 🌷'
                                       if alt_gender == 'male'
                                       else f'{label_bit}تحبين نثبتلج هالموديل حياتي، بس گوليلي شكد العمر اللي يناسبج؟ 🌷')
                        else:
                            ask_txt = (f'{label_bit}تحب نثبتلك هالموديل أخي، بس گوللي شنو القياس اللي يناسبك؟ 🌷'
                                       if alt_gender == 'male'
                                       else f'{label_bit}تحبين نثبتلج هالموديل حياتي، بس گوليلي شنو القياس اللي يناسبج؟ 🌷')
                else:
                    if state.get('order_id'):
                        bits = []
                        for m_pic, _ in pictured[:4]:
                            p_pic = catalog.get(m_pic['product_id']) or {}
                            nm_pic = customer_copy.fact(p_pic.get('product_name') or '')
                            try:
                                _, pr_pic, _ = pricing.terms(p_pic)
                                pr_pic_txt = customer_copy.chat_amount(pr_pic)
                            except Exception:
                                pr_pic_txt = ''
                            if nm_pic and pr_pic_txt:
                                bits.append(f'{nm_pic} ({pr_pic_txt})')
                            elif nm_pic:
                                bits.append(nm_pic)
                        summary_pic = '، '.join(bits)
                        if summary_pic:
                            ask_txt = (
                                f'المتوفر: {summary_pic} — وكلها تندز على نفس التوصيل بدون أي أجرة إضافية 🌷 يا موديل عجبك أكثر أخي؟'
                                if alt_gender == 'male'
                                else f'المتوفر: {summary_pic} — وكلها تندز على نفس التوصيل بدون أي أجرة إضافية 🌷 يا موديل عجبج أكثر حياتي؟'
                            )
                        else:
                            ask_txt = 'يا موديل عجبك أكثر أخي؟ 🌷' if alt_gender == 'male' else 'يا موديل عجبج أكثر حياتي؟ 🌷'
                    else:
                        ask_txt = 'يا موديل عجبك أكثر أخي؟ 🌷' if alt_gender == 'male' else 'يا موديل عجبج أكثر حياتي؟ 🌷'
                alt_part = dict(type='text', text=ask_txt, question_field='product', question_key='product', question_stage='alternatives')
                alt_part['offered_match_ids'] = [m['product_id'] for m, _ in pictured[:4]]
                if len(pictured) == 1:
                    alt_part['offered_single_product'] = pictured[0][0]['product_id']
                    if state.get('order_id'):
                        alt_part['post_booking_upsell'] = dict(
                            order_id=state['order_id'],
                            product_id=pictured[0][0]['product_id'],
                            price_iqd=single_pr if 'single_pr' in locals() else None,
                        )
                parts.append(alt_part)
            if not parts:
                alt_gender = self._customer_gender(scope, current, messages)
                no_alt_txt = ('حالياً ما متوفر عندي غير موديل يناسب هالطلب أخي 🌷 تحب أشوفلك خيار قريب؟'
                              if alt_gender == 'male'
                              else 'حالياً ما متوفر عندي غير موديل يناسب هالطلب عيوني 🌷 تحبين أشوفلج خيار قريب؟')
                held_q = self._held_piece_question(catalog, state, alt_gender)
                if held_q:
                    no_alt_txt = f'حالياً ما متوفر عندي غير موديل يناسب هالطلب 🌷 {held_q}'
                parts = [dict(type='text', text=no_alt_txt, question_field='purchase_intent' if held_q else 'product')]
            return self.save(scope, key, reply_key, turn_id, snap['version'], parts[:5])
        addon = None
        if market['opportunity'] in {'clearance_addon', 'basket_addon'} and market['matches']:
            match = market['matches'][0]
            photos = self.product_photos(catalog.get(match['product_id']), match['colors'] or [])[:1]
            allow_reg = (market['opportunity'] == 'basket_addon')
            if photos and (offer := self.addon_reference(
                catalog, state, match, photos[0],
                category=match.get('category'), allow_regular=allow_reg,
            )):
                addon = (match, photos[0], offer)
        photo_choice = outcome.get('photo_choice')
        if photo_choice and photo_choice['product_id'] != focus:
            photo_choice = None
        product_unresolved = not focus and not lines
        from .contact import declarations as _decl_contact
        has_contact_in_turn = bool(_decl_contact(current, state.get('contact') or {}))
        from .contact import says_already_sent, wrong_phone
        if (not photo_prefix and not state.get('order_id') and (focus or lines)
                and not (state.get('contact') or {}).get('phone')):
            bad = wrong_phone(current)
            if not bad and current.strip() and says_already_sent(current):
                bad = next(filter(None, (wrong_phone(m.get('text', '')) for m in reversed(messages[-8:])
                                         if m.get('actor') == 'customer')), '')
            if bad:
                # Saying «أثبتلك الطلب» here loses the sale: the order can never be saved with this number.
                rule = 'رقم الموبايل لازم 11 رقم ويبدي بـ07'
                text = (f'أخي الرقم {bad} بيه غلط، {rule}. دزلي الرقم الصحيح حتى أثبتلك الحجز 🌷'
                        if self._customer_gender(scope, current, messages) == 'male'
                        else f'عيوني الرقم {bad} بيه غلط، {rule}. دزيلي الرقم الصحيح حتى أثبتلج الحجز 🌷')
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=text, question_field='contact.phone', question_key='contact.phone')])
        if not photo_prefix and not state.get('order_id') and will_return(current):  # Never true beside a phone number.
            # Nothing after this goodbye: «دزيلي العنوان» here only pushes the customer away.
            text = ('تدلل أخي، براحتك. وقت ما ترجع راسلنا وبخدمتك 🌷'
                    if self._customer_gender(scope, current, messages) == 'male'
                    else 'تدللين عيوني، براحتج. وقت ما ترجعين راسلينا وبخدمتج 🌷')
            return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=text)])
        if product and not photo_prefix and not state.get('order_id') and not catalog_photo_request(current):
            gone = self._color_gone(scope, product, current, self._customer_gender(scope, current, messages) == 'male')
            if gone:
                return self.save(scope, key, reply_key, turn_id, snap['version'], [gone])
        # Task 9: Two child ages mentioned ("عمر 4 وعمر 7") -> propose 1 piece per age & exact total via pricing.py
        if (not state.get('order_id') and not photo_prefix and not has_contact_in_turn
                and len(product_variants.child_ages(current)) >= 2
                and store_flag_enabled(self.store.db, scope.store, 'sales_second_item_offer_enabled', default=True)):
            fee_two = None
            fees_map_two = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            if fees_map_two:
                prov_two = destination(current) or state['contact'].get('province') or state.get('quote_province')
                fee_two = fees_map_two.get(prov_two)
                if fee_two is None and len(set(fees_map_two.values())) == 1:
                    fee_two = next(iter(fees_map_two.values()))
            two_kids_parts = build_two_children_parts(
                self.store.db, scope.store, catalog, product, current,
                product_photos=self.product_photos, delivery_fee=fee_two,
                gender=self._customer_gender(scope, current, messages),
                wanted=self._last_named_garment(messages),
                pointed=(outcome.get('photo_choice') or {}).get('color', ''),
            )
            if two_kids_parts:
                return self.save(scope, key, reply_key, turn_id, snap['version'], two_kids_parts[:5])
        # Task 9: Second-item offer (max ONCE per conversation, never after refusal, only when real 2-piece offer exists)
        if (product and not state.get('order_id') and not photo_prefix
                and not has_contact_in_turn and not state['contact'].get('phone')
                and not photo_choice
                and 'price' not in requested_fields(current)
                and not re.search(r'(?:شكد|اشكد|بكم|بيش|سعر|توصيل|عرض|خصم)', clean)
                and not plan.get('answer')
                and len(lines) == 1 and sum(int(l.get('quantity') or 1) for l in lines) == 1
                and not any(f.startswith('cart.') for f in readiness['missing_fields'])
                and not readiness['conditions']
                and not any(declined_second_item(m.get('text') or '') for m in messages if m.get('actor') == 'customer')
                and not second_item_already_offered(accepted, state)
                and store_flag_enabled(self.store.db, scope.store, 'sales_second_item_offer_enabled', default=True)
                and real_two_piece_offer(product)):
            fee_sec = None
            fees_map_sec = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            if fees_map_sec:
                prov_sec = destination(current) or state['contact'].get('province') or state.get('quote_province')
                fee_sec = fees_map_sec.get(prov_sec)
                if fee_sec is None and len(set(fees_map_sec.values())) == 1:
                    fee_sec = next(iter(fees_map_sec.values()))
            sec_parts = build_second_item_offer_parts(
                self.store.db, scope.store, catalog, product, state,
                product_photos=self.product_photos, delivery_fee=fee_sec,
                gender=self._customer_gender(scope, current, messages),
            )
            if sec_parts:
                return self.save(scope, key, reply_key, turn_id, snap['version'], sec_parts[:5])
        # Task 4.3: General age/gender browsing query ("شنو عندكم لعمر X" / Turn-1 no-ad age inquiry):
        # return top 3-4 genuinely in-stock products ranked by 14d sales with photos and prices!
        age_q_rng = child_size_index.parse_age_range(current)
        age_q_y = product_variants.child_age(current)
        age_q_months = round(float(age_q_y) * 12) if age_q_y is not None else (age_q_rng[0] if age_q_rng else None)
        general_age_browse = bool(
            age_q_months is not None
            and not photo_prefix and not state.get('order_id')
            and (
                product_unresolved
                or (
                    re.search(r'(?:شنو|شعدكم|شنو\s+عدكم|شنو\s+عندكم|ممكن\s+اشوف|دزيلي).{0,22}(?:لعمر|عمر|بناتي|ولادي|موديلات)', clean)
                    and not (product and product_albums.stock_state(product) != 'available')
                )
            )
            and store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True)
        )
        if general_age_browse and self.product_photos:
            aud_q = catalog_profile.query_audience(current) or ''
            asked_cats_q = catalog_profile.query_types(current)
            req_cat_q = asked_cats_q[0] if len(asked_cats_q) == 1 else ''
            ranked_age = child_size_index.rank_alternatives(
                self.store.db, scope.store, catalog.products, known_facts=snap['data'].get('known_facts'),
                age_months=age_q_months, audience=aud_q, requested_category=req_cat_q,
                strict_category=bool(req_cat_q), limit=4,
            )
            if not aud_q and not req_cat_q:
                # "قماصل ولادي" then "٥ سنوات" is still a search for boys' jackets.
                ranked_age = [p for p, _ in self.options_for_need(scope, catalog, current, limit=4)[0]] or ranked_age
            age_hits = []
            seen_u_b = set()
            for p_r in ranked_age:
                phs = self.product_photos(p_r, [])[:1]
                if phs and phs[0].get('url') and phs[0]['url'] not in seen_u_b:
                    seen_u_b.add(phs[0]['url'])
                    age_hits.append((p_r, phs[0]))
            if age_hits:
                g_vis = self._customer_gender(scope, current, messages)
                summary_bits = []
                for prod_h, _ in age_hits:
                    nm = customer_copy.fact(prod_h.get('product_name') or '')
                    try:
                        _, pr, _ = pricing.terms(prod_h)
                        summary_bits.append(f'{nm} ({customer_copy.chat_amount(pr)})')
                    except Exception:
                        summary_bits.append(nm)
                lead = 'تدلل أخي، هاي أفضل الموديلات المتوفرة لهالعمر:' if g_vis == 'male' else 'تدللين حياتي، هاي أفضل الموديلات المتوفرة لهالعمر:'
                tail = 'يا موديل عجبك منهم؟' if g_vis == 'male' else 'يا موديل عجبج منهم؟'
                caption = f'{lead} ' + '، '.join(summary_bits) + f' 🌷 {tail}'
                parts_vis = [ph for _, ph in age_hits[:4]] + [dict(
                    type='text', text=caption, question_field='product', question_key='product',
                    question_stage='visual-age-browse',
                    offered_match_ids=[p['product_id'] for p, _ in age_hits[:4]],
                )]
                return self.save(scope, key, reply_key, turn_id, snap['version'], parts_vis[:5])
            elif product_unresolved:
                g_vis = self._customer_gender(scope, current, messages)
                nearest = child_size_index.closest_available_age_hint(catalog.products, age_q_months, audience=aud_q)
                near_bit = f' أقرب عمر متوفر عدنا حالياً هو {nearest}.' if nearest else ''
                q_no = 'تحب أشوفلك شي ثاني لهالعمر؟' if g_vis == 'male' else 'تحبين أشوفلج شي ثاني لهالعمر؟'
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f'حالياً ما عدنا موديل متوفر بالضبط لهالعمر.{near_bit} '
                                      f'{self._held_piece_question(catalog, state, g_vis) or q_no}',
                    question_field='product',
                )])
        if product and not photo_prefix and not state.get('order_id'):
            confirmed = self._confirmed_total(catalog, product, state, policy, current)
            if confirmed:
                field = str(outcome.get('question') or '')
                if field in {'contact.details', 'contact.phone', 'contact.address', 'contact.province'}:
                    ask = checkout_question(field, self._customer_gender(scope, current, messages),
                                            final_detail=field != 'contact.details')
                    confirmed = dict(confirmed, text=f"{confirmed['text']} {ask}", question_field=field, question_key=field)
                return self.save(scope, key, reply_key, turn_id, snap['version'], [confirmed])
        if self.product_photos and not photo_prefix and not state.get('order_id') and not state.get('cart'):
            priced = self._priced_alternative(catalog, focus, current, messages, accepted) if focus else None
            if priced:
                male_p = self._customer_gender(scope, current, messages) == 'male'
                ages = self._known_ages(scope)
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', text=f"{customer_copy.fact(priced['product_name'])} سعره "
                                      f'{customer_copy.chat_amount(pricing.terms(priced)[1])}. '
                                      + (self._age_step(priced, ages, 'male' if male_p else 'female') if ages
                                         else 'يعجبك؟' if male_p else 'يعجبج؟') + ' 🌷',
                    question_field='product', question_key='product', question_stage='alternatives',
                    offered_match_ids=[priced['product_id']], offered_single_product=priced['product_id'])])
            named = self._just_named_model(catalog, focus, current, messages, accepted)
            shots = self.product_photos(named, [])[:1] if named else []
            if shots:
                male_n = self._customer_gender(scope, current, messages) == 'male'
                ages = self._known_ages(scope)
                step = (self._age_step(named, ages, 'male' if male_n else 'female') if ages
                        else 'شكد عمر الطفل أخي؟' if male_n else 'شكد عمر الطفل حياتي؟')
                fabric = customer_copy.fact(named.get('fabric') or '') if 'fabric' in requested_fields(current) else ''
                if fabric:
                    step = f'قماشه {fabric}. {step}'
                return self.save(scope, key, reply_key, turn_id, snap['version'], shots + [dict(
                    type='text', text=f"هذا هو {customer_copy.fact(named['product_name'])}، سعره "
                                      f'{customer_copy.chat_amount(pricing.terms(named)[1])}. {step} 🌷',
                    question_field='product', question_key='product', question_stage='alternatives',
                    offered_match_ids=[named['product_id']], offered_single_product=named['product_id'])])
        # «دزلي» / «اريد اشوفهم», or «اي» to our offer of a picture, before any model was chosen:
        # show what fits, or say nothing fits. A text reply here only promises pictures.
        offered_photo = bool(accepted and re.search(r'(?:ا|أ)?دز(?:لك|لج)\s+(?:ال)?صور', accepted[-1].get('text') or ''))
        # «عندي موديلات للمدرسة، تحبين أدزلج صورهن؟» then «اي ياريت»: send them, never promise again.
        offered_models = bool(accepted and (offered_photo or re.search(r'(?:ا|أ)?شوف(?:لك|لج)', accepted[-1].get('text') or ''))
                              and re.search(r'موديلات|بدائل|بديل|موديل\s+ثاني', accepted[-1].get('text') or ''))
        if (product and offered_models and self.product_photos and not photo_prefix and not state.get('order_id')
                and any(YES_PLEASE.fullmatch(line.strip(' .،!؟?')) for line in clean.split('\n'))):
            # «ترهم لعمر 12»: the age we offered for, when the customer wrote only the number.
            pitched_age = product_variants.child_age(accepted[-1]['text']) if not self._known_ages(scope) else None
            need = f'{current}\nعمر {product_variants.age_text(pitched_age)}' if pitched_age else current
            rows = [(p, ph) for p, ph in self.options_for_need(scope, catalog, need, limit=8)[0]
                    if ph and p['product_id'] != focus]
            if 'مدرس' in accepted[-1]['text']:
                rows.sort(key=lambda row: 'مدرس' not in (row[0].get('product_name') or ''))
            if rows:
                return self.save(scope, key, reply_key, turn_id, snap['version'], self._offer_rows(
                    rows[:3], self._customer_gender(scope, current, messages) == 'male'))
        second = (self._second_model_offered(catalog, focus, accepted) if product and not photo_prefix
                  and not state.get('order_id') and self.product_photos and (SHOW_ME.fullmatch(clean) or SEND_IT.fullmatch(clean)
                  or any(YES_PLEASE.fullmatch(line.strip(' .،!؟?')) for line in clean.split('\n'))) else None)
        shots = self.product_photos(*second)[:1] if second else []
        if shots:
            other = second[0]
            male_s = self._customer_gender(scope, current, messages) == 'male'
            return self.save(scope, key, reply_key, turn_id, snap['version'], shots + [dict(
                type='text', text=f"هذا هو الموديل الثاني، {customer_copy.fact(other['product_name'])} بـ"
                                  f"{customer_copy.chat_amount(pricing.terms(other)[1])}، وألوانه {customer_copy.fact(other['colors'])}. "
                                  f"{'يعجبك؟' if male_s else 'يعجبج؟'} 🌷",
                question_field='product', question_key='product', question_stage='alternatives',
                offered_match_ids=[other['product_id']], offered_single_product=other['product_id'])])
        see_any = any(SEE_ANY.fullmatch(line.strip(' .،!؟?')) for line in clean.split('\n'))
        if (product_unresolved and self.product_photos and not photo_prefix and not state.get('order_id')
                and (SHOW_ME.fullmatch(clean) or see_any or (offered_photo and re.fullmatch(r'(?:اي|نعم|تمام|اوك|يا\s*ريت)', clean)))):
            rows, known = self.options_for_need(scope, catalog, current, limit=4)
            if not known and (rows := self._women_models(scope, catalog)):
                known = True
            unseen = [(p, ph) for p, ph in rows if ph and ph.get('url') and ph['url'] not in sent_image_urls]
            male_show = self._customer_gender(scope, current, messages) == 'male'
            if known and unseen:
                return self.save(scope, key, reply_key, turn_id, snap['version'], self._offer_rows(unseen, male_show))
            if known and not rows and not any(p.get('question_stage') == 'nothing-fits' for p in accepted[-6:]):
                return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                    type='text', question_field='product', question_stage='nothing-fits',
                    text='حالياً ما عندي موديل متوفر يناسب طلب' + ('ك أخي، تحب أشوفلك عمر أو نوع ثاني؟' if male_show
                                                                  else 'ج عيوني، تحبين أشوفلج عمر أو نوع ثاني؟'))])
        asking_other_colors = bool(
            re.search(r'(?:غير|ثان[يى]|اخر|أخر|بعد)\s*(?:ال)?لون|(?:اكو|عندكم|عدكم)\s+غير\s+(?:ال)?لون', checkout.normalized(current))
            and not re.search(r'صور[هة]?|دز[يى]|ارسل[يى]|اشوف|ورين[يى]|شوفين[يى]', checkout.normalized(current))
        )
        # Guard against re-sending the OLD focus product's photos when recent customer messages asked
        # for a DIFFERENT category or an age outside focus product's range (CONV #81 & CONV #82 Dec 16)!
        recent_focus_mismatch = False
        if product and not state.get('order_id') and (photo_text or plan.get('catalog_photos') or catalog_photo_request(current)):
            recent_c_blob = checkout.normalized('\n'.join(
                m.get('text', '') for m in messages[-4:] if m.get('actor') == 'customer' and m.get('text')
            )).replace('ؤ', 'و')
            recent_c_blob = re.sub(r'(?<!\w)الاتراك', 'التراك', recent_c_blob)
            rec_cats = catalog_profile.query_types(recent_c_blob)
            p_fam = catalog_profile.effective_family(product)
            if (rec_cats and p_fam and p_fam not in rec_cats
                    and not (set(rec_cats) & {'sets', 'tracksuits'} and p_fam in {'sets', 'tracksuits'})
                    and not (catalog_photo_request(current) and not asked_other_category and
                             re.search(r'صور\s+(?:كل\s+)?(?:ال)?الوان', clean))):
                recent_focus_mismatch = True
            elif product.get('selection_mode') == 'age':
                rec_age = product_variants.child_age(recent_c_blob)
                if rec_age is not None:
                    rec_lbl = f'{int(rec_age) if float(rec_age).is_integer() else rec_age} سنوات'
                    if product_variants.order_choice_error(product, 'size', rec_lbl):
                        recent_focus_mismatch = True
        if recent_focus_mismatch and self.product_photos and not purchase_selected(current):
            alt_hits = self._age_matched_photos(catalog, recent_c_blob, messages, exclude_id=focus, limit=3)
            if alt_hits:
                g_m = self._customer_gender(scope, current, messages)
                bits_m = []
                for pm, _ in alt_hits:
                    nm = customer_copy.fact(pm.get('product_name') or '')
                    try:
                        _, pr_m, _ = pricing.terms(pm)
                        bits_m.append(f'{nm} ({customer_copy.chat_amount(pr_m)})')
                    except Exception:
                        bits_m.append(nm)
                lead_m = 'تدلل أخي، هاي الموديلات المتوفرة:' if g_m == 'male' else 'تدللين حياتي، هاي الموديلات المتوفرة:'
                tail_m = 'يا موديل عجبك منهم حتى نثبته إلك؟' if g_m == 'male' else 'يا موديل عجبج منهم حتى نثبته إلج؟'
                parts_m = [ph for _, ph in alt_hits] + [dict(
                    type='text', text=f'{lead_m} ' + '، '.join(bits_m) + f' 🌷 {tail_m}',
                    question_field='product', question_key='product', question_stage='alternatives',
                    offered_match_ids=[pm['product_id'] for pm, _ in alt_hits],
                )]
                return self.save(scope, key, reply_key, turn_id, snap['version'], parts_m[:5])
        if (self.product_photos and product and not photo_prefix and not asking_other_colors
                and not wants_real_photo and not asked_other_category and not asked_second_model
                and not recent_focus_mismatch
                and product_albums.stock_state(product) == 'available'
                and (photo_text or plan.get('catalog_photos') or catalog_photo_request(current))):
            colors = product_variants.requested(photo_text or current)['colors']
            # PDF Page 4 & Test 4: When asking for color photos AND stating child age in the same message
            # (or having a saved child age), send ONLY colors actually stocked for that exact age and never re-ask age!
            stated_age_months = None
            if product.get('selection_mode') == 'age':
                cur_age_y = product_variants.child_age(current)
                if cur_age_y is not None:
                    stated_age_months = round(float(cur_age_y) * 12)
                else:
                    saved_age_st = state.get('stated_child_age_months')
                    if isinstance(saved_age_st, dict) and saved_age_st.get('product_id') == focus and saved_age_st.get('age_months'):
                        stated_age_months = int(saved_age_st['age_months'])
                    else:
                        stated_age_months = next((ln.get('age_months') for ln in lines if ln.get('product_id') == focus and ln.get('age_months')), None)
            if product.get('variant_stock'):
                inv_sz = (variant_inventory.size_key(product, age_months=stated_age_months)
                          if stated_age_months is not None and product.get('selection_mode') == 'age' else '')
                avail_colors = list(dict.fromkeys(
                    r['color'] for r in variant_inventory.choices(photo_view, size=inv_sz) if r.get('color')
                ))
            else:
                avail_colors = product_variants.colors(product.get('colors'))
            rej_cols_st = set(state.get('rejected_colors') or ())
            if rej_cols_st and not colors:
                avail_colors = [c for c in avail_colors if c not in rej_cols_st]
            photo_filter_colors = colors or (avail_colors if (stated_age_months is not None and product.get('variant_stock')) else [])
            photos = choice_photos(photo_filter_colors)
            color_key = f'product.{focus}.color'
            size_key = f'product.{focus}.size'
            if not photos:
                photos = [self.no_photo(colors)]
            else:
                gender = self._customer_gender(scope, current, messages)
                has_known_size = bool(
                    stated_age_months is not None
                    or (product.get('selection_mode') == 'age' and self._known_ages(scope))
                    or any(line.get('size') or line.get('age_months') or line.get('weight_kg') for line in lines)
                )
                if (len(avail_colors) >= 2 and not colors and not any(line.get('color') for line in lines)
                        and not any(part.get('question_key') == color_key for part in accepted)):
                    prompt = 'أي لون عجبج؟' if gender == 'female' else 'يا لون نختار؟'
                    photos = photos + [dict(type='text', text=prompt, question_field=color_key,
                                                 question_key=color_key, question_stage='photos')]
                elif (len(avail_colors) == 1
                        and not has_known_size
                        and not any(part.get('question_key') == size_key for part in accepted)):
                    single_name = avail_colors[0]
                    if product.get('selection_mode') == 'age' or scope.store in ('baraah-kids', 'nasmat-tifl'):
                        prompt = (f'متوفر باللون {single_name} فقط 🌷 شكد عمر الطفل حياتي حتى أشوفلج القياس المضبوط؟'
                                  if gender == 'female'
                                  else f'متوفر باللون {single_name} فقط 🌷 شكد عمر الطفل عيوني حتى أشوفلك القياس المضبوط؟')
                        q_field = size_key
                    elif product.get('size_system') != 'none':
                        prompt = (f'متوفر باللون {single_name} فقط 🌷 شنو القياس اللي تحتاجينه؟'
                                  if gender == 'female'
                                  else f'متوفر باللون {single_name} فقط 🌷 شنو القياس المطلوب؟')
                        q_field = size_key
                    else:
                        prompt = 'متوفر بهاللون فقط 🌷 تحبين نثبته الج؟' if gender == 'female' else 'متوفر بهاللون فقط 🌷 تحب نثبتلك إياه؟'
                        q_field = 'purchase_intent'
                    photos = photos + [dict(type='text', text=prompt, question_field=q_field,
                                                 question_key=size_key, question_stage='photos')]
            return self.save(scope, key, reply_key, turn_id, snap['version'], photos)
        requested=requested_fields(current)
        if (matched_photo_only and not requested and accepted
                and accepted[-1].get('question_field') in {'product', 'photo.reference'}):
            for message in reversed(messages[:-1][-8:]):
                if message['actor'] != 'customer':
                    if requested:
                        break
                    if re.search(r'صور[ةه]|سكرين', checkout.normalized(message.get('text', ''))):
                        continue
                    break
                previous = message.get('text', '')
                if message.get('media_kind') in {'image', 'video'}:
                    break
                if not previous.strip() or checkout.is_confirmation(previous):
                    continue
                fields = [field for field in requested_fields(previous)
                          if field not in POLICY_FIELDS and field not in {'price', 'wholesale'}]
                if not fields:
                    break
                requested = list(dict.fromkeys([*fields, *requested]))
        if matched_photo_only and not requested and not lines:
            requested.extend(['price', 'sizes'])
        if turn1_no_ad_photo_match and 'price' not in requested:
            requested.append('price')
        offer_question = bool(re.fullmatch(r'(?:شنو|شني|ما هو|ماهو)\s+(?:ال)?عرض(?:كم|ه)?', clean))
        if offer_question and 'price' not in requested:
            requested.append('price')
        age_words = r'عمر|شهر|سنوات|سنه|سنة'
        previous_text = messages[-2].get('text', '') if len(messages) > 1 else ''
        if (product and product.get('selection_mode') == 'age' and not requested
                and not purchase_selected(current) and not state.get('purchase_event') and (
                re.search(age_words, clean) or clean == 'يصير' and re.search(age_words, previous_text))):
            requested = ['sizes']
        quote = outcome.get('quote')
        missing = readiness['missing_fields']
        cart_missing = [field for field in missing if field.startswith(('cart.', 'catalog.'))]
        received = {field for field, source in state.get('contact_events', {}).items() if source == turn_id}
        if state['contact'].get('phone') and checkout.phone_number(current) == state['contact']['phone']:
            received.add('phone')
        contact_cue = bool(lines and state.get('purchase_event') and clean in {'الرقم', 'رقمي', 'العنوان', 'عنواني'})
        contact_turn = not requested and bool(received or contact_cue)
        purchase_turn = bool(lines and state.get('purchase_event') == turn_id and purchase_selected(current))
        confirmation = checkout.is_confirmation(current)
        acknowledgment = (confirmation or bool(lines and (
            clean in {'الو', 'الو عيني'} or re.fullmatch(
                r'تمام\s+(?:(?:عيني|عيوني|عمري|حبيبتي)\s+)?(?:هذا|هاي)\s+(?:ال)?(?:تراك|اتراك|طقم|موديل|قطع[ةه])', clean)
        ))) and not purchase_turn and not requested
        mentioned = product_variants.requested(current)['colors'] if lines else []
        selected = bool(mentioned and all(color in {row.get('color') for row in lines} for color in mentioned)
                        and not re.search(r'متوفر|موجود|[؟?]|(?<!\w)(?:لو|او)(?!\w)', current))
        repeat_selection = bool(lines and state.get('purchase_event') and clean in
                                {'حسب قياسي','على قياسي','نفس قياسي','على نفس قياسي'})
        one_piece = (sum(row['quantity'] for row in lines) == 1 and
                     bool(re.fullmatch(r'(?:لا\s+)?(?:(?:عيني|عيوني|عمري|حبيبتي)\s+)?(?:بس|فقط)\s+(?:واحد[هة]?|قطعه|قطعة)', clean)))
        previous_reply = accepted[-1] if accepted else {}
        weight_question = (previous_reply.get('text', '')
                           if previous_reply.get('question_key') == f'product.{focus}.weight_kg' else '')
        saved_weights = {line.get('weight_kg') or line.get('size') for line in lines
                         if line['product_id'] == focus and (line.get('weight_kg') or line.get('size_source_kind') == 'weight')}
        labels = product_variants.garment_labels(product)
        asked_labels = set(product_variants.requested(current)['sizes']).intersection(labels)
        if not asked_labels and product_variants.requested(current)['colors']:
            asked_labels = {line['size'] for line in lines if line['product_id'] == focus and line.get('size') in labels}
        saved_weight = next(iter(saved_weights)) if len(saved_weights) == 1 and (asked_labels or sales_answers.fit_question(current)) else None
        fit = weight_fit(product, current, weight_question, saved_weight=saved_weight) if not purchase_turn else None
        fit_stock = product_albums.stock_state(product) if fit else None
        tracked = bool(product and product.get('variant_stock'))
        inventory_feedback = outcome.get('variant_stock_feedback')
        requested_color, requested_size = variant_inventory.target(current) if tracked else ('', '')
        selected_line = next((line for line in lines if line['product_id'] == focus), {})
        chosen_color = variant_inventory.color_key(requested_color or selected_line.get('color'))
        chosen_size = (variant_inventory.size_key(product, requested_size) if requested_size
                       else variant_inventory.line_key(product, selected_line)[1]) if tracked else ''
        stock_rows = (variant_inventory.choices(product) if tracked
                      and product_albums.stock_state(product) == 'available' else [])
        if tracked and fit and stock_rows and (chosen_color or chosen_size) and not variant_inventory.choices(
                product, color=chosen_color, size=chosen_size):
            fit_stock = 'out'
        wanted_colors = product_variants.requested(current)['colors']
        label_availability = None
        if asked_labels and product_albums.stock_state(product) == 'available':
            offered = product_variants.colors(product.get('colors'))
            checked_colors = wanted_colors or ([selected_line['color']] if selected_line.get('color') else [])
            available = (all(variant_inventory.choices(product, color=color, size=label)
                             for color in checked_colors or [''] for label in sorted(asked_labels)) if tracked
                         else all(color in offered for color in checked_colors))
            label_availability = dict(labels=sorted(asked_labels), available=bool(available),
                                      weight_compatible=fit['within_catalog_range'] if fit else None,
                                      weight_was_asked=bool(product_variants.weight_answer(current) or sales_answers.fit_question(current)))
        needs_weight = bool(product and product.get('selection_mode') == 'weight'
                            and not product_variants.is_free_size_product(product) and clothing_size_label(current)
                            and state.get('stated_clothing_size', {}).get('product_id') == focus
                            and not any(line.get('product_id') == focus and (
                                line.get('weight_kg') or line.get('size_source_kind') == 'weight') for line in lines))
        photo_quote_pending = any(condition.get('kind') == 'photo_quote' for condition in readiness['conditions'])
        price_pending = photo_quote_pending or any(condition.get('kind') == 'price' for condition in readiness['conditions'])
        requested_offer = price_request(current)
        quantity_objection = bool(state.get('price_request') and quantity_pushback(current))
        bargaining = bool(photo_quote_pending or requested_offer or state.get('price_request') and pushback(current) or
                          price_pending and (contact_turn or purchase_turn or confirmation or selected or
                                             'price' in requested or destination(current)))
        quantity = sales_playbook.requested_quantity(current) or quoted_offer_quantity(current)
        if not quantity and 'delivery_fee' in requested and re.search(r'قطعه?\s+وحد[هة]|القطع[ةه]\b', clean):
            quantity = 1
        price_question = 'price' in requested and set(requested) <= {'price', 'delivery_fee'}
        different_quantity = bool(quote and quantity and quantity != sum(line['quantity'] for line in lines))
        per_piece = bool(quote and sum(line['quantity'] for line in lines) > 1 and
                         re.search(r'سعر\s*(?:القطع[ةه]|الوحد[ةه])|للقطع[ةه]|للواحد[ةه]', clean))
        if different_quantity or per_piece:
            price_question = False  # A hypothetical quantity is not the current cart price.
        quantity_enquiry = bool(quantity and 'price' in requested and not bargaining)
        quote_turn = bool(quote and not state.get('order_id') and (bargaining or price_question and not quantity_enquiry))
        if market['opportunity'] == 'price_hesitation' and market['matches'] and not bargaining:
            quote_turn = False  # A cheaper option gets its own price, separate from the current cart quote.
        price_units = retail_price = None
        promotion = None
        product_free_delivery = False
        product_fee = None
        free_quantity = None
        if product and all(line['product_id'] == focus for line in lines) and not state.get('order_id'):
            free_quantity, product_fee = pricing.delivery_terms(product)
        if product and ('price' in requested or 'delivery_fee' in requested) and not state.get('order_id'):
            try:
                price_units, retail_price, _ = pricing.terms(product)
                shipping_count = quantity or sum(line['quantity'] for line in lines) or price_units
                product_free_delivery = bool(free_quantity and shipping_count >= free_quantity)
                if (price_question or matched_photo_only) and not bargaining and not state.get('purchase_event') and not (quantity and quantity > 1) and (
                        not quote_turn or sum(line['quantity'] for line in lines) == 1):
                    promotion = next(iter(pricing.offer_tiers(product)), None)
            except ValueError:
                pass
        references = [fact for fact in plan.get('facts', []) if fact['product_id'] in (focus, '@store')]
        if contact_turn or acknowledgment:
            references = []
        if requested:
            relevant = set(requested) | ({'offer'} if 'price' in requested else set())
            references = [fact for fact in references if fact['field'] in relevant]
        for field in requested:
            pid='@store' if field in POLICY_FIELDS else focus
            if pid and not any(f['field']==field and f['product_id']==pid for f in references):
                references.append(dict(product_id=pid,field=field))
        allowed_facts = []
        for fact in references:
            if not isinstance(fact,dict) or set(fact)-{'product_id','field'}:
                raise ValueError('invalid_fact_reference')
            field=fact['field']
            if field not in FACT_FIELDS:
                raise ValueError('unsupported_fact_field')
            if quote_turn and (field == 'price' or field == 'delivery_fee' and quote.get('delivery_fee') is not None):
                continue  # The payable quote is authoritative for these amounts.
            fact_value=resolve_fact(catalog,fact['product_id'],field,policy)
            if fact_value is None:
                # An empty general-purpose field is not evidence that a specific answer is missing.
                if field in {'description','notes'} or field not in requested:continue
                missing = dict(action='missing_fact',product_id=fact['product_id'],field=field)
                # Only consult backup when the missing fact belongs to a DIFFERENT product than `focus`
                # and `focus` actually has that fact in the catalog; consulting when `fact['product_id'] == focus`
                # or `field in POLICY_FIELDS` can never populate a missing catalog fact.
                focus_candidate = (resolve_fact(catalog, focus, field, policy)
                                   if focus and fact['product_id'] != focus and field not in POLICY_FIELDS else None)
                if self.backup and focus_candidate is not None:
                    relevant_ids = {pid for pid in (focus, fact['product_id']) if pid and pid != '@store'}
                    relevant_ids.update(line['product_id'] for line in state['cart'])
                    review = dict(state=state, event=messages[-1] if messages else {},
                                  recent_messages=messages, recent_replies=accepted, policies=policy,
                                  products=[catalog.get(pid) for pid in sorted(relevant_ids)], missing_fact=missing)
                    try:
                        advice = consult(self.store, scope, turn_id, snap['version'], 'fact', self.backup,
                                         review, 'requested_catalog_fact_missing', plan,
                                         history_loader=self.history_loader)
                    except BackupFailed:
                        advice = None  # Preserve the existing factual review and question record.
                    if advice:
                        fact_value = focus_candidate
                        fact = dict(product_id=focus, field=field)
                        outcome = dict(outcome, consultant_guidance=advice)
                if fact_value is None:
                    return missing
            if not any(f['field']==fact_value['field'] and f['product_id']==fact['product_id'] for f in allowed_facts):
                allowed_facts.append(dict(product_id=fact['product_id'],**fact_value))
        size_explanation_requested = bool(not purchase_turn and (
            mentions_free_size(current) or 'sizes' in requested and re.search(
                r'[؟?]|شكد|شنو|شلون|يرهم|يناسب|قياساته|مقاساته', checkout.normalized(current))))
        free_size = product_variants.is_free_size_product(product)
        omit_free_size_explanation = bool(free_size and not size_explanation_requested and (
            any(part.get('size_explained_for') == focus for part in accepted)
            or self.store.db.execute(
                """SELECT 1 FROM sales_v2_outbox WHERE scope=? AND status='accepted'
                   AND json_extract(payload, '$.size_explained_for')=? LIMIT 1""", (scope.key, focus)
            ).fetchone()
        ))
        question_records=[json.loads(row[0]) for row in self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' AND instr(payload,'question_field')>0 ORDER BY id DESC",(scope.key,)).fetchall()]
        photo_stage = ''
        if product_unresolved:
            # Policy-only follow-ups and acknowledgments can continue while a photo is pending.
            photo_questions = [p for p in question_records if p.get('question_field')=='product']
            needs_product = bool(set(requested).difference(POLICY_FIELDS)
                                 or re.search(r'اريد|اطلب|احجز|اخذ|اشتري|بدله|دشداش|هالموديل|هذا\s+الموديل', clean))
            already_requested_for_item = any(p.get('question_stage')=='product-detail' for p in photo_questions)
            policy_only = bool(requested and not needs_product)
            question = ('product' if not market['matches'] and not policy_only and
                        (not photo_questions or needs_product and not already_requested_for_item) else None)
            if question:
                photo_stage = 'product-detail' if needs_product else 'product-opening'
        if question is None and not readiness['conditions']:
            question=next((f for f in readiness['missing_fields'] if f.startswith('cart.') and f.endswith(('.color','.size','.age_months','.weight_kg'))),None)
            if product and product.get('selection_mode') == 'weight' and not fit:
                question = next((f for f in cart_missing if f.endswith(('.size', '.weight_kg'))), question)
        if question in (None, 'cart') and not snap['data']['cart'] and focus:
            product=catalog.get(focus)
            if product.get('sizes') and product.get('size_system')!='none':
                question=f'product.{focus}.size'
            elif product.get('colors'):
                question=f'product.{focus}.color'
        if (not readiness['conditions'] and snap['data']['cart'] and snap['data'].get('purchase_event')
                and not any(f.startswith('cart.') for f in readiness['missing_fields'])):
            if {'contact.phone','contact.address'}.issubset(readiness['missing_fields']):question='contact.details'
            elif question is None:
                question=next((f for f in readiness['missing_fields'] if f.startswith('contact.')),None)
        # Never end in a dead end when the customer JUST completed choosing their item (color + size/age/weight):
        # ask to confirm booking (purchase_intent) so the sale keeps moving forward!
        if (question is None and not state.get('order_id') and not readiness['conditions']
                and snap['data']['cart'] and not any(f.startswith('cart.') for f in readiness['missing_fields'])
                and (selected or age_just_provided or weight_just_provided)
                and not acknowledgment and not only_same_day_question(current)):
            question = 'purchase_intent'
        # On single-color products (e.g. P038 black only), NEVER waste Turn 1 asking "يناسبج هذا اللون؟":
        # advance straight to age/size (or purchase_intent if measurement is already known)!
        if product and question and question.endswith('.color') and not state.get('order_id'):
            single_c_opts = (list(dict.fromkeys(r['color'] for r in variant_inventory.choices(product) if r.get('color')))
                             if product.get('variant_stock') else product_variants.colors(product.get('colors')))
            if len(single_c_opts) == 1:
                if product.get('sizes') and product.get('size_system') != 'none' and not has_measurement:
                    question = f'product.{focus}.weight_kg' if product.get('selection_mode') == 'weight' else f'product.{focus}.size'
                elif has_measurement:
                    question = 'contact.details' if state.get('purchase_event') else 'purchase_intent'
        feedback = outcome.get('business_feedback')
        palette = next((c for c in readiness['conditions'] if c.get('kind') == 'palette'
                        and c.get('product_id') == focus), None)
        if palette and (palette['event_id'] == turn_id or contact_turn or acknowledgment):
            feedback = dict(palette, reply_to_contact=bool(contact_turn and accepted))
        if not feedback and set(requested).intersection({'sizes', 'colors'}) and not contact_turn:
            feedback = next((c for c in readiness['conditions'] if c.get('kind') == 'choice'), None)
        recommendations=choice_alternatives(catalog,feedback) if feedback else alternatives(catalog,focus,current)
        if not feedback and (market['requested'] or market['opportunity']):
            recommendations = dict(matches=market['matches'], searched=True)
        if feedback:
            question=('alternative.'+feedback['product_id']) if recommendations['matches'] else None
            if feedback.get('kind') == 'palette':
                question = 'product.' + feedback['product_id'] + '.color'
        stage = photo_stage
        if feedback and feedback.get('kind') == 'palette' and contact_turn:
            stage = 'replacement-color'
        if (feedback and product and product.get('selection_mode') == 'age'
                and feedback.get('field') in {'size', 'age_months'}
                and not state.get('order_id') and not photo_prefix
                and self.product_photos):
            has_rec_photos = bool(recommendations and recommendations.get('matches')
                                  and any(self.product_photos(catalog.get(m['product_id']), []) for m in recommendations['matches']))
            if not has_rec_photos:
                age_hits = self._age_matched_photos(catalog, current, messages, exclude_id=focus, limit=3)
                if age_hits:
                    recommendations = {'matches': [{'product_id': p['product_id']} for p, _ in age_hits]}
                    has_rec_photos = True
            if has_rec_photos:
                stage = 'fit-alternatives'
                question = 'alternatives.photos'
        if not state.get('order_id') and not feedback and (contact_turn or purchase_turn or selected or fit or one_piece):
            stage = 'contact' if contact_turn else 'selection' if purchase_turn or selected else 'fit'
            if contact_cue and not received:
                stage = 'contact-cue'
            elif one_piece:
                stage = 'quantity'
            if not contact_turn and purchase_turn and checkout.explicit_purchase(current):
                stage = 'checkout'
            if contact_turn and lines and (state.get('purchase_event') or received):
                question = next((field for field in ('contact.phone', 'contact.address', 'contact.province')
                                 if field in missing), question)
                if not any(field.startswith('contact.') for field in missing) and cart_missing:
                    question = cart_missing[0]
            elif one_piece:
                question = next((field for field in cart_missing if field.endswith('.color')), question)
            elif fit and fit['within_catalog_range']:
                question = (None if fit_stock == 'out' else
                            next((field for field in cart_missing if field.endswith('.color')), question))
                if (fit_stock == 'available' and question is None and lines and not cart_missing and not readiness['conditions']
                        and not state.get('purchase_event')):
                    question = 'purchase_intent'
            elif selected and not cart_missing and not readiness['conditions'] and not state.get('purchase_event'):
                pending_purchase = any(p.get('question_field') == 'purchase_intent' and p.get('cart_key') == digest(lines)
                                       for p in accepted)
                question = ('purchase_intent' if pending_purchase else
                            'contact.details' if {'contact.phone', 'contact.address'} <= set(missing) else
                            next((f for f in ('contact.phone', 'contact.address', 'contact.province') if f in missing),
                                 'purchase_intent'))
        if acknowledgment and not quote_turn:
            # An acknowledgment alone did not answer a pending color or size question.
            # A new purchase confirmation can move directly to the contact step.
            if state.get('purchase_event') == turn_id and not cart_missing:
                stage = 'checkout-confirmed' if question and question.startswith('contact.') else 'selection'
            elif question and not question.startswith('contact.'):
                question = None
        if quote_turn and price_pending:
            if quote.get('total') is not None:
                question = 'price.accept'
                stage = 'price-selecting' if cart_missing else 'price-ready'
                ask = state.get('price_request') or {}
                stage += f':{ask.get("basis")}:{ask.get("amount")}'
                if requested_offer and requested_offer.get('discretionary'):
                    stage += ':discount-followup'
            elif not (contact_turn and question in {'contact.address', 'contact.province'}):
                question = 'quote.province'
                if quantity_objection:
                    stage = 'price-quantity'
        if fit and not fit['within_catalog_range'] and not feedback:
            alt_recs = alternatives(catalog, focus, current, requested=True, history_text=recent_cust_text_all) if product else {'matches': []}
            can_send_alt = bool(self.product_photos and any(
                self.product_photos(catalog.get(match['product_id']), []) for match in alt_recs.get('matches', [])))
            if can_send_alt:
                recommendations = alt_recs
                question = 'alternatives.photos'
                stage = 'fit-alternatives'
            else:
                question = None
        # Mirror instant visual rescue for kids age-mode items (CONV #2 "سنة ونص" on 3-7y,
        # CONV #29 "عمر 7 سنوات" on 2-6y): when the buyer's child age is outside this model's range
        # (or out of warehouse stock), immediately attach 2-3 real photos of in-stock models for that exact age!
        if (product and product.get('selection_mode') == 'age' and not state.get('order_id')
                and not photo_prefix and not quote_turn
                and len(lines) <= 1 and len(product_variants.child_ages(current)) <= 1):
            asked_age_y = product_variants.child_age(current)
            said_child = child_size_index.child_audience(update_known_facts({}, current))
            wrong_gender = bool(said_child and product.get('audience') in {'girls', 'boys'}
                                and product.get('audience') != said_child)
            if asked_age_y is None and wrong_gender:
                known = (state.get('known_facts') or {}).get('children') or []
                if known and known[-1].get('age_months'):
                    asked_age_y = known[-1]['age_months'] / 12
            if asked_age_y is not None:
                asked_age_m = round(float(asked_age_y) * 12)
                asked_age_lbl = f'{int(asked_age_y) if float(asked_age_y).is_integer() else asked_age_y} سنوات'
                age_out = False
                if product.get('variant_stock'):
                    inv_sz = variant_inventory.size_key(product, age_months=asked_age_m)
                    if not variant_inventory.choices(product, size=inv_sz):
                        age_out = True
                elif product_variants.order_choice_error(product, 'size', asked_age_lbl) or not child_size_index.available_for_age(product, asked_age_m):
                    age_out = True
                if age_out or wrong_gender:
                    mandatory_alt = store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True)
                    age_fb = dict(product_id=focus, field='age_months', requested=asked_age_m)
                    declined_now = self.declined_models(scope, catalog)
                    ranked_alt = (
                        child_size_index.rank_alternatives(
                            self.store.db, scope.store,
                            {pid: p for pid, p in catalog.products.items() if pid not in declined_now},
                            known_facts=snap['data'].get('known_facts'),
                            source_product=product, age_months=asked_age_m, limit=3,
                        )
                        if mandatory_alt else []
                    )
                    if ranked_alt and any(p.get('shown_alternatives') == [c['product_id'] for c in ranked_alt] for p in accepted[-6:]):
                        ranked_alt = []  # The same list again answers nothing; let the writer read what they said.
                        mandatory_alt = False  # They exist and were shown: «ما متوفر بديل» would be false.
                    if ranked_alt and self.product_photos:
                        alt_photos = []
                        alt_bits = []
                        alt_ids = []
                        alt_prods_meta = []
                        for cand in ranked_alt:
                            phs = self.product_photos(cand, [])[:1]
                            if phs and phs[0].get('url') and phs[0]['url'] not in sent_image_urls:
                                alt_photos.append(dict(phs[0]))
                                alt_prods_meta.append(dict(
                                    product_id=cand['product_id'],
                                    product_name=cand.get('product_name') or '',
                                ))
                            alt_ids.append(cand['product_id'])
                            nm_a = customer_copy.fact(cand.get('product_name') or '') or cand['product_id']
                            try:
                                _, pr_a, _ = pricing.terms(cand)
                                alt_bits.append(f'{nm_a} ({customer_copy.chat_amount(pr_a)})')
                            except Exception:
                                alt_bits.append(nm_a)
                        src_nm = customer_copy.fact(product.get('product_name') or '') or 'هالموديل'
                        g_ao = self._customer_gender(scope, current, messages)
                        q_ao = 'يا موديل يعجبك منهم؟' if g_ao == 'male' else 'يا موديل يعجبج منهم؟'
                        miss = ('مو لهالجنس' if wrong_gender else f'مو متوفر لعمر {product_variants.age_text(asked_age_y)}')
                        txt_ao = f'{src_nm} {miss}، بس عدنا بدائل متوفرة لهالعمر: {"، ".join(alt_bits)} 🌷 {q_ao}'
                        if (not child_fit.has_cut_data(product)
                                and child_fit.status(product, asked_age_m, child_size_index.product_age_range(product)) == 'near'):
                            body_q = child_fit.BODY_QUESTION_MALE if g_ao == 'male' else child_fit.BODY_QUESTION
                            fabric = customer_copy.fact(product.get('fabric')) if 'fabric' in requested else ''
                            lead = f'قماش {src_nm}: {fabric}. ' if fabric else ''
                            fees_ao = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
                            if 'delivery_fee' in requested and len(set(fees_ao.values())) == 1:
                                try:
                                    price_ao = f'{src_nm} سعره {customer_copy.chat_amount(pricing.terms(product)[1])} و'
                                except Exception:
                                    price_ao = ''
                                lead += (price_ao if 'price' in requested else '') + (
                                    f'التوصيل {customer_copy.chat_amount(next(iter(fees_ao.values())))}. ')
                            txt_ao = lead + (f'لعمر {product_variants.age_text(asked_age_y)} عدنا بدائل متوفرة: {"، ".join(alt_bits)} 🌷 '
                                      f'وإذا تريدين {src_nm} نفسه، {body_q}')
                            self._register_fit_question(scope, product, current)
                            written_alt = [dict(type='text', text=txt_ao, question_field='product', question_key='product',
                                                question_stage='alternatives', shown_alternatives=alt_ids,
                                                offered_match_ids=alt_ids)]
                            return self.save(scope, key, reply_key, turn_id, snap['version'],
                                             [*alt_photos[:3], *written_alt][:5])
                        alt_ctx = dict(
                            mode='continue', customer_message=current, recent_messages=messages,
                            recent_replies=accepted, question_field='product',
                            next_step=dict(field='product', options=[]), greeting=greeting,
                            amounts={}, copy_budget=230,
                            action_results=dict(
                                order_saved=False, store_id=scope.store,
                                photos_attached=bool(alt_photos),
                                attached_alternative_photos=bool(alt_photos),
                            ),
                            attached_alternative_products=alt_prods_meta,
                            available_alternative_photos=len(alt_photos),
                            product_facts={},
                            hybrid_sales_playbook=hybrid_playbook.build_playbook(
                                current, store_id=scope.store, state=state, product=product, policy=policy,
                                catalog_stock=product_albums.stock_state(product), question='product',
                                amounts={}, recent_messages=messages, catalog=catalog,
                            ),
                        )
                        try:
                            raw_alt = self.writer(alt_ctx)
                            written_alt = self.validate_parts(raw_alt, alt_ctx, catalog, getattr(type(self.writer), 'structured_sales', False))
                            written_alt = [dict(p) for p in written_alt if isinstance(p, dict) and p.get('type') == 'text']
                            if not written_alt:
                                raise DecisionRejected('empty_alt_reply')
                            written_alt[-1].update(
                                question_field='product', question_key='product',
                                question_stage='alternatives', shown_alternatives=alt_ids, offered_match_ids=alt_ids,
                            )
                        except (ValueError, DecisionRejected, DecisionUnavailable):
                            written_alt = [dict(
                                type='text', text=txt_ao, question_field='product', question_key='product',
                                question_stage='alternatives', shown_alternatives=alt_ids, offered_match_ids=alt_ids,
                            )]
                        return self.save(scope, key, reply_key, turn_id, snap['version'], [*alt_photos[:3], *written_alt][:5])
                    if mandatory_alt and not ranked_alt:
                        g_ao = self._customer_gender(scope, current, messages)
                        nearest = child_size_index.closest_available_age_hint(catalog.products, asked_age_m)
                        near_bit = f' أقرب عمر متوفر عدنا حالياً هو {nearest}.' if nearest else ''
                        src_nm = customer_copy.fact(product.get('product_name') or '') or 'هالموديل'
                        q_ao = 'تحب أشوفلك شي ثاني لهالعمر؟' if g_ao == 'male' else 'تحبين أشوفلج شي ثاني لهالعمر؟'
                        held_q = self._held_piece_question(catalog, state, g_ao)
                        txt_ao = f'{src_nm} مو ضمن قياساته عمر {product_variants.age_text(asked_age_y)}، وحالياً ما متوفر بديل بالضبط لهالعمر.{near_bit} {held_q or q_ao}'
                        return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(
                            type='text', text=txt_ao, question_field='purchase_intent' if held_q else 'product')])
                    alt_recs = choice_alternatives(catalog, age_fb)
                    can_send_alt = bool(self.product_photos and any(
                        self.product_photos(catalog.get(match['product_id']), [])
                        for match in alt_recs.get('matches', [])
                    ))
                    if not can_send_alt and self.product_photos:
                        age_hits = self._age_matched_photos(catalog, current, messages, exclude_id=focus, limit=3)
                        if age_hits:
                            alt_recs = {'matches': [{'product_id': p['product_id']} for p, _ in age_hits]}
                            can_send_alt = True
                    if can_send_alt:
                        recommendations = alt_recs
                        question = 'alternatives.photos'
                        stage = 'fit-alternatives'
        # Task 4.2: Requested color out of stock on focused product -> offer available colors of same model
        # AND/OR 2-3 genuinely in-stock alternative products with photos!
        if (product and not state.get('order_id') and not photo_prefix and not quote_turn
                and not photo_choice
                # The only colour a model has was filled in by us, not chosen by the customer.
                and not any(l.get('color') and not (l['product_id'] == focus and len(product_variants.colors(product.get('colors'))) == 1)
                            for l in lines)
                and not re.search(r'غير\s+لون|الوان\s+(?:ثاني|اخر|غير)', clean)
                and store_flag_enabled(self.store.db, scope.store, 'sales_mandatory_alternatives_enabled', default=True)):
            asked_cols = product_variants.requested(current)['colors']
            if asked_cols:
                if product.get('variant_stock'):
                    stocked_cols = list(dict.fromkeys(
                        r['color'] for r in product['variant_stock']
                        if isinstance(r, dict) and int(r.get('quantity') or 0) > 0 and r.get('color')
                    ))
                else:
                    stocked_cols = product_variants.colors(product.get('colors') or '') if product_albums.stock_state(product) == 'available' else []
                stocked_keys = {variant_inventory.color_key(c) for c in stocked_cols}
                missing_cols = [
                    c for c in asked_cols
                    if variant_inventory.color_key(c) not in stocked_keys
                    and product_variants.order_choice_error(product, 'color', c)
                ]
                if missing_cols and len(missing_cols) == len(asked_cols):
                    req_age_y = product_variants.child_age(current)
                    req_age_m = round(float(req_age_y) * 12) if req_age_y is not None else None
                    ages_co = self._known_ages(scope)
                    if req_age_m is None and len(ages_co) == 1:
                        req_age_m = ages_co[0]
                    alt_cands = child_size_index.rank_alternatives(
                        self.store.db, scope.store, catalog.products, known_facts=snap['data'].get('known_facts'),
                        source_product=product, age_months=req_age_m,
                        requested_color=missing_cols[0], limit=3,
                    )
                    # «لون احمر» and another model has it: name that one first instead of a flat "not available".
                    wanted_key = variant_inventory.color_key(missing_cols[0])
                    has_it = [cand for cand in alt_cands if wanted_key in {
                        variant_inventory.color_key(c) for c in ([r['color'] for r in cand['variant_stock'] if int(r.get('quantity') or 0) > 0 and r.get('color')]
                                                                 if cand.get('variant_stock') else product_variants.colors(cand.get('colors') or ''))}]
                    alt_cands = has_it or alt_cands
                    alt_photos = []
                    alt_bits = []
                    alt_ids = []
                    for cand in alt_cands:
                        phs = self.product_photos(cand, [missing_cols[0]])[:1] if self.product_photos else []
                        if not phs and self.product_photos:
                            phs = self.product_photos(cand, [])[:1]
                        if phs and phs[0].get('url'):
                            alt_photos.append(dict(phs[0]))
                        alt_ids.append(cand['product_id'])
                        nm_c = customer_copy.fact(cand.get('product_name') or '') or cand['product_id']
                        try:
                            _, pr_c, _ = pricing.terms(cand)
                            alt_bits.append(f'{nm_c} ({customer_copy.chat_amount(pr_c)})')
                        except Exception:
                            alt_bits.append(nm_c)
                    g_co = self._customer_gender(scope, current, messages)
                    src_nm = customer_copy.fact(product.get('product_name') or '') or 'هالموديل'
                    same_col_bit = f' بس متوفر من نفس الموديل لون {" و".join(stocked_cols[:3])}' if stocked_cols else ''
                    alt_bit = f' وعندنا بدائل متوفرة: {"، ".join(alt_bits)}' if alt_bits else ''
                    if has_it:
                        same_col_bit, alt_bit = '', f' بس متوفر بـ{"، وبـ".join(alt_bits)}'
                    if same_col_bit or alt_bit:
                        q_co = 'ياهو يعجبك أكثر؟' if g_co == 'male' else 'ياهو يعجبج أكثر؟'
                        if len(has_it) == 1:
                            q_co = 'يعجبك؟' if g_co == 'male' else 'يعجبج؟'
                        txt_co = f'لون {" و".join(missing_cols[:3])} غير متوفر حالياً في {src_nm}،{same_col_bit}{alt_bit} 🌷 {q_co}'
                        part_co = dict(
                            type='text', text=txt_co,
                            question_field=f'product.{focus}.color' if stocked_cols and not has_it else 'product',
                            shown_alternatives=alt_ids, offered_match_ids=alt_ids,
                        )
                        return self.save(scope, key, reply_key, turn_id, snap['version'], [*alt_photos[:3], part_co][:5])
                    else:
                        q_co = 'تحب أشوفلك شي ثاني؟' if g_co == 'male' else 'تحبين أشوفلج شي ثاني؟'
                        txt_co = f'لون {missing_cols[0]} غير متوفر حالياً في {src_nm}. {q_co}'
                        return self.save(scope, key, reply_key, turn_id, snap['version'], [dict(type='text', text=txt_co, question_field='product')])
        if (product and product.get('selection_mode') == 'weight' and question
                and (question == f'product.{focus}.size'
                     or any(question == f"cart.{line['line_id']}.size" for line in lines if line['product_id'] == focus))):
            question = f'product.{focus}.weight_kg'
        if needs_weight and not feedback and not readiness['conditions']:
            question = f'product.{focus}.weight_kg'
        if promotion and not feedback and not readiness['conditions']:
            question = 'offer.quantity'
            stage = 'offer-quantity'
        seeking_other_colors = bool(product and 'colors' in requested and
                                    re.search(r'غير\s+(?:ال)?الوان|(?:ال)?الوان\s+(?:غير|ثاني|اخر)', clean))
        same_palette_confirmation = bool(product and re.fullmatch(
            r'(?:يعني\s+)?بس\s+(?:هاي|هذي|هذني)\s+(?:ال)?الوان', clean))
        if seeking_other_colors and not state.get('order_id') and not feedback and not readiness['conditions']:
            question = 'alternative.color'
            stage = 'other-colors'
        stock_conflict = bool(outcome.get('staff_stock_conflict'))
        if product and not state.get('order_id') and (stock_conflict or product_albums.stock_state(product) == 'out'):
            recommendations = alternatives(catalog, focus, current, requested=True, history_text=recent_cust_text_all)
            can_send = self.product_photos and any(
                self.product_photos(catalog.get(match['product_id']), []) for match in recommendations['matches'])
            question = 'alternatives.photos' if can_send else None
            stage = 'stock-alternatives'
        unrelated_to_alt_dump = bool(
            asked_other_category
            or re.search(r'ماستر|زين\s*كاش|بطاق[هة]|دفع|توصيل|عنوان|موقع|محل|الغ[يى]|ما\s*اريد|لا\s*اريد|شكرا|شكران', clean)
        )
        if outcome.get('mismatch_soft_pivot') and product and not state.get('order_id') and self.product_photos:
            cur_fam_p = catalog_profile.effective_family(product)
            pivot_cands = [
                p for p in catalog.products.values()
                if p.get('product_id') != focus and p.get('status', 'active') == 'active'
                and product_albums.stock_state(p) == 'available'
                and catalog_profile.effective_family(p) != cur_fam_p
                and self.product_photos(p, [])
            ]
            if pivot_cands:
                recommendations = {'matches': [{'product_id': p['product_id']} for p in pivot_cands[:3]]}
                question = 'alternatives.photos'
                stage = 'mismatch-alternatives'
        if (stage in {'fit-alternatives', 'stock-alternatives', 'mismatch-alternatives'}
                and question == 'alternatives.photos' and self.product_photos and not photo_prefix
                and (stage == 'mismatch-alternatives' or not unrelated_to_alt_dump)
                and recommendations and recommendations.get('matches')):
            # Instant visual photo-dump on OOS / age-mismatch — strictly deduplicated against
            # previously sent images so we NEVER spam the same alternative photo on every turn!
            alt_imgs = []
            seen_alt = set()
            for m_alt in recommendations['matches']:
                p_alt = catalog.products.get(m_alt.get('product_id'))
                if not p_alt:
                    continue
                for ph in self.product_photos(p_alt, [])[:1]:
                    url = ph.get('url')
                    if url and url not in seen_alt and url not in sent_image_urls:
                        seen_alt.add(url)
                        alt_imgs.append(ph)
                        try:
                            _, alt_pr, _ = pricing.terms(p_alt)
                            alt_price_txt = customer_copy.chat_amount(alt_pr)
                        except Exception:
                            alt_price_txt = customer_copy.fact(str(p_alt.get('price') or ''))
                        attached_alt_products.append({
                            'photo_number': len(alt_imgs),
                            'product_id': p_alt['product_id'],
                            'name': self.album_label(p_alt) or f'قطعة الصورة {len(alt_imgs)}',
                            'price': alt_price_txt,
                            'sizes': customer_copy.fact(p_alt.get('sizes') or ''),
                            'colors': customer_copy.fact(p_alt.get('colors') or ''),
                            'audience': p_alt.get('audience') or '',
                        })
                        break
                if len(alt_imgs) >= 3:
                    break
            if alt_imgs:
                photo_prefix = alt_imgs
                question = 'product'
        if product and product_albums.stock_state(product) == 'out' and question == 'purchase_intent':
            question = None
        if (product and product_albums.stock_state(product) == 'available' and not state.get('order_id')
                and question is None and not feedback and not readiness['conditions']
                and (hybrid_playbook.MULTI_CHILD_RE.search(clean) or re.search(r'اخذ\s*(?:اثنين|ثنين|قطعتين)', clean))):
            question = 'purchase_intent'
        if only_same_day_question(current):
            question = None
        if inventory_feedback:
            alternatives_available = inventory_feedback['available']
            refused_other_colors = bool(re.search(r'ميحتاج|ما\s*اريد\s*غير|اريد\s*فقط|فقط\s+(?:ال)?(?:اسود|نيلي|وردي|ابيض|جوزي|رصاصي|احمر|كريمي|بيجي|اخضر)', clean))
            if refused_other_colors and product and not state.get('order_id'):
                smart_c = hybrid_playbook.find_smart_alternatives(
                    catalog, product, current, state=state, feedback=feedback, inventory_feedback=inventory_feedback,
                ).get('same_color_alternatives') or []
                if smart_c and self.product_photos and any(self.product_photos(catalog.get(m['product_id']), []) for m in smart_c):
                    recommendations = {'matches': smart_c}
                    question = 'alternatives.photos'
                    stage = 'color-cross-alternatives'
                else:
                    question = None
            elif alternatives_available and inventory_feedback['product_id'] == focus:
                question = 'inventory.alternative'
            else:
                question = None
        if (product and not state.get('order_id') and not quote_turn
                and hybrid_playbook.BUDGET_PIVOT_RE.search(clean)):
            smart_b = hybrid_playbook.find_smart_alternatives(
                catalog, product, current, state=state, feedback=feedback, inventory_feedback=inventory_feedback,
            ).get('cheaper_alternatives') or []
            if smart_b and self.product_photos and any(self.product_photos(catalog.get(m['product_id']), []) for m in smart_b):
                recommendations = {'matches': smart_b}
                question = 'alternatives.photos'
                stage = 'budget-alternatives'
        if outcome.get('separate_photo_product'):
            if question and not (question.startswith(f'product.{focus}.')
                                 or question in {'alternative.color', 'alternatives.photos'}):
                question = None
            if feedback and feedback.get('product_id') != focus:
                feedback, recommendations = None, None
        def question_key(field):
            if field and field.startswith('cart.'):
                row=next((r for r in snap['data']['cart'] if r['line_id']==field.split('.')[1]),None)
                if row:return 'product.'+row['product_id']+'.'+field.rsplit('.',1)[-1]
            return field
        # A question about the upper weight limit is a factual follow-up.
        # Leave an already asked color choice open across cart/offer stage changes.
        if weight_limit_question(clean) and question and question.endswith('.color'):
            question = None
        if product and question == f'product.{focus}.size' and product.get('selection_mode') != 'weight':
            kids = (snap['data'].get('known_facts') or {}).get('children') or []
            months = kids[-1].get('age_months') if kids else None
            if months and child_size_index.available_for_age(product, months):
                if len(product_variants.colors(product.get('colors'))) > 1 and not wanted_colors and not chosen_color:
                    question = f'product.{focus}.color'
                else:
                    question = None if state.get('order_id') else 'purchase_intent'
        offer_key = offer_signature(quote) if quote_turn else None
        if question == 'price.accept' and accepted and not requested_offer:
            previous_reply = accepted[-1]
            if previous_reply.get('question_field') == 'price.accept' and previous_reply.get('quote_key') == offer_key:
                question = None  # Choosing a color does not require quoting the same total in consecutive replies.
        if stage == 'checkout-confirmed' and accepted and accepted[-1].get('question_field') == question:
            question = None
        if label_availability and question and question.startswith('product.') and question.endswith(('.size', '.weight_kg')):
            question = f'product.{focus}.color' if product.get('colors') and not wanted_colors and not chosen_color else None
        if (question or '').endswith(('.color', '.size')) and 'availability' in sales_answers.topics(current):
            enquiry = product_variants.requested(current)
            if len(enquiry['colors'] if question.endswith('.color') else enquiry['sizes']) == 1:
                # Instead of leaving a dead-end wall ("أي متوفر عمر 5" with ZERO next step!),
                # advance to color choice (if multi-color) or purchase_intent (if single-color)!
                avail_c_list = (
                    list(dict.fromkeys(r['color'] for r in variant_inventory.choices(product) if r.get('color')))
                    if (product and product.get('variant_stock'))
                    else (product_variants.colors(product.get('colors')) if product else [])
                )
                asked_both_variants = bool(enquiry['colors'] and enquiry['sizes'] and len(avail_c_list) >= 2)
                if (product and product_albums.stock_state(product) == 'available'
                        and not state.get('order_id') and not feedback and not inventory_feedback
                        and not asked_both_variants):
                    if question.endswith('.size') and len(avail_c_list) >= 2 and not wanted_colors and not chosen_color:
                        question = f'product.{focus}.color'
                    elif not state.get('purchase_event'):
                        question = 'purchase_intent'
                    else:
                        question = 'contact.details' if {'contact.phone', 'contact.address'} <= set(missing) else next(
                            (f for f in ('contact.phone', 'contact.address', 'contact.province') if f in missing), None
                        )
                else:
                    question = None
        if label_availability and label_availability['weight_compatible'] is False and not quote_turn:
            # An alphabetical label cannot make an out-of-range garment fit.
            if question and (question.startswith(('contact.', 'cart.', 'product.')) or question == 'purchase_intent'):
                question = None
        if market['requested'] and market.get('requested_age_months') and not market['matches'] and not feedback and not quote_turn:
            question = None
        if (market['matches'] and market['opportunity'] not in {'clearance_addon', 'basket_addon'}
                and not feedback and not quote_turn and not inventory_feedback
                and not (market['opportunity'] and (contact_turn or purchase_turn or (question or '').startswith('contact.')))):
            question = 'catalog.show_option' if self.product_photos else None
            photo_product = catalog.get(market['matches'][0]['product_id'])
            if question and not self.product_photos(photo_product, market['matches'][0]['colors'] or []):
                question = None
        if (question and question != 'product' and question not in outcome.get('invalid_fields', [])
                and not (outcome.get('waiting_for_color') and question.endswith('.color'))):
            # Never turn a hot buyer into a dead-end wall when they ask a reassurance,
            # objection, delivery-fee, fabric/lining, or real-photo trust question!
            is_sales_objection_or_trust = bool(
                hybrid_playbook.is_size_hesitation_question(current)
                or hybrid_playbook.is_inspection_risk_question(current)
                or hybrid_playbook.BARGAINING_RE.search(clean)
                or hybrid_playbook.DELIVERY_OBJECTION_RE.search(clean)
                or hybrid_playbook.PHOTO_TRUST_RE.search(clean)
                or hybrid_playbook.FABRIC_SAFETY_RE.search(clean)
                or wants_real_photo
            )
            checkout_reassurance_bridge = bool(
                question in {'contact.phone', 'contact.address', 'contact.province', 'contact.details'}
                and state.get('purchase_event')
                and not state.get('order_id')
                and (requested or is_sales_objection_or_trust)
            )
            last_was_objection_bridge = bool(accepted and accepted[-1].get('question_stage') == 'objection-bridge')
            sales_objection_bridge = bool(
                not checkout_reassurance_bridge
                and not last_was_objection_bridge
                and not state.get('order_id')
                and product and product_albums.stock_state(product) == 'available'
                and is_sales_objection_or_trust
                and (question in {'purchase_intent', 'contact.details', 'contact.phone', 'contact.address', 'contact.province'}
                     or question.startswith((f'product.{focus}.', 'cart.')))
            )
            if checkout_reassurance_bridge:
                stage = 'checkout-bridge'
            elif sales_objection_bridge:
                stage = 'objection-bridge'
            else:
                previous = [p for p in question_records
                            if (p.get('question_key') or question_key(p.get('question_field'))) == question_key(question)]
                if question == 'purchase_intent':
                    cart_key = digest(lines)
                    previous = [p for p in previous if p.get('cart_key') == cart_key]
                elif stage:
                    previous = [p for p in previous if p.get('question_stage') == stage]
                if question == 'price.accept':
                    previous = [p for p in previous if p.get('quote_key') == offer_key]
                if previous:
                    question = None
        prior_purchase = any(message.get('actor') == 'customer' and purchase_selected(message.get('text', ''))
                             for message in messages[-5:-1])
        contact_progress = bool(received and contact_turn and (state.get('checkout_prompt') or prior_purchase
                                or any(part.get('question_field', '').startswith('contact.')
                                       for part in accepted[-4:] if part.get('question_field'))))
        if (lines and (state.get('purchase_event') or contact_progress) and not state.get('order_id')
                and not (product_unresolved or cart_missing or readiness['conditions'] or feedback or quote_turn or requested)):
            if received or purchase_selected(current):
                question = ('contact.details' if {'contact.phone', 'contact.address'}.issubset(missing)
                            else next((f for f in ('contact.phone', 'contact.address', 'contact.province')
                                       if f in missing), question))
            elif (question or '').startswith('contact.') and accepted and accepted[-1].get('question_field') == question:
                question = None
        if outcome.get('soft_delivery_deadline') and not state.get('order_id'):
            question = 'delivery_deadline.accept'
            stage = 'soft-deadline'
        if outcome.get('just_browsing') and not state.get('order_id'):
            question = None
            stage = 'browsing'
        if (question is None and product_unresolved and not state.get('order_id')
                and not only_same_day_question(current)
                and not (accepted and accepted[-1].get('question_field') == 'product')):
            question = 'product'
            stage = 'policy-invite'
        if (not state.get('order_id') and not purchase_turn
                and re.search(r'(?:الغي|الغوا|الغو|لغي|الغ[يه]لي)\s+(?:الطلب|الحجز|طلبي)', clean)
                and not re.search(r'(?:لا|ما|مو)\s+(?:الغي|تلغي|تلغين)', clean)):
            question = None
        if (question is None and product and not product_unresolved and not feedback and not quote_turn
                and not state.get('order_id') and not readiness['conditions']
                and product_albums.stock_state(product) == 'available'
                and self._asks_what_to_send(state, focus, lines, current)):
            wanted = [f for f in ('contact.phone', 'contact.address') if not (state.get('contact') or {}).get(f[8:])]
            question = 'contact.details' if len(wanted) == 2 else wanted[0] if wanted else None
            stage = 'contact-cue'
        if ((question or '').startswith('contact.') or question == 'purchase_intent') and not state.get('order_id') \
                and not lines and product and self.asked_size_is_missing(scope, product, current):
            question = None  # «اريد قياس ١٢» on a model without it: an address is no answer.
        recap = bool(not feedback and (purchase_turn or selected or repeat_selection)
                     and set(requested) <= {'colors', 'sizes'})
        available_fields = set(requested) if requested or contact_turn or acknowledgment else set(FACT_FIELDS)
        omit_color_list = bool((contact_turn or acknowledgment or requested) and 'colors' not in requested
                               and not mentioned and not feedback
                               and not repeat_selection and not purchase_turn
                               and not recommendations and not (question or '').endswith('.color'))
        colors_already_listed = any(
            len(product_variants.colors(p.get('text') or '')) > 1
            for p in accepted if isinstance(p, dict) and p.get('type') == 'text'
        )
        if same_palette_confirmation or (seeking_other_colors and (colors_already_listed or re.search(r'^لا\b|غير\s+الوان\s+ما\s*عدكم', clean))):
            omit_color_list = True
        amounts = {}
        booked_order_amounts = None
        if (state.get('order_id')
                and str(state.get('order_status') or 'new').lower() not in {'cancelled', 'canceled', 'ملغي'}
                and ('price' in requested or 'delivery_fee' in requested
                     or hybrid_playbook.is_total_with_delivery_question(current))):
            ordered_ids = {line.get('product_id') for line in lines if line.get('product_id')}
            ordered_cats = {product_links._category(catalog.products[pid]) for pid in ordered_ids if pid in catalog.products}
            asked_cat = catalog_profile.query_type(current)
            separate_post_booking_photo = bool(
                state.get('focus_source') in {'image', 'staff'} and focus and ordered_ids and focus not in ordered_ids
            )
            recent_alt_offer = any(
                p.get('question_stage') == 'alternatives'
                or p.get('offered_single_product')
                or p.get('offered_match_ids')
                or p.get('post_booking_upsell')
                for p in accepted[-4:]
            )
            asking_same_delivery_addon = bool(
                re.search(r'نفس\s*(?:ال)?توصيل|اضيف|تضيف|قطعة\s+ثاني|موديل\s+ثاني|ويا\s*(?:ال)?طلب', clean)
            )
            asking_other_product = bool(
                market['matches'] or separate_post_booking_photo
                or recent_alt_offer or asking_same_delivery_addon
                or (asked_cat and ordered_cats and asked_cat not in ordered_cats)
            )
            if not asking_other_product:
                ord_sub = ord_fee = ord_tot = None
                try:
                    ord_row = self.store.db.execute(
                        'SELECT product_total, delivery_fee, total_amount FROM orders WHERE id=? AND store_id=?',
                        (state['order_id'], scope.store),
                    ).fetchone()
                    if ord_row:
                        ord_sub, ord_fee, ord_tot = ord_row[0], ord_row[1], ord_row[2]
                except Exception:
                    pass
                if ord_tot is None and lines:
                    try:
                        q_lines = [dict(product_id=l['product_id'], quantity=l['quantity']) for l in lines]
                        q_prods = [catalog.get(pid) for pid in ordered_ids if pid in catalog.products]
                        fees_map = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
                        prov = state.get('contact', {}).get('province') or destination(current)
                        fee_val = fees_map.get(prov)
                        if fee_val is None and fees_map and len(set(fees_map.values())) == 1:
                            fee_val = next(iter(fees_map.values()))
                        q_res = pricing.quote(q_lines, q_prods, fee_val)
                        ord_sub, ord_fee, ord_tot = q_res.get('product_total'), q_res.get('delivery_fee'), q_res.get('total')
                    except Exception:
                        pass
                if type(ord_tot) is int:
                    booked_order_amounts = {}
                    if type(ord_sub) is int:
                        booked_order_amounts['subtotal'] = ord_sub
                    if type(ord_fee) is int:
                        booked_order_amounts['delivery_fee'] = ord_fee
                    booked_order_amounts['total'] = ord_tot
                    amounts = dict(booked_order_amounts)
                    # Authoritative booked order totals override single-item focus prices.
                    allowed_facts = [fact for fact in allowed_facts if fact.get('field') != 'price']
        if quote_turn and not booked_order_amounts:
            shown = any(part.get('quote_key') == offer_key for part in accepted)
            if not shown or price_question or question == 'price.accept':
                amounts = quote_amounts(quote, compact=shown and not price_question)
            elif re.match(r'^(?:مع|ويا)\s+التوصيل', clean) and quote.get('total') is not None:
                amounts = quote_amounts(quote, compact=True)
        if 'delivery_fee' in requested and 'delivery_fee' not in amounts and 'total' not in amounts:
            fee = (quote or {}).get('delivery_fee') if not different_quantity else None
            if fee is None and product_free_delivery:
                fee = 0
            if fee is None:
                fee = product_fee
            fees = policy.get('delivery_fee')
            if fee is None and isinstance(fees, dict):
                province = destination(current) or state['contact'].get('province') or state.get('quote_province')
                fee = fees.get(province)
                if fee is None and len(set(fees.values())) == 1:
                    fee = next(iter(fees.values()))
            if type(fee) is int:
                amounts['delivery_fee'] = fee
        focus_outside_cart = bool(product and lines and focus not in {line['product_id'] for line in lines})
        if (focus_outside_cart and len(lines) == 1 and not state.get('order_id') and not booked_order_amounts
                and hybrid_playbook.is_total_with_delivery_question(current)
                and (state.get('stated_child_age_months') or {}).get('product_id') == focus):
            # «تمام شكد ويا التوصيل» after a second model: the total covers the piece already chosen too.
            fees = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            fee = amounts.get('delivery_fee', next(iter(fees.values())) if len(set(fees.values())) == 1 else None)
            both = cart_with_shown_piece(
                self.store.db, scope.store, catalog, lines[0], product, state['stated_child_age_months'].get('age_months'),
                delivery_fee=fee, gender=self._customer_gender(scope, current, messages))
            if both:
                return self.save(scope, key, reply_key, turn_id, snap['version'], [both])
        if focus_outside_cart and quote_turn and re.search(r'بـ?\s*\d{1,3}|سعر|بيش|شكد|كم\s+قطع', clean):
            quote_turn = False
            price_pending = False
            if question == 'quote.province':
                question = 'purchase_intent'
        wants_qty_total = bool(
            quantity and quantity >= 2
            and ('price' in requested or 'delivery_fee' in requested or hybrid_playbook.is_total_with_delivery_question(current))
        )
        if (product and ('price' in requested or wants_qty_total
                         or (focus_outside_cart and re.search(r'بـ?\s*\d{1,3}|سعر|بيش|شكد|كم\s+قطع', clean)))
                and (not quote_turn or different_quantity or focus_outside_cart) and not booked_order_amounts):
            if focus_outside_cart:
                amounts = {k: v for k, v in amounts.items() if k == 'delivery_fee'}
            try:
                price_units, price, _ = pricing.terms(product)
                if quantity and (quantity != price_units or wants_qty_total) and not focus_outside_cart:
                    fee_for_qty = amounts.get('delivery_fee')
                    if fee_for_qty is None and ('delivery_fee' in requested or hybrid_playbook.is_total_with_delivery_question(current)):
                        if product_free_delivery:
                            fee_for_qty = 0
                        elif product_fee is not None:
                            fee_for_qty = product_fee
                        elif isinstance(policy.get('delivery_fee'), dict):
                            province = destination(current) or state['contact'].get('province') or state.get('quote_province')
                            fees_map = policy.get('delivery_fee')
                            fee_for_qty = fees_map.get(province)
                            if fee_for_qty is None and fees_map and len(set(fees_map.values())) == 1:
                                fee_for_qty = next(iter(fees_map.values()))
                    requested_quote = pricing.quote([dict(product_id=focus, quantity=quantity)], [product],
                                                    fee_for_qty)
                    amounts = quote_amounts(requested_quote)
                else:
                    amounts['unit_price'] = price
            except ValueError:
                pass
        # Turn-1 Facebook Ad quick-reply buttons ("كيفية الدفع؟", "كم مدة التوصيل؟", "تكلفة التوصيل"):
        # attach unit_price so cold ad clickers get a complete value hook instead of a dry policy wall!
        if (product and not accepted and not lines and not quote_turn and not booked_order_amounts
                and 'unit_price' not in amounts and 'total' not in amounts
                and product_albums.stock_state(product) == 'available'
                and not only_same_day_question(current)
                and (set(requested) & {'payment', 'delivery_time', 'delivery_fee', 'inspection_policy'})):
            try:
                _, ad_unit_price, _ = pricing.terms(product)
                if ad_unit_price:
                    amounts['unit_price'] = ad_unit_price
            except ValueError:
                pass
        if (product and (not quote_turn or different_quantity) and not booked_order_amounts
                and hybrid_playbook.is_total_with_delivery_question(current)
                and 'total' not in amounts):
            base_amount = amounts.get('unit_price') or amounts.get('subtotal')
            qty_for_total = quantity or sum(line['quantity'] for line in lines) or pricing.terms(product)[0]
            if base_amount is None:
                try:
                    base_amount = pricing.quote([dict(product_id=focus, quantity=qty_for_total)], [product], None)['product_total']
                except ValueError:
                    base_amount = None
            fee_for_total = amounts.get('delivery_fee')
            if fee_for_total is None:
                if product_free_delivery:
                    fee_for_total = 0
                elif product_fee is not None:
                    fee_for_total = product_fee
                elif isinstance(policy.get('delivery_fee'), dict):
                    province = destination(current) or state['contact'].get('province') or state.get('quote_province')
                    fees_map = policy.get('delivery_fee')
                    fee_for_total = fees_map.get(province)
                    if fee_for_total is None and fees_map and len(set(fees_map.values())) == 1:
                        fee_for_total = next(iter(fees_map.values()))
            if type(base_amount) is int and type(fee_for_total) is int:
                if 'unit_price' not in amounts and 'subtotal' not in amounts:
                    amounts['subtotal' if qty_for_total >= 2 else 'unit_price'] = base_amount
                amounts['delivery_fee'] = fee_for_total
                amounts['total'] = base_amount + fee_for_total
        if promotion:
            requested_fee = amounts.get('delivery_fee') if ('delivery_fee' in requested or hybrid_playbook.is_total_with_delivery_question(current)) else None
            if (hybrid_playbook.is_total_with_delivery_question(current)
                    and quantity and quantity == promotion[0] and type(requested_fee) is int):
                amounts = {
                    'subtotal': promotion[1],
                    'delivery_fee': requested_fee,
                    'total': promotion[1] + requested_fee,
                }
            else:
                amounts = {'unit_price': retail_price, 'offer_total': promotion[1]}
                if requested_fee is not None:
                    amounts['delivery_fee'] = requested_fee
        fees = policy.get('delivery_fee')
        free_delivery = product_free_delivery or (isinstance(fees, dict) and bool(fees) and set(fees.values()) == {0})
        if price_question and not bargaining and free_delivery and 'delivery_fee' not in amounts and not any(
                part.get('price_disclosure', {}).get('delivery_fee') == 0 for part in accepted):
            amounts['delivery_fee'] = 0
        if market['matches'] and 'price' in requested and not quote_turn and (not market['opportunity'] or question == 'catalog.show_option'):
            # The available alternative has its own price and delivery terms.
            # Never substitute the active model's price into a recommendation.
            top_match = market['matches'][0]
            amounts = {'alternative_price': top_match['price_iqd']}
            if 'delivery_fee' in requested:
                if top_match['free_delivery_at_pieces'] and top_match['unit_pieces'] >= top_match['free_delivery_at_pieces']:
                    amounts['delivery_fee'] = 0
                elif top_match['delivery_fee_iqd'] is not None:
                    amounts['delivery_fee'] = top_match['delivery_fee_iqd']
                else:
                    province = destination(current) or state['contact'].get('province')
                    fees = policy.get('delivery_fee')
                    if isinstance(fees, dict) and type(fees.get(province)) is int:
                        amounts['delivery_fee'] = fees[province]
        product_facts = {}
        value_facts = {}
        if product:
            for field in FACT_FIELDS:
                if field in POLICY_FIELDS:
                    continue
                if field in available_fields or field in {'fabric', 'fabric_feel', 'season', 'cut'}:
                    fact = resolve_fact(catalog, focus, field, policy)
                    if fact and field in available_fields:
                        product_facts[field] = fact['value']
                    if fact and field in {'fabric', 'fabric_feel', 'season', 'cut'}:
                        value_facts[field] = fact['value']
            if stock_conflict:
                product_facts.pop('stock', None)
                allowed_facts = [fact for fact in allowed_facts if fact['field'] != 'stock']
        if fit and fit['within_catalog_range']:
            cue = sales_strategy.persuasion_cue(product)
            cut_notes = ' '.join((value_facts.get('cut', ''), customer_copy.fact(product.get('fit_notes'))))
            roomy = re.search(r'(?<!\w)(?:راهي|واسع[هة]?|فضفاض[هة]?)(?!\w)', checkout.normalized(cut_notes))
            negated = re.search(r'(?:مو|غير|ليس|ما يجي|ما تجي)\s+(?:راهي|واسع|فضفاض)', checkout.normalized(cut_notes))
            value_facts['fit_availability'] = dict(
                stock='unknown' if stock_conflict else fit_stock,
                limited_stock=bool(not stock_conflict and cue and cue['kind']=='limited_stock'),
                roomy_cut=bool(roomy and not negated))
        step_product = product
        if question and question.startswith(('cart.', 'product.')):
            step_product = catalog.get(question_key(question).split('.', 1)[1].rsplit('.', 1)[0])
        step_options = [] if question == 'alternative.color' else next_options(step_product, question)
        if stock_rows and question and question_key(question).startswith(f'product.{focus}.'):
            if question.endswith('.color'):
                step_options = list(dict.fromkeys(row['color'] for row in
                    variant_inventory.choices(product, size=chosen_size) if row['color']))[:2]
            elif question.endswith('.size'):
                matching_sizes = list(dict.fromkeys(row['size'] for row in
                    variant_inventory.choices(product, color=chosen_color) if row['size']))
                step_options = matching_sizes if len(matching_sizes) <= 2 else []
        # When alternative product photos with their own verified prices are attached (OOS / age mismatch),
        # clear focus-product `amounts` so mentioning the attached alternatives' prices never trips RAW_MONEY!
        if attached_alt_products and not lines:
            amounts = {}
        product_promos = hybrid_playbook.extract_product_promotions(product) if product else None
        customer_gender = self._customer_gender(scope, current, messages)
        known_facts_ctx = update_known_facts(dict(state), current, product_id=focus)
        unanswered_customer_texts = [current]
        for prev_m in reversed(messages[:-1]):
            if prev_m.get('actor') == 'customer':
                if prev_m.get('text'):
                    unanswered_customer_texts.append(prev_m['text'])
            else:
                break
        answer_first_topics = extract_answer_first_topics('\n'.join(reversed(unanswered_customer_texts)))
        kurdish_lang = get_store_setting(self.store.db, scope.store, 'sales_kurdish_reply_language', 'arabic')
        kurdish_note = kurdish_instruction(kurdish_lang) if is_kurdish(current) else ''
        fit_extra = self._fit_context(product, current, known_facts_ctx)
        sales_guidance = objections.guidance(current, known_facts_ctx)
        context = dict(
            mode=mode, state=state, facts=allowed_facts, product_facts=product_facts,
            **({'sales_guidance': sales_guidance} if sales_guidance else {}),
            **fit_extra,
            known_facts=known_facts_ctx,
            known_facts_rule='لا تسأل عن أي معلومة موجودة في known_facts. إذا تعارضت معلومة جديدة مع القديمة، اعتمد الأحدث.',
            answer_first_topics=answer_first_topics,
            **({'kurdish_instruction': kurdish_note} if kurdish_note else {}),
            **({'customer_gender': customer_gender} if customer_gender == 'male' else {}),
            **({'booked_order': dict(order_id=state['order_id'], **booked_order_amounts)} if booked_order_amounts else {}),
            **({'current_product': dict(
                name=customer_copy.fact(product.get('product_name') or ''),
                category=customer_copy.reply_category(product) or '',
                stock='متوفر' if product_albums.stock_state(product) == 'available' else 'مخلص',
                sizes=customer_copy.fact(product.get('sizes') or ''),
                colors=customer_copy.fact(product.get('colors') or ''),
                **({'clearance': True} if product_promos and product_promos['clearance'] else {}),
                **({'has_discount': True} if product_promos and product_promos['has_discount'] else {}),
                **({'offer': product_promos['offer']} if product_promos and product_promos['offer'] else {}),
                **({'sales_cues': product_promos['sales_cues']} if product_promos and product_promos['sales_cues'] else {}),
                **({'low_stock': True} if product_promos and product_promos['low_stock'] else {}),
                **({'free_delivery_at_pieces': product_promos['free_delivery_at_pieces']}
                   if product_promos and product_promos['free_delivery_at_pieces'] else {}),
            )} if product else {}),
            **({'consultant_guidance': outcome['consultant_guidance']} if outcome.get('consultant_guidance') else {}),
            question_field=question, goal=plan.get('goal',''), policies=policy,
            customer_message=current, requested_fields=requested,
            copy_budget=300 if len(requested) > 1 or quote_turn or recommendations else 160,
            quote=quote if quote_turn else None, amounts=amounts, business_feedback=feedback,
            recommendations=recommendations, value_facts=value_facts,
            catalog_memory=dict(market, matches=[], opportunity=None) if market['opportunity'] and question != 'catalog.show_option' else market,
            learned_sales_tactics=sales_intelligence.learned_tactics(
                self.store.db, scope.store, current, bool(market['matches'])),
            hybrid_sales_playbook=hybrid_playbook.build_playbook(
                current,
                store_id=scope.store,
                state=state,
                product=product,
                policy=policy,
                catalog_stock=product_albums.stock_state(product) if product else 'unknown',
                question=question,
                amounts=amounts,
                recommendations=recommendations,
                market=market,
                recent_messages=messages,
                catalog=catalog,
                feedback=feedback,
                inventory_feedback=inventory_feedback,
                suppress_cross_sell=bool(addon or not state.get('order_id') or state.get('upsell_closed') or outcome.get('just_browsing')),
                soft_delivery_deadline=bool(outcome.get('soft_delivery_deadline')),
            ),
            promotion_quantity=promotion[0] if promotion else None,
            free_delivery_min_quantity=free_quantity if free_quantity and free_quantity > 1 else None,
            stock_conflict=stock_conflict, catalog_stock=product_albums.stock_state(product) if product else 'unknown',
            weight_only=bool(product and product.get('selection_mode') == 'weight' and not free_size),
            documented_size_labels=labels,
            label_availability=label_availability,
            next_step=dict(field=question, options=step_options),
            progress=dict(stage=stage, received=sorted(received), acknowledgment=acknowledgment,
                          checkout_confirmed=stage=='checkout-confirmed',
                          contact_turn=contact_turn, recap_selection=recap,
                          product_unresolved=product_unresolved,
                          free_size=free_size,
                          selection_recorded=selected,
                          quantity=sum(row['quantity'] for row in lines), fit=fit,
                          quantity_confirmed=one_piece or quantity_objection,
                          price_unit_quantity=price_units, negotiation=bargaining,
                          keep_selection_open=bool(cart_missing and not price_pending and contact_turn)),
            action_results=dict(order_saved=bool(verified_order(self.store.db, scope, state.get('order_id'))),
                                store_id=scope.store,
                                carrier_contacted=False, delivery_time=policy.get('delivery_time'),
                                photos_attached=bool(photo_prefix and any(p.get('type') == 'image' for p in photo_prefix)),
                                photos_attached_count=sum(1 for p in photo_prefix if p.get('type') == 'image'),
                                attached_alternative_photos=bool(attached_alt_products),
                                real_photo_requested=bool(wants_real_photo),
                                catalog_stock=product_albums.stock_state(product) if product else 'unknown',
                                omit_color_list=omit_color_list, omit_free_size_explanation=omit_free_size_explanation,
                                discount_allowed=bool(quote_turn and (quote.get('discount') or quote.get('total_addon_discount_iqd'))),
                                fit_guaranteed=bool(fit and fit['within_catalog_range'] and fit_stock == 'available' and not stock_conflict)),
            recent_messages=messages, recent_replies=accepted, greeting=greeting,
        )
        if attached_alt_products:
            context['attached_alternative_products'] = attached_alt_products
            if stage == 'stock-alternatives':
                # Never mix the out-of-stock focus product's sizes/colors/price under the attached alternative's photo!
                context['product_facts'] = {'stock': 'غير متوفر'}
                context['facts'] = [f for f in context['facts'] if f.get('product_id') == '@store' or f.get('field') == 'stock']
        ev_quoted = self.store.evidence(scope, turn_id)['payload'].get('quoted_message')
        if isinstance(ev_quoted, dict) and (ev_quoted.get('text') or ev_quoted.get('image_url') or ev_quoted.get('product_id')):
            q_wctx = {k: ev_quoted.get(k) for k in ('direction', 'text', 'image_url', 'product_id') if ev_quoted.get(k)}
            if q_wctx.get('product_id') and q_wctx['product_id'] in catalog.products:
                q_wctx['product_name'] = customer_copy.fact(catalog.products[q_wctx['product_id']].get('product_name') or '')
            context['quoted_message'] = q_wctx
        if wants_real_photo:
            context['real_photo_requested'] = True
        if market['opportunity'] and question != 'catalog.show_option':
            context['recommendations'] = None
        if (asked_cats_now
                or re.search(r'ولاد[يى]|بنات[يى]|بيتي|طلع[هة]|موديلات|شنو\s+ع(?:ند|د)كم|اكو\s+بعد|غير\s+موديل|بديل|اضيف|ويا(?:ه|ها)|ارخص|اقل\s+سعر|خلي\s+اشوف|(?:ام|بـ?)\s*(?:5|6|7|8|9|10|11|12|13|14|15)\b', clean)
                or bool(inventory_feedback)
                or bool(feedback and feedback.get('field') in {'color', 'size'})
                or (product_albums.stock_state(product) == 'out' if product else False)):
            catalog_map = []
            for p in catalog.products.values():
                if p.get('status', 'active') != 'active':
                    continue
                if p.get('recommendation_enabled') is False and not asked_cats_now:
                    continue
                if product_albums.stock_state(p) != 'available':
                    continue
                cand_fam = catalog_profile.effective_family(p)
                matches_asked = bool(asked_cats_now and cand_fam in asked_cats_now)
                entry_map = {k: v for k, v in {
                    'name': customer_copy.fact(p.get('product_name'))[:60] or customer_copy.reply_category(p),
                    'search_names': customer_copy.fact(str(p.get('keywords') or ''))[:60],
                    'stock': 'متوفر',
                    'audience': p.get('audience') or '',
                    'type': cand_fam or p.get('product_type') or '',
                    'occasions': p.get('occasions') or [],
                    'groups': p.get('recommendation_groups') or [],
                    'sizes': customer_copy.fact(p.get('sizes') or '')[:50],
                    'clearance': True if p.get('clearance') is True else None,
                    'price': customer_copy.fact(str(p.get('price') or ''))[:40] if not amounts else '',
                }.items() if v not in (None, '', [])}
                catalog_map.append((0 if matches_asked else 1, entry_map))
            if catalog_map:
                catalog_map.sort(key=lambda item: item[0])
                context['store_catalog_map'] = [entry for _, entry in catalog_map[:35]]
        if state.get('focus_source') == 'image' and focus:
            context['verified_photo_product_id'] = focus
        if product_unresolved and re.search(r'(?:حجم|قياس(?:ات)?)\s+خاص|وزن\s*(?:كبير|خاص|فوق)', clean):
            has_plus = False
            for p in catalog.products.values():
                if p.get('status', 'active') != 'active' or product_albums.stock_state(p) != 'available':
                    continue
                blob = checkout.normalized(f"{p.get('product_name') or ''} {p.get('sizes') or ''} {p.get('keywords') or ''}")
                w_max = p.get('weight_max_kg') or 0
                if (re.search(r'خاص|2xl|3xl|4xl|5xl|6xl|xxl|xxxl|\b(?:48|50|52|54|56)\b', blob)
                        or (isinstance(w_max, (int, float)) and w_max >= 90)):
                    has_plus = True
                    break
            context['plus_size_available'] = has_plus
        if tracked:
            matching = variant_inventory.choices(product, color=chosen_color, size=chosen_size) if stock_rows else []
            resolved_sz = variant_inventory.resolve_age_stock_size(stock_rows, chosen_size) if chosen_size else ''
            fit_hint = variant_inventory.age_fit_band_text(resolved_sz) if resolved_sz else ''
            enriched_rows = [
                (dict(row, fit_range=band) if (band := variant_inventory.age_fit_band_text(row.get('size'))) else row)
                for row in stock_rows
            ]
            context['variant_stock'] = dict(available=enriched_rows, color=chosen_color, size=chosen_size,
                resolved_size=resolved_sz if resolved_sz and resolved_sz != chosen_size else '',
                fit_guidance=fit_hint,
                selected_quantity=sum(row['quantity'] for row in matching),
                requested_quantity=(inventory_feedback or {}).get('requested', {}).get('quantity')
                                   or sales_playbook.requested_quantity(current))
        if inventory_feedback:
            context['variant_stock_feedback'] = inventory_feedback
            if context.get('variant_stock') and inventory_feedback['product_id'] == focus:
                context['variant_stock']['available'] = inventory_feedback['available']
        if (skirt_length_request(current) and not product_variants.weight_answer(current) and
                (catalog_profile.effective_family(product) == 'skirts' or any(
                    catalog_profile.query_type(message.get('text')) == 'skirts'
                    for message in messages if message['actor'] == 'customer'))):
            context['requested_skirt_length_cm'] = skirt_length_request(current)
        if focus:
            from ..product_questions import guidance_for
            context['reply_guidance'] = guidance_for(product,current)
        if photo_choice:
            context['verified_photo_choice'] = photo_choice
        if (question == 'contact.details' and accepted and accepted[-1].get('purpose') == 'checkout_contacts'
                and accepted[-1].get('question_field') == question
                and not contact_turn and not quote_turn and not feedback and not cart_missing
                and (purchase_selected(current) or set(requested) - {'sizes', 'colors'}
                     or (requested and re.search(r'[؟?]|شكد|شنو|شلون', current))) and not readiness['conditions']
                and getattr(type(self.writer), 'structured_sales', False)):
            # Answer an intervening question without re-issuing the same checkout prompt.
            question = None
            context.update(question_field=None, next_step=dict(field=None, options=[]), contacts_already_requested=True)
        if (outcome.get('waiting_for_color') and self.product_photos and product
                and question and question.endswith('.color') and not requested):
            photos = self.product_photos(product, [])[:4]
            wait_color_txt = ('باقي بس اللون اللي يعجبك حتى أثبتلك الحجز 🌷'
                              if customer_gender == 'male'
                              else 'باقي بس اللون اللي يعجبج حتى أثبتلج الحجز 🌷')
            parts = photos + [dict(type='text', text=wait_color_txt)]
        elif (needs_weight and question == f'product.{focus}.weight_kg' and set(requested) <= {'sizes'}
              and 'verified_photo_product_id' not in context):
            parts = [dict(type='text', text='هالموديل قياساته حسب الوزن عيني، شكد الوزن تقريباً؟')]
        elif not context.get('contacts_already_requested') and (outcome.get('contact_turn') or ((contact_turn or purchase_selected(current))
              and (question or '').startswith('contact.')
              and (state.get('purchase_event') or contact_progress) and not readiness['conditions'])) and not requested and not quote_turn and not feedback and (
                getattr(type(self.writer), 'structured_sales', False)):
            if not question:
                if state.get('order_id'):
                    return dict(action='skipped')
                # NEVER go silent when a customer just sent their phone/address before booking!
                if cart_missing:
                    miss_f = cart_missing[0]
                    if miss_f.endswith('.color'):
                        ask_c = ('باقي بس تأكدلي اللون المطلوب أخي حتى أثبتلك الطلب مباشرةً 🌷'
                                 if customer_gender == 'male'
                                 else 'باقي بس تأكديلي اللون المطلوب عيوني حتى أثبتلج الطلب مباشرةً 🌷')
                    else:
                        ask_c = ('باقي بس تأكدلي القياس أو العمر المطلوب أخي حتى أثبتلك الطلب مباشرةً 🌷'
                                 if customer_gender == 'male'
                                 else 'باقي بس تأكديلي القياس أو العمر المطلوب عيوني حتى أثبتلج الطلب مباشرةً 🌷')
                    parts = [dict(type='text', text=ask_c, question_field=miss_f, question_key=miss_f, question_stage='contact')]
                else:
                    ask_ok = ('أخي، تحب أجهزلك الطلب؟'
                              if customer_gender == 'male'
                              else 'عيوني، تحبين أجهزلج الطلب؟')
                    parts = [dict(type='text', text=ask_ok, question_field='purchase_intent', question_key='purchase_intent', question_stage='contact')]
            elif question.startswith('contact.'):
                final_detail = set(missing) == {question} or (question == 'contact.address' and
                    set(missing) <= {'contact.address', 'contact.province'})
                parts = [dict(type='text', text=checkout_question(question, customer_gender, final_detail=final_detail))]
            else:
                try:
                    parts = self.write(context, catalog, scope, turn_id, snap['version'])
                except (DecisionRejected, DecisionUnavailable):
                    if not outcome.get('waiting_for_color'):
                        raise
                    wait_color_txt = ('باقي بس اللون اللي يعجبك حتى أثبتلك الحجز 🌷'
                                      if customer_gender == 'male'
                                      else 'باقي بس اللون اللي يعجبج حتى أثبتلج الحجز 🌷')
                    parts = [dict(type='text', text=wait_color_txt)]
        else:
            try:
                parts = self.write(context, catalog, scope, turn_id, snap['version'])
            except (DecisionRejected, DecisionUnavailable):
                if not addon or not (question or '').startswith('contact.'):
                    raise
                parts = [dict(type='text', text=checkout_question(question, customer_gender, final_detail=True))]
        if ('inspection_policy' in requested and policy.get('inspection_policy') and mode == 'continue'
                and not any('فحص' in part.get('text', '') for part in parts)):
            # A contact-only recovery must never displace an explicit inspection question.
            policy_text = policy['inspection_policy'].strip()
            if 'فحص' in policy_text and not re.search(r'تم (?:تثبيت|حجز)', policy_text):
                parts.insert(0, dict(type='text', text=policy_text))
        if (question or '').startswith('contact.'):
            left = self._only_colour_left(scope, product, [*accepted, *parts], customer_gender == 'male')
            first = next((part for part in parts if part['type'] == 'text'), None)
            if left and first:
                first['text'] = left + first['text']
        if question in {'contact.phone','contact.address','contact.province','contact.details'}:
            text_parts=[p for p in parts if p['type']=='text']
            if text_parts:
                text_parts[-1]['purpose']='checkout_contacts'
        if market['opportunity'] and market['matches'] and question == 'catalog.show_option':
            parts[-1]['proactive_offer'] = state.get('order_id') or 0
        if question:
            text_parts=[p for p in parts if p['type']=='text']
            if text_parts:text_parts[-1].update(question_field=question,question_key=question_key(question),question_stage=stage)
            if question == 'alternatives.photos':
                text_parts[-1]['photo_offer_product'] = focus
            if question == 'catalog.show_option' and text_parts:
                text_parts[-1]['catalog_photo_offer'] = dict(product_id=market['matches'][0]['product_id'],
                    focus=focus, source_event=turn_id)
        offered_ids = [
            m['product_id'] for m in ((market.get('matches') or []) + ((recommendations or {}).get('matches') or []))
            if isinstance(m, dict) and m.get('product_id')
        ]
        if attached_alt_products and not lines:
            text_parts_alt = [p for p in parts if p['type'] == 'text']
            if text_parts_alt:
                alt_ids = [p['product_id'] for p in attached_alt_products]
                text_parts_alt[-1]['shown_alternatives'] = alt_ids
                if len(alt_ids) == 1:
                    text_parts_alt[-1]['offered_single_product'] = alt_ids[0]
        if offered_ids:
            text_parts_offer = [p for p in parts if p['type'] == 'text']
            if text_parts_offer:
                text_parts_offer[-1]['offered_match_ids'] = list(dict.fromkeys(offered_ids))[:4]
        # Track any alternative/cross-sell product pitched in the bot's reply text so follow-ups
        # like "وينه", "اشوفه", "دز الصوره" send THAT pitched product's photo instead of old focus!
        text_parts_pitch = [p for p in parts if p['type'] == 'text']
        if text_parts_pitch:
            reply_blob = checkout.normalized(' '.join(p.get('text', '') for p in text_parts_pitch))
            pitched_ids = []
            pb = context.get('hybrid_sales_playbook') or {}
            pb_candidates = []
            if isinstance(pb.get('basket_cross_sell'), dict):
                pb_candidates.append(pb['basket_cross_sell'])
            for item_pb in (pb.get('cheaper_alternatives') or []) + (pb.get('same_color_alternatives') or []):
                if isinstance(item_pb, dict):
                    pb_candidates.append(item_pb)
            if isinstance((pb.get('budget_gap') or {}).get('lowest_available'), dict):
                pb_candidates.append(pb['budget_gap']['lowest_available'])
            for cand_pb in pb_candidates:
                cpid = cand_pb.get('product_id')
                if not cpid or cpid == focus or cpid in pitched_ids:
                    continue
                cname = checkout.normalized(cand_pb.get('name') or '').strip()
                cprice = checkout.normalized(cand_pb.get('addon_price_text') or cand_pb.get('price_text') or '').strip()
                name_hit = bool(cname and len(cname) >= 4 and (cname in reply_blob or any(
                    len(tok) >= 4 and tok in reply_blob for tok in cname.split()
                )))
                clearance_hit = bool(cand_pb.get('clearance') and re.search(r'تصفي[هة]|اضفتي|تضيفين|قطعتين|ويا\s+الاول|ويا\s+القمصل|ويا\s+الطلب', reply_blob))
                price_hit = bool(cprice and cprice in reply_blob)
                if name_hit or clearance_hit or price_hit:
                    pitched_ids.append(cpid)
            if not pitched_ids and reply_blob:
                for pid_c, prod_c in catalog.products.items():
                    if pid_c == focus or prod_c.get('status', 'active') != 'active' or product_albums.stock_state(prod_c) != 'available':
                        continue
                    pname_c = checkout.normalized(prod_c.get('product_name') or '').strip()
                    if (len(pname_c) >= 5 and pname_c in reply_blob and pid_c not in pitched_ids
                            and not self._generic_name(catalog, pid_c)):
                        pitched_ids.append(pid_c)
            if pitched_ids:
                text_parts_pitch[-1]['pitched_product_ids'] = pitched_ids[:4]
        if question == 'purchase_intent':
            text_parts[-1]['cart_key'] = digest(lines)
        if addon and len(parts) <= 3:
            match, photo, offer = addon
            photo = dict(photo, clearance_offer_line=offer['line_id'])
            caption = self.clearance_caption(match, add_to_order=True, gender=customer_gender)
            caption['pitched_product_ids'] = [match['product_id']]
            parts = [*parts[:-1], photo, caption, dict(parts[-1], clearance_addon=offer, pitched_product_ids=[match['product_id']])]
        if quote_turn:
            parts[-1]['quote_key'] = offer_key
        if question=='price.accept':text_parts[-1]['quote_total']=quote['total']
        disclosure = {} if 'alternative_price' in amounts else price_disclosure(quote if quote_turn else None, amounts)
        if disclosure:
            parts[-1]['price_disclosure'] = disclosure
        if free_size:
            for part in parts:
                if part['type'] == 'text' and mentions_free_size(part['text']):
                    part['size_explained_for'] = focus
        # Never slice off the closing text/question bubble when attaching prefix photos!
        return self.save(scope, key, reply_key, turn_id, snap['version'], [*photo_prefix, *parts])

    @staticmethod
    def addon_reference(catalog, state, match, photo, *, category=None, allow_regular=False):
        if len(state['cart']) != 1 or (not allow_regular and not state.get('purchase_event')):
            return None
        if (not match.get('matched_size') and match.get('matched_age_months') is None
                and match.get('matched_weight_kg') is None):
            return None
        offer = dict(product_id=match['product_id'], line_id=state['cart'][0]['line_id'],
                     size=match.get('matched_size') or '',
                     age_months=match.get('matched_age_months'),
                     weight_kg=match.get('matched_weight_kg'),
                     color=photo.get('color'), price_iqd=match['price_iqd'])
        if category:
            offer['category'] = category
        if allow_regular and not match.get('clearance'):
            offer['basket_addon'] = True
        return offer if sales_intelligence.clearance_addon_values(catalog, state, offer) else None

    def catalog_offer_parts(self, catalog, state, market):
        matches = market['matches'][:2]
        if not matches:
            return [dict(type='text', text='هسه ما لقيت عرض ثاني متوفر بهالاختيار.')]
        parts = []
        for match in matches:
            photos = self.product_photos(catalog.get(match['product_id']), match['colors'] or [])
            photo = photos[0] if photos else None
            offer = (self.addon_reference(catalog, state, match, photo, category=match['category'])
                     if photo and len(matches) == 1 else None)
            label = match['label'] or 'هالموديل'
            size = f" قياس {match['matched_size']}" if match['matched_size'] else ''
            colors = match['colors'] or []
            color = f' باللون {colors[0]}' if len(colors) == 1 else ''
            unit = f" للبكج ({match['unit_pieces']} قطع)" if match['unit_pieces'] > 1 else ''
            price = customer_copy.chat_amount(match['price_iqd'])
            description = f'{label}{size}{color}، {price}{unit}'
            if match['clearance']:
                description += ' بالتصفية'
            tiers = sales_intelligence.catalog_discount_tiers(match)
            if tiers:
                tier = min(tiers, key=lambda item: item['pieces'])
                count = 'القطعتين' if tier['pieces'] == 2 else f"{tier['pieces']} قطع"
                description += f"، و{count} بـ{customer_copy.chat_amount(tier['total_iqd'])}"
            elif match['free_delivery_at_pieces'] and not match['clearance'] and market['offer_kind'] == 'offer':
                free_at = match['free_delivery_at_pieces']
                description += ' ويا توصيل مجاني' if free_at <= match['unit_pieces'] else f'، والتوصيل مجاني من {free_at} قطع'
            if photo:
                parts.append(photo)
            caption = dict(type='text', text=description + '.')
            if offer:
                caption.update(text=caption['text'] + ' تحبين أضيفها ويا الأولى بنفس الطلب؟', clearance_addon=offer)
            parts.append(caption)
        return parts

    @staticmethod
    def clearance_caption(match, *, add_to_order=False, gender='female'):
        size = f" بقياس {match['matched_size']}" if match.get('matched_size') else ''
        price = customer_copy.chat_amount(match['price_iqd'])
        unit = f" للبكج ({match['unit_pieces']} قطع)" if match['unit_pieces'] > 1 else ''
        addon_disc = int(match.get('addon_discount_iqd') or 0)
        if not match.get('clearance'):
            label = match.get('label') or 'هالموديل'
            if gender == 'male':
                text = (
                    f'وعلى نفس التوصيل بدون أي أجرة إضافية 🌷 شوف هالموديل ({label}){size} '
                    f'متوفر بنفس القياس بـ{price}{unit}، إذا يعجبك أضيفه ويا الأول بنفس الطلب.'
                )
            else:
                text = (
                    f'وعلى نفس التوصيل بدون أي أجرة إضافية 🌷 شوفي هالموديل ({label}){size} '
                    f'متوفر بنفس القياس بـ{price}{unit}، إذا يعجبج أضيفه ويا الأول بنفس الطلب.'
                )
            return dict(type='text', text=text)
        if add_to_order and addon_disc > 0 and match.get('unit_pieces', 1) == 1:
            disc_text = customer_copy.chat_amount(addon_disc)
            new_price = customer_copy.chat_amount(max(0, match['price_iqd'] - addon_disc))
            text = (
                f'هالموديل متوفر{size} ضمن تصفية المخزن؛ إذا تضيفينه ويا الطلب '
                f'نسويلج عليه خصم {disc_text} (يصير بـ{new_price} بدل {price}) وعلى نفس التوصيل بدون أي تكلفة إضافية. '
                f'إذا يعجبج أضيفه ويا الأول بنفس الطلب.'
            )
            return dict(type='text', text=text)
        text = f'هالموديل عليه تصفية{size}، سعره {price}{unit}.'
        if add_to_order:
            text += ' إذا يعجبج أضيفه ويا الأول بنفس الطلب.'
        return dict(type='text', text=text)

    @staticmethod
    def no_photo(colors, label=''):
        what = f'لـ{label}' if label else 'لهاللون' if colors else 'لهالموديل'
        return dict(type='text', text=f'هسه ما عدنا صور {what} حتى أدزها.')

    def _browse_request(self, scope, request):
        """Carry the age and the refused garments the customer already stated into a new list of models."""
        texts = [json.loads(row[0]).get('text') or '' for row in self.store.db.execute(
            """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
               ORDER BY id DESC LIMIT 12""", (scope.key,))]
        age = request.get('age_years')
        if age is None:
            age = next((a for a in map(product_variants.child_age, texts) if a is not None), None)
        refused = set()
        for said in reversed(texts):
            now = set(catalog_profile.excluded_types(said))
            refused = (refused - set(catalog_profile.query_types(said))) | now
        wanted = set(request.get('categories') or ()) | {request.get('category')}
        return dict(request, age_years=age,
                    excluded_categories=sorted(set(request.get('excluded_categories') or ()) | refused - wanted))

    def browsing_photos(self, catalog, request, gender='female'):
        requested_cats = list(dict.fromkeys(request.get('categories') or ([request['category']] if request.get('category') else [])))
        excluded_cats = set(request.get('excluded_categories') or ())
        rej_colors = set(request.get('rejected_colors') or ())
        exclude_pid = request.get('exclude_product_id')
        requested_aud = request.get('audience') or ''

        def matches(product):
            if exclude_pid and product.get('product_id') == exclude_pid:
                return False
            if product.get('status', 'active') != 'active':
                return False
            family = catalog_profile.effective_family(product)
            name_family = catalog_profile.query_type(product.get('product_name', ''))
            if excluded_cats and (family in excluded_cats or name_family in excluded_cats):
                return False
            if requested_cats and not any(cat in {family, name_family} for cat in requested_cats):
                return False
            if rej_colors:
                p_cols = set(product_variants.colors(product.get('colors')))
                if p_cols and p_cols <= rej_colors:
                    return False
            if product_albums.stock_state(product) != 'available':
                return False
            if requested_aud:
                cand_aud = product_links._audience(product)
                if cand_aud and not catalog_profile.compatible_audience(cand_aud, requested_aud):
                    return False
            if request.get('length') is None:
                return True
            length = sales_strategy.measurement_fact(product, 'length')
            return bool(re.search(rf'(?<!\d){request["length"]}(?![\d.,])', checkout.normalized(length)))

        candidates = sorted((product for product in catalog.products.values() if matches(product)),
                            key=lambda product: not bool(set(request.get('occasions') or ()) & set(product.get('occasions') or [])))
        age_years = request.get('age_years')
        if age_years is not None and candidates:
            age_label = f'{int(age_years) if float(age_years).is_integer() else age_years} سنوات'
            age_fit = [p for p in candidates if not product_variants.order_choice_error(p, 'size', age_label)]
            if age_fit:
                candidates = age_fit
            elif request.get('include_caption') and all(p.get('selection_mode') == 'age' for p in candidates):
                # Never offer a teenager the toddler sets that happen to be left.
                return [dict(type='text', question_field='product', question_stage='nothing-fits', text=(
                    f'حالياً ما عندي موديل ثاني متوفر لعمر {product_variants.age_text(age_years)}، '
                    + ('تحب أشوفلك نوع ثاني أخي؟' if gender == 'male' else 'تحبين أشوفلج نوع ثاني عيوني؟')))]
        photos = []
        picked_products = []
        seen = set()
        limit = 4 if request.get('include_caption') else 5

        def _collect(use_colors):
            for product in candidates:
                color_list = (request.get('colors') or [None]) if use_colors else [None]
                for color in color_list:
                    for part in self.product_photos(product, [color] if color else [])[:1]:
                        if part['url'] not in seen:
                            seen.add(part['url'])
                            photos.append(part)
                            picked_products.append(product)
                            if len(photos) == limit:
                                return
                if len(photos) == limit:
                    return

        _collect(use_colors=True)
        color_fallback = False
        if not photos and request.get('colors') and candidates:
            # Requested color not photographed/stocked in this category — show available items in the SAME category
            # instead of saying nothing or falling back to a wrong category!
            _collect(use_colors=False)
            color_fallback = bool(photos)
        if photos and request.get('include_caption'):
            if request.get('include_prices') and picked_products:
                bits = []
                for p_b in picked_products:
                    nm = customer_copy.fact(p_b.get('product_name') or '')
                    try:
                        _, pr_b, _ = pricing.terms(p_b)
                        bits.append(f'{nm} ({customer_copy.chat_amount(pr_b)})' if nm else customer_copy.chat_amount(pr_b))
                    except Exception:
                        if nm:
                            bits.append(nm)
                summary = '، '.join(bits)
                if color_fallback:
                    cap_txt = f'حالياً هاللون ما متوفر بهالفئة، بس هاي الموديلات المتوفرة عدنا: {summary} 🌷 يا موديل عجبج أكثر؟'
                else:
                    cap_txt = f'تدللين من عيوني، هاي الموديلات المتوفرة: {summary} 🌷 يا موديل عجبج أكثر؟'
            else:
                cap_txt = 'تدللين من عيوني، هاي الموديلات المتوفرة 🌷 يا موديل عجبج أكثر حتى أكلج تفاصيله؟'
            photos.append(dict(
                type='text',
                text=cap_txt,
                question_field='product',
                question_key='product',
                offered_match_ids=[p['product_id'] for p in picked_products],
            ))
        return photos or [self.no_photo(request.get('colors') or [], 'بهالمواصفات')]

    def answer_pending_photo(self, scope, turn_id, outcome, catalog, policy, current, messages, accepted, greeting, contact):
        """Discuss a possible campaign product without applying it to the cart."""
        if outcome.get('latest_verified_image') and not current.strip():
            # A photo can be the answer to our request for a product reference.
            # Keep the customer's pending question instead of starting a price pitch.
            current = question_before_photo(messages)
        requested = requested_fields(current)
        wants_photos = catalog_photo_request(current)
        wants_purchase = not wants_photos and 'price' not in requested and purchase_selected(current)
        product_id = outcome.get('provisional_product')
        product = catalog.get(product_id) if product_id else {}
        if not product_id and re.search(r'(?:تصويره[ام]|تصوريه[ام]|تصويرها|تصوريها).{0,45}(?:ارسال|ارسلي|دزي).{0,12}صور',
                                        checkout.normalized(current)):
            wants_photos = True
        if 'availability' in sales_answers.topics(current):
            requested.append('stock')
            if 'colors' not in requested and product_variants.requested(current)['colors']:
                requested.append('colors')
            if 'sizes' not in requested and product_variants.requested(current)['sizes']:
                requested.append('sizes')
        if not product_id and self.product_photos:
            from ..sales_recovery import alternative_photo_request
            if alternative_photo_request(current):
                market = sales_intelligence.relevant(self.store.db, catalog, self.store.snapshot(scope)['data'],
                    None, current, requested=True, history=messages[:-1])
                if market['matches']:
                    return self.catalog_offer_parts(catalog, self.store.snapshot(scope)['data'], market)
            # Batch 3 rescue (rev#16542 "عمر سنتين"): when an image is unresolved (NO matched photos yet!)
            # and customer states a child's age in baraah-kids, keep the sale alive with matching catalog photos!
            if (scope.store in ('baraah-kids', 'nasmat-tifl') and not (outcome.get('pending_matched_ids') or [])
                    and product_variants.child_age(current) is not None):
                age_hits = self._age_matched_photos(catalog, current, messages, limit=3)
                if age_hits:
                    g_res = self._customer_gender(scope, current, messages)
                    sent_img_now = bool(messages and messages[-1].get('media_kind') in {'image', 'video'})
                    bits = []
                    for p_h, _ in age_hits:
                        nm = customer_copy.fact(p_h.get('product_name') or '')
                        try:
                            _, pr_h, _ = pricing.terms(p_h)
                            bits.append(f'{nm} ({customer_copy.chat_amount(pr_h)})')
                        except Exception:
                            if nm:
                                bits.append(nm)
                    summary = f': {"، ".join(bits)}' if bits else ''
                    if sent_img_now:
                        caption = (
                            f'وصلت صورتك أخي 🌷 هاي الموديلات المتوفرة عدنا لهالعمر{summary}، ياهو منهم اللي تقصده أو يعجبك؟'
                            if g_res == 'male'
                            else f'وصلت صورتج عيوني 🌷 هاي الموديلات المتوفرة عدنا لهالعمر{summary}، ياهو منهم اللي تقصدينه أو يعجبج؟'
                        )
                    else:
                        caption = (
                            f'تدلل أخي 🌷 هاي الموديلات المتوفرة عدنا لهالعمر{summary}، ياهو منهم يعجبك أكثر؟'
                            if g_res == 'male'
                            else f'تدللين عيوني 🌷 هاي الموديلات المتوفرة عدنا لهالعمر{summary}، ياهو منهم يعجبج أكثر؟'
                        )
                    return [ph for _, ph in age_hits] + [dict(
                        type='text', text=caption, question_field='product', question_key='product',
                        question_stage='photo-age-rescue',
                        offered_match_ids=[p['product_id'] for p, _ in age_hits],
                    )]
        # Answer comparison/advice/quality questions about 2+ already-matched photos (CONV #25 Dec 15:
        # "أي موديل أحسن برأيج؟ / أي واحد قماشه أحسن وأنوعيته أجود؟") instead of pausing on product_image_unresolved!
        pending_ids = [
            pid for pid in (outcome.get('pending_matched_ids') or [])
            if pid in catalog.products and catalog.products[pid].get('status', 'active') == 'active'
        ]
        from .contact import contact_only as _contact_only
        if (not product_id and len(pending_ids) >= 2 and current.strip()
                and not _contact_only(current)
                and not wants_photos and not outcome.get('active_cart')
                and not constraint(current) and not outcome.get('album_gap')
                and (not requested or set(requested).difference(POLICY_FIELDS) or wants_purchase)
                and not re.search(r'احسن|افضل|اجود|انصح|براي[جك]|الفرق|مقارن', checkout.normalized(current))):
            return self.album_followup(scope, turn_id, outcome, catalog, policy, current, messages,
                                       accepted, greeting, pending_ids)
        if outcome.get('unclear_album_choice') and not constraint(current):
            return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                        accepted, greeting, 'photo-link', multiple=True, unreadable=True)
        if (not product_id and len(pending_ids) >= 2 and current.strip()
                and messages and messages[-1].get('media_kind', 'text') == 'text'
                and re.search(
                    r'احسن|افضل|اجود|انصح|براي[جك]|الفرق|مقارن|اي\s+(?:واحد|موديل)|ياهو\s+(?:احسن|افضل|اجود)|قماش|نوعي[هة]|خام[هة]',
                    checkout.normalized(current),
                )):
            g_cmp = self._customer_gender(scope, current, messages)
            summaries = []
            for pid in pending_ids:
                p_cmp = catalog.products[pid]
                nm = customer_copy.fact(p_cmp.get('product_name') or '') or 'الموديل'
                fab = customer_copy.fact(p_cmp.get('fabric') or '')
                sz = customer_copy.fact(p_cmp.get('sizes') or '')
                try:
                    _, pr_c, _ = pricing.terms(p_cmp)
                    pr_s = customer_copy.chat_amount(pr_c)
                except Exception:
                    pr_s = ''
                bits = [nm]
                if fab:
                    bits.append(f'قماشه {fab}')
                if pr_s:
                    bits.append(f'بـ{pr_s}')
                if sz:
                    bits.append(f'({sz})')
                summaries.append(' '.join(bits))
            cmp_lead = (
                'اثنينهم مرتبين وخامتهم حلوة باللبس أخي 🌷 '
                if g_cmp == 'male'
                else 'اثنينهم مرتبين وخامتهم حلوة باللبس حياتي 🌷 '
            )
            cmp_tail = (
                ' وإلك حق الفحص كدام المندوب قبل الدفع. ياهو يعجبك نثبته إلك؟'
                if g_cmp == 'male'
                else ' وإلج حق الفحص كدام المندوب قبل الدفع. ياهو يعجبج نثبته إلج؟'
            )
            if len(summaries) > 2:
                cmp_lead = cmp_lead.replace('اثنينهم', 'الموديلات')
            return [dict(type='text', text=(cmp_lead if i == 0 else '') + summary + '.', product_id=pending_ids[i])
                    for i, summary in enumerate(summaries)] + [dict(
                type='text',
                text=cmp_tail.strip(),
                question_field='product', question_key='product', question_stage='photo-compare',
                offered_match_ids=pending_ids,
            )]
        if (not product_id and not wants_photos and current.strip()
                and ('inspection_policy' in requested
                     or hybrid_playbook.PHOTO_TRUST_RE.search(checkout.normalized(current))
                     or hybrid_playbook.INSPECTION_RISK_RE.search(checkout.normalized(current)))):
            # CONV #3 Dec 16 ("نفس الصورة والموديل لو بيها اختلاف / اذا يختلف ماستلم ولاادفع توصيل"):
            # reassure directly with the owner's zero-risk door-inspection policy instead of pausing!
            g_insp = self._customer_gender(scope, current, messages)
            insp_txt = (
                'اطمئن أخي، شرط عالفحص كدام المندوب قبل الدفع؛ وإذا ما عجبك الموديل أو ما طابق يرجع ويه المندوب بدون ما تدفع ولا دينار حتى أجور التوصيل 🌸 گوللي شكد العمر أو القياس المطلوب؟'
                if g_insp == 'male'
                else 'اطمئني حياتي، شرط عالفحص كدام المندوب قبل الدفع؛ وإذا ما عجبج الموديل أو ما طابق يرجع ويه المندوب بدون ما تدفعين ولا دينار حتى أجور التوصيل 🌸 گوليلي شكد العمر أو القياس المطلوب؟'
            )
            return [dict(type='text', text=insp_txt, question_field='product', question_key='product',
                         question_stage='photo-trust')]
        if (not product_id and len(pending_ids) >= 2 and current.strip() and not wants_purchase
                and (wants_photos or (requested and set(requested) <= {'price', 'sizes', 'colors', 'stock'}))):
            return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                        accepted, greeting, 'image-choice', multiple=True, matched_product_ids=pending_ids)
        if not product_id and 'price' in requested and sales_playbook.requested_quantity(current):
            fees = policy.get('delivery_fee') or {}
            province = destination(current) or contact.get('province')
            fee = fees.get(province) if isinstance(fees, dict) else None
            if fee is None and isinstance(fees, dict) and fees and len(set(fees.values())) == 1:
                fee = next(iter(fees.values()))
            if accepted and accepted[-1].get('question_stage') == 'photo-quantity':
                return dict(action='skipped')
            return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                        accepted, greeting, 'photo-quantity', multiple=True,
                                        amounts={'delivery_fee': fee} if 'delivery_fee' in requested and type(fee) is int else {})
        if not product_id and wants_photos:
            if accepted and accepted[-1].get('question_stage') == 'palette-product':
                return dict(action='skipped')
            prev_stage = accepted[-1].get('question_stage') if accepted else None
            return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                        accepted, greeting, 'photo-link' if prev_stage == 'product-detail' else 'palette-product',
                                        multiple=bool(prev_stage == 'image-choice'),
                                        unreadable=bool(prev_stage == 'product-detail'))
        if not product_id and not wants_purchase and set(requested) <= {'price', 'sizes', 'colors', 'stock'}:
            if requested and accepted and accepted[-1].get('question_stage') == 'product-detail':
                return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                            accepted, greeting, 'image-choice', multiple=True)
            if accepted and accepted[-1].get('question_stage') == 'image-choice':
                return dict(action='skipped')
        if not product_id and (wants_photos or wants_purchase or any(field not in POLICY_FIELDS for field in requested)):
            if accepted and accepted[-1].get('question_stage') in {'image-choice', 'photo-link'}:
                return dict(action='skipped')
            if accepted and accepted[-1].get('question_stage') == 'product-detail':
                return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                            accepted, greeting, 'photo-link', unreadable=True)
            return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                        accepted, greeting, 'product-detail')
        if wants_photos and product and self.product_photos:
            colors = product_variants.requested(current)['colors']
            photos = self.product_photos(product, colors)
            if photos:
                return photos[:5]
            context = dict(mode='continue', customer_message=current, recent_messages=messages,
                           recent_replies=accepted, question_field=None, next_step=dict(field=None, options=[]),
                           copy_budget=145, amounts={}, greeting=greeting, action_results={},
                           missing_catalog_photos=dict(colors=colors))
            return self.write(context, catalog, scope, turn_id, outcome['state_version'])
        if wants_purchase:
            if outcome.get('active_cart') or constraint(current):
                return dict(action='photo_review')
            target = {'event': outcome['photo_pending'], 'product_id': product_id}
            if accepted and accepted[-1].get('confirm_photo_product') == target:
                return dict(action='skipped')
            label = customer_copy.reply_category(product) or customer_copy.fact(product.get('product_name'))[:70].strip()
            parts = self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                         accepted, greeting, 'confirm-product', label=label)
            parts[-1]['confirm_photo_product'] = target
            return parts
        if product and not current.strip() and turn_id == outcome['photo_pending']:
            requested = ['price']
        if not requested and outcome.get('latest_verified_image') and weight_fit(product, current):
            requested = ['sizes']
        if not requested and product and (
            product_variants.child_age(current) is not None
            or product_variants.requested(current)['colors']
            or product_variants.requested(current)['sizes']
        ):
            target = {'event': outcome['photo_pending'], 'product_id': product_id}
            if not (accepted and accepted[-1].get('confirm_photo_product') == target):
                label = customer_copy.fact(product.get('product_name'))[:70].strip() or customer_copy.reply_category(product)
                parts = self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                             accepted, greeting, 'confirm-product', label=label)
                parts[-1]['confirm_photo_product'] = target
                return parts
        if not requested and re.fullmatch(r'(?:هاي|هذا|هاذا|هاذي|هذي|هاذ|هذني|ذني|هذه)\s*[.!؟?]*', checkout.normalized(current).strip()):
            if not (accepted and accepted[-1].get('question_stage') == 'product-detail'):
                return self.ask_about_photo(scope, turn_id, outcome['state_version'], catalog, current, messages,
                                            accepted, greeting, 'product-detail')
        if not requested:
            # NEVER go silent when a customer sends address/phone while a multi-photo batch is pending!
            from .contact import declarations as _contact_declarations
            if _contact_declarations(current, contact):
                g_pend = self._customer_gender(scope, current, messages)
                if pending_ids:
                    if accepted and accepted[-1].get('question_stage') == 'photo-contact-clarify':
                        return [dict(type='text', text='يكفي تكتبلي رقم الصورة اللي عجبتك 🌷'
                                     if g_pend == 'male' else 'يكفي تكتبينلي رقم الصورة اللي عجبتج 🌷',
                                     question_field='product', question_key='product', question_stage='photo-number')]
                    names = [customer_copy.fact((catalog.products[pid].get('product_name') or '')) for pid in pending_ids[:3]]
                    names = [n for n in names if n]
                    nm_str = ' أو '.join(names) if names else 'الموديلات اللي دزيتيها'
                    ask_p = (f'تدلل أخي 🌷 يا موديل من ({nm_str}) تريد نثبته إلك؟'
                             if g_pend == 'male'
                             else f'تدللين عيوني 🌷 يا موديل من ({nm_str}) تريدين نثبته إلج؟')
                else:
                    ask_p = ('تدلل أخي 🌷 بس دزلي صورة أو اسم الموديل اللي تريده والقياس حتى أثبتلك الطلب مباشرة؟'
                             if g_pend == 'male'
                             else 'تدللين عيوني 🌷 بس دزيلي صورة أو اسم الموديل اللي تريدينه والقياس حتى أثبتلج الطلب مباشرة؟')
                return [dict(type='text', text=ask_p, question_field='product', question_key='product', question_stage='photo-contact-clarify')]
            return dict(action='skipped')

        facts = []
        for field in requested:
            pid = '@store' if field in POLICY_FIELDS else product_id
            fact = resolve_fact(catalog, pid, field, policy)
            if field == 'stock':
                stock = product_albums.stock_state(product)
                fact = dict(field='stock', value=stock) if stock != 'unknown' else None
            if fact is None:
                if pid and (field == 'wholesale' or outcome.get('latest_verified_image')
                            and field in {'fabric', 'fabric_feel', 'cut', 'width', 'length', 'stretch'}):
                    return dict(action='missing_fact', product_id=pid, field=field)
                return dict(action='photo_review')
            facts.append(dict(product_id=pid, **fact))
        amounts = {}
        price_units = None
        promotion = None
        if 'price' in requested:
            try:
                price_units, amounts['unit_price'], _ = pricing.terms(product)
                if outcome.get('latest_verified_image'):
                    promotion = next(iter(pricing.offer_tiers(product)), None)
                    if promotion:
                        amounts['offer_total'] = promotion[1]
            except ValueError:
                return dict(action='photo_review')
        if 'delivery_fee' in requested:
            free_minimum, product_fee = pricing.delivery_terms(product)
            fees = policy.get('delivery_fee')
            province = destination(current) or contact.get('province')
            fee = 0 if free_minimum == 1 else product_fee
            if fee is None and isinstance(fees, dict):
                fee = fees.get(province)
                if fee is None and fees and len(set(fees.values())) == 1:
                    fee = next(iter(fees.values()))
            if type(fee) is int:
                amounts['delivery_fee'] = fee
        quantity = sales_playbook.requested_quantity(current) or quoted_offer_quantity(current)
        if quantity and 'price' in requested and product and outcome.get('latest_verified_image'):
            try:
                quote = pricing.quote([dict(product_id=product_id, quantity=quantity)], [product],
                                      amounts.get('delivery_fee'))
            except ValueError:
                pass
            else:
                amounts = quote_amounts(quote)
                promotion = None
        version = outcome['state_version']
        context = dict(mode='continue', state={'contact': contact}, facts=facts, policies=policy, amounts=amounts,
                       product_facts={fact['field']: fact['value'] for fact in facts if fact['product_id']==product_id},
                       question_field=None, next_step=dict(field=None, options=[]), copy_budget=220,
                       customer_message=current, requested_fields=requested, recent_messages=messages,
                       recent_replies=accepted, greeting=greeting,
                       action_results=dict(delivery_time=policy.get('delivery_time')),
                       provisional_photo=not outcome.get('latest_verified_image'),
                       promotion_quantity=promotion[0] if promotion else None)
        if outcome.get('latest_verified_image'):
            fit = weight_fit(product, current)
            context.update(verified_photo_product_id=product_id,
                           progress=dict(fit=fit, price_unit_quantity=price_units),
                           value_facts=dict(fit_availability=dict(stock=product_albums.stock_state(product),
                               roomy_cut=False, limited_stock=False)))
        elif product_id:
            context['possible_photo_product'] = customer_copy.reply_category(product) or customer_copy.fact(
                product.get('product_name'))[:70].strip()
        if product.get('variant_stock'):
            color, size = variant_inventory.target(current)
            context['variant_stock'] = dict(color=variant_inventory.color_key(color),
                size=variant_inventory.size_key(product, size) if size else '',
                available=variant_inventory.choices(product) if product_albums.stock_state(product) == 'available' else [])
        parts = self.write(context, catalog, scope, turn_id, version)
        if any(part['type'] != 'text' for part in parts):
            return dict(action='photo_review')
        return parts

    @staticmethod
    def album_label(product):
        label = customer_copy.reply_category(product)
        if label:
            return label
        native_type = str(product.get('product_type') or '')
        if native_type in {'تراك', 'طقم', 'بدلة', 'قمصلة', 'فستان', 'تنورة', 'قميص'}:
            return native_type
        family = catalog_profile.effective_family(product)
        return catalog_profile.TYPES.get(family, '').split(' / ', 1)[0]

    def album_followup(self, scope, turn_id, outcome, catalog, policy, current, messages, accepted, greeting, ids):
        """Keep comparisons separate from purchase. Refresh SKU evidence on every turn."""
        items = []
        for number, pid in enumerate(ids[:8], 1):
            p = catalog.products[pid]
            item = dict(product_id=pid, name=self.album_label(p) or f'قطعة الصورة {number}',
                        stock=product_albums.stock_state(p), fabric=customer_copy.fact(p.get('fabric') or ''),
                        sizes=customer_copy.fact(p.get('sizes') or '', 'sizes'),
                        colors=customer_copy.fact(p.get('colors') or ''))
            if p.get('variant_stock'):
                item['available'] = [dict(color=r.get('color'), size=r.get('size'))
                                     for r in variant_inventory.choices(p)]
            for field in ('season', 'lining', 'fabric_feel'):
                fact = resolve_fact(catalog, pid, field, policy)
                if fact:
                    item[field] = fact['value']
            try:
                _, price, _ = pricing.terms(p)
                if price and item['stock'] == 'available':
                    item['price'] = customer_copy.chat_amount(price)
            except (TypeError, ValueError):
                pass
            items.append(item)
        # A follow-up about stock, fabric or sizing can be answered on its own.
        # Keep the product choice pending without forcing the same closing question.
        fields = requested_fields(current)
        mixed_sizes = 'sizes' in fields and len({bool(p['sizes']) for p in items}) > 1
        ask = 'product' if (mixed_sizes or purchase_selected(current)
                            or checkout.normalized(current).strip() in {'تمام', 'اي', 'اوك'}) else None
        accessory = (re.search(r'(?<!\w)(?:ال)?كلاو(?!\w)', current)
                     and not re.search(r'منفصل|مفرد|وحد[هة]|مال|بيها|وياها|مثبت', current)
                     and any(re.search(r'قمصل|جاكيت|معطف', item['name']) for item in items))
        if accessory:
            ask = 'accessory'
        context = dict(mode='continue', customer_message=current, recent_messages=messages,
                       recent_replies=accepted, greeting=greeting, action_results={},
                       customer_gender=self._customer_gender(scope, current, messages),
                       policies=policy, requested_fields=fields, amounts={}, copy_budget=360,
                       album_followup=items, question_field=ask,
                       next_step=dict(field=ask, options=[p['name'] for p in items if p['stock']=='available']))
        asked_ages = product_variants.child_ages(current)
        if len(asked_ages) == 1 and set(fields) <= {'price', 'sizes'} and not accessory:
            # «عمر ٤ سنه» about the pictures: «متوفر» alone promised an age some of them do not come in.
            label, cmap = product_variants.age_text(asked_ages[0]), child_size_index.load_cm_age_map(self.store.db, scope.store)
            answers = []
            for number, item in enumerate(items, 1):
                p, answer = catalog.products[item['product_id']], {}
                if item['stock'] == 'available' and item['sizes'] and p.get('selection_mode', 'age') == 'age':
                    fits = age_is_sold(p, asked_ages[0], cmap)
                    answer = dict(age_answer=f'متوفر لعمر {label}' if fits else
                                  f"ما متوفر لعمر {label}، قياساته {item['sizes']}")
                answers.append(dict(item, photo_number=number, price_summary=item.get('price', ''), **answer))
            if answers and all(a.get('age_answer') or a['stock'] == 'out' for a in answers) and any(a.get('age_answer') for a in answers):
                parts = fact_recovery_parts(dict(context, photo_clarification=dict(
                    matched_products=answers, per_model_photos=True, requested_fields=[])))
                parts[-1].update(question_field='product', question_key='product', question_stage='album-discussion')
                if outcome.get('shown_alternatives'):
                    parts[-1]['shown_alternatives'] = ids
                return parts
        if accessory:
            context['clarify_accessory'] = 'استوضحي بسؤال قصير هل الكلاو مال القمصلة لو قبعة منفصلة، بدون افتراض توفر أو نفاد.'
        if 'delivery_fee' in fields:
            # «شكد سعر توصيل» after a list of models: without the amount every written fee was refused.
            contact = self.store.snapshot(scope)['data']
            fees = policy.get('delivery_fee') if isinstance(policy.get('delivery_fee'), dict) else {}
            fee = fees.get(destination(current) or contact['contact'].get('province') or contact.get('quote_province'))
            if fee is None and len(set(fees.values())) == 1:
                fee = next(iter(fees.values()))
            if type(fee) is int:
                context['amounts'] = dict(delivery_fee=fee)
        parts = self.write(context, catalog, scope, turn_id, outcome['state_version'])
        if ask:
            parts[-1].update(question_field=ask, question_key=ask, question_stage='album-discussion')
        if outcome.get('shown_alternatives'):
            parts[-1]['shown_alternatives'] = ids
        return parts

    @staticmethod
    def _second_model_offered(catalog, focus, accepted):
        """«تحبين تشوفين الموديل الثاني بالجوزي؟»: the one other model of that kind in a colour this one lacks."""
        offer = checkout.normalized((accepted[-1].get('text') or '') if accepted else '')
        if not re.search(r'(?<!\w)(?:[ات]شوف\w*|ا?دز(?:لك|لج))(?!\w).*(?<!\w)(?:ال)?موديل\s+(?:ال)?ثاني', offer):
            return None
        here = catalog.products[focus]
        wanted = [c for c in product_variants.requested(re.sub(r'(?<!\w)بال', 'ال', offer))['colors']
                  if c not in product_variants.colors(here.get('colors'))]
        family = catalog_profile.effective_family(here)
        found = [p for pid, p in catalog.products.items() if pid != focus and wanted and p.get('status', 'active') == 'active'
                 and product_albums.stock_state(p) == 'available' and catalog_profile.effective_family(p) == family
                 and set(wanted) <= set(product_variants.colors(p.get('colors')))]
        return (found[0], wanted) if len(found) == 1 else None

    @staticmethod
    def shown_after_photo_question(catalog, accepted):
        """Models already offered in the last reply after we asked which model the photo shows."""
        texts = [part for part in accepted if part.get('type') == 'text']
        if not texts or not any(part.get('asked_photo_refs') for part in texts[-6:]):
            return []
        return [catalog.products[pid] for pid in (texts[-1].get('offered_match_ids') or [])[:3]
                if pid in catalog.products and catalog.products[pid].get('status', 'active') == 'active']

    def about_shown_models(self, scope, shown, current, messages, stage):
        """Answer about the models on screen instead of asking about the photo again."""
        male = self._customer_gender(scope, current, messages) == 'male'
        with_colors = 'colors' in requested_fields(current) or bool(re.search(r'(?<!\w)(?:ال)?(?:لون|الوان)(?!\w)', checkout.normalized(current)))
        bits = []
        for product in shown:
            name = customer_copy.fact(product.get('product_name') or '')
            colors = '، '.join(product_variants.colors(product.get('colors') or '')) if with_colors else ''
            try:
                price = customer_copy.chat_amount(pricing.terms(product)[1])
            except (ValueError, TypeError):
                price = ''
            detail = '، '.join(item for item in (f'لونها {colors}' if colors else '', f'سعرها {price}' if price else '') if item)
            bits.append(f'{name} ({detail})' if detail else name)
        ask = (('هي هاي اللي تريدها؟' if male else 'هي هاي اللي تريديها؟') if len(shown) == 1 else
               ('ياهو منهم تريد؟' if male else 'ياهو منهم تريدين؟'))
        part = dict(type='text', text=f'{"، ".join(bits)} 🌷 {ask}', question_field='product', question_key='product',
                    question_stage=stage, offered_match_ids=[product['product_id'] for product in shown])
        if len(shown) == 1:
            part['offered_single_product'] = shown[0]['product_id']
        return part

    def ask_about_photo(self, scope, turn_id, version, catalog, current, messages, accepted, greeting,
                        stage, *, multiple=False, label='', unreadable=False, amounts=None, matched_product_ids=None):
        from .preview import ImageObserver
        ev_payload = self.store.evidence(scope, turn_id)['payload']
        refs = ev_payload.get('media_ref')
        photo_sources = ev_payload.get('photo_sources') if isinstance(ev_payload.get('photo_sources'), dict) else {}
        if isinstance(refs, list) and len(refs) > ImageObserver.MAX_REFERENCES:
            return [dict(type='text', text=f'عيوني، دزّيلي الصور على دفعات، كل دفعة لحد {ImageObserver.MAX_REFERENCES} صور حتى أشوفهن وحدة وحدة 🌷',
                         reference_clarification=True, question_field='product', question_stage=stage)]
        observation = self.store.snapshot(scope)['data'].get('media_observations', {}).get(str(turn_id), {})
        unique_urls = list(dict.fromkeys(refs or ())) if isinstance(refs, list) else []
        raw_positions = observation.get('positions', [])
        pid_to_photo_source = {}
        unknown_photo_sources = []
        for pos_idx, pos in enumerate(raw_positions):
            if pos.get('sticker') or pos.get('contact_image'):
                continue
            url = unique_urls[pos_idx] if pos_idx < len(unique_urls) else ''
            src = photo_sources.get(url) if url else None
            if pos.get('product_id'):
                if isinstance(src, dict) and pos['product_id'] not in pid_to_photo_source:
                    pid_to_photo_source[pos['product_id']] = src
            elif isinstance(src, dict):
                unknown_photo_sources.append(src)
        slots = [p for p in raw_positions if not p.get('sticker') and not p.get('contact_image')]
        unknown = [str(i) for i, pos in enumerate(slots, 1) if not pos.get('product_id')]
        partial = bool(multiple and unknown and matched_product_ids)
        # Task 3.3: Unresolved image -> reply once with "هاي الصورة من يا موديل؟ أو گليلي شنو تحبين"
        # and attach 2-3 closest available catalog items with photos (never repeat for the same image).
        if (stage == 'product-detail' and not matched_product_ids and not unreadable
                and not ('price' in requested_fields(current) and sales_playbook.requested_quantity(current))):
            from .settings import store_flag_enabled
            if store_flag_enabled(self.store.db, scope.store, 'sales_image_unresolved_continue', default=True):
                already_asked_same_ref = False
                if unique_urls and accepted:
                    for prev in accepted[-6:]:
                        if prev.get('asked_photo_refs') == unique_urls:
                            already_asked_same_ref = True
                            break
                if already_asked_same_ref:
                    return []
                shown = self.shown_after_photo_question(catalog, accepted) if not unique_urls else []
                if shown:
                    return [self.about_shown_models(scope, shown, current, messages, stage)]
                rescue_hits = []
                if self.product_photos:
                    need_rows, need_known = self.options_for_need(scope, catalog, current)
                    rescue_hits = [(p, ph) for p, ph in need_rows if ph]
                    if not rescue_hits and current.strip() and product_variants.child_age(current) is not None:
                        rescue_hits = self._age_matched_photos(catalog, current, messages, limit=3)
                    if not rescue_hits and current.strip():
                        asked_fams = catalog_profile.query_types(current)
                        if asked_fams:
                            seen_u = set()
                            for p_cat in catalog.products.values():
                                if p_cat.get('status', 'active') != 'active' or product_albums.stock_state(p_cat) != 'available':
                                    continue
                                pf = catalog_profile.effective_family(p_cat)
                                nf = catalog_profile.query_type(p_cat.get('product_name', ''))
                                if not any(cat in {pf, nf} for cat in asked_fams):
                                    continue
                                for ph in self.product_photos(p_cat, [])[:1]:
                                    if ph.get('url') and ph['url'] not in seen_u:
                                        seen_u.add(ph['url'])
                                        rescue_hits.append((p_cat, ph))
                                        break
                                if len(rescue_hits) >= 3:
                                    break
                    if not rescue_hits and not need_known:
                        seen_u = set()
                        for p_cat in catalog.products.values():
                            if p_cat.get('status', 'active') != 'active' or product_albums.stock_state(p_cat) != 'available':
                                continue
                            for ph in self.product_photos(p_cat, [])[:1]:
                                if ph.get('url') and ph['url'] not in seen_u:
                                    seen_u.add(ph['url'])
                                    rescue_hits.append((p_cat, ph))
                                    break
                            if len(rescue_hits) >= 3:
                                break
                if rescue_hits:
                    g_res = self._customer_gender(scope, current, messages)
                    bits = []
                    for p_h, _ in rescue_hits:
                        nm = customer_copy.fact(p_h.get('product_name') or '')
                        try:
                            _, pr_h, _ = pricing.terms(p_h)
                            bits.append(f'{nm} ({customer_copy.chat_amount(pr_h)})')
                        except Exception:
                            if nm:
                                bits.append(nm)
                    summary = '، '.join(bits)
                    cap = (
                        f'هاي الصورة من يا موديل؟ أو گلّي شنو تحب 🌷 وهذني أقرب موديلات متوفرة عدنا: {summary}'
                        if g_res == 'male'
                        else f'هاي الصورة من يا موديل؟ أو گليلي شنو تحبين 🌷 وهذني أقرب موديلات متوفرة عدنا: {summary}'
                    )
                    return [dict(ph, reference_clarification=True) for _, ph in rescue_hits] + [dict(
                        type='text', text=cap, reference_clarification=True,
                        question_field='product', question_key='product', question_stage=stage,
                        asked_photo_refs=unique_urls,
                        offered_match_ids=[p['product_id'] for p, _ in rescue_hits],
                    )]
        matched_products = []
        for idx, pid in enumerate((matched_product_ids or [])[:8], start=1):
            prod = catalog.products.get(pid)
            if not prod:
                continue
            price_text = ''
            try:
                tiers = pricing.offer_tiers(prod)
                if tiers:
                    def _fmt_price(val):
                        return f'{val // 1000} ألف' if val >= 1000 and val % 1000 == 0 else f'{val:,} دينار'
                    parts_p = [f'{qty} قطعة بـ {_fmt_price(total)}' if qty > 1 else f'القطعة بـ {_fmt_price(total)}'
                               for qty, total in sorted(tiers)[:2]]
                    price_text = '، '.join(parts_p)
            except (ValueError, TypeError):
                price_text = ''
            if not price_text:
                raw_price = prod.get('price')
                if isinstance(raw_price, str) and raw_price.strip().isdigit():
                    raw_price = int(raw_price)
                if isinstance(raw_price, (int, float)) and raw_price > 0:
                    val = int(raw_price)
                    price_text = f'{val // 1000} ألف' if val >= 1000 and val % 1000 == 0 else f'{val:,} دينار'
                else:
                    price_text = customer_copy.fact(str(raw_price or ''))
            matched_products.append({
                'photo_number': next((i for i, pos in enumerate(slots, 1) if pos.get('product_id') == pid), idx),
                'product_id': pid,
                'name': self.album_label(prod) or f'قطعة الصورة {idx}',
                'search_names': customer_copy.fact(str(prod.get('keywords') or ''))[:80],
                'stock': product_albums.stock_state(prod),
                'price_summary': price_text,
                'fabric': customer_copy.fact(prod.get('fabric') or '')[:100],
                'colors': customer_copy.fact(prod.get('colors') or '')[:80],
                'sizes': customer_copy.fact(prod.get('sizes') or '', 'sizes')[:80],
            })
            album_ages = product_variants.child_ages(current)
            if len(album_ages) == 1 and prod.get('sizes') and prod.get('selection_mode', 'age') == 'age' and (
                    matched_products[-1]['stock'] == 'available'):
                # «الموديلات اكو عمر ٣؟»: «متوفر» alone would promise an age this model does not come in.
                label_age = product_variants.age_text(album_ages[0])
                matched_products[-1]['age_answer'] = (
                    f'متوفر لعمر {label_age}' if age_is_sold(prod, album_ages[0]) else
                    f"ما متوفر لعمر {label_age}، قياساته {matched_products[-1]['sizes']}")
        per_model_photos = bool(self.product_photos and len(matched_products) >= 2)
        all_sold_out = bool(matched_products) and all(item.get('stock') != 'available' for item in matched_products)
        q_field = ('alternatives.photos' if all_sold_out else 'photo.reference') if per_model_photos else 'photo.reference'
        photo_clarification = dict(multiple=multiple, possible_product=label, unreadable=unreadable,
                                   quantity_quote=stage == 'photo-quantity',
                                   per_model_photos=per_model_photos,
                                   all_sold_out=all_sold_out,
                                   requested_fields=requested_fields(current),
                                   matched_products=matched_products)
        context = dict(mode='continue', customer_message=current, recent_messages=messages, recent_replies=accepted,
                       question_field=q_field, next_step=dict(field=q_field, options=[],
                           known_album=per_model_photos and not partial and not all_sold_out),
                       copy_budget=460 if len(matched_products) >= 2 else 145,
                       amounts=amounts or {}, greeting=greeting, action_results={},
                       photo_clarification=photo_clarification,
                       hybrid_sales_playbook=hybrid_playbook.build_playbook(
                           current,
                           store_id=scope.store,
                           question=q_field,
                           amounts=amounts or {},
                           photo_clarification=photo_clarification,
                           recent_messages=messages,
                       ))
        matched_native_ids = [
            pid_to_photo_source[item['product_id']]['platform_id']
            for item in matched_products
            if (pid_to_photo_source.get(item['product_id']) or {}).get('native_reply')
            and (pid_to_photo_source.get(item['product_id']) or {}).get('platform_id')
        ]
        distinct_native_per_photo = (
            scope.channel == 'zernio'
            and len(matched_native_ids) == len(matched_products)
            and len(set(matched_native_ids)) == len(matched_products)
            and len(matched_products) >= 1
        )
        if partial and matched_products:
            # Preserve the customer's numbering on non-reply channels; omit raw numbering when replying natively per photo.
            context['photo_clarification']['missing_photo_numbers'] = unknown
            context['photo_clarification']['native_reply_per_photo'] = distinct_native_per_photo
            parts = fact_recovery_parts(context)
        elif any(item.get('age_answer') for item in matched_products):
            parts = fact_recovery_parts(context)
        else:
            parts = self.write(context, catalog, scope, turn_id, version)

        def _model_photo(prod):
            if not self.product_photos or not prod:
                return []
            try:
                return self.product_photos(prod, [], include_unavailable=True)[:1]
            except TypeError:
                return self.product_photos(prod, [])[:1]

        def _attach_photo_quote(part_dict, src):
            if isinstance(src, dict) and src.get('native_reply') and src.get('platform_id'):
                part_dict['reply_to_platform_id'] = src['platform_id']
                if isinstance(src.get('local_id'), int):
                    part_dict['reply_to_local_id'] = src['local_id']
                return True
            return False

        if per_model_photos:
            interleaved = []
            def wrong_amount(item, part):
                # Verify the price beside each picture, not just that it occurs somewhere in the album.
                def amounts_in(value):
                    return {int(num.replace(',', '')) * (1 if unit == 'دينار' else 1000)
                            for num, unit in re.findall(r'(\d+(?:,\d{3})*)\s*(الف|الاف|دينار)', checkout.normalized(value))}
                given = amounts_in(part.get('text', ''))
                return bool(given - amounts_in(item['price_summary']))

            if (len(parts) < len(matched_products) or
                    any(wrong_amount(item, part) for item, part in zip(matched_products, parts))
                    or any(wrong_amount({'price_summary': ''}, part) for part in parts[len(matched_products):])):
                parts = fact_recovery_parts(context) or parts
            if len(parts) >= len(matched_products):
                for idx, item in enumerate(matched_products):
                    prod = catalog.products.get(item['product_id'])
                    src = pid_to_photo_source.get(item['product_id'])
                    text_part = dict(parts[idx])
                    text_part['product_id'] = item['product_id']
                    if distinct_native_per_photo and _attach_photo_quote(text_part, src):
                        interleaved.append(text_part)
                    else:
                        for photo_part in _model_photo(prod):
                            interleaved.append(dict(photo_part))
                        _attach_photo_quote(text_part, src)
                        interleaved.append(text_part)
                for extra in parts[len(matched_products):]:
                    interleaved.append(dict(extra))
            else:
                for item in matched_products:
                    prod = catalog.products.get(item['product_id'])
                    for photo_part in _model_photo(prod):
                        interleaved.append(dict(photo_part))
                interleaved.extend(dict(p) for p in parts)
            parts = interleaved
        elif self.product_photos and len(matched_products) == 1 and multiple:
            prod = catalog.products.get(matched_products[0]['product_id'])
            src = pid_to_photo_source.get(matched_products[0]['product_id'])
            if distinct_native_per_photo and src:
                tagged = []
                for idx_p, p in enumerate(parts):
                    tp = dict(p, product_id=matched_products[0]['product_id'])
                    if idx_p == 0:
                        _attach_photo_quote(tp, src)
                    tagged.append(tp)
                parts = tagged
            else:
                photos = _model_photo(prod)
                if photos:
                    parts = [dict(photos[0]), *(dict(p, product_id=matched_products[0]['product_id']) for p in parts)]
        if partial and matched_products:
            if per_model_photos:
                parts.pop()  # Replace the general choice prompt with the missing reference only.
            else:
                parts[-1]['text'] = parts[-1]['text'].rsplit('\n\n', 1)[0]
            native_unknowns = [s for s in unknown_photo_sources if s.get('native_reply') and s.get('platform_id')]
            distinct_unknowns = len(native_unknowns) == len(unknown) and len({s['platform_id'] for s in native_unknowns}) == len(unknown)
            if scope.channel == 'zernio' and distinct_unknowns and len(native_unknowns) <= 3:
                for u_src in native_unknowns:
                    u_part = dict(type='text', text='عيوني، هاي الصورة مو واضحة عندي، ممكن توضحين اسم الموديل أو علامة تميّزه حتى أشيكه إلج؟')
                    _attach_photo_quote(u_part, u_src)
                    parts.append(u_part)
            else:
                numbers = ' و'.join(unknown)
                parts.append(dict(type='text', text=f'عيوني، ممكن تدزّيلي لقطة أوضح لرقم {numbers} بس؟'))
        if (len(matched_products) >= 2 and not partial and parts and parts[-1].get('type') == 'text'
                and ALBUM_TOTAL.search(checkout.normalized(current))
                and all(item['stock'] == 'available' and not str(item.get('age_answer') or '').startswith('ما ')
                        for item in matched_products)):
            # «هذني الاربع قطع شكد حسابهن»: a price beside each photo is not the sum they asked for.
            chosen = [catalog.products[item['product_id']] for item in matched_products]
            try:
                quoted = pricing.quote([dict(product_id=p['product_id'], quantity=1) for p in chosen], chosen, None)
            except (ValueError, TypeError):
                quoted = None
            if quoted:
                label = pieces_label(len(chosen))
                saved = ' بعد خصم التصفية' if quoted['total_addon_discount_iqd'] else ''
                fees = (self.policy_loader(scope.store) or {}).get('delivery_fee')
                fees = set(fees.values()) if isinstance(fees, dict) else set()
                after_fee = (f"، ومع التوصيل {customer_copy.chat_amount(quoted['product_total'] + next(iter(fees)))}"
                             if len(fees) == 1 and type(next(iter(fees))) is int
                             and not any(pricing.delivery_terms(p)[0] or pricing.delivery_terms(p)[1] is not None for p in chosen)
                             else ' بدون التوصيل')
                ask = 'تحب أثبتلك' if self._customer_gender(scope, current, messages) == 'male' else 'تحبين أثبتلج'
                parts[-1] = dict(parts[-1], album_total=True,
                                 text=f"مجموع {label} {customer_copy.chat_amount(quoted['product_total'])}{saved}{after_fee}. {ask} {label}؟")
        for part in parts:
            part['reference_clarification'] = True
        parts[-1].update(question_field='product', question_key='product', question_stage=stage)
        return parts

    def write(self, context, catalog, scope, turn_id, version):
        question = context['question_field']
        strict = getattr(type(self.writer), 'structured_sales', False)
        guard_answer_first = store_flag_enabled(
            self.store.db, scope.store, 'sales_answer_first_guard_enabled', default=True,
        )
        style_guard_on = store_flag_enabled(
            self.store.db, scope.store, 'sales_style_guard_enabled', default=True,
        )
        asked_topics = list(context.get('answer_first_topics') or [])
        known_facts_ctx = context.get('known_facts') or {}
        recent_replies = list(context.get('recent_replies') or [])
        parts = None
        last_raw_parts = None
        best_valid_parts = None
        answer_first_retried = False
        repeat_retried = False
        dry_retried = False
        for attempt in range(3):
            try:
                parts = self.writer.repair(context, parts, error) if attempt else self.writer(context)
                last_raw_parts = parts
                validated = self.validate_parts(parts, context, catalog, strict)
                best_valid_parts = validated
                reply_blob = '\n'.join(p.get('text', '') for p in validated if p.get('type') == 'text')
                if (style_guard_on and not repeat_retried
                        and not str(question or '').startswith('contact.')
                        and is_repetitive_reply(reply_blob, recent_replies)):
                    repeat_retried = True
                    error = 'style_guard: رد مكرر ومطابق لرد سابق؛ أعيدي الصياغة بأسلوب مختلف ومختصر.'
                    if getattr(type(self.writer), 'repair', None) is not None:
                        continue
                if guard_answer_first and not answer_first_retried and context.get('mode') == 'continue':
                    unresolved_prod = bool((context.get('progress') or {}).get('product_unresolved'))
                    prod_only_topics = {'price', 'total_with_delivery', 'color_options', 'size_availability', 'fabric'}
                    eff_topics = [
                        t for t in asked_topics
                        if not (t == 'color_options' and (context.get('action_results') or {}).get('omit_color_list'))
                        and not (unresolved_prod and t in prod_only_topics)
                    ]
                    missed = missing_answer_topics(reply_blob, eff_topics)
                    reasked = reasked_known_fact(reply_blob, known_facts_ctx, question_field=question)
                    if missed or reasked:
                        answer_first_retried = True
                        notes = []
                        if missed:
                            notes.append('الزبون سأل عن ' + '، '.join(missed) + ' ولم تُجب')
                        if reasked:
                            notes.append(f'لا تعيدي سؤال ({reasked}) لأن المعلومة موجودة في known_facts')
                        error = 'answer_first_guard: ' + '؛ '.join(notes)
                        if getattr(type(self.writer), 'repair', None) is not None:
                            continue
                if style_guard_on and not dry_retried:
                    reason = objections.dry_reason(reply_blob, context.get('customer_message', ''), asked_topics)
                    if reason:
                        dry_retried = True
                        error = 'style_guard: ' + reason + '؛ أعيدي الصياغة.'
                        if getattr(type(self.writer), 'repair', None) is not None:
                            continue
                return self._with_fit_note(validated, context)
            except (ValueError, DecisionUnavailable) as exc:
                failure = exc
                error = str(exc)
                if isinstance(exc, DecisionUnavailable) or getattr(type(self.writer), 'repair', None) is None:
                    break
        # Never create a human review solely because the answer-first retry failed: accept best valid reply!
        if best_valid_parts is not None:
            return self._with_fit_note(best_valid_parts, context)

        # Try FREE deterministic recovery (greeting/courtesy/same-day/facts/soft-repair of safe draft)
        # BEFORE escalating to the expensive backup consultant model.
        recovered = self.recover_wording(context, catalog, strict, raw_parts=last_raw_parts, last_error=error)
        if recovered:
            return recovered
        try:
            state = self.store.snapshot(scope)['data']
            product_ids = {line['product_id'] for line in state['cart']}
            if state.get('focus_product_id') in catalog.products:
                product_ids.add(state['focus_product_id'])
            product_ids.update(fact['product_id'] for fact in context.get('facts', []) if fact['product_id'] != '@store')
            consultation_context = dict(context, products=[catalog.products[pid] for pid in sorted(product_ids)
                                                           if pid in catalog.products])
            advice = consult(self.store, scope, turn_id, version, 'writer', self.backup,
                             consultation_context, error, parts, history_loader=self.history_loader)
            if advice is not None:
                try:
                    guided = dict(context, consultant_guidance=advice)
                    guided_parts = self.writer(guided)
                    last_raw_parts = guided_parts
                    return self.validate_parts(guided_parts, guided, catalog, strict)
                except (ValueError, DecisionUnavailable) as exc:
                    error = str(exc)
                    raise BackupFailed('primary_reply_failed_after_consultation') from exc
        except BackupFailed as rejected:
            recovered = self.recover_wording(context, catalog, strict, raw_parts=last_raw_parts, last_error=error)
            if recovered:
                return recovered
            if str(rejected) == 'primary_reply_failed_after_consultation' and (
                    facts := self._stock_facts_part(context, catalog, state, error)):
                return [facts]
            said = checkout.normalized(context.get('customer_message') or '')
            if plain := self._plain_no(context, catalog, state, said):
                return [plain]
            if (str(error or '').startswith('reply.booking') and context.get('mode') == 'continue'
                    and not state.get('order_id') and re.search(r'عنوان|(?<!\w)(?:ال)?رقم|موبايل|ثبت|حجز', said)
                    and not re.search(r'[؟?]|(?<!\w)(?:شكد|شنو|شلون|شوكت|وين|متوفر|اكو|ليش|ما|مو|لا)(?!\w)', said)):
                # The words claimed a booking that does not exist: ask for what it really lacks.
                male = context.get('customer_gender') == 'male'
                if state.get('cart') or state.get('focus_product_id'):
                    from .light_turns import _missing_booking_prompt
                    text, field = _missing_booking_prompt(state, catalog, gender='male' if male else 'female')
                else:
                    text, field = ('تدلل أخي، بس گلي يا موديل ولأي عمر حتى أثبتلك إياه؟' if male else
                                   'تدللين عيوني، بس گوليلي يا موديل ولأي عمر حتى أثبتلج إياه؟'), 'product'
                return [dict(type='text', text=text, question_field=field)]
            if (str(error or '').startswith('reply.question') and context.get('mode') == 'continue'
                    and not state.get('order_id') and not state.get('cart') and not state.get('focus_product_id')
                    and re.fullmatch(r'(?:(?:هلو|مرحبا|السلام عليكم|اريد|ريد|اريده|اريدها|عايز[هة]?|عاوز[هة]?|ابي|ابغى|احجز|اطلب|اشتري|'
                                     r'الطلب|طلب|هذا|هذه|هاي|هذي|ده|دي|دا|منه|منها|واحد[هة]?|وحد[هة]|لو سمحت|عيني|حبيبتي|اخي)[\s.،,!]*)+',
                                     said.strip())):
                # «عايز الطلب ده» with no picture: every draft that asked which model was refused; ask it plainly.
                return [dict(type='text', question_field='product', text=(
                    'تدلل أخي، يا موديل تريد؟ دز صورته حتى أشوفلك المتوفر 🌷' if context.get('customer_gender') == 'male'
                    else 'تدللين عيوني، يا موديل تريدين؟ دزي صورته حتى أشوفلج المتوفر 🌷'))]
            if (str(error or '').startswith(('reply.question', 'reply.variant_stock')) and context.get('mode') == 'continue' and len(said) <= 60
                    and not state.get('order_id') and not state.get('cart')
                    and not re.search(r'[؟?]|(?<!\w)(?:شكد|سعر\w*|بيش|شوكت|وين|ليش|توصيل|لا|ما|مو)(?!\w)', said)):
                # «ولد» after the age: every draft was refused, but the shelf already answers it.
                heard = [dict(actor='customer', text=json.loads(row[0]).get('text') or '') for row in self.store.db.execute(
                    """SELECT payload FROM sales_v2_events WHERE scope=? AND actor='customer' AND kind='message'
                       ORDER BY id DESC LIMIT 5""", (scope.key,))][::-1]
                shown = self._age_matched_photos(catalog, said, heard)
                if shown:
                    ids = [product['product_id'] for product, _ in shown]
                    return [dict(photo, type='image', product_id=product['product_id']) for product, photo in shown] + [dict(
                        type='text', question_field='product', offered_match_ids=ids, shown_alternatives=ids, text=(
                            'هذا المتوفر لنفس العمر 🌷 يا موديل يعجبك؟' if context.get('customer_gender') == 'male'
                            else 'هذا المتوفر لنفس العمر 🌷 يا موديل يعجبج؟'))]
            raise
        if isinstance(failure, DecisionUnavailable):
            raise failure
        if question == 'product' or context.get('progress', {}).get('product_unresolved'):
            raise DecisionUnavailable('product_reply_retryable') from failure
        raise DecisionRejected('writer_invalid_after_validation') from failure

    @staticmethod
    def _plain_no(context, catalog, state, said):
        """«وبناطير ماعدكم» or «اريد اشوفه بفيديو» after every draft was refused: the plain truth, no «ثواني»."""
        if (context.get('mode') != 'continue' or state.get('order_id') or len(said) > 60
                or re.search(r'(?<!\w)(?:الغ|لغ|رفض|ارجع|ترجيع|استبدال|بدلو|وصل)', said)):
            return None
        male = context.get('customer_gender') == 'male'
        kinds = catalog_profile.query_types(said)
        if kinds and not any((product.get('status') or 'active') == 'active' and is_garment(product, kinds)
                             for product in catalog.products.values()):
            text = 'هالنوع هسه ما متوفر عدنا أخي 🌷' if male else 'هالنوع هسه ما متوفر عدنا عيوني 🌷'
        elif re.search(r'(?<!\w)(?:ال|ب)?في?ديو(?!\w)', said) and re.search(r'اريد|ممكن|اكو|عندكم|عدكم|دز|اشوف', said):
            text = ('المتوفر عدنا صور الموديل أخي، وتفحصه براحتك كدام المندوب قبل الدفع 🌷' if male
                    else 'المتوفر عدنا صور الموديل عيوني، وتفحصينه براحتج كدام المندوب قبل الدفع 🌷')
        else:
            return None
        part = dict(type='text', text=text)
        if state.get('cart') or state.get('focus_product_id'):
            from .light_turns import _missing_booking_prompt
            ask, part['question_field'] = _missing_booking_prompt(state, catalog, gender='male' if male else 'female')
            part['text'] += '\n' + ask
        return part

    @staticmethod
    def _stock_facts_part(context, catalog, state, error):
        """«قياس اكبر 3xl موجود؟» after every draft was refused: state what the warehouse counts, no «ثواني»."""
        product = catalog.products.get(state.get('focus_product_id'))
        said = checkout.normalized(context.get('customer_message') or '')
        if (not product or not product.get('variant_stock') or context.get('mode') != 'continue' or state.get('order_id')
                or not str(error or '').startswith(('reply.question', 'reply.size_label'))
                or not re.search(r'لوان|(?<!\w)(?:ال)?لون|قياس|سايز|وزن|كيلو|\d?x+l|لارج|موجود|متوفر|باقي|خلص|سعر|شكد', said)
                or product_albums.stock_state(product) != 'available'):
            return None
        sizes = {}
        for row in variant_inventory.choices(product):
            sizes.setdefault(row.get('color') or '', []).append(variant_inventory.friendly_size_label(row.get('size') or ''))
        listed = '، '.join(' '.join(bit for bit in (color, ' و'.join(dict.fromkeys(filter(None, found)))) if bit)
                          for color, found in sizes.items())
        try:
            price = customer_copy.chat_amount(pricing.terms(product)[1])
        except (TypeError, ValueError):
            return None
        return dict(type='text', text=f'المتوفر من هالموديل حالياً: {listed}. وسعر القطعة {price} 🌷') if listed else None

    @staticmethod
    def _with_fit_note(parts, context):
        """An off-range offer always carries its honest explanation."""
        note = context.get('fit_note') or context.get('fit_advice')
        blob = ' '.join(p.get('text', '') for p in parts if p.get('type') == 'text')
        if not note or re.search(r'قياسات[هة]|قصّت|قصت|قصة|ينلبس|ناخذ قياس', blob):
            return parts
        out, added = [], False
        for part in parts:
            if not added and part.get('type') == 'text':
                part = dict(part, text=f"{note} {part['text']}")
                added = True
            out.append(part)
        return out

    def recover_wording(self, context, catalog, strict, *, raw_parts=None, last_error=''):
        if context.get('clarify_accessory'):
            return [dict(type='text', text='تقصدون كلاو القمصلة لو قبعة وحدها؟')]
        if context.get('album_followup'):
            items = context['album_followup']
            available = [p for p in items if p['stock']=='available']
            fields = context.get('requested_fields', [])
            key = next((f for f in ('price', 'lining', 'fabric_feel', 'season', 'fabric', 'colors', 'sizes')
                        if f in fields), None)
            if not available:
                return None
            wanted = product_variants.requested(context.get('customer_message') or '')['colors']
            keys = {variant_inventory.color_key(color) for color in wanted}
            if keys and not any(keys & {variant_inventory.color_key(c) for c in product_variants.colors(p.get('colors'))}
                                for p in available):
                dear = 'أخي' if context.get('customer_gender') == 'male' else 'عيوني'
                stocked = '، '.join(f"{p['name']} ({p['colors']})" for p in available if p.get('colors'))
                return [dict(type='text', text=f"{' و'.join(wanted)} ما متوفر بهذني الموديلات {dear}."
                                               + (f' المتوفر: {stocked}.' if stocked else ''))]
            summary = []
            for item in items:
                name = item['name']
                if item['stock'] == 'out':
                    summary.append(f'{name} مخلص هسه')
                elif item in available:
                    detail = item.get(key) if key else None
                    summary.append(f'{name} {detail}' if detail else f'{name} متوفر')
            if key not in {None, 'price', 'colors', 'sizes'} and any(not p.get(key) for p in available):
                return None
            result = [dict(type='text', text='، '.join(summary))]
            if context.get('question_field'):
                result.append(dict(type='text', text='يا قطعة تقصدون؟' if len(available)>1
                                   else f"تقصدون {available[0]['name']}؟"))
            return result
        if str(last_error or '').startswith('reply.variant_stock'):
            focus = catalog.products.get((context.get('state') or {}).get('focus_product_id')) or {}
            said = context.get('customer_message') or ''
            children = (context.get('known_facts') or {}).get('children') or []
            age = product_variants.child_age(said)
            months = round(float(age) * 12) if age else children[0].get('age_months') if len(children) == 1 else None
            if months and focus.get('variant_stock') and focus.get('selection_mode') == 'age':
                wanted = product_variants.requested(said)['colors']
                part = self._stock_answer(focus, wanted[0] if len(wanted) == 1 else '', months,
                                          context.get('customer_gender') == 'male')
                if part:
                    return [part]
        if str(last_error or '').startswith('reply.booking'):
            # Never turn a fabricated receipt into a weaker promise by editing the verb.
            if not context.get('question_field') and not context.get('facts'):
                return None
            raw_parts = None
        parts = self.same_day_recovery(context)
        if parts:
            return parts
        # Bulletproof deterministic recovery when alternative photos are already attached (eliminates
        # primary_reply_failed_after_consultation crashes on OOS/age-mismatch turns!).
        attached_alts = context.get('attached_alternative_products') or []
        if attached_alts and context.get('mode') == 'continue' and not context.get('amounts'):
            bits = []
            for item in attached_alts[:3]:
                nm = str(item.get('name') or '').strip()
                pr = str(item.get('price') or '').strip()
                if nm and pr:
                    bits.append(f'{nm} ({pr})')
                elif nm:
                    bits.append(nm)
            g_rec = context.get('customer_gender') or 'female'
            summary = '، '.join(bits)
            if len(attached_alts) == 1:
                rec_txt = (f'حبيبي القياس المطلوب ما متوفر بهالموديل، بس أرفقتلك هالبديل المتوفر: {summary} 🌷 يعجبك هالموديل البديل؟'
                           if g_rec == 'male'
                           else f'حبيبتي القياس المطلوب ما متوفر بهالموديل، بس أرفقتلج هالبديل المتوفر: {summary} 🌷 يعجبج هالموديل البديل؟')
            else:
                rec_txt = (f'حبيبي القياس المطلوب ما متوفر بهالموديل، بس أرفقتلك هالموديلات المتوفرة: {summary} 🌷 يا موديل عجبك أكثر من هذني؟'
                           if g_rec == 'male'
                           else f'حبيبتي القياس المطلوب ما متوفر بهالموديل، بس أرفقتلج هالموديلات المتوفرة: {summary} 🌷 يا موديل عجبج أكثر من هذني؟')
            said = context.get('customer_message') or ''
            if (not (context.get('state') or {}).get('focus_product_id') and product_variants.child_age(said) is None
                    and not product_variants.requested(said)['sizes'] and not product_variants.weight_answer(said)):
                # «اكو قياس خاص» with no model and no size: nothing was checked, so nothing is «ما متوفر».
                rec_txt = (f'هذا المتوفر عدنا هسه: {summary} 🌷 يا موديل عجبك وشكد القياس اللي تريده؟' if g_rec == 'male'
                           else f'هذا المتوفر عدنا هسه: {summary} 🌷 يا موديل عجبج وشكد القياس اللي تريدينه؟')
            try:
                return self.validate_parts([dict(type='text', text=rec_txt)], context, catalog, strict)
            except ValueError:
                pass
        parts = fact_recovery_parts(context)
        if parts:
            try:
                return self.validate_parts(parts, context, catalog, strict)
            except ValueError:
                pass
        quick = self.greeting_recovery(context) or self.courtesy_recovery(context)
        if quick:
            return quick
        if raw_parts:
            repaired = self.soft_repair_parts(raw_parts, context, catalog, strict)
            if repaired:
                return repaired
        # Safe unresolved-product recovery (R#6 Dec 16 Meta quick-reply "جاكيت بحجم أكبر" + "تكلفة التوصيل"):
        if (context.get('mode') == 'continue' and context.get('question_field') == 'product'
                and context.get('progress', {}).get('product_unresolved')):
            g_un = context.get('customer_gender') or 'female'
            if 'delivery_fee' in (context.get('amounts') or {}) and set(context['amounts'].keys()) == {'delivery_fee'}:
                un_txt = ('التوصيل {{delivery_fee}} لكل المحافظات 🌷 دزلي صورة الموديل اللي عجبك أو گوللي شكد العمر المطلوب حتى أساعدك؟'
                          if g_un == 'male'
                          else 'التوصيل {{delivery_fee}} لكل المحافظات 🌷 دزّيلي صورة الموديل اللي عجبج أو گوليلي شكد العمر المطلوب حتى أساعدج؟')
            elif not context.get('amounts'):
                un_txt = ('يا هلا بيك أخي 🌷 دزلي صورة الموديل اللي عجبك أو گوللي شكد العمر المطلوب حتى أساعدك؟'
                          if g_un == 'male'
                          else 'يا هلا بيج عيوني 🌷 دزّيلي صورة الموديل اللي عجبج أو گوليلي شكد العمر المطلوب حتى أساعدج؟')
            else:
                un_txt = ''
            if un_txt:
                try:
                    return self.validate_parts([dict(type='text', text=un_txt)], context, catalog, strict)
                except ValueError:
                    pass
        # Live Bug #4 (rev#18828) & #6 (rev#18831) bulletproof deterministic rescues:
        # 1) Unavailable color requested -> clearly state the color is unavailable + show available colors instead of crashing!
        fb_rec = context.get('business_feedback') or {}
        if (context.get('mode') == 'continue' and not context.get('amounts')
                and fb_rec.get('field') == 'color' and fb_rec.get('requested')):
            req_col = customer_copy.fact(fb_rec.get('requested') or '')
            avail_col = customer_copy.fact(fb_rec.get('available') or '')
            g_col = context.get('customer_gender') or 'female'
            q_col = context.get('question_field')
            lead_col = f'أخي اللون {req_col} ما متوفر بهالموديل حالياً' if g_col == 'male' else f'حبيبتي اللون {req_col} ما متوفر بهالموديل حالياً'
            if avail_col:
                lead_col += f'، المتوفر فقط {avail_col}'
            if q_col and q_col.endswith('.color'):
                ask_col = f'، تحب نعتمد {avail_col or "لون ثاني"}؟ 🌷' if g_col == 'male' else f'، تحبين نعتمد {avail_col or "لون ثاني"}؟ 🌷'
            elif q_col == 'alternatives.photos':
                ask_col = '، تحب أدزلك صور موديل بديل متوفر؟ 🌷' if g_col == 'male' else '، تحبين أدزلج صور موديل بديل متوفر؟ 🌷'
            elif q_col is None:
                ask_col = ' 🌷'
            else:
                ask_col = ''
            if ask_col:
                try:
                    return self.validate_parts([dict(type='text', text=lead_col + ask_col)], context, catalog, strict)
                except ValueError:
                    pass
        # 2) Unresolved kids age query when no matching item exists (rev#18831 "اريد عمر سنه ولادي"):
        if (context.get('mode') == 'continue' and not context.get('amounts')
                and context.get('progress', {}).get('product_unresolved')
                and product_variants.child_age(context.get('customer_message') or '') is not None):
            g_age = context.get('customer_gender') or 'female'
            if context.get('question_field') is None:
                age_txt = ('حالياً ما متوفر عدنا موديل لهالعمر بالضبط أخي 🌷'
                           if g_age == 'male'
                           else 'حالياً ما متوفر عدنا موديل لهالعمر بالضبط عيوني 🌷')
            else:
                age_txt = ('حالياً ما متوفر عدنا موديل لهالعمر بالضبط أخي، تحب تشوف أقرب موديل متوفر؟ 🌷'
                           if g_age == 'male'
                           else 'حالياً ما متوفر عدنا موديل لهالعمر بالضبط عيوني، تحبين تشوفين أقرب موديل متوفر؟ 🌷')
            try:
                return self.validate_parts([dict(type='text', text=age_txt)], context, catalog, strict)
            except ValueError:
                pass
        # Final safe checkout rescue: NEVER kill a ready-to-book buyer (e.g. "تمام اريد احجزها")
        # when all facts are settled and only contact info is needed!
        q_rec = context.get('question_field')
        if (context.get('mode') == 'continue' and not context.get('amounts')
                and not context.get('business_feedback')
                and q_rec in {'contact.details', 'contact.phone', 'contact.address', 'contact.province'}):
            vstock = context.get('variant_stock')
            vstock_ok = True
            if vstock and vstock.get('size'):
                avail = vstock.get('available') or []
                req_sz = variant_inventory.resolve_age_stock_size(avail, vstock['size'])
                req_col = product_variants.normalized(vstock.get('color') or '')
                vstock_ok = any(
                    r.get('size') == req_sz and (not req_col or product_variants.normalized(r.get('color') or '') == req_col)
                    for r in avail
                )
            if vstock_ok:
                g_rec = context.get('customer_gender') or 'female'
                chk_txt = checkout_question(q_rec, g_rec, final_detail=q_rec != 'contact.details')
                try:
                    return self.validate_parts([dict(type='text', text=chk_txt)], context, catalog, strict)
                except ValueError:
                    pass
        return None

    def soft_repair_parts(self, raw_parts, context, catalog, strict):
        """Deterministically fix cosmetic/next_step issues on a safe model draft, then re-validate fully."""
        if not isinstance(raw_parts, list) or not raw_parts:
            return None
        if any(not isinstance(p, dict) or p.get('type') != 'text' or not str(p.get('text') or '').strip() for p in raw_parts):
            return None
        question = context.get('question_field')
        cleaned = [dict(type='text', text=p['text'].strip()) for p in raw_parts]
        # 1. Strip contact echo lines if the model echoed phone/address
        contact = context.get('state', {}).get('contact', {})
        for p in cleaned:
            if contact.get('phone') and checkout.phone_number(p['text']) == contact['phone']:
                p['text'] = re.sub(r'(?<!\d)(?:\+?964|00964|0)?[\s-]*7(?:[\s-]*\d){9}(?!\d)', '', p['text']).strip()
            p['text'] = re.sub(
                r'(?:(?:وصلن\w*|استلم\w*|سجلت\s+يمي|حفظت\s+يمي)\s+(?:ال)?(?:رقم|عنوان|بيانات)|(?:و)?رقم(?:ج|چ|ك)\s+(?:يمي|موجود|محفوظ|وصلني))[^.!؟?\n]*[.!،]?\s*',
                '', p['text'],
            ).strip()
        cleaned = [p for p in cleaned if p['text']]
        if not cleaned:
            return None
        # 2. If question_field is None, convert stray '?'/'؟' to '.' so safe prose passes copy_guard
        if question is None:
            for p in cleaned:
                p['text'] = re.sub(r'[؟?]+', '.', p['text']).strip()
        else:
            # Ensure at most ONE question mark at the very end; if missing the planned ask, append deterministic ask
            asks = {
                'product': 'دزّيلي صورة الموديل اللي عجبج حتى أشوفلج تفاصيله وتوفره؟',
                'quote.province': 'لأي محافظة التوصيل عيوني؟',
                'price.accept': 'يناسبج هالحساب حتى نكمّل الحجز؟',
                'offer.quantity': 'تاخذين قطعة وحدة لو تستفادين من عرض القطعتين بنفس التوصيل؟',
                'purchase_intent': 'تحبين نثبتلج الحجز هسه؟',
                'alternatives.photos': 'تحبين أدزلج صور موديلات بديلة متوفرة تعجبج؟',
                'catalog.show_option': 'تحبين أدزلج صورته تشوفين شكله وتفاصيله؟',
                'inventory.alternative': 'تحبين أشوفلج لون أو قياس ثاني متوفر يناسبج؟',
                'alternative.color': 'شنو اللون اللي ببالج حتى أشوفلج خيار قريب؟',
            }
            by_leaf = {
                'color': 'يا لون عجبج أكثر حتى نعتمدلج إياه؟',
                'size': 'شنو القياس اللي يناسبج عيوني؟',
                'weight_kg': 'شكد الوزن تقريباً حتى أختارلج القياس المضبوط؟',
                'age_months': 'فدوة شكد عمر الطفل حتى أشوفلج القياس المضبوط؟',
            }
            action_res = context.get('action_results') or {}
            if question == 'product' and action_res.get('photos_attached'):
                if action_res.get('attached_alternative_photos') and action_res.get('photos_attached_count') == 1:
                    fallback_ask = 'يعجبج هالموديل البديل حياتي؟ 🌷'
                else:
                    fallback_ask = ('تحبين نثبتلج هالموديل حياتي؟ 🌷'
                                    if action_res.get('photos_attached_count') == 1
                                    else 'يا موديل عجبج أكثر من هذني حياتي؟ 🌷')
            elif question.startswith('contact.'):
                fallback_ask = checkout_question(question, 'female', final_detail=question != 'contact.details')
            elif question.startswith('alternative.'):
                fallback_ask = 'تحبين أشوفلج موديل بديل متوفر يناسبج عيوني؟'
            else:
                leaf = question.rsplit('.', 1)[-1]
                cur_prod = context.get('current_product') or {}
                if leaf == 'color' and len(product_variants.colors(cur_prod.get('colors'))) <= 1:
                    fallback_ask = by_leaf['age_months'] if cur_prod.get('size_system') == 'age' else by_leaf['size']
                elif leaf == 'size' and cur_prod.get('size_system') == 'age':
                    fallback_ask = by_leaf['age_months']
                else:
                    fallback_ask = asks.get(question) or by_leaf.get(leaf)
            # First try with stray interior '?' normalized to '.'
            for p in cleaned[:-1]:
                p['text'] = re.sub(r'[؟?]+', '.', p['text']).strip()
            if len(re.findall(r'[؟?]+', cleaned[-1]['text'])) > 1:
                segs = re.split(r'[؟?]+', cleaned[-1]['text'])
                cleaned[-1]['text'] = '. '.join(s.strip() for s in segs[:-2] if s.strip())
                tail_q = (segs[-2] if len(segs) >= 2 else '').strip()
                cleaned[-1]['text'] = (cleaned[-1]['text'] + '. ' + tail_q + '؟').lstrip('. ').strip()
            try:
                return self.validate_parts(cleaned, context, catalog, strict)
            except ValueError as exc:
                err_txt = str(exc)
                if 'low-stock claim' in err_txt:
                    for p in cleaned:
                        p['text'] = re.sub(
                            r'\s*(?:و)?(?:آخر|اخر)\s+قطع(?:ة|ه)?|\s*(?:ال)?كمي[ةه]\s+محدود[ةه]|\s*باقي\s+قطع\s+قليل[ةه]',
                            '', p['text'],
                        ).strip()
                    cleaned = [p for p in cleaned if p['text']]
                elif err_txt.startswith(('reply.layout', 'reply.length')):
                    split_texts = self.split_short_bubbles([p['text'] for p in cleaned], max_len=115, max_parts=4)
                    cleaned = [dict(type='text', text=t) for t in split_texts if t.strip()]
                elif err_txt.startswith('reply.booking') and not context.get('action_results', {}).get('order_saved'):
                    for p in cleaned:
                        p['text'] = re.sub(r'(?:سجلت(?:ه|ها|هم|هن)?|ثبتت)\s+يم[يى]', 'اخترنا', p['text'])
                        p['text'] = re.sub(r'اعتمدت(?:ل[جچك]|لك)?\s+', 'اخترنا ', p['text'])
                        p['text'] = re.sub(r'\s*و?راح\s+نجهز(?:ه|ها|هم|هن)?\s+(?:الج|الك|لج|لك|الچ|إلك|إلج)', '', p['text']).strip()
                elif err_txt.startswith('reply.delivery_fee') and context.get('amounts', {}).get('delivery_fee'):
                    for p in cleaned:
                        p['text'] = re.sub(r'(?:ال)?توصيل\s+(?:مجاني|بلاش)', 'التوصيل مو مجاني، أجوره {{delivery_fee}}', p['text'])
                elif fallback_ask and err_txt.startswith(('reply.next_step', 'reply.question',
                                                          'reply.alternative: never send a bare')):
                    for p in cleaned:
                        p['text'] = re.sub(r'[؟?]+', '.', p['text']).strip()
                    if len(cleaned) >= 5:
                        cleaned = cleaned[:4]
                    cleaned.append(dict(type='text', text=fallback_ask))
        try:
            return self.validate_parts(cleaned, context, catalog, strict)
        except ValueError as exc:
            if question is None and str(exc).startswith('reply.alternative: never send a bare'):
                # «مخلص» is refused without a question while this turn may not ask one: offer more in a statement.
                more = ('وإذا تحب موديلات ثانية متوفرة، گلي وأدزلك صورها 🌷' if context.get('customer_gender') == 'male'
                        else 'وإذا تحبين موديلات ثانية متوفرة، گوليلي وأدزلج صورها 🌷')
                try:
                    return self.validate_parts([*cleaned[:3], dict(type='text', text=more)], context, catalog, strict)
                except ValueError:
                    return None
            if str(exc).startswith('reply.length: shorten'):
                # Correct but too long, three times over: keep whole sentences from the start, and the closing question.
                pieces = [piece.strip() for part in cleaned for piece in re.findall(r'[^.!؟?\n]+[.!؟?\n]*', part['text']) if piece.strip()]
                ending = [pieces.pop()] if pieces and question is not None and re.search(r'[؟?]\W*$', pieces[-1]) else []
                if question is not None and not ending and fallback_ask:
                    ending = [fallback_ask]
                while pieces:
                    pieces.pop()
                    if len(' '.join(pieces).split()) < 4:
                        return None
                    try:
                        return self.validate_parts([dict(type='text', text=text) for text in (
                            ' '.join(pieces), *ending)], context, catalog, strict)
                    except ValueError as shorter:
                        if not str(shorter).startswith(('reply.length', 'reply.layout')):
                            return None
                return None
            if question is not None or not str(exc).startswith('reply.question'):
                return None
        # Nothing may be asked now: keep what the draft states and drop only its questions.
        kept = []
        for part in raw_parts:
            for sentence in re.findall(r'[^.!؟?\n]+[.!؟?\n]*', part['text']):
                try:
                    validate_copy([dict(type='text', text=sentence)], None, context.get('action_results'))
                except ValueError:
                    continue
                kept.append(sentence.strip())
        if max((len(sentence.split()) for sentence in kept), default=0) < 4:
            return None  # A bare courtesy would hide an unanswered message.
        try:
            return self.validate_parts([dict(type='text', text=' '.join(kept))], context, catalog, strict)
        except ValueError:
            return None

    @staticmethod
    def courtesy_recovery(context):
        if context.get('mode') != 'continue':
            return None
        g_c = context.get('customer_gender') or 'female'
        raw_msg = (context.get('customer_message') or '').strip()
        if raw_msg and re.fullmatch(r'[\s👍👌❤❤️🤍🌹🌸🌷🙏😊😍🥰👏✨]+', raw_msg):
            if context.get('question_field') == 'product':
                txt_p = ('يا هلا بيك أخي 🌷 دزلي صورة الموديل اللي عجبك أو گوللي شكد القياس المطلوب حتى أساعدك؟'
                         if g_c == 'male'
                         else 'يا هلا بيج عيوني 🌷 دزّيلي صورة الموديل اللي عجبج أو گوليلي شكد عمر الطفل حتى أساعدج؟')
                return [dict(type='text', text=txt_p)]
            if context.get('question_field') is None:
                return [dict(type='text', text='تدلل عيني، بأي وقت بالخدمة 🌷' if g_c == 'male' else 'تدللين عيوني، بأي وقت بالخدمة 🌷')]
        if context.get('question_field') is not None:
            return None
        from .intent import is_just_browsing as _is_just_browsing
        if _is_just_browsing(raw_msg):
            return [dict(type='text', text='على راحتك أخي، تصفح براحتك وأي قطعة تعجبك آني بالخدمة 🌷' if g_c == 'male'
                         else 'على راحتج عيوني، تصفحي براحتج وأي قطعة تعجبج آني بالخدمة 🌷')]
        clean = checkout.normalized(raw_msg).strip(' .!؟?،🌷🌹❤🌸')
        if re.fullmatch(
            r'(?:تمام|اوكي|اوك|ماشي|حسنا|شكرا|مشكور[هة]?|ممنون[هة]?|تسلم(?:ين|ون)?|عاشت\s+ايد[جچك]|يسلمو|بارك\s+الله\s+بي[جچك]|رحم\s+الله\s+والدي[جچك]|الله\s+يحفظ[جچك])'
            r'(?:\s+(?:تمام|اوكي|ماشي|شكرا|مشكور[هة]?|ممنون[هة]?|تسلم(?:ين|ون)?|عاشت\s+ايد[جچك]|يسلمو|عيني|عيوني|حبيبتي|حبي|عمري|حياتي|جزيلا|كلش|هوايه|ورد[هة]))*',
            clean,
        ):
            return [dict(type='text', text='تدلل عيني، بأي وقت بالخدمة 🌷' if g_c == 'male' else 'تدللين عيوني، بأي وقت بالخدمة 🌷')]
        return None

    @staticmethod
    def same_day_recovery(context):
        if context.get('action_results', {}).get('order_saved'):
            return None
        if only_same_day_question(context['customer_message']):
            text = sales_answers.same_day_reply(context.get('policies', {}).get('delivery_time'))
            if text:
                return [dict(type='text', text=text)]
        if context.get('question_field') == 'delivery_deadline.accept':
            window = context.get('policies', {}).get('delivery_time') or '24 ساعة إلى يومين'
            msg_norm = checkout.normalized(context.get('customer_message') or '')
            if re.search(r'باجر|باچر|غدا', msg_norm) and not sales_answers.same_day_delivery(msg_norm):
                base = f'حياتي ما نكدر نضمن يوصل باجر بالضبط، {format_delivery_time(window)}'
            else:
                base = sales_answers.same_day_reply(window) or f'حبيبتي ما نكدر نضمن التوصيل بنفس اليوم، {format_delivery_time(window)}'
            g_sd = context.get('customer_gender') or 'female'
            ask = ('إذا يناسبك هالوقت نثبتلك الحجز أخي؟ 🌷' if g_sd == 'male'
                   else 'إذا يناسبج هالوقت نثبتلج الحجز عيوني؟ 🌷')
            if not base.rstrip().endswith(('؟', '?')):
                base = base.rstrip(' .') + ' ' + ask
            return [dict(type='text', text=base)]
        return None

    @staticmethod
    def greeting_recovery(context):
        if context.get('mode') != 'continue':
            return None
        g_gr = context.get('customer_gender') or 'female'
        clean = checkout.normalized(context.get('customer_message', '')).strip(' .!؟?،🌷🌹❤🌸').lower()
        clean = re.sub(r'\s+(?:حبيبتي|عيني|حبي|عمري|حياتي|خويه|اخي|اختي)$', '', clean).strip()
        if re.fullmatch(r'(?:(?:السلام|سلام)(?:\s+عليكم(?:\s+ورحمة\s+الله(?:\s+وبركاته)?)?)?|مرحبا|مراحب|هلاو?|هلو+|الو+|الوو+|صباح (?:الخير|النور)|مساء (?:الخير|النور)|شلونكم|شخباركم|hi|hello|hey)', clean):
            welcome_bit = 'يا هلا بيك أخي 🌷' if g_gr == 'male' else 'يا هلا بيج 🌷'
            greeting = (f'وعليكم السلام، {welcome_bit}' if clean.startswith(('السلام', 'سلام')) else
                        'صباح النور 🌷' if clean == 'صباح الخير' else
                        'مساء النور 🌷' if clean == 'مساء الخير' else welcome_bit)
            q_field = context.get('question_field')
            if q_field == 'product':
                action_res = context.get('action_results') or {}
                if action_res.get('photos_attached'):
                    ask_p = (('تحب نثبتلك هالموديل أخي؟ 🌷' if g_gr == 'male' else 'تحبين نثبتلج هالموديل حياتي؟ 🌷')
                             if action_res.get('photos_attached_count') == 1
                             else ('يا موديل عجبك أكثر من هذني أخي؟ 🌷' if g_gr == 'male' else 'يا موديل عجبج أكثر من هذني حياتي؟ 🌷'))
                    return [dict(type='text', text=f'{greeting} {ask_p}')]
                ask_img = ('دزلي صورة الموديل اللي عجبك حتى أشوفلك تفاصيله وتوفره فوراً؟'
                           if g_gr == 'male'
                           else 'دزّيلي صورة الموديل اللي عجبج حتى أشوفلج تفاصيله وتوفره فوراً؟')
                return [dict(type='text', text=f'{greeting} {ask_img}')]
            if q_field is None:
                return [dict(type='text', text=greeting)]
            g_leaf = (q_field or '').rsplit('.', 1)[-1]
            cur_prod = context.get('current_product') or {}
            if g_leaf == 'color' and len(product_variants.colors(cur_prod.get('colors'))) <= 1:
                g_leaf = 'age_months' if cur_prod.get('size_system') == 'age' else 'size'
            tail = ({
                'color': 'يا لون عجبك أكثر حتى نختاره إلك؟',
                'size': 'شنو القياس اللي يناسبك عيني؟',
                'age_months': 'شكد عمر الطفل أخي حتى أشوفلك القياس المضبوط إله؟',
                'weight_kg': 'شكد الوزن تقريباً حتى أختارلك القياس المضبوط؟',
            } if g_gr == 'male' else {
                'color': 'يا لون عجبج أكثر حتى نختاره إلج؟',
                'size': 'شنو القياس اللي يناسبج عيوني؟',
                'age_months': 'فدوة شكد عمر الطفل حتى أشوفلج القياس المضبوط إله؟',
                'weight_kg': 'شكد الوزن تقريباً حتى أختارلج القياس المضبوط؟',
            }).get(g_leaf)
            if tail:
                return [dict(type='text', text=f'{greeting} {tail}')]
            return [dict(type='text', text=greeting)]
        return None
    def validate_parts(self, parts, context, catalog, strict):
        from ..customer_copy import public_product_wording
        question = context['question_field']
        store_for_guard = (context.get('action_results') or {}).get('store_id') or 'default'
        store_db = getattr(getattr(self, 'store', None), 'db', None)
        style_guard_on = store_flag_enabled(store_db, store_for_guard, 'sales_style_guard_enabled', default=True)
        focus_pid = (context.get('state') or {}).get('focus_product_id')
        focus_prod = catalog.products.get(focus_pid) if (focus_pid and catalog) else None
        allow_low_stock = has_verified_low_stock(focus_prod, context.get('variant_stock'))
        if style_guard_on:
            parts = [
                dict(p, text=strip_fake_scarcity(p['text'], allow_low_stock=allow_low_stock))
                if isinstance(p, dict) and p.get('type') == 'text' and isinstance(p.get('text'), str) else p
                for p in parts
            ]
            top = child_size_index.top_seller_ids(store_db, store_for_guard) if store_db is not None else set()
            parts = [
                dict(p, text=objections.strip_unverified_social_proof(
                    child_fit.strip_unrecorded_cut_claims(p['text'], focus_prod) if focus_prod else p['text'],
                    bool(focus_pid in top)))
                if isinstance(p, dict) and p.get('type') == 'text' and isinstance(p.get('text'), str) else p
                for p in parts
            ]
            parts = enforce_single_question(parts)
            parts = moderate_pet_names_and_emojis(parts, context.get('recent_replies'))
            if not (context.get('photo_clarification') or {}).get('per_model_photos') and not (context.get('photo_clarification') and len(parts) >= 3):
                parts = mirror_short_customer_bubbles(parts, context.get('customer_message', ''))
        elif not (context.get('value_facts') or {}).get('low_stock'):
            parts = [dict(p, text=re.sub(
                r'\s*قبل\s+(?:ال)?نفاذ(?:\s+(?:القطع|الكمي[هة]|الموديل|العرض))?(?!\w)', '', p['text']))
                if isinstance(p, dict) and isinstance(p.get('text'), str) else p for p in parts]
        parts = honest_follow_up(parts, context)
        parts = deny_unsold_age(parts, context, catalog,
                                child_size_index.load_cm_age_map(store_db, store_for_guard) if store_db is not None else None)
        copy_guard_enabled = os.getenv('SALES_VALIDATE_COPY', '1') != '0'
        validate_fulfillment(parts, context['action_results'])
        feedback = context.get('business_feedback') or {}
        if feedback.get('kind') == 'palette':
            text = checkout.normalized(' '.join(p.get('text', '') for p in parts))
            if not re.search(r'ما\s*(?:متوفر|موجود|اكو|عدنا)|مو\s*(?:متوفر|موجود)|نفذ|مخلص|خلص|غير\s*متوفر', text):
                raise ValueError('reply.color: clarify unavailable color before checkout')
        if copy_guard_enabled:
            validate_copy(parts, question, context['action_results'])
            if strict and store_flag_enabled(store_db, (context.get('action_results') or {}).get('store_id') or 'default', 'sales_mandatory_alternatives_enabled', default=True):
                validate_no_bare_oos(parts, context['action_results'])
        advice = (context.get('consultant_guidance') or {}).get('guidance', '')
        if advice and len(advice.strip()) >= 24:
            text = ' '.join(part['text'] for part in parts if part['type'] == 'text')
            if ' '.join(advice.split()) in ' '.join(text.split()):
                raise ValueError('internal_consultation_copied')
        parts = [dict(part, text=natural_weight_wording(part['text'])) if part['type'] == 'text' else part
                 for part in parts]
        parts = self.remove_stale_greetings(parts, context['greeting'])
        parts = render_amounts(parts, context['amounts'])
        for part in parts:
            if part['type'] == 'text':
                part['text'] = public_product_wording(dict(reply=part['text']), list(catalog.products.values()))['reply']
            elif part.get('url') != catalog.get(part.get('product_id')).get('image_url') or not part.get('url'):
                raise ValueError('image_not_in_catalog')
        if strict:
            text = '\n\n'.join(part['text'] for part in parts if part['type'] == 'text')
            gaps = [] if context.get('photo_order_gap') else sales_answers.current_question_gaps(
                text, context['customer_message'], fit=context.get('progress', {}).get('fit'),
                delivery_window=context.get('policies', {}).get('delivery_time', ''))
            if gaps:
                raise ValueError('reply.current_question: ' + '، '.join(gaps))
            value_facts = context.get('value_facts', {})
            pf = context.get('product_facts', {})
            base_fabric = value_facts.get('fabric') or pf.get('fabric') or ''
            # Include all verified material/lining/feel facts for the current product so verified
            # lining materials (e.g., فرو / قطن in lining or fabric_feel) never falsely fail validation.
            extra_material_bits = [
                base_fabric,
                value_facts.get('lining') or pf.get('lining') or '',
                value_facts.get('fabric_feel') or pf.get('fabric_feel') or '',
                pf.get('description') or '',
                pf.get('notes') or '',
                (context.get('current_product') or {}).get('name') or '',
            ]
            for f_item in (context.get('facts') or []):
                if isinstance(f_item, dict) and f_item.get('field') in {'fabric', 'lining', 'fabric_feel', 'description', 'notes'}:
                    extra_material_bits.append(str(f_item.get('value') or ''))
            recorded_material = ' '.join(str(b) for b in extra_material_bits if b).strip() if base_fabric else ''
            validate_material(text, recorded_material, 'fabric' in context.get('requested_fields', ()))
            clean_copy = checkout.normalized(text)
            size_question = checkout.normalized(context['customer_message'])
            if (re.search(r'صور[هة]', size_question)
                    and re.search(r'نفس\s+(?:ال)?صور[هة]\s+(?:بالضبط|تماما|حرفيا)', clean_copy)):
                raise ValueError('reply.photo: do not guarantee an exact match to a photo')
            age_stock = str((context.get('current_product') or {}).get('sizes', ''))
            title = checkout.normalized(str((context.get('current_product') or {}).get('name', '')))
            if not context.get('attached_alternative_products'):
                for expected, opposite in (('بناتي', 'ولادي'), ('ولادي', 'بناتي')):
                    if expected in title and opposite not in title and re.search(
                            r'(?:الموديل|الطقم|التراك|اللبس|البدله)\s+' + opposite, clean_copy):
                        raise ValueError('reply.product: keep the documented product audience')
            if context.get('clarify_accessory') and (not re.search(r'لو|او', clean_copy)
                    or re.search(r'متوفر|موجود|ماكو|مخلص|ماعدنا', clean_copy)):
                raise ValueError('reply.accessory: clarify hood versus separate hat without stock claims')
            inspection = str((context.get('policies') or {}).get('inspection_policy') or '')
            if ('يطابق' in inspection and re.search(r'ما\s*(?:عجبت|ناسبت|عجب|ناسب)\w*', clean_copy)
                    and re.search(r'ترجع|يرجع|تردي|رجعي', clean_copy)):
                raise ValueError('reply.inspection: return only for mismatch, not personal preference')
            if (re.search(r'وزن|كيلو|كغم', size_question)
                    and not product_variants.size_data(age_stock)['weights']
                    and re.search(r'مضبوط[هة]?\s+علي|يطلع.{0,25}(?:مضبوط|تمام)|راح\s+يناسب', clean_copy)
                    and not re.search(r'ما\s*(?:نضمن|اكدر|اگدر|نقدر|نگدر)', clean_copy)):
                raise ValueError('reply.fit: age availability does not guarantee fit by weight')
            if (re.search(r'وزن|كيلو|كغم', size_question)
                    and not product_variants.size_data(age_stock)['weights']
                    and not context.get('progress', {}).get('fit')
                    and re.search(r'(?:يجي|تجي|يرهم|يرتب|ترتب|يناسب)\w*\s*(?:علي\w*|الها|اله)?\s*(?:تمام|مضبوط|كلش حلو)', clean_copy)):
                raise ValueError('reply.fit: confirm available age only, no weight-based fit guarantee')
            if (re.search(r'نقش|ساد[هة]|بدون لون|بدون رسم', size_question)
                    and not re.search(r'نقش|ساد[هة]|رسم|طبع', ' '.join(map(str, extra_material_bits + [
                        (context.get('current_product') or {}).get('colors', '')])))
                    and re.search(r'(?:بيها|عليها|بي[هة]|علي[هة])\s+(?:ال)?(?:نقش|رسم|طبع)|'
                                  r'(?:ساد[هة]|نقش[هة])[^؟.،\n]{0,28}(?:متوفر|موجود)|(?:تجي|يجي)\s+ساد[هة]', clean_copy)):
                raise ValueError('reply.pattern: only the colors are known. Do not infer plain or printed from color')
            if (product_variants.size_data(age_stock)['years']
                    and not product_variants.size_data(age_stock)['weights']
                    and product_variants.weight_answer(size_question) is not None
                    and re.search(r'(?:يرهم|يناسب|تلبس|يلبس)\w*\s+(?:للوَ?زن|على\s+(?:هال|ال)?وزن)', clean_copy)
                    and not re.search(r'ما\s*(?:نضمن|نقدر|اكدر|اكد|نحدد|يناسب|يرهم)|مو\s*مضمون', clean_copy)):
                raise ValueError('reply.fit: age sizes do not establish a match for a stated weight')
            size_label = re.search(r'(?:قياس|مقاس|سايز)(?:هم|ه|ها)?\s*(1\d{2})(?!\d)', size_question)
            fitting_label = re.search(r'يرهم|يناسب|مضبوط|متوفر|موجود', clean_copy)
            if ((context.get('album_followup') or product_variants.size_data(age_stock)['years'])
                    and size_label and fitting_label and re.search(r'(?<!\d)' + size_label[1] + r'(?!\d)', clean_copy)):
                declared_sizes = [str((context.get('current_product') or {}).get('sizes', ''))]
                declared_sizes += [p.get('sizes', '') for p in context.get('album_followup', [])]
                if (not any(re.search(r'(?<!\d)' + size_label[1] + r'(?!\d)', s) for s in declared_sizes)
                        and not re.search(r'ما\s*(?:متوفر|موجود|عدنا|مكتوب|موثق|اكدر|نضمن|مبين|مسجل)|'
                                          r'مو\s*(?:متوفر|موجود|مكتوب|موثق|مسجل)|غير\s+متوفر', clean_copy)):
                    raise ValueError('reply.size_label: numeric clothing label needs a catalog match')
            if not context.get('progress', {}).get('fit') and re.search(
                    r'(?:يناسب|يرهم|ي(?:لبس|جي)(?:لج|لچ)?|تلبسينه)[^؟?.،\n]{0,27}'
                    r'\d{2,3}\s*(?:كيلو|كغم)[^؟?.،\n]{0,14}(?:تمام|مضبوط|بكل راح[هة])',
                    clean_copy) and not re.search(
                        r'(?:من|حدود|تقريبا)\s+\d{2,3}\s*(?:كيلو|كغم)?\s+(?:الى|لحد|لـ?)\s*\d{2,3}', clean_copy):
                raise ValueError('reply.fit: do not infer a fit from a clothing size without weight evidence')
            label_availability = context.get('label_availability')
            if label_availability and not label_availability['weight_was_asked'] and re.search(
                    r'\d{2,3}\s*(?:كيلو|كغم)|شكد\s+وزن|مو\s+بنظام', clean_copy):
                raise ValueError('reply.size_label: answer the label and continue without a weight range')
            if label_availability and label_availability['weight_compatible'] is False and not re.search(
                    r'(?:ما|مو|غير)\s+(?:راح\s+)?(?:يرهم|ترهم|يناسب|تناسب)|ما\s+(?:انصح|ادري)|خارج\s+(?:مدى|مجال|نطاق)', clean_copy):
                raise ValueError('reply.size_label: acknowledge the known weight does not fit this product')
            if context.get('requested_skirt_length_cm') and re.search(r'وزن|كيلو|كغم', clean_copy):
                raise ValueError('reply.length: the customer described skirt length, not body weight')
            if context.get('weight_only'):
                reported_size = clothing_size_label(context['customer_message'])
                if reported_size and reported_size.isdigit() and not context['progress'].get('fit'):
                    # A catalog range can be quoted, but a size numeral from this turn
                    # cannot be attributed to the customer as a second body weight.
                    range_text = r'(?<!\d)\d{1,3}\s*(?:كيلو\s*)?(?:الى|الي|لحد|[-–])\s*\d{1,3}(?:\s*كيلو)?'
                    for clause in re.split(r'[.!،؛\n]', clean_copy):
                        if re.search(r'تقصد|اذا\s+قصد', clause):
                            continue
                        without_range = re.sub(range_text, '', clause)
                        if re.search(rf'(?:وزن\w*.{{0,24}}(?<!\d){reported_size}(?!\d)|'
                                     rf'(?<!\d){reported_size}\s*(?:كيلو|كغم))', without_range):
                            raise ValueError('reply.fit: the customer stated a size, not a second body weight')
                for clause in re.split(r'[.!،؛\n]', clean_copy):
                    labels = {match[0].upper() for match in product_variants.SIZE_RE.finditer(clause)}
                    positive = re.sub(r'(?:مو|غير|ليس|ما)\s+(?:متوفر|موجود|مناسب|يناسب)', '', clause)
                    if labels.difference(context['documented_size_labels']) and re.search(
                            r'متوفر|موجود|يناسب|مناسب|اعتمد|اختاري|خيار|يرهم', positive):
                        raise ValueError('reply.fit: a weight range cannot verify XL or XXL garment inventory')
                cut_notes = checkout.normalized(value_facts.get('cut', ''))
                if re.search(ROOMY_FIT, clean_copy) and not re.search(r'راهي|واسع|فضفاض', cut_notes):
                    raise ValueError('reply.fit: a roomy cut needs an explicit catalog fact')
            if context.get('stock_conflict') and re.search(
                    r'(?:هالموديل|هاللون|قياسج|نفس القطعه).{0,16}(?:متوفر|موجود)|خلصت\s+(?:كل|ال)?كمي',
                    clean_copy):
                raise ValueError('reply.stock: conflicting staff and catalog stock require checking')
            for sentence in re.split(r'[.!\n،؛]', checkout.normalized(text)):
                if re.search(
                    r'توصيل.{0,24}(?:مو|ماكو|ليس|غير)\s*(?:بلاش|مجاني)|'
                    r'(?:ماكو|لا\s+يوجد|مو|ليس|ما\s*عدنا|ما\s*اكو)\s+(?:اي\s+)?توصيل\s*(?:بلاش|مجاني)',
                    sentence,
                ):
                    continue
                free_claim = re.search(r'توصيل.{0,12}(?:بلاش|مجاني|(?<!\d)0(?!\d))|(?:مجاني|بلاش)\s+(?:ال)?توصيل', sentence)
                if free_claim and context['amounts'].get('delivery_fee') != 0:
                    minimum = context.get('free_delivery_min_quantity')
                    quantity_word = r'قطعتين|قطعتان' if minimum == 2 else rf'{minimum}\s*قطع'
                    if not minimum or not re.search(quantity_word, sentence):
                        raise ValueError('reply.delivery_fee: free delivery must use the quoted fee or state the exact eligible quantity')
            availability = value_facts.get('fit_availability')
            if availability:
                clean = checkout.normalized(text)
                if not availability['roomy_cut'] and re.search(ROOMY_FIT, clean):
                    raise ValueError('reply.fit: a roomy cut needs an explicit catalog fact')
                if not availability['limited_stock'] and 'limited_stock' in sales_strategy._claim_kinds(text):
                    raise ValueError('reply.stock: a low-stock claim needs confirmed catalog evidence')
                positive = re.sub(r'(?<!\w)(?:مو|ما|غير)\s+(?:متوفر\w*|موجود\w*)', '', clean)
                if availability['stock'] != 'available' and re.search(
                        r'(?:قياس(?:ج|چ|ك)|مقاس(?:ج|چ|ك)).{0,12}(?:متوفر|موجود)', positive):
                    raise ValueError('reply.stock: distinguish a compatible weight from confirmed availability')
        if strict and all(part['type'] == 'text' for part in parts):
            clean = checkout.normalized(text)
            if context.get('photo_clarification', {}).get('unreadable') and not re.search(r'رابط|اسم|وصف', clean):
                raise ValueError('reply.photo: ask for a name or link after the photograph did not identify the item')
            if (not context.get('action_results', {}).get('attached_alternative_photos')
                    and variant_inventory.availability_error(text, context.get('variant_stock'))):
                raise ValueError('reply.variant_stock: confirm only a color and size available together')
            contact = context.get('state', {}).get('contact', {})
            echoes_contact = (contact.get('phone') and checkout.phone_number(text) == contact['phone']
                               or contact.get('address') and checkout.normalized(contact['address']) in clean)
            if echoes_contact or re.search(
                    r'(?<!\w)(?:وصلن\w*|استلم\w*|سجلت\s+يمي|حفظت\s+يمي).{0,24}(?:ال)?(?:رقم|عنوان|بيانات)|'
                    r'(?:و)?رقم(?:ج|چ|ك)\s+(?:يمي|موجود|محفوظ|وصلني)|'
                    r'(?:بياناتج|بياناتچ|بياناتك)\s+(?:كامل\w*|موجود\w*|محفوظ\w*)', clean):
                raise ValueError('reply.style: go directly to the answer or the one missing detail')
            photo = context.get('verified_photo_choice')
            color_only = photo and not re.search(r'قياس|مقاس|سايز|عمر|وزن|كيلو|كمية', context['customer_message'])
            if color_only and not context.get('variant_stock') and re.search(r'(?<!\w)(?:مو|ما|غير)\s*(?:متوفر\w*|موجود\w*)', clean
                                       ) and not context.get('business_feedback'):
                raise ValueError('reply.photo_color: this photographed catalog color is available')
            if len(reply_layout.compact(text)) > context.get('copy_budget', 520):
                raise ValueError('reply.length: shorten to the current answer and one relevant next step')
            sales_turn = context.get('mode') == 'continue' and not context['action_results'].get('order_saved')
            layout = reply_layout.plan_sales_bubbles(
                {'_human_sales_voice': True, '_short_sales_bubbles': sales_turn,
                 '_semantic_parts': sales_turn and len(parts) > 1,
                 'reply_parts': [p['text'] for p in parts]}, text)
            raw_parts = list(layout['reply_parts'])
            if sales_turn and not layout['exception']:
                raw_parts = self.split_short_bubbles(raw_parts, max_len=115, max_parts=4)
            bubble_limit = 235 if sales_turn and not layout['exception'] else 290
            if layout['needs_rewrite'] or any(len(reply_layout.compact(part)) > bubble_limit for part in raw_parts):
                raise ValueError('reply.layout: remove repetition or break long prose into complete short ideas')
            parts = [dict(type='text', text=part) for part in raw_parts]
            if len(parts) > 1:
                for part in parts:
                    part['text'] = re.sub(r'[،,]\s*$', '.', part['text'])
        if copy_guard_enabled:
            validate_copy(parts, question, context['action_results'])
            if strict and store_flag_enabled(store_db, (context.get('action_results') or {}).get('store_id') or 'default', 'sales_mandatory_alternatives_enabled', default=True):
                validate_no_bare_oos(parts, context['action_results'])
        else:
            validate_fulfillment(parts, context['action_results'])
        if strict:
            validate_next_step(parts, context['next_step'])
        return parts

    @staticmethod
    def split_short_bubbles(parts, *, max_len=135, max_parts=4):
        result = []
        for idx, part in enumerate(parts):
            remaining = len(parts) - idx - 1
            text = part.strip()
            if (len(reply_layout.compact(text)) <= max_len
                    or len(result) + 1 + remaining >= max_parts
                    or re.search(r'المجموع|الإجمالي|الاجمالي', text)):
                result.append(text)
                continue
            pieces = [p.strip() for p in re.split(r'(?<=[.!؟?])\s+', text) if p.strip()]
            if len(pieces) == 1:
                clauses = [p.strip() for p in re.split(r'(?<=،)\s+', text) if p.strip()]
                if len(clauses) > 1:
                    pieces = clauses
            if len(pieces) <= 1:
                result.append(text)
                continue
            mid = max(1, len(pieces) // 2)
            left = ' '.join(pieces[:mid]).strip()
            right = ' '.join(pieces[mid:]).strip()
            if len(reply_layout.compact(left)) >= 25 and len(reply_layout.compact(right)) >= 20:
                result.extend([left, right])
            else:
                result.append(text)
        return result

    @staticmethod
    def remove_stale_greetings(parts, greeting):
        kept = []
        for part in parts:
            if part['type'] == 'text':
                text = sales_voice.trim_opening_greetings(part['text'], **greeting)
                if not text:
                    continue
                part = dict(part, text=text)
            kept.append(part)
        if not kept:
            raise ValueError('reply.relevance: answer the current message beyond repeating the greeting')
        return kept

    def _ask_unseen_phone(self, scope, turn_id, parts):
        """«يلله ثبتي» or «على نفس الرقم» with no number written: without asking, the order waits for ever."""
        from .contact import SAME_PHONE
        event = self.store.evidence(scope, turn_id)
        said = checkout.normalized(event['payload'].get('text') or '') if event else ''
        same = bool(SAME_PHONE.search(said))
        book = bool(re.fullmatch(r'(?:(?:تمام|اوكي?|زين|يل+[اه]+|اي|نعم|عيني|حبيبتي|حبي|اخي|بلا زحم[هة])[\s.،,!]*)*'
                                 r'(?:ثبت(?:ي|يها|يه|ها|ه|لي|يلي)?|احجز(?:ي|يها|يه|ها|ه|لي|يلي)?)(?:\s+(?:عيني|حبيبتي|حبي|اخي))?[\s.،,!🌷❤]*', said))
        # «شوكت توصل» after giving the address: they believe it is booked, yet the number is missing.
        eta = bool(re.fullmatch(r'(?:(?:تمام|اوكي?|زين|عيني|حبيبتي)[\s.،,!]*)*(?:شوكت|اشوكت|يمت[هى]|متى)\s+(?:راح\s+)?[يت]وصل\w*(?:\s+الطلب)?[\s.؟?!]*', said))
        if not (same or book or eta):
            return parts
        state = self.store.snapshot(scope)['data']
        if (state.get('order_id') or (state.get('contact') or {}).get('phone')
                or not (state.get('cart') or state.get('focus_product_id'))
                or re.search(r'رقم|موبايل', ' '.join(p.get('text') or '' for p in parts))):
            return parts
        male = self._customer_gender(scope, '', []) == 'male'
        if not same:
            if eta and not (state.get('contact') or {}).get('address'):
                return parts
            if not state.get('cart') or re.search(r'[؟?]|عنوان', ' '.join(p.get('text') or '' for p in parts)):
                return parts
            from .light_turns import _missing_booking_prompt
            ask, field = _missing_booking_prompt(state, self.catalog_loader(scope.store), gender='male' if male else 'female')
            return parts + [dict(type='text', text=ask, question_field=field, question_key=field)]
        ask = ('رقم الموبايل ما ظاهر عندي بالمحادثة، دزلي إياه حتى أثبتلك الحجز 🌷' if male else
               'رقم الموبايل ما ظاهر عندي بالمحادثة، دزيلي إياه حتى أثبتلج الحجز 🌷')
        return parts + [dict(type='text', text=ask, question_field='contact.phone', question_key='contact.phone')]

    def _understood(self, scope, turn_id, reply_key, parts):
        """Let one reader check the draft against the conversation; any doubt or failure keeps the draft."""
        if not self.reviewer or not reply_key.startswith('answer:'):
            return parts
        try:
            if not store_flag_enabled(self.store.db, scope.store, 'sales_reply_review_enabled', default=True):
                return parts
            state = self.store.snapshot(scope)['data']
            message = (self.store.evidence(scope, turn_id)['payload'].get('text') or '').strip()
            question = str((parts[-1] if parts else {}).get('question_field') or '')
            if (state.get('order_id') or not re.search(r'\w', message) or question.startswith('contact.')
                    or checkout.PHONE.search(checkout.normalized(message))
                    or not any(part.get('type') == 'text' for part in parts)
                    or any(part.get('service_reassurance') or part.get('two_children_quote') for part in parts)):
                return parts
            catalog = self.catalog_loader(scope.store)
            context = understanding.review_context(
                self.store.db, scope, turn_id, message, parts, state, catalog, self.policy_loader(scope.store) or {},
                self.history_loader(scope, turn_id) if self.history_loader else None)
            photo = None
            if self.customer_photo and context.get('customer_photos'):
                photo = self.customer_photo(scope, context['customer_photos'][-1].pop('source'))
            for seen in context.get('customer_photos') or ():
                seen.pop('source', None)
            result = self.reviewer(context, photo)
            if result.get('verdict') in (None, 'good'):
                return parts
            texts = understanding.checked_reply(result, context)
            photos = []
            for wanted in (result.get('show_products') or [])[:3]:
                product = catalog.products.get(wanted.get('product_id'))
                if not product or not self.product_photos or product_albums.stock_state(product) != 'available':
                    continue
                color = product_variants.single_color(wanted.get('color'))
                photos += (self.product_photos(product, [color] if color else [])
                           or self.product_photos(product, []))[:1]
            if not photos and re.search(r'(?<!\w)(?:دزيت\w*|هاي\s+(?:ال)?صور\w*|هاي\s+صورت\w*)', checkout.normalized(
                    ' '.join(part['text'] for part in texts))):
                raise ValueError('photos')  # Words that promise pictures need the pictures.
            shown = list(dict.fromkeys(p['product_id'] for p in photos))
            last = next(part for part in reversed(parts) if part.get('type') == 'text')
            if shown:
                texts[-1].update(question_field='product', question_key='product', question_stage='alternatives',
                                 offered_match_ids=shown, shown_alternatives=shown)
            elif result.get('keeps_question'):
                texts[-1].update({k: last[k] for k in ('question_field', 'question_key', 'question_stage') if k in last})
            print(f"[ReplyReview] store={scope.store} verdict={result['verdict']}", flush=True)
            return photos + texts
        except Exception as exc:
            print(f'[ReplyReview] draft kept: {type(exc).__name__} {str(exc)[:60]}', flush=True)
            return parts

    def save(self, scope, key, reply_key, turn_id, version, parts):
        parts = self._understood(scope, turn_id, reply_key, parts)
        parts = self._keep_model_promise(scope, turn_id, parts)
        parts = self._ask_unseen_phone(scope, turn_id, self._consistent(scope, turn_id, parts))
        # Deterministic replies skip the writer, so the honest fit line is attached here too.
        parts = self._with_fit_note(parts, self._saved_fit_context(scope, turn_id))
        parts = self._styled(scope, turn_id, reply_key, parts)
        cleaned_parts = []
        for part in parts:
            if part.get('type') != 'text' or not isinstance(part.get('text'), str):
                cleaned_parts.append(part)
                continue
            text = without_refusal_fee(natural_weight_wording(part['text']))
            bubbles = self.split_short_bubbles([text], max_len=115, max_parts=2)
            # Only the final bubble can activate checkout or an offer when delivered.
            for lead in bubbles[:-1]:
                cleaned_parts.append(dict(type='text', text=lead))
            cleaned_parts.append(dict(part, text=bubbles[-1]))
        if cleaned_parts and cleaned_parts[-1].get('type') == 'text' and not cleaned_parts[-1].get('two_children_quote'):
            # Words that agree on two pieces must not end in an order for the one already in the cart.
            said = ' '.join(p.get('text') or '' for p in cleaned_parts)
            if coloured_ages(next((s for s in re.split(r'[.\n؟?!،]', said) if 'ثبت' in s), '')):
                fees = (self.policy_loader(scope.store) or {}).get('delivery_fee')
                fee = next(iter(fees.values())) if isinstance(fees, dict) and len(set(fees.values())) == 1 else None
                cleaned_parts[-1].update(agreed_pair_fields(
                    self.store.db, scope.store, self.catalog_loader(scope.store), self.store.snapshot(scope)['data'],
                    said, delivery_fee=fee))
            elif 'ضيف' in said and not cleaned_parts[-1].get('shown_piece_line'):
                cleaned_parts[-1].update(offered_addition_fields(
                    self.store.db, scope.store, self.catalog_loader(scope.store), self.store.snapshot(scope)['data'], said))
        promised = bool(_FOLLOW_UP_PROMISE_RE.search(checkout.normalized(
            ' '.join(p.get('text') or '' for p in cleaned_parts if not p.get('service_reassurance')))))
        booking_now = bool(_BOOKING_NOW_RE.search(checkout.normalized(' '.join(p.get('text') or '' for p in cleaned_parts))))
        told = checkout.normalized(' '.join(p.get('text') or '' for p in cleaned_parts))
        for_staff = ('خدمة مطلوبة: exchange_or_return' if _RESEND_PROMISE_RE.search(told) else
                     'خدمة مطلوبة: order_cancellation_requires_fulfillment_review'
                     if _CANCEL_PROMISE_RE.search(told) and not reply_key.startswith('cancellation:') else None)
        def persist(state):
            # «هسه أثبت الطلب» with nothing saved: the customer now waits for an order that does not exist.
            if (promised or booking_now and not state.get('order_id')) and not self.store.db.execute(
                    "SELECT 1 FROM human_reviews WHERE sender_id=? AND store_id=? AND status='pending' LIMIT 1",
                    (scope.sender, scope.store)).fetchone():
                # The words promise that someone will follow up: staff must see it, and the bot keeps answering.
                self.store.db.execute('''INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                    VALUES(?,?,?,?,'pending',?)''', (scope.sender, scope.store,
                    self.store.evidence(scope, turn_id)['payload'].get('text', ''),
                    'خدمة مطلوبة: order_follow_up', datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()))
            if for_staff and not self.store.db.execute(
                    """SELECT 1 FROM human_reviews WHERE sender_id=? AND store_id=? AND status='pending'
                       AND reason=? AND created_at>=?""", (scope.sender, scope.store, for_staff,
                    (datetime.now(ZoneInfo('Asia/Baghdad')) - timedelta(days=2)).isoformat())).fetchone():
                # An older note about something else must not hide this one from staff.
                self.store.db.execute('''INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                    VALUES(?,?,?,?,'pending',?)''', (scope.sender, scope.store,
                    self.store.evidence(scope, turn_id)['payload'].get('text', ''),
                    for_staff, datetime.now(ZoneInfo('Asia/Baghdad')).isoformat()))
            if reply_key.startswith('cancellation:'):
                if not self.store.db.execute("""SELECT 1 FROM orders WHERE id=? AND store_id=?
                        AND sender_id=? AND status='cancelled'""", (state.get('order_id'), scope.store, scope.sender)).fetchone():
                    raise Conflict('order_cancellation_not_saved')
            else:
                verified = verified_order(self.store.db, scope, state.get('order_id'))
                try:
                    validate_order_claims(' '.join(p.get('text') or '' for p in cleaned_parts), dict(order_saved=bool(verified)))
                except ValueError as exc:
                    raise DecisionRejected('unverified_order_claim') from exc
                if verified:
                    for part in cleaned_parts:
                        part['requires_order'] = state['order_id']
            return dict(parts=cleaned_parts)
        record = self.store.apply(scope, key, version, dict(turn_id=turn_id), persist)['result']
        self.enqueue_parts(scope, reply_key, record['state_version'], record['parts'])
        return dict(action='queued',parts=len(cleaned_parts))

    def _last_reply(self, scope):
        """Payloads of the newest delivered reply."""
        rows = self.store.db.execute(
            "SELECT reply_key,payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 5",
            (scope.key,)).fetchall()
        return [json.loads(row[1]) for row in rows if row[0] == rows[0][0]]

    def _last_reply_was_service(self, scope):
        return any(part.get('service_reassurance') or re.search(
            r'(?<!\w)(?:[ان]تابع\s+طلب|و?[ان]عتذر)', checkout.normalized(part.get('text') or ''))
            for part in self._last_reply(scope))

    def _add_on_cost(self, scope, turn_id, state):
        """«التراك شكد سعره», then «شكد يصير القطعتين», about the piece we offered beside a saved order."""
        event = self.store.evidence(scope, turn_id)['payload']
        order = verified_order(self.store.db, scope, state.get('order_id'))
        if not order or event.get('media_kind') not in (None, '', 'text'):
            return None
        sent = [json.loads(row[0]) for row in self.store.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 12", (scope.key,))]
        offer = next((part['post_booking_upsell'] for part in sent if part.get('post_booking_upsell')), None)
        product = self.catalog_loader(scope.store).products.get((offer or {}).get('product_id'))
        if (not product or offer['order_id'] != state['order_id'] or product_albums.stock_state(product) != 'available'
                or offer['product_id'] in {item.get('product_id') for item in order['items']}):
            return None
        message = event.get('text') or ''
        asked, family = set(catalog_profile.query_types(message)), catalog_profile.effective_family(product)
        alike = {'sets', 'tracksuits'} if family in {'sets', 'tracksuits'} else {family}
        booked = {catalog_profile.effective_family(self.catalog_loader(scope.store).products.get(i['product_id']) or {})
                  for i in order['items']}
        both = re.search(r'(?<!\w)(?:القطعتين|الاثنين|الثنين|ثنينهم|كلهم)(?!\w)', checkout.normalized(message))
        gift = ASKS_IF_GIFT.search(checkout.normalized(message)) and any(part.get('post_booking_upsell') for part in sent[:4])
        naming = bool(asked & alike and not (asked & booked) - alike and not alike & booked or (both or gift) and not asked)
        gender = self._customer_gender(scope, message)
        text = add_on_cost(message, product, order['items'], order['total'], gender, naming)
        return text and dict(type='text', text=text, post_booking_upsell=dict(offer))

    def _booked_total(self, scope, turn_id, state):
        """«كم اجمالي سعر الطلب مالتي»: the saved order with its delivery, not the price of one piece."""
        order = verified_order(self.store.db, scope, state.get('order_id'))
        event = self.store.evidence(scope, turn_id)['payload']
        message = checkout.normalized(event.get('text') or '')
        if (not order or event.get('media_kind') not in (None, '', 'text') or not _ORDER_TOTAL_RE.search(message)
                or re.search(r'(?<!\w)(?:و?(?:ا|ن)?(?:ضيف|زيد)\w*|لو|اذا|ثاني[هة]?|خصم|تخفيض|بدل\w*)(?!\w)', message)
                or product_variants.child_ages(message)):
            return None
        pieces = ' و'.join(f"{i.get('product_name') or 'القطعة'} {i.get('color') or ''}".strip()
                           + (f" عدد {i['quantity']}" if (i.get('quantity') or 1) > 1 else '') for i in order['items'])
        you = 'ك' if self._customer_gender(scope, message) == 'male' else 'ج'
        return dict(type='text', text=f"طلب{you} المسجل {pieces}، ومجموعه ويا التوصيل {customer_copy.chat_amount(order['total'])} 🌷")

    def _other_piece_after_booking(self, scope, turn_id, state):
        """The customer points at a picture of a piece that is not the one in the saved order."""
        if not verified_order(self.store.db, scope, state.get('order_id')):
            return None
        message = (self.store.evidence(scope, turn_id)['payload'].get('text') or '').strip()
        if not message:
            return None
        items = json.loads(self.store.db.execute(
            'SELECT order_items FROM orders WHERE id=?', (state['order_id'],)).fetchone()[0])
        products, gender = self.catalog_loader(scope.store).products, self._customer_gender(scope, message)
        asked = next((part['order_piece_question'] for part in self._last_reply(scope) if part.get('order_piece_question')), None)
        if asked and asked['order_id'] == state['order_id'] and asked['product_id'] in products:
            return swap_answer(message, products[asked['product_id']]['product_name'], gender)
        fresh = {row[0] for row in self.store.db.execute(
            """SELECT old.id FROM sales_v2_events old JOIN sales_v2_events cur ON cur.scope=old.scope AND cur.id=?
               WHERE old.scope=? AND old.id<=cur.id AND cur.received_at-old.received_at<900""", (turn_id, scope.key))}
        product = pictured_instead(state, items, message, products, fresh)
        return swap_question(product, items, state['order_id'], gender) if product else None

    def _styled(self, scope, turn_id, reply_key, parts):
        """The owner's selling style on every answer; a failure leaves the reply as it was."""
        if not reply_key.startswith('answer:') or not store_flag_enabled(
                self.store.db, scope.store, 'sales_reply_style_enabled', default=True):
            return parts
        try:
            state = self.store.snapshot(scope)['data']
            message = (self.store.evidence(scope, turn_id)['payload'].get('text') or '').strip()
            recent = [json.loads(row[0]) for row in self.store.db.execute(
                "SELECT payload FROM sales_v2_outbox WHERE scope=? AND status='accepted' ORDER BY id DESC LIMIT 12",
                (scope.key,))]
            pid = state.get('focus_product_id')
            return reply_style.polish(
                parts, message=message, state=state, catalog=self.catalog_loader(scope.store),
                policy=self.policy_loader(scope.store) or {}, recent=recent,
                gender=consistency.used_address(' '.join(p.get('text') or '' for p in parts))
                or self._customer_gender(scope, message),
                ages=self._known_ages(scope) or consistency.bare_ages(
                    consistency.customer_texts(self.store.db, scope.key, 12)), size_told=bool(pid and self._size_is_told(scope, state, pid)),
                photos=self.product_photos)
        except Exception as exc:
            print(f'[ReplyStyle] reply kept: {type(exc).__name__} {str(exc)[:60]}', flush=True)
            return parts

    def _ask_staff_two_sizes(self, scope, text):
        reason = 'خدمة مطلوبة: two_sizes_to_choose'
        with self.store.transaction():
            self.store.db.execute("""INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
                SELECT ?,?,?,?,'pending',? WHERE NOT EXISTS
                (SELECT 1 FROM human_reviews WHERE sender_id=? AND store_id=? AND reason=? AND status='pending')""",
                (scope.sender, scope.store, text, reason, datetime.now(ZoneInfo('Asia/Baghdad')).isoformat(),
                 scope.sender, scope.store, reason))

    def _consistent(self, scope, turn_id, parts):
        """Every reply, local or written by the model, passes here before it is saved."""
        if not any(isinstance(part.get('text'), str) for part in parts):
            return parts
        months = self._known_ages(scope) if scope.store in ('baraah-kids', 'nasmat-tifl') else []
        row = self.store.db.execute('SELECT payload FROM sales_v2_events WHERE scope=? AND id=?',
                                    (scope.key, turn_id)).fetchone()
        event = json.loads(row[0]) if row else {}
        gender = self._customer_gender(scope, event.get('text') or '')
        if event.get('media_kind') == 'audio':
            # The model heard the voice; follow it unless the customer said otherwise.
            texts = [dict(role='user', text=t) for t in consistency.customer_texts(self.store.db, scope.key)]
            heard = consistency.used_address(' '.join(p.get('text') or '' for p in parts))
            if heard and not owner_sales.address_gender('', '', history=texts):
                gender = heard
        if not gender:
            gender = consistency.used_address(' '.join(p.get('text') or '' for p in parts)) or next(
                filter(None, (consistency.used_address(p.get('text')) for p in parts)), '')
        state = self.store.snapshot(scope)['data']
        honest = honest_booking(parts, state, gender)
        # «محجوزة» is true for a customer whose order staff saved.
        if honest != parts and not self.store.db.execute(
                "SELECT 1 FROM orders WHERE sender_id=? AND store_id=? AND status<>'cancelled' LIMIT 1",
                (scope.sender, scope.store)).fetchone():
            parts = honest
        if verified_order(self.store.db, scope, state.get('order_id')):
            saved = self.store.db.execute('SELECT order_items FROM orders WHERE id=?', (state['order_id'],)).fetchone()
            parts = honest_change(parts, json.loads(saved[0]), gender, event.get('text') or '')
        else:
            saved = None
        if one := one_of_two_sizes(parts, json.loads(saved[0]) if saved else [], gender):
            parts = [one]
            self._ask_staff_two_sizes(scope, event.get('text') or '')
        parts = [dict(p, text=re.sub(r'(ألفين|الفين)\s+(?:ألف|الف)(?!\w)', r'\1', p['text']))
                 if isinstance(p.get('text'), str) else p for p in parts]
        step = ''
        if months:
            focus = self.catalog_loader(scope.store).products.get(state.get('focus_product_id'))
            if focus and focus.get('selection_mode') == 'age' and not state.get('order_id'):
                step = self._age_step(focus, months, gender)
        parts = fur_is_recorded(parts, self.catalog_loader(scope.store).products.get(state.get('focus_product_id')))
        result = []
        for part in parts:
            if isinstance(part.get('text'), str) and part['text'].strip():
                text = consistency.drop_known_age_question(part['text'], months, step)
                if step and text != part['text'] and text.endswith(step):
                    part = dict(part, question_field='purchase_intent', question_key='purchase_intent')
                part = dict(part, text=consistency.align_address(text, gender))
            result.append(part)
        return result

    def enqueue_parts(self, scope, key, version, parts):
        # Each transport batch keeps the existing five-part contract. Persist
        # every batch atomically so a restart never leaves half an album queued.
        batches = [(key if len(parts) <= 5 else f'{key}:batch:{start // 5}', parts[start:start + 5])
                   for start in range(0, len(parts), 5)]
        self.store.enqueue_reply_batches(scope, version, batches)
