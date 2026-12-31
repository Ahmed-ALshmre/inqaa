"""Fast, deterministic classifier and local template fallback for light conversational turns."""
import re

from .. import checkout, customer_copy, pricing, product_variants
from .purchase_signal import purchase_signal

_GREETING_RE = re.compile(
    r'^(?:(?:ال|ا)?سلام\s+عليكم(?:\s+ورحم[هة]\s+الله(?:\s+وبركات[هة])?)?|سلام|سلاام+|'
    r'مرحبا+|هلو+|هلا+|اهلا+|اهلين|أهلاً|صباح\s+الخير|صباح\s+النور|مساء\s+الخير|مساء\s+النور)'
    r'(?:\s+(?:عيني|حبيبتي|حياتي|خيتي|اختي|اخي|وياكم|ممكن|تفضلوا))?[\s.!؟?،🌷🌹❤❤️🌸🙏😊]*$'
)
_THANKS_RE = re.compile(
    r'^(?:شكرا|شكراً|شكرن|مشكور(?:[هة]|ين)?|يسلمو+|تسلم(?:ين|ون)?|عاشت\s+ايد(?:ج|ك|كم)|'
    r'يعطيكم?\s+العافي[هة]|الله\s+يعطيكم?\s+العافي[هة]|رحم\s+الله\s+والديكم?|'
    r'فدوه\s+لعمر(?:ج|ك)|بارك\s+الله\s+بي(?:ج|ك|كم))'
    r'(?:\s+(?:حبيبتي|عيني|حياتي|خيتي|اختي|اخي|جزيلا|جزيلًا|هواي|كلش|كثيرا))?(?:\s+(?:والله\s+يبارك|الله\s+يبارك|ربي\s+يبارك)\s+بي(?:ج|ك|كم))?[\s.!؟?،🌷🌹❤❤️🌸🙏😊]*$'
)
_ACK_RE = re.compile(
    r'^(?:تمام|اوك|اوكي|اوكيه|ok|okay|زين|نعم|ا?ي+(?:\s+نعم)?|إي|ايه|ماشي|طيب|حاضر|صار|اي\s+تمام|تمام\s+عيني|'
    r'تمام\s+حبيبتي|اي\s+حبيبتي|اي\s+عيني|نعم\s+حبيبتي|اوك\s+حبيبتي|اوكي\s+حبيبتي|زين\s+حبيبتي|'
    r'خوش|موافق[هة]?|عادي|اي\s+عادي)[\s.!؟?،🌷🌹❤❤️🌸🙏😊👍👌]*$'
)
_PING_RE = re.compile(
    r'^(?:[؟?]+|الو+|الوو+|ها+|هاا+|وينكم|وينج|موجودين|موجوده|ردو+|ردوا|اكو\s+احد|تردون|الو\s+وينكم)[\s.!؟?،🌷🌹❤❤️🌸🙏😊]*$'
)
_BOOKING_OFFER_RE = re.compile(r'(?<!\w)(?:ا|ن)(?:ثبت|حجز)\w*[^.؟?\n]*[؟?]\W*$')
_PRICE_MENTION_RE = re.compile(r'\d+\s*(?:ألف|الف|آلاف|الاف|دينار)|سعر|المجموع|الحساب|توصيل')

_WEIGHT_MISFIT_RE = re.compile(r'(?<!\w)(?:ما|مي)\s*(?:يرهم|يلبس|ينلبس|يناسب|ترهم|تلبس|تناسب)[^.؟?\n]{0,20}(?:وزن|كيلو)')


def offers_booking(text):
    """«تحبين أثبتلج الحجز؟»: a yes to it means booking, never «which model?»."""
    return bool(_BOOKING_OFFER_RE.search(checkout.normalized(text)))


_VIEWING_OFFER_RE = re.compile(r'(?<!\w)(?:تحب|تريد)(?:ين|ون)?\s+(?:تشوف(?:ين|ون)?|[اأ]شوفل[كجچ]|[اأ]دزل[كجچ]|[اأ]راوي[كجچ])(?!\w)[^.؟?\n]*\W*$')


def offers_viewing(text):
    """«تحب تشوف موديل ثاني؟»: a yes to it asks for pictures, never for the phone and address."""
    return bool(_VIEWING_OFFER_RE.search(str(text or '').strip()) and not offers_booking(text))


def classify_light_turn(text: str, media_kind: str = 'text') -> str | None:
    """Return 'greeting', 'thanks', 'ack', 'ping', 'emoji_or_sticker', or None."""
    if media_kind == 'sticker' and not str(text or '').strip():
        return 'emoji_or_sticker'
    if media_kind not in {'text', 'sticker'}:
        return None
    raw = str(text or '').strip()
    if not raw:
        return 'emoji_or_sticker' if media_kind == 'sticker' else None
    if purchase_signal(raw):
        return None
    clean = checkout.normalized(raw)
    # Pure emoji / punctuation with no Arabic/Latin letters or digits.
    if not re.search(r'[\u0621-\u064aA-Za-z0-9]', clean):
        if re.fullmatch(r'[؟?\s]+', raw):
            return 'ping'
        return 'emoji_or_sticker'
    if _PING_RE.fullmatch(clean):
        return 'ping'
    if _GREETING_RE.fullmatch(clean):
        return 'greeting'
    if _THANKS_RE.fullmatch(clean):
        return 'thanks'
    if _ACK_RE.fullmatch(clean):
        return 'ack'
    return None


def _short_price(product: dict) -> str:
    try:
        _, amount, _ = pricing.terms(product)
        if amount:
            return customer_copy.chat_amount(amount)
    except Exception:
        pass
    raw = str((product or {}).get('price') or '').strip()
    return raw


def _missing_booking_prompt(state: dict, catalog, *, gender: str = 'female') -> tuple[str, str]:
    """Return (text, question_field) asking only for the single missing booking detail."""
    male = gender == 'male'
    cart = state.get('cart') or []
    contact = state.get('contact') or {}
    focus = state.get('focus_product_id') or (cart[0]['product_id'] if cart else None)
    product = catalog.products.get(focus) if (catalog and focus) else None

    if cart:
        line = cart[0]
        prod = catalog.products.get(line.get('product_id')) if catalog else product
        if prod and prod.get('colors') and not line.get('color'):
            colors = product_variants.colors(prod.get('colors'))[:3]
            opts = ' لو '.join(colors) if colors else ''
            q = (f'يا لون تختار أخي ({opts})؟' if opts else 'يا لون تختار أخي؟') if male else (
                f'يا لون تختارين عيوني ({opts})؟' if opts else 'يا لون تختارين عيوني؟'
            )
            return q, f"cart.{line['line_id']}.color"
        needs_size = bool(prod and prod.get('size_system') != 'none')
        if needs_size and not (line.get('size') or line.get('age_months') or line.get('weight_kg')):
            if prod.get('selection_mode') == 'age':
                q = 'لأي عمر تريده أخي؟' if male else 'لأي عمر تريدينه عيوني؟'
                return q, f"cart.{line['line_id']}.age_months"
            q = 'شنو القياس المطلوب أخي؟' if male else 'شنو القياس المطلوب عيوني؟'
            return q, f"cart.{line['line_id']}.size"
    has_phone = bool(contact.get('phone'))
    has_addr = bool(contact.get('address'))
    if not has_phone and not has_addr:
        q = ('تدلل أخي، دزّلي رقم الموبايل والعنوان الكامل حتى أثبتلك الطلب 🌷'
             if male else 'من عيوني، دزّيلي رقم الموبايل والعنوان الكامل حتى أثبتلج الطلب 🌷')
        return q, 'contact.details'
    if not has_phone:
        q = ('باقي بس رقم الموبايل أخي حتى أثبتلك الحجز 🌷'
             if male else 'باقي بس رقم الموبايل حبيبتي حتى أثبتلج الحجز 🌷')
        return q, 'contact.phone'
    if not has_addr:
        q = ('باقي بس العنوان الكامل والمحافظة أخي حتى أثبتلك الحجز 🌷'
             if male else 'باقي بس العنوان الكامل والمحافظة حبيبتي حتى أثبتلج الحجز 🌷')
        return q, 'contact.address'
    q = ('أثبتلك الطلب هسه أخي؟' if male else 'أثبتلج الطلب هسه حبيبتي؟')
    return q, 'purchase_intent'


def _reask_shorter(question_field: str | None, *, gender: str = 'female') -> str:
    male = gender == 'male'
    qf = str(question_field or '')
    if qf.endswith('.age_months'):
        return 'شكد عمر الطفل؟'
    if qf.endswith('.color'):
        return 'يا لون يعجبك؟' if male else 'يا لون يعجبج؟'
    if qf.endswith('.size'):
        return 'شنو قياسك؟' if male else 'شنو قياسج؟'
    if qf.endswith('.weight_kg'):
        return 'شكد الوزن تقريباً؟'
    if qf == 'contact.phone':
        return 'دزّلي رقم الموبايل؟' if male else 'دزّيلي رقم الموبايل؟'
    if qf == 'contact.address':
        return 'شنو العنوان الكامل؟'
    if qf == 'contact.details':
        return 'دزّلي الرقم والعنوان حتى أثبتلك الحجز؟' if male else 'دزّيلي الرقم والعنوان حتى أثبتلج الحجز؟'
    if qf == 'contact.province':
        return 'من يا محافظة؟'
    return 'شنو اللي حاب نكمل عليه؟' if male else 'شنو اللي حابة نكمل عليه؟'


def build_light_reply(kind: str, state: dict, catalog, *, last_reply: dict | None = None,
                      ad_product: dict | None = None, gender: str = 'female') -> list[dict]:
    """Return local reply parts for a light turn; empty list means intentional no-reply."""
    male = gender == 'male'
    last_text = str((last_reply or {}).get('text') or '')
    last_qf = (last_reply or {}).get('question_field')
    has_context = bool((state or {}).get('cart') or (state or {}).get('focus_product_id') or last_qf or ad_product)

    if kind == 'emoji_or_sticker':
        if not has_context:
            return []
        if (state or {}).get('order_id'):
            return []
        text = 'هلا بيك أخي 🌷 شلون أكدر أساعدك؟' if male else 'هلا بيج حبيبتي 🌷 شلون أكدر أساعدج؟'
        return [dict(type='text', text=text, light_turn='emoji_or_sticker')]

    if kind == 'thanks':
        if (state or {}).get('order_id'):
            text = 'تدلل أخي، تتهنى بيها 🌷' if male else 'تدللين حبيبتي، تتهنون بيها 🌷'
            return [dict(type='text', text=text, light_turn='thanks')]
        text = 'بالخدمة أخي 🌷 إذا حبيت تثبت أي قطعة خبرني.' if male else 'بالخدمة حبيبتي 🌷 إذا حبيتي تثبتين أي قطعة خبريني.'
        return [dict(type='text', text=text, light_turn='thanks')]

    if kind == 'greeting':
        prod = ad_product
        if not prod and catalog and (state or {}).get('focus_product_id'):
            prod = catalog.products.get(state['focus_product_id'])
        if prod:
            name = customer_copy.fact(prod.get('product_name') or '') or 'هالموديل'
            price = _short_price(prod)
            price_bit = f' سعره {price}' if price else ''
            if prod.get('selection_mode') == 'age' or prod.get('size_system') == 'age':
                q, qf = 'لأي عمر؟', 'cart.new.age_months'
            elif prod.get('size_system') == 'none':
                q, qf = ('يا لون يعجبك؟' if male else 'يا لون يعجبج؟'), 'cart.new.color'
            else:
                q, qf = ('شنو قياسك؟' if male else 'شنو قياسج؟'), 'cart.new.size'
            hello = 'وعليكم السلام يا هلا أخي 🌷' if male else 'وعليكم السلام يا هلا حبيبتي 🌷'
            text = f'{hello} {name}{price_bit}. {q}'
            return [dict(type='text', text=text, question_field=qf, light_turn='greeting')]
        text = ('وعليكم السلام يا هلا أخي 🌷 دزّلي صورة الموديل أو گلي لأي عمر تدور؟'
                if male else 'وعليكم السلام يا هلا حبيبتي 🌷 دزّيلي صورة الموديل أو گليلي لأي عمر تدورين؟')
        return [dict(type='text', text=text, question_field='product', light_turn='greeting')]

    if kind == 'ping':
        base = 'هلا أخي، وياك 🌷' if male else 'هلا حبيبتي، وياج 🌷'
        if last_qf:
            reask = _reask_shorter(last_qf, gender=gender)
            return [dict(type='text', text=f'{base} {reask}', question_field=last_qf, light_turn='ping')]
        if (state or {}).get('order_id'):
            return [dict(type='text', text=f'{base} طلبك مسجل يمنا، تحتاج شي ثاني؟' if male else f'{base} طلبج مسجل يمنا، تحتاجين شي ثاني؟', light_turn='ping')]
        return [dict(type='text', text=f'{base} شنو الموديل أو العمر اللي تدور عليه؟' if male else f'{base} شنو الموديل أو العمر اللي تدورين عليه؟', question_field='product', light_turn='ping')]

    if kind == 'ack':
        if (state or {}).get('order_id'):
            text = 'تمام أخي، بالخدمة بأي وقت 🌷' if male else 'تمام حبيبتي، بالخدمة بأي وقت 🌷'
            return [dict(type='text', text=text, light_turn='ack')]
        if _WEIGHT_MISFIT_RE.search(checkout.normalized(last_text)):
            # «ما يرهم لوزن 140» then «تمام»: there is nothing to book, so no colour or phone question.
            text = ('تدلل أخي 🌷 وإذا عجبك موديل ثاني دزلي صورته وأگلك إذا يلبس وزنك.' if male
                    else 'تدللين حبيبتي 🌷 وإذا عجبج موديل ثاني دزيلي صورته وأگلج إذا يلبس وزنج.')
            return [dict(type='text', text=text, light_turn='ack')]
        price_shown = not offers_viewing(last_text) and bool(
            last_qf in {'price.accept', 'purchase_intent', 'contact.details', 'contact.phone', 'contact.address', 'contact.province'}
            or _PRICE_MENTION_RE.search(last_text)
            or offers_booking(last_text)
            or (state or {}).get('checkout_prompt')
            or (state or {}).get('purchase_event')
        )
        if price_shown and not ad_product and not (state or {}).get('cart') and not (state or {}).get('focus_product_id'):
            # «يا قطعة تقصدين حتى أگولج سعرها؟» «اي»: no piece is known, so there is nothing to book yet.
            text = ('يا قطعة تقصد أخي؟ دزلي صورتها أو اسمها 🌷' if male
                    else 'يا قطعة تقصدين حبيبتي؟ دزيلي صورتها أو اسمها 🌷')
            return [dict(type='text', text=text, question_field='product', light_turn='ack')]
        if price_shown:
            text, qf = _missing_booking_prompt(state or {}, catalog, gender=gender)
            return [dict(type='text', text=text, question_field=qf, light_turn='ack', checkout_prompt=qf.startswith('contact.'))]
        if last_qf:
            reask = _reask_shorter(last_qf, gender=gender)
            return [dict(type='text', text=reask, question_field=last_qf, light_turn='ack')]
        text = 'حاضر أخي، دزّلي صورة الموديل أو العمر المطلوب حتى أساعدك؟' if male else 'حاضر حبيبتي، دزّيلي صورة الموديل أو العمر المطلوب حتى أساعدج؟'
        return [dict(type='text', text=text, question_field='product', light_turn='ack')]

    return []
