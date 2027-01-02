"""Extract delivery details from customer evidence before calling a model."""
import re

from .. import checkout
from .. import product_variants
from .store import Conflict


INSPECTION_QUESTION = re.compile(
    r'(?:و?اذا|لو|في حال)\s+.{0,55}(?:ارجع\w*|يرجع\w*|ترجع\w*|استبدل\w*)')
LOCAL_MOBILE = re.compile(r'(?:(?:رقمي|رقم(?: الموبايل| الهاتف)?|موبايل)\s*[:،,-]?\s*)?(7(?:[ \t-]*\d){9})')
TOTAL_QUESTION = (r'(?:و\s*)?(?:شكد|كم)\s+(?:يطلع\s+)?(?:ال)?(?:حساب|مجموع)'
                  r'(?:\s+(?:مع|ويا|وي)\s+(?:ال)?توصيل)?')
PHONE_LABEL = re.compile(r'(?<!\w)(?:رقمي|رقم(?:\s+(?:الهاتف|الموبايل|التلفون))?|موبايل)\s*[:،,-]?\s*'
                         rf'(?={checkout.PHONE.pattern})')
NOTE = re.compile(
    r'(?:^|(?<=[\n،,؛]))\s*(?:رجاء[ااً]?\s+)?'
    r'(?:(?:اكتبوا|اكتبي|اكتب|سجلوا|سجلي|حطوا|حطي)\s+)?ملاحظ[هة]'
    r'(?:\s+(?:على|بال|في)\s*(?:ال)?(?:وصل|طلب))?\s*[:：،,-]?\s*(?P<note>[^\n]{1,400})')


def delivery_note(text):
    """Extract a courier preference without turning a purchase condition into a note."""
    match = NOTE.search(text)
    if not match:
        return text, ''
    note = match['note'].strip(' .،')
    clean = checkout.normalized(note)
    if (not re.search(r'توصيل|استلام|مندوب|اتصل|اتصال', clean)
            or re.search(r'(?<!\w)(?:بشرط|لازم|ضروري|اذا|لو|الا)(?!\w)|[؟?]', clean)
            or checkout.phone_number(note)):
        return text, ''
    return text[:match.start()].rstrip(' ،,؛') + text[match.end():], note


def checkout_inspection_question(text):
    """A question about inspecting the parcel before paying."""
    clean = checkout.normalized(text)
    return bool(INSPECTION_QUESTION.search(clean)
                and not re.search(r'استلمت|وصلتني|رجعته|الغ[يى]|بشرط|ثبتي|احجزي|اشتري|اطلب', clean))


def declined_phone(text):
    return bool(re.search(r'رقم(?:كم| المندوب| المتجر)|مو رقمي|ما اريد استخدم هالرقم', checkout.normalized(text)))


def stated_checkout_total(line):
    text = checkout.normalized(line).strip(' .،,:؟?')
    match = re.fullmatch(TOTAL_QUESTION + r'\s+(\d{1,7})(?:\s*(الف|دينار))?', text)
    if not match:
        return None
    amount = int(match[1])
    return amount * 1000 if match[2] == 'الف' or match[2] is None and amount < 1000 else amount


def checkout_followup(line, *, quoted_total=None):
    """A checkout question or acknowledgement that does not change the selection."""
    clean = checkout.normalized(line).strip(' .،,:؟?')
    stated = stated_checkout_total(clean)
    if stated is not None:
        return stated == quoted_total
    return bool(re.fullmatch(
        r'(?:(?:دزيت|ارسلت|بعثت)\s+(?:(?:ال)?رقم\s+و\s*(?:ال)?عنوان|(?:ال)?بيانات)'
        r'|' + TOTAL_QUESTION +
        r'|(?:و\s*)?(?:باجر|باچر|اليوم|غدا|شوكت|اشوكت|يمت[هةى]|امتى|متى|اي\s+يوم|كم\s+يوم|شكد\s+يوم)\s+'
        r'(?:يوصل(?:ني|نا|ن)?|توصل(?:ني|نا)?|تجي|يجي)(?:\s+(?:الطلب|المندوب))?'
        r'|(?:يوصل(?:ن)?|توصل)\s+(?:باجر|باچر|اليوم|غدا))'
        r'(?:\s+(?:بلا|بدون)\s+زحم[هة]|\s+(?:عفي[هة]|عيون[يى]|حبيبت[يى]|خوي[هة]|اخي))?', clean))


def _zone_unit(line, address):
    # Some mapped developments use a zone plus a separate house code, e.g. H611.
    return bool(re.search(r'(?<!\w)زون\s*\d+', checkout.normalized(address))
                and re.fullmatch(r'[a-z]\d{2,5}', checkout.normalized(line).strip()))


def shipping_selection(line):
    """Separate a declared color and size from inline delivery details."""
    clean = checkout.normalized(line)
    match = re.match(r'^\s*(?:اريد\s+)?(?:ال)?لون\s+(.{2,22}?)\s+'
                     r'(?:قياس|مقاس|سايز)\s*([a-z\d]{1,4})\s*[،,]?\s+(\S.*)$', clean)
    if match and (color := product_variants.single_color(match[1])):
        remainder = line[match.start(3):] if len(clean) == len(line) else clean[match.start(3):]
        return dict(color=color, size=product_variants.normalize_size_words(match[2]).upper()), remainder
    return {}, line


def delivery_line(line):
    """A trailing delivery-time question is independent of the address."""
    parts = re.split(r'\s+(?=(?:و?كم\s+يوم|و?شكد\s+يوم|و?شوكت|و?اشوكت|و?يمت[هةى]|و?امتى|و?متى)\s+)', line, maxsplit=1)
    return parts[0] if len(parts) == 2 and checkout_followup(parts[1]) else line


_PLACE = re.compile(r'(?:و|ب)?(?:قرب|مقابل|مقابيل|خلف|يم|مجاور|بجانب|بجوار|شارع|حي|محل[هة]\s+\d+|زقاق|نقط[هة]\s+دال[هة]|قري[هة]|'
                    r'مخبز|فرن|اسواق|سوق|جامع|حسيني[هة]|مدرس[هة]|مستشفى|مستوصف|صيدلي[هة]|مجمع|مطعم|محط[هة]|مول|ساح[هة]|جسر)\s+\S{2,}')


def adds_to_address(text, saved=''):
    """«مقابل المسبح» or «مخبز الزهراء» right after the booking: a detail for the courier, nothing else."""
    clean = checkout.normalized(text).strip(' .،,:')
    if (not clean or len(clean.split()) > 14 or checkout.phone_number(text) or clean in checkout.normalized(saved)
            or re.search(r'[؟?]|(?<!\w)(?:و?شكد|و?شوكت|و?يمت[هةى]|وين|شلون|ليش|هل|اكو|ماكو|عدكم|عندكم|اريد|اريدها|اريده|ريد|دز\w*|لا|مو|ما|'
                         r'عمر\w*|سن[هة]|سنوات|قياس\w*|لون\w*|سعر\w*|غير\w*|بدل\w*|الغ\w*|ضيف\w*|اضيف\w*|توصل\w*|يوصل\w*|وصل\w*|توصيل|مندوب|اي|نعم|(?:ال)?طلب\w*|شنو|موضوع|بس|احنا)(?!\w)', clean)
            or re.search(r'(?<!\w)(?:ال)?(?:قمصل|تراك|فستان|كوت|جاكيت|طقم|قاط|بنطرون|بيجام|قطع)', clean)):
        return False
    return bool(_PLACE.match(clean) or checkout.has_shipping_landmark(clean)
                or contact_only(text) and checkout.contact_fields(text).get('address'))


def _locality(line, province):
    # "سماوي" alone also means sky blue. Require the locality, or its declared province.
    clean = checkout.normalized(line).strip(' .،,:')
    if (re.fullmatch(r'(?:سماوي|السماو[هة]|سماو[هة]|المثن[يى])\s+المملح[هة]', clean)
            or province == 'المثنى' and re.fullmatch(r'المملح[هة]', clean)):
        return dict(province='المثنى', address='السماوة المملحة')
    return {}


_NUMBER_RE = re.compile(r'(?<![\d+])0(?:[ \t-]?\d){7,12}(?!\d)|(?<![\d+])7[3-9](?:[ \t-]?\d){6,10}(?!\d)')
_SENT_RE = re.compile(r'(?:والله\s+)?(?:اني\s+)?(?:دزيت\w*|دزيتلك\w*|ارسلت\w*|كتبت\w*|انطيت\w*)(?:\s+(?:ال)?(?:رقم|عنوان|موبايل))?(?:\s+(?:فوق|قبل\s+شوي\w*))?')


def wrong_phone(text):
    """A number written as a mobile that no Iraqi mobile matches («08912345678»), or ''."""
    for line in re.sub(r'[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]', '', str(text or '')).translate(checkout.DIGITS).splitlines():
        if checkout.PHONE.search(line) or LOCAL_MOBILE.fullmatch(checkout.normalized(line).strip(' .،,:')):
            return ''
        if hit := _NUMBER_RE.search(line):
            return re.sub(r'\D', '', hit[0])
    return ''


SAME_PHONE = re.compile(r'(?<!\w)(?:و?(?:على|عل[هة]|علي|ع)\s+)?نفس\s+(?:ال)?(?:رقم|موبايل|تلفون)(?:ي|\s+(?:هذ[اهي]|هاي|مالتي|مالي|القديم|الاول))?(?!\w)')


def says_already_sent(text):
    """«دزيته», or a lone «،»: the shopper adds nothing because they think the number arrived."""
    value = checkout.normalized(text).strip(' .!؟?،,\n')
    return not value or all(_SENT_RE.fullmatch(line.strip(' .!؟?،,')) for line in value.splitlines() if line.strip(' .!؟?،,'))


TO_PROVINCE = re.compile(r'^\s*لل(?=(?:' + '|'.join(sorted({
    re.escape(name[2:]).replace('ة', '[ةه]') for names in checkout.PROVINCES.values() for name in names
    if name.startswith('ال')}, key=len, reverse=True)) + r')(?!\w)(?!.*(?:[؟?]|شكد|بشكد|شوكت|يوصل|توصيل|سعر)))')


def declarations(text, previous):
    # Messaging apps wrap pasted phone numbers in bidi formatting characters.
    text = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]', '', text)
    fields = {}
    address_text, _ = delivery_note(text)
    from .intent import will_return
    joined_text = re.sub(r'\s+', ' ', checkout.normalized(address_text)).strip()
    for line in address_text.splitlines():
        if (checkout.normalized(line).strip(' .،,') in {'كوت', 'الكوت'}
                and any(checkout.names_a_coat(joined_text, hit) for hit in re.finditer(r'(?<!\w)(?:ال)?كوت(?!\w)', joined_text))):
            continue  # «احجزلي / الكوت / الاسود», one word a bubble, is the garment and not the city.
        if will_return(line):
            continue  # «اني من بغداد وحاليا بالبصرة وارجع واراسلكم» is a goodbye, not a delivery address.
        if SAME_PHONE.search(checkout.normalized(line)):
            line = SAME_PHONE.sub(' ', checkout.normalized(line)).strip()  # «النجف حي المكرمة عله نفس الرقم هذه»
        if wrong_phone(line):
            line = _NUMBER_RE.sub(' ', line.translate(checkout.DIGITS)).strip()  # Never part of the address.
        current = {**previous, **fields}
        line = delivery_line(shipping_selection(line)[1])
        line = TO_PROVINCE.sub('ال', line)  # «للبصرة التحسينيه» is an address as much as «البصرة التحسينية».
        parsed = checkout.contact_fields(PHONE_LABEL.sub('', line.translate(checkout.DIGITS)), current)
        parsed.update(_locality(checkout.PHONE.sub('', line.translate(checkout.DIGITS)), current.get('province')))
        # A standalone Iraqi mobile can arrive without its initial zero.
        local_mobile = LOCAL_MOBILE.fullmatch(checkout.normalized(line).strip(' .،,:'))
        if local_mobile:
            parsed['phone'] = '0' + re.sub(r'\D', '', local_mobile[1])
        if _zone_unit(line, fields.get('address')):
            parsed['address'] = f"{fields['address']}، {line.strip()}"
        if declined_phone(line):
            parsed.pop('phone', None)
        if parsed.get('phone') and not parsed.get('address'):
            # A selection and the shipping declaration can share one bubble.
            phone = checkout.PHONE.search(line.translate(checkout.DIGITS))
            if phone:
                parsed.update(checkout.contact_fields(line[phone.end():].strip(' ،,.'), current))
                if not parsed.get('address'):
                    before = line[:phone.start()].strip(' ،,.:')
                    province = parsed.get('province')
                    if province in checkout.PROVINCES and not re.search(r'[؟?]|(?<!\w)(?:اذا|لو|شكد|بشكد|توصيل|وين|بشرط)(?!\w)',
                                                  checkout.normalized(before)):
                        # Keep the original district and landmark, including internal commas.
                        aliases = '|'.join(re.escape(a).replace('ة', '[ةه]') for a in checkout.PROVINCES[province])
                        match = re.search(r'(?<!\w)(?:بال|ب)?(?:' + aliases + r')(?!\w)', before)
                        if match:
                            candidate = checkout.contact_fields(before[match.start():], current)
                            if candidate.get('province') == province and candidate.get('address'):
                                parsed.update(candidate)
                    if not parsed.get('address') and re.search(r'[،,]', before):
                        parsed.update(checkout.contact_fields(re.split(r'[،,]', before)[-1].strip(' .:'), current))
        if parsed.get('province') and current.get('province') not in {None, '', parsed['province']}:
            # A new province alone cannot silently reuse the old locality.
            if not parsed.get('address'):
                parsed['address'] = ''
        fields.update(parsed)
    # Multi-bubble split Iraqi addresses (e.g. "واسط\nقرب\nتقاطع\nالصويره\n077...\nتحياتي"):
    # if province was found on one line and the landmark/district was split word-by-word across adjacent lines,
    # re-parse the joined non-phone, non-question lines so the complete address is never lost!
    if fields.get('province') and not fields.get('address'):
        addr_lines = []
        for raw_ln in text.splitlines():
            clean_ln = checkout.normalized(delivery_line(shipping_selection(raw_ln)[1])).strip(' .،,:')
            if not clean_ln or checkout.phone_number(clean_ln) or LOCAL_MOBILE.fullmatch(clean_ln):
                continue
            if re.search(r'[؟?]|اريد|احجز|ثبتي|لون|قياس|وزن|سعر|بشرط|توصيل|اذا|(?<!\w)لو(?!\w)', clean_ln):
                continue
            if re.fullmatch(r'(?:تحياتي|شكرا|شكراً|مشكور[هة]?|تسلم(?:ين)?|تمام|اوكي?|ماشي|يعطيكم\s+العافي[هة])', clean_ln):
                continue
            # «قطعتين / 12 سنة / نفس الصور / اي اختلاف ارجعهن» sent beside the area describe the order, not the house.
            if re.search(r'(?<!\w)\d{1,2}\s*(?:سن[هة]|سنوات|سنين|ا?شهر)(?!\w)|(?<!\w)(?:ال)?(?:قطع[هة]?|قطعتين|صور[هة]?)(?!\w)|(?<!\w)[انيت]?رجع\w*', clean_ln):
                continue
            addr_lines.append(raw_ln.strip())
        if len(addr_lines) >= 2:
            joined = ' '.join(addr_lines)
            joined_parsed = checkout.contact_fields(joined, current)
            if joined_parsed.get('address') and joined_parsed.get('province') == fields['province']:
                fields['address'] = joined_parsed['address']
    return fields


def contact_only(text, *, quoted_total=None):
    """Allow local checkout for plain phone and address declarations."""
    text = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]', '', text)
    address = ''
    contact_found = False
    previous_province = None
    address_text, _ = delivery_note(text)
    raw_lines = [line for line in address_text.splitlines() if line.strip()]
    lines = []
    idx = 0
    while idx < len(raw_lines):
        if idx + 1 < len(raw_lines):
            a = checkout.normalized(raw_lines[idx]).strip(' .،,:')
            b = checkout.normalized(raw_lines[idx + 1]).strip(' .،,:')
            if len(a) <= 4 and len(b) <= 4 and checkout.is_confirmation(a + b):
                idx += 2
                continue
        lines.append(raw_lines[idx])
        idx += 1
    for line in lines:
        clean = checkout.normalized(delivery_line(shipping_selection(line)[1])).strip(' .،,:')
        if not clean:
            continue
        if checkout_inspection_question(clean) and not checkout.phone_number(clean):
            continue
        if (checkout_followup(clean, quoted_total=quoted_total)
                or checkout.is_confirmation(clean)
                or re.fullmatch(
                    r'(?:راح\s+)?(?:ادز|ارسل|انطي(?:ج|ك)?|ابعت)(?:لج|لك)?\s+(?:ال)?(?:عنوان|رقم|موبايل|تفاصيل|بيانات)(?:\s+و(?:ال)?(?:رقم|عنوان))?|'
                    r'(?:هذا|هاي)\s+(?:ال)?(?:عنوان|رقمي|عنواني)|(?:ال)?عنوان\s+و(?:ال)?رقم',
                    clean,
                )):
            continue
        if LOCAL_MOBILE.fullmatch(clean):
            contact_found = True
            continue
        remainder = checkout.PHONE.sub('', PHONE_LABEL.sub('', clean)).strip(' .،,:')
        remainder = re.sub(r'^(?:(?:هذا|هاي)\s+)?(?:رقمي|رقم(?: الموبايل| الهاتف)?|موبايل)\s*[:،,]?\s*',
                           '', remainder).strip(' .،,:')
        if not remainder and checkout.phone_number(clean):
            contact_found = True
            continue
        if _zone_unit(remainder, address):
            continue
        if re.search(r'[؟?]|اريد|احجز|ثبتي|لون|قياس|وزن|سعر|خلاص|بشرط|توصيل|اخر|غير|تاخر|اذا', remainder):
            return False
        parsed = checkout.contact_fields(remainder) or _locality(remainder, None)
        if contact_found and _locality(remainder, previous_province):
            continue
        if not parsed.get('address') and not parsed.get('province'):
            return False
        contact_found = True
        previous_province = parsed.get('province')
        address = parsed.get('address') or address
    return contact_found


def capture(store, scope, event_id, allow_write):
    evidence = store.evidence(scope, event_id)
    if evidence['actor'] != 'customer':
        return {}
    snapshot = store.snapshot(scope)
    current_contact = dict(snapshot['data']['contact'])
    # Also scan any un-replied / superseded customer bubbles after the last
    # completed turn so a phone or address sent just before a follow-up bubble
    # (e.g. "0780..." followed by "دزيته الج") is never lost to turn_superseded.
    done_rows = store.db.execute(
        "SELECT operation_key FROM sales_v2_operations WHERE scope=? AND operation_key LIKE 'turn-v3:%:done'",
        (scope.key,),
    ).fetchall()
    last_done_id = 0
    for (op_key,) in done_rows:
        parts = str(op_key or '').split(':')
        if len(parts) >= 3 and parts[1].isdigit():
            last_done_id = max(last_done_id, int(parts[1]))
    recent_rows = store.db.execute(
        """SELECT id, payload FROM sales_v2_events
           WHERE scope=? AND actor='customer' AND kind='message' AND id>? AND id<=?
           ORDER BY id ASC LIMIT 12""",
        (scope.key, last_done_id, event_id),
    ).fetchall()
    if not recent_rows or recent_rows[-1][0] != event_id:
        recent_rows = [(event_id, None)]
    fields = {}
    note = ''
    for row_id, raw_payload in recent_rows:
        if row_id == event_id or raw_payload is None:
            row_text = evidence['payload'].get('text', '')
        else:
            import json
            try:
                row_text = (json.loads(raw_payload) or {}).get('text', '')
            except Exception:
                row_text = ''
        if not row_text:
            continue
        merged_prev = {**current_contact, **{k: v for k, v in fields.items() if v}}
        row_fields = declarations(row_text, merged_prev)
        _, row_note = delivery_note(row_text)
        if row_fields:
            fields.update(row_fields)
        if row_note:
            note = row_note
    if not fields and not note:
        return {}

    def save(state):
        latest = store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",
                                  (scope.key,)).fetchone()[0]
        if latest != event_id or state['control_mode'] != 'active' or allow_write and not allow_write(scope):
            raise Conflict('turn_superseded')
        if state.get('order_id'):
            return dict(fields=[])
        if note:
            state['delivery_note'] = note
        events = state.setdefault('contact_events', {})
        for field, value in fields.items():
            if value:
                state['contact'][field] = value
                events[field] = event_id
            else:
                state['contact'].pop(field, None)
                events.pop(field, None)
        return dict(fields=list(fields))

    return store.apply(scope, f'contact:{event_id}', snapshot['version'],
                       dict(event_id=event_id), save)['result']
