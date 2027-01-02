"""Small mechanical checks; semantic sales quality still needs dialogue review."""
import re

from ..checkout import normalized
from ..sales_recovery import claims_sent_models, promises_photo_attachment
from .wording import mentions_free_size


MATERIALS = (
    r'(?:قديف[هة]|قطيف[هة]|مخمل)', r'دبل\s*ايطال[يى]', r'فرو', r'قطن(?:ي[هة]?)?', r'باربي',
    r'(?:جينز|جنز|دنيم)', r'(?:ساتان|ستان|ستن)', r'(?:لينن|كتان)',
    r'صوف', r'شيفون', r'دانتيل', r'حرير', r'بوليستر',
)
ROOMY_FIT = r'راه[ييةه]+|(?:قص[هةت]|كص[هةت]).{0,12}واسع|(?:يجي|تجي|يجيلج|تجيلج).{0,10}واسع|واسع[هة]?\s+علي'


def material_kinds(text):
    clean = normalized(text)
    return {material for material in MATERIALS
            if re.search(r'(?<!\w)(?:ال)?(?:' + material + r')(?!\w)', clean)}


def validate_material(text, recorded, requested=False):
    if not recorded:
        return
    expected = material_kinds(recorded)
    for clause in re.split(r'[\n.،؟!?؛]+', normalized(text)):
        if not requested and not re.search(r'قماش|خامة|خامه|خامت|مصنوع', clause):
            continue
        positive = re.sub(r'(?<!\w)(?:مو|مش|ليس)\s+(?:ال)?(?:' + '|'.join(MATERIALS) + r')(?!\w)', '', clause)
        if material_kinds(positive) - expected:
            raise ValueError('reply.fabric: use only the verified material for the current product')


def validate_order_claims(text, proof):
    # A previous booking never proves that a new line or a change was saved.
    clean = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeffـ]', '', normalized(text))
    clean = re.sub(r'\s+', ' ', clean)
    if re.search(r'(?<!\w)و?(?:انضاف\w*|اضفنا\w*|ضفنا\w*|اضفت\w*|ضفت\w*|'
                 r'تم(?:ت)?\s+(?:ال)?(?:اضاف[هة]|ضم|دمج|تعديل|تغيير|تبديل)|'
                 r'(?:ثبتت|ثبتنا|سجلت|سجلنا|حجزت|حجزنا)\w*\s+(?:ال)?قطع[هة]\s+(?:ال)?(?:ثاني[هة]|جديد[هة]|اضافي[هة])|'
                 r'(?:عدلت|بدلت|غيرت|دمجت|عدلنا|بدلنا|غيرنا)\w*\s+(?:ال)?(?:لون|قياس|طلب|حجز))', clean):
        raise ValueError('reply.booking: an existing order cannot prove an amendment')
    # «وطلب القمصلة الجديدة هم تثبت يمنا»: the saved order is the old one.
    if re.search(r'(?<!\w)[وب]?(?:ال)?(?:طلب|حجز)(?:[جچك]|كم)?(?:\s+[^\s.،؟?!]+){0,3}?\s+(?:ال)?(?:جديد|ثاني)[هة]?\s+'
                 r'(?:هم\s+)?(?:ا?تثبت|انثبت|مثبت|انحجز|محجوز|مسجل|تسجل)[هة]?(?!\w)', clean):
        raise ValueError('reply.booking: an existing order cannot prove a new one')
    if not proof.get('order_changed') and re.search(
            r'(?<!\w)و?(?:تم\s+(?:ال)?الغاء|(?:لغيت|الغيت|لغينا|الغينا|انلغ[ىي]|اتلغ[ىي]|تلغ[ىي])\w*\s+(?:ال)?(?:طلب|حجز))', clean):
        raise ValueError('reply.booking: cancellation requires proof')
    # Past-tense completion is a claim even when followed by a product name.
    if not proof.get('order_saved') and re.search(
            r'(?<!\w)و?(?:ثبتت|ثبتنا|حجزت|حجزنا)(?:ه|ها|هن|هم)?(?:لج|لچ|لك|لكم)?(?!\w)|'
            r'(?<!\w)و?(?:تم(?:ت)?\s+(?:ال)?(?:تثبيت|حجز|تاكيد|تسجيل)|(?:انثبت|تثبت|محجوز|مثبت)\w*\s+(?:ال)?(?:طلب|حجز))|'
            r'(?<!\w)و?(?:ثبتت|ثبتنا|سجلت|سجلنا|اكدت|حجزت|حجزنا)\w*\s+(?:كل\s+|جميع\s+)?'
            r'(?:ال)?(?:بيانات|معلومات|تفاصيل|طلبات|طلب|حجز|رقم|عنوان|قطعتين)|'
            # «الطلب كيد التجهيز»: it is being packed, so it must exist.
            r'(?<!\w)(?:ال)?(?:طلب|حجز)(?:[جچك]|كم)?\s+(?:هسه\s+|صار\s+)?[قك]يد\s+(?:ال)?(?:تجهيز|توصيل|شحن)|'
            r'(?<!\w)(?:تم|تمام)\s+(?:الحجز|الطلب)(?!\w)', clean):
        raise ValueError('reply.booking: no persisted order')


def validate_fulfillment(parts, proof):
    if not isinstance(parts, list) or not 1 <= len(parts) <= 5 or any(
            not isinstance(part, dict) or part.get('type') not in {'text', 'image'}
            or part['type'] == 'text' and not isinstance(part.get('text'), str) for part in parts):
        raise ValueError('reply.parts: expected valid text/image parts')
    text = normalized('\n'.join(part.get('text', '') for part in parts if part.get('type') == 'text'))
    validate_order_claims(text, proof)
    if re.search(r'[\u0621-\u064a][a-zA-Z]{3,}[\u0621-\u064a]', text):
        raise ValueError('reply.language: rewrite corrupted mixed-script word in Iraqi Arabic')
    if not proof.get('order_saved') and re.search(
            r'(?<!\w)(?:سجلت|سجلنا|حجزت|حجزنا|ثبتت|ثبتنا)\s+(?:ال)?(?:قطعتين|قطعه|قطع|موديلين)(?!\w)|'
            r'(?<!\w)(?:تم\s+(?:ال)?فرز|فرزت|فرزنا|نفرز|افرز|انفرز|مفروز)(?:ه|ها|هم|هن|ل[جچك]|لك)?(?!\w)|'
            r'صار\s+معتمد\s+للطلب|'
            r'(?<!\w)(?:حجزنا|حجزت|ثبتنا|ثبتت|اكدنا|اكدت)\s+(?:طلب|حجز|الطلب|الحجز|اللون)(?:ج|چ|ك|كم)?(?!\w)|'
            r'(?<!\w)(?:طلب|حجز)(?:ج|چ|ك|كم)\s+(?:تاكد|انحجز|اتثبت)(?!\w)|'
            r'(?<!\w)(?:تاكد|تاكدت)\s+(?:طلب|حجز)(?:ج|چ|ك|كم)(?!\w)|'
            r'(?<!\w)تم\s+(?:تثبيت|تسجيل|تاكيد|حجز)\s+(?:ال)?(?:طلب(?:ج|چ|ك|كم)?|حجز(?:ج|چ|ك|كم)?|قطعتين|قطع|معلومات|بيانات)|'
            r'(?<!\w)(?:اتثبت|تثبت|انحجز)\s+(?:ال)?(?:حجز(?:ج|چ|ك|كم)?|طلب(?:ج|چ|ك|كم)?|قطعتين|قطع)|'
            r'(?:طلب[جچك]|حجز[جچك]|الطلب|الحجز)\s+(?:مثبت|محجوز|مسجل|تثبت)|'
            r'(?:ثبتت|سجلت|سجلته(?:ا|م|ن)?)\s+(?:الطلب|الحجز|طلب[جچك]|حجز[جچك]|معلومات[جچك]|بيانات[جچك]|يم[يى]|القياسات|الالوان|العنوان|(?:ال)?(?:اسود|نيلي|وردي|احمر|بني|بيج|رصاصي|ابيض|جوزي|اخضر|ماروني|قياس|عمر))|'
            r'(?:تثبت|انحجز)\s+(?:القياس|العمر|اللون|عند[جچك]|يم[جچك]|ا?ل[جچ]|لك)(?!\w)|'
            r'(?:مثبت|مسجل)[هة]?\s+يم[يى]|'
            r'(?:باشرنا|جاري)\s+(?:بتجهيز|تجهيز|بشحن|شحن)\s+(?:طلب[جچك]|الطلب)?|'
            r'من\s+عيوني\s+اجهز(?:ل[جچك]|لك)\s+الطلب|'
            r'(?:ضفت|اضفت)(?:ل[جچك]|لك)?\s+[^.؟!\n]{0,35}(?:ويا|مع|على)\s+(?:ال)?(?:طلب[جچك]?|حجز[جچك]?)|'
            r'(?:ثبتت|ثبتنا|حجزت|حجزنا)(?:ه|ها|هم|هن)?\s*(?:ا?ل[جچ]|لك|لكم|عند[جچك]|يم[جچك])(?!\w)|'
            r'(?:راح|هسه)\s+(?:نجهز|نرتب|نشحن)\w*\s+(?:ال?ج|لچ|لك|ا?لج|إلك|إلج)(?!\w)|'
            r'اعتمدت(?:لج|لچ|لك)?\s+(?:ال)?(?:طلب(?:ج|چ|ك)?|حجز(?:ج|چ|ك)?|لون|الوان|قياس)|'
            r'اعتمدت\s+[^.؟!\n]{0,35}لتثبيت\s+(?:ال)?(?:حجز|طلب)|'
            r'(?:يوصلج|يوصلچ|يوصلك)\s+نفس\s+الموديل', text):
        raise ValueError('reply.booking: saving a selection is not a committed order')
    if not proof.get('carrier_contacted') and re.search(
            r'(?:اتصل|نتصل|تواصل|نتواصل|نسق|اتابع|تتابع|نتابع|ديتابع|ابلغ|نبلغ|بلغت|نحاول|احرص|خاطب)'
            r'[^.؟!\n]{0,40}(?:مندوب|شرك[هة]\s*التوصيل)', text):
        raise ValueError('reply.action: carrier coordination requires an executed operation')
    if not proof.get('carrier_contacted') and re.search(
            r'(?<!\w)و?(?:ثبتت|ثبتنا|رتبت|رتبنا|نسقت|نسقنا|بلغت|بلغنا|وصيت|وصينا|استعجلت|استعجلنا)\w*\s+[^.؟!\n]{0,15}(?:(?:ال)?شرك[هة]|(?:ال)?مندوب)', text):
        raise ValueError('reply.action: nothing was arranged with the carrier; say the staff will follow up')
    if not proof.get('carrier_contacted') and re.search(
            r'(?<!\w)و?(?:رفعت|رفعنا|سويت|سوينا|قدمت|قدمنا|دزيت|دزينا|سجلت|سجلنا)\w*\s+(?:\w+\s+)?(?:طلب\s+)?(?:ال)?استعجال', text):
        raise ValueError('reply.action: no urgent request was filed; say the staff will follow up')
    if not proof.get('order_dispatched') and re.search(
            r'(?:طلبج|طلبك|الطلب)\s*(?:تجهز|طلع|طالع|انشحن|بالطريق)|'
            r'(?:اليوم|باجر)\s+(?:ال)?مندوب.{0,20}(?:يسلم|يوصل)', text):
        raise ValueError('reply.action: shipping status requires executed fulfillment evidence')
    if not proof.get('order_saved') and re.search(
            r'(?:يوصل[جچك]|توصل[جچك]|راح\s+يجي[جچك])\s+(?:ال)?'
            r'(?:كيلوت|قميص|سوت|تراك|فستان|تنور[هة]|قطع[هة]|طلبج|طلبك|نفس\s+(?:ال)?موديل)|'
            r'راح\s+نجهز(?:ه|ها|هم|هن)?\s+(?:الج|الك|لج|لك|الچ|إلك|إلج)|'
            r'(?:تتهنين\s+بي[ها]?|تلبس(?:ين|يه|يها|يهم|يهن|ه|ها|هم|هن)?\s+(?:ب?الف\s+عافي[هة]|بالعافي[هة])|ملبوس\s+(?:العافي[هة]|الهنا))', text):
        raise ValueError('reply.action: shipment of a selected item requires a saved order')
    window = normalized(proof.get('delivery_time'))
    if re.search(r'24\s*ساع[هة].{0,25}يومين', window) and re.search(
            r'(?:[3-9]|ثلاث[هة]?|اربع[هة]?|خمس[هة]?)\s*(?:ايام|يوم)|(?:اسبوع|اسبوعين)', text):
        # Allow explicitly negating a week-long delay/deferral when also stating the approved 24h-2d window
        negated_week = bool(
            re.search(r'(?:ما\s*(?:نكدر|نگدر|نقدر|يصير)|مو|لا\s*(?:يمكن|نكدر)).{0,35}(?:اسبوع|اسبوعين)', text)
            and re.search(r'24\s*ساع[هة].{0,25}يومين|يوم(?:ين|\s+الى\s+يومين)', text)
        )
        if not negated_week:
            raise ValueError('reply.delivery_time: use the approved 24-hour to two-day window')


def charges_for_refusal(text):
    """Owner, Dec 24: a refused piece goes back free of any fee, delivery included."""
    return bool(re.search(r'(?:اذا|لو)\s[^.؟?!]{0,90}?(?:(?<!ما )(?<!بدون )(?:ت|ي)?دفع\w*)\s+(?:بس|فقط)\s+(?:\d[\d,]*\s*(?:الاف|الف|دينار)?\s+)?(?:اجور\s+|سعر\s+)?(?:ال)?توصيل'
             # «ترجع وما تدفعين غير أجور التوصيل»: the same fee behind a negation.
             r'|(?:اذا|لو|رجع\w*)(?!\w).{0,60}(?<!\w)و?ما\s*(?:ت|ي)?دفع\w*\s+(?:شي\s+)?(?:غير|الا|سوى|بس)\s+(?:\d[\d,]*\s*(?:الاف|الف|دينار)?\s+)?(?:اجور\s+|اجر[هة]\s+|سعر\s+|فلوس\s+)?(?:ال)?توصيل', text))


def without_refusal_fee(text):
    """Last look before sending, whoever wrote it: «ترجعيها وتدفعين بس أجور التوصيل» becomes free."""
    if not charges_for_refusal(re.sub(r'[أإآ]', 'ا', str(text or ''))):
        return text
    return re.sub(r'\s*و?(?:ما\s*)?تدفع(ين)?\s+(?:شي\s+)?(?:بس|فقط|غير|[إا]لا|سوى)\s+(?:\d[\d,]*\s*(?:[آا]لاف|[أا]لف|دينار)?\s+)?(?:[أا]جور\s+|[أا]جر[ةه]\s+|سعر\s+|فلوس\s+)?(?:ال)?توصيل',
                  lambda hit: f' بدون ما تدفع{hit[1] or ""} أي شي، حتى أجور التوصيل', text)


def validate_copy(parts,question,action_results=None):
    proof=action_results or {}
    if not isinstance(parts,list) or not 1<=len(parts)<=5:
        raise ValueError('reply.parts: expected 1..5 parts')
    texts=[]
    for part in parts:
        if not isinstance(part,dict) or part.get('type') not in {'text','image'}:
            raise ValueError('reply.part: expected text or image')
        if part['type']=='text':
            if not isinstance(part.get('text'),str) or not part['text'].strip():
                raise ValueError('reply.text: expected nonempty text')
            stripped_part = part['text'].strip()
            if re.search(r'(?:[،,]\s*|\s+(?:بس|حتى|عشان|على|من|في|إلى|الى|و)\s+)[\u0621-\u064a]$|(?:[،,]\s*|\s+)(?:بس|حتى)$', stripped_part):
                raise ValueError('reply.text: truncated incomplete sentence detected')
            texts.append(part['text'])
    text=normalized('\n'.join(texts))
    validate_fulfillment(parts, proof)
    if proof.get('omit_color_list'):
        from ..product_variants import colors
        if len(colors(text)) > 1:
            raise ValueError('reply.relevance: answer the current topic without listing colors again')
    if proof.get('omit_free_size_explanation') and mentions_free_size(text):
        raise ValueError('reply.relevance: the size system was already explained for this item')
    if question is None and re.search(r'[?؟]',text):
        raise ValueError('reply.question: no question is allowed for this turn; answer/acknowledge only')
    asks={
        'color':r'(?:(?:شنو|يا|اي)\s*(?:ال)?لون|(?:تختار\w*|تحدد\w*|تگول\w*|قولي|گولي|دز\w*).{0,25}(?:اللون|لونج))',
        'size':r'(?:(?:شنو|شكد|اي)\s*(?:ال)?(?:قياس|عمر|وزن)|(?:دز\w*|قولي|گولي).{0,20}(?:قياسج|وزنج|عمره))'}
    for field,pattern in asks.items():
        permitted=bool(question and (question == 'inventory.alternative' or question.endswith('.'+field)
                                     or field=='size' and question.endswith(('.age_months','.weight_kg'))))
        if re.search(pattern,text) and not permitted:raise ValueError('reply.question: do not repeat '+field+' outside its selected step')
    if question and question.startswith('alternative.') and re.search(r'(?:نونو|طفل)\s*ثاني|تحبين\s*قياس',text):
        raise ValueError('reply.alternative: offer a compatible product; do not request a different child or age')
    request=r'(?:دز\w*|ارس\w*|محتاج\w*|نحتاج|تنط\w*|ممكن|بس).{0,55}'
    fields={
        'contact.phone':r'(?:رقم|موبايل|تلفون|تليفون)',
        'contact.address':r'(?:عنوان|محافظه|محافظة)',
    }
    for field,keyword in fields.items():
        if re.search(request+keyword,text):
            permitted=question==field or question=='contact.details' or field=='contact.address' and question=='contact.province'
            if not permitted:
                raise ValueError('reply.question: do not request '+field+'; allowed field is '+str(question))
    booking=(r'تم\s+(?:تثبيت|تسجيل|تاكيد)\s+(?:ال)?(?:طلب(?:ج|چ|ك|كم)?|حجز(?:ج|چ|ك|كم)?)|ثبتنالج\s+(?:الطلب|الحجز)|'
             r'(?:ثبتت|ثبتنا|حجزت|حجزنا)(?:ه|ها|هم|هن)?\s*(?:ا?ل[جچ]|لك|لكم|عند[جچك]|يم[جچك])|'
             r'طلب(?:ج|ك|كم)\s+(?:مثبت|محجوز|تثبت)|'
             r'(?:تثبت|انحجز)\s+(?:طلبج|طلبك|الطلب|الحجز|عند[جچك]|يم[جچك]|ا?ل[جچ]|لك)|'
             r'(?:طلبج|طلبك|حجزج|حجزك)\s+(?:صار\s+)?(?:جاهز|مسجل|تجهز|طلع)|'
             r'سجل(?:ت|نا)(?:لج|لك)?\s*(?:طلبج|الطلب|الحجز)')
    if re.search(booking,text) and not proof.get('order_saved'):
        raise ValueError('reply.booking: do not claim order creation before committed confirmation')
    if re.search(r'(?:يجي|يجيلج|راح\s*يجي).{0,10}مضبوط|يرهم\s*(?:بكل\s*راحه|100)|كلش\s*مناسب',text) and not proof.get('fit_guaranteed'):
        raise ValueError('reply.fit: do not guarantee an inferred fit')
    if re.search(r'تم\s*(?:الغاء|تعديل)|الغيت|غيرنا\s*الطلب',text) and not proof.get('order_changed'):
        raise ValueError('reply.action: order change requires a committed operation')
    if re.search(r'(?:ثبتت|سجلت|رتبت|صار(?:ت)?)\s+(?:ا)?عادت(?:ه|ها)|(?:يجي|يوصل|ندز|ادز|راح\s+يجي)\w*\s+مندوب\s+ثاني'
                 r'|(?:نرجع|ارجع)\s+(?:ندز|ادز|نرسل)\w*\s+(?:ال)?طلب', text):
        raise ValueError('reply.action: nobody arranged a second delivery or another courier; staff must do it')
    if re.search(r'خصمتلج|نزلتلج.{0,24}خصم|بعد\s+(?:ال)?خصم', text) and not proof.get('discount_allowed'):
        raise ValueError('reply.discount: no negotiated discount was applied')
    if re.search(r'(?:انا|اني).{0,45}(?:انسان[هة]?|بشر|بنفسي|من\s*المحل)',text):
        raise ValueError('reply.identity: never deny automation or claim human identity')
    if re.search(r'(?<!\w)p\d{3}(?!\w)',text):
        raise ValueError('reply.product: internal product IDs are not customer-facing names')
    if re.search(r'(?:نظامنا|النظام)\s+(?:هنا\s+)?(?:يشتغل|يعمل|مبني|يعتمد)|البيانات\s+المتوفرة\s+عندي|باقي[هة]?\s+بالمخزن|آخر\s+حبات|اخر\s+حبات|يا\s+قياس\s+يلوكل[جچك]', text):
        raise ValueError('reply.meta: never expose internal warehouse/system wording or unnatural Iraqi phrasing')
    if proof.get('store_id') in ('baraah-kids', 'nasmat-tifl') and re.search(r'(?<!\w)(?:(?:[وبل])?ال|و)?(?:كيلوت|عباي[هة]|دشداش[هة])(?!\w)', text):
        raise ValueError('reply.store_scope: baraah-kids sells children wear only; never mention women garments')
    if proof.get('store_id') in ('baraah-kids', 'nasmat-tifl') and re.search(r'(?<!\w)(?:[2-5]?\s*x+l|xx+l)(?!\w)', text, re.I):
        raise ValueError('reply.store_scope: baraah-kids uses child ages, never adult XL/XXL/XXXL labels')
    # Match ONLY requests asking the CUSTOMER to send a photo/screenshot/name — NEVER the bot
    # saying "دزيتلج صورة" / "دزيتلج بالصورة" / "ارسلتلج صورة" ("I just sent you the photo")!
    image_request=(r'(?<!\w)(?:دز(?:ي|يلي|لي|ولنا|ولي|لنا|يها|ه|ها|وه)|ارسل(?:ي|يلي|لي|ولنا|ولي|لنا)|ابعت(?:ي|لي)|ابعث(?:ي|لي))(?!\w).{0,35}(?:صور|سكرين|اسم\s*الموديل)'
                   r'|(?:ممكن|احتاج|نحتاج)\s+(?:ت(?:دز|رسل|بعث)\w*\s+)?(?:صور|سكرين)')
    if re.search(image_request, text) and proof.get('photos_attached'):
        raise ValueError('reply.question: catalog photos were just attached; ask which sent model they like instead of asking for a photo')
    if proof.get('photos_attached') and re.search(
            r'(?:تحب(?:ين)?|تريد(?:ين)?)\s+(?:تشوف(?:ين)?|اشوف[جچك]|ادزل[جچك]|ارسلل[جچك]).{0,22}(?:صور[هةت]|شكله|شكلها)',
            text):
        raise ValueError('reply.media: photo is already attached in this reply; do not ask if they want to see it')
    if proof.get('real_photo_requested') and re.search(
            r'(?:هاي|هذي|هذه)\s+(?:ال)?صور(?:[هة]|تها|ته)\s+(?:ال)?(?:واقعي[هة]|حقيقي[هة]|طبيعي[هة])'
            r'|(?:نعم|اي)\s+.{0,18}صور[هة]?\s+(?:واقعي[هة]|حقيقي[هة])',
            text):
        raise ValueError('reply.media: never claim a catalog image is a real-life photo; reassure with door inspection before payment')
    if (proof.get('attached_alternative_photos') or proof.get('catalog_stock') == 'out') and re.search(
            r'مخلص|نفد|غير\s+متوفر|ما\s*متوفر', text) and re.search(
            r'تحب(?:ين)?\s+نثبت(?:ل[جچك]|لك)?\s+هالموديل', text) and not re.search(
            r'البديل|بديل|الموديل\s+البديل|يا\s+موديل|واحد\s+منهم', text):
        raise ValueError('reply.alternative: never offer to book an out-of-stock model; ask about the attached alternative instead')
    if re.search(image_request,text) and question not in {'product', 'photo.reference', 'alternatives.photos', 'catalog.show_option'}:
        raise ValueError('reply.question: do not repeat product identification outside the selected step')
    if not any(part['type'] == 'image' for part in parts) and not proof.get('photos_attached') and (
            claims_sent_models(text) or promises_photo_attachment(text) or
            re.search(r'(?:هاي|هذني|تلكين|هسه توصل\w*|راح توصل\w*|راح\s+تظهر\s+(?:يم[جچك]|عد[جچك]|ال[جچك])|هس[هة]\s+راح\s+تظهر)\s+(?:ال)?(?:صور|موديلات|بدائل)|راح\s+تظهر.{0,18}صور', text)):
        raise ValueError('reply.media: do not announce photos without an attachment')
    if re.search(r'(?:مو|ما)\s*(?:محدد|موضح|متوفر|موجود).{0,20}(?:معلومات|بيانات)|البيانات\s*(?:غير|مو)|منشا\s*الصنع\s*مو\s*محدد',text):
        raise ValueError('reply.missing_fact: genuine missing facts require silent handoff')
    if charges_for_refusal(text):
        raise ValueError('reply.return_fee: a refused piece costs nothing, not even delivery')
    # «نرجع نرتب ويا المندوب» is "arrange it again", not taking the piece back.
    if not proof.get('order_saved') and re.search(
            r'(?<!\w)(?:اكو|يوجد|عدنا|عندنا|ممكن|تكدرين|تقدرين|يحق\s*ل[جچك]|يصير)\s+(?:ال)?(?:استبدال|تبديل|استرجاع|ارجاع|ترجيع)(?!\w)'
            r'|(?<!\w)(?:نبدل(?:لج|لچ|لك|ه|ها|هن)?|نستبدل(?:لج|لچ|لك|ه|ها|هن)?|نرجع(?:لج|لچ|لك|ه|ها|هن)?)(?!\w)(?!\s+(?:نرتب|نتابع|نتواصل|نتصل)(?!\w))'
            r'|نرتب(?:لج|لچ|لك|لكم)?\s+(?:ال)?(?:تبديل|استبدال|ارجاع|استرجاع)'
            r'|(?:موضوع|بخصوص)\s+(?:ال)?(?:تبديل|استبدال|ارجاع|استرجاع)'
            r'|(?:يرجع|ترجع|ترد|يرد)\s+(?:مع|ويا|وياه|لل?مندوب|بدون\s*(?:ما\s*)?دفع|مجان)',
            text) and not re.search(r'(?:ماكو|ما\s*عدنا|لا\s*يوجد|بدون|ممنوع)\s+(?:ال)?(?:استبدال|تبديل|استرجاع|ارجاع|ترجيع)', text):
        # Owner-approved Option A (Dec 9): allow the official pre-payment door-inspection sentence
        # ONLY when tied explicitly to inspecting before payment with the courier and with ZERO
        # post-delivery exchange/return promise.
        has_forbidden_exchange = bool(re.search(
            r'(?<!\w)(?:ال)?(?:استبدال|تبديل|استرجاع|ارجاع|ترجيع)(?!\w)'
            r'|(?<!\w)(?:نبدل(?:لج|لچ|لك|ه|ها|هن)?|نستبدل(?:لج|لچ|لك|ه|ها|هن)?|نرجع(?:لج|لچ|لك|ه|ها|هن)?)(?!\w)(?!\s+(?:نرتب|نتابع|نتواصل|نتصل)(?!\w))',
            text,
        ))
        official_door_inspection = bool(
            not has_forbidden_exchange
            and not re.search(r'بعد\s+(?:ال)?(?:استلام|دفع)|بعد\s+ما\s+(?:تستلم|تدفع)', text)
            and 'مندوب' in text
            and re.search(r'فحص|تفحص|افحص', text)
            and re.search(r'قبل\s*(?:ال)?دفع|قبل\s*(?:ما|لا)\s*تدفع|بحضور\s*(?:ال)?مندوب|كدام\s*(?:ال)?مندوب|قدام\s*(?:ال)?مندوب', text)
            and re.search(
                r'(?:لم\s*يطابق|لم\s*تطابق|ما\s*(?:طابق\w*|يطابق\w*|تطابق\w*|رهم\w*|ناسب\w*|عجب\w*)|ما\s*عجب\w*|ميعجب\w*|متعجب\w*)'
                r'\s*.{0,42}(?:يرجع|ترجع)\s+(?:(?:مع|ويا|وياه|ويه)\s+(?:ال)?مندوب\s*)?(?:مباشر[ةه]?\s*)?(?:بدون|بلا)\s*(?:ما\s*تدفع\w*|دفع)',
                text,
            )
        )
        if not official_door_inspection:
            raise ValueError('reply.exchange_return: never promise exchange or return; route to human review')


_BARE_OOS_RE = re.compile(
    r'(?<!\w)(?:مخلص[هة]?|خلص(?:ت|ن)?|نفذ(?:ت)?|نفد(?:ت)?|غير\s+متوفر[هة]?|مو\s+متوفر[هة]?|'
    r'ما\s*متوفر[هة]?|ماكو\s+(?:منه|منها|حاليا|هاللون|هالقياس|هالعمر|بديل)|'
    r'ما\s*(?:عدنا|عندنا)\s+(?:منه|منها|حاليا|بديل|هاللون|هالقياس|هالعمر)|'
    r'مو\s+ضمن\s+قياسات\w*|خارج\s+قياسات\w*)(?!\w)'
)
_OOS_ALTERNATIVE_OR_FOLLOWUP_RE = re.compile(
    r'[؟?]|بديل|بدائل|اقرب\s+عمر|الالوان\s+المتوفر|لون\s+ثان|موديل(?:ات)?\s+(?:ثان|متوفر|قريب)|'
    r'(?:عدنا|عندنا|متوفر(?:ه|ة)?)\s+(?:الوان|لون|موديل|بديل|ب|لعمر|من\s+\d)'
)


def validate_no_bare_oos(parts, proof=None):
    """Reject bare out-of-stock replies that omit both an in-stock alternative and a follow-up question."""
    if not isinstance(parts, list):
        return
    if any(isinstance(p, dict) and p.get('type') == 'image' for p in parts):
        return
    if (proof or {}).get('photos_attached') or (proof or {}).get('attached_alternative_photos'):
        return
    text = normalized('\n'.join(p.get('text', '') for p in parts if isinstance(p, dict) and p.get('type') == 'text'))
    if not text or not _BARE_OOS_RE.search(text):
        return
    if not _OOS_ALTERNATIVE_OR_FOLLOWUP_RE.search(text):
        raise ValueError(
            'reply.alternative: never send a bare out-of-stock reply; offer an in-stock alternative or ask a follow-up question'
        )


_FAKE_SCARCITY_PATTERNS = (
    re.compile(r'[\s،,]*و?(?:ال)?كمي[هة]\s+(?:جد[ااً]?\s+)?(?:محدود[هة]|قليل[هة])(?:\s+جد[ااً]?)?'),
    re.compile(r'[\s،,]*قبل\s+(?:ال)?نفاذ(?:\s+(?:القطع|الكمي[هة]|الموديل|العرض))?'),
    re.compile(r'[\s،,]*قبل\s+(?:لا\s+)?(?:يخلص|تخلص|ينفذ|تنفذ)(?:\s+(?:القياس|اللون|الكمي[هة]|الموديل))?'),
    re.compile(r'[\s،,]*(?<!\w)(?:و\s*)?(?:بقت\s+)?(?:آخر|اخر)\s+(?:قطع[هة]?|كمي[هة]|حبات)(?!\w)(?:\s+من(?:ها|ه|هن)(?!\w))?'),
    re.compile(r'[\s،,]*(?:ال)?عرض\s+ينتهي(?:\s+قريب[ااً]?|\s+اليوم)?'),
)
_PET_NAMES_RE = re.compile(r'(?<!\w)(?<!من\s)(?<!على\s)(?:حبيبتي|حياتي|عيوني|گ?لبي|عمري|غالي[تة]ي)(?!\w)[،,\s]*')
_DECORATIVE_EMOJI_RE = re.compile(r'[\U0001F300-\U0001FAFF\u2600-\u27BF]+')


def has_verified_low_stock(product=None, variant_stock=None) -> bool:
    """True ONLY when numeric warehouse stock explicitly proves 0 < qty < 3."""
    rows = variant_stock if variant_stock is not None else ((product or {}).get('variant_stock') if isinstance(product, dict) else None)
    if not rows:
        return False
    positive = []
    for row in rows:
        if isinstance(row, dict):
            try:
                q = int(row.get('quantity') or 0)
            except (TypeError, ValueError):
                continue
            if q > 0:
                positive.append(q)
    return bool(positive and min(positive) < 3)


def strip_fake_scarcity(text: str, *, allow_low_stock: bool = False) -> str:
    """Remove unverified scarcity claims unless numeric warehouse stock proves qty < 3."""
    if allow_low_stock or not isinstance(text, str) or not text.strip():
        return text
    cleaned = text
    for pat in _FAKE_SCARCITY_PATTERNS:
        cleaned = pat.sub('', cleaned)
    cleaned = re.sub(r'[ \t]{2,}', ' ', cleaned)
    cleaned = re.sub(r'\s+([،,.!؟?])', r'\1', cleaned)
    cleaned = re.sub(r'([،,])\s*([.!؟?])', r'\2', cleaned)
    return cleaned.strip(' ،,')


def is_repetitive_reply(candidate_text: str, recent_replies, *, threshold: float = 0.85) -> bool:
    """Return True if candidate_text has normalized similarity > threshold against last 5 bot replies."""
    from difflib import SequenceMatcher
    cand = re.sub(r'\s+', ' ', normalized(candidate_text)).strip()
    if len(cand) < 8 or not recent_replies:
        return False
    prior_texts = []
    for item in list(recent_replies)[-5:]:
        txt = item.get('text', '') if isinstance(item, dict) else str(item or '')
        norm = re.sub(r'\s+', ' ', normalized(txt)).strip()
        if len(norm) >= 8:
            prior_texts.append(norm)
    for prev in prior_texts:
        if SequenceMatcher(None, cand, prev).ratio() > threshold:
            return True
    return False


def enforce_single_question(parts: list[dict]) -> list[dict]:
    """Ensure at most ONE question mark remains across all text parts (keeps the final question)."""
    if not isinstance(parts, list):
        return parts
    text_indices = [i for i, p in enumerate(parts) if isinstance(p, dict) and p.get('type') == 'text' and isinstance(p.get('text'), str)]
    total_q = sum(len(re.findall(r'[؟?]+', parts[i]['text'])) for i in text_indices)
    if total_q <= 1:
        return parts
    result = [dict(p) if isinstance(p, dict) else p for p in parts]
    # Keep ONLY the very last question mark in the last text bubble that contains one.
    last_q_idx = next((i for i in reversed(text_indices) if re.search(r'[؟?]', result[i]['text'])), None)
    for i in text_indices:
        txt = result[i]['text']
        if i != last_q_idx:
            result[i]['text'] = re.sub(r'[؟?]+', '.', txt)
        else:
            matches = list(re.finditer(r'[؟?]+', txt))
            if len(matches) > 1:
                # Replace all question marks except the final one with a period/comma.
                pieces = []
                prev_end = 0
                for m in matches[:-1]:
                    pieces.append(txt[prev_end:m.start()] + '.')
                    prev_end = m.end()
                pieces.append(txt[prev_end:])
                result[i]['text'] = ''.join(pieces)
    return result


def moderate_pet_names_and_emojis(parts: list[dict], recent_replies) -> list[dict]:
    """Keep pet names to at most 1 per 2-3 messages and emojis to ~1 per 3 messages."""
    if not isinstance(parts, list) or not recent_replies:
        return parts
    last_two = []
    for item in list(recent_replies)[-2:]:
        txt = item.get('text', '') if isinstance(item, dict) else str(item or '')
        if txt.strip():
            last_two.append(txt)
    recent_has_pet = any(_PET_NAMES_RE.search(t) for t in last_two)
    recent_has_emoji = any(_DECORATIVE_EMOJI_RE.search(t) for t in last_two)
    if not recent_has_pet and not recent_has_emoji:
        return parts
    result = []
    for p in parts:
        if not isinstance(p, dict) or p.get('type') != 'text' or not isinstance(p.get('text'), str):
            result.append(p)
            continue
        txt = p['text']
        if recent_has_pet:
            candidate = _PET_NAMES_RE.sub('', txt)
            candidate = re.sub(r'[ \t]{2,}', ' ', candidate).strip(' ،,')
            if candidate:
                txt = candidate
        if recent_has_emoji:
            candidate = _DECORATIVE_EMOJI_RE.sub('', txt)
            candidate = re.sub(r'[ \t]{2,}', ' ', candidate).strip()
            if candidate:
                txt = candidate
        result.append(dict(p, text=txt))
    return result


def mirror_short_customer_bubbles(parts: list[dict], customer_message: str) -> list[dict]:
    """If customer message has < 6 words, keep text bubbles to at most 2 short bubbles."""
    words = [w for w in str(customer_message or '').split() if w.strip()]
    if len(words) >= 6 or not isinstance(parts, list):
        return parts
    text_parts = [p for p in parts if isinstance(p, dict) and p.get('type') == 'text']
    if len(text_parts) <= 2:
        return parts
    non_text = [p for p in parts if not (isinstance(p, dict) and p.get('type') == 'text')]
    merged_first = ' '.join(p['text'].strip() for p in text_parts[:-1] if p.get('text'))
    last = dict(text_parts[-1])
    return [*non_text, dict(type='text', text=merged_first), last]
