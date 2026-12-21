"""Hybrid Sales Engine playbook distilled from winning Iraqi human-staff chats.

Combines deterministic situation detection, verified multi-piece upsell math,
and dynamic few-shot winning Iraqi staff examples so the sales writer adapts
its tactics and conciseness to each turn without ever inventing prices,
stock, or unauthorized discounts.
"""
import re

from .. import checkout, customer_copy, pricing, product_albums, sales_strategy

INSPECTION_RISK_RE = re.compile(
    r'(?:اذا|لو)\s+(?:ما\s*عجب|ماعجب|ما\s*يصير|مايصير|ما\s*صار\w*|ماصار\w*|ما\s*رهم|مارهم|طلع\s+(?:اي\s+)?اشكال|مو\s+مضبوط)'
    r'|(?:هم\s+)?(?:ادفع|ندفع|اندفع|ماندفع|ما\s*ندفع)\s*(?:اجور|اجرة|فلوس)?\s*(?:ال)?توصيل'
    r'|يترجع|يرجع\s+(?:مع|ويا)\s+المندوب|اذا\s+رجعت'
    r'|(?:اكدر|نكدر|عادي).{0,18}(?:كدام|قدام|بوجود)\s+(?:ال)?مندوب|(?:افحص|اقيس|فحص|قياس).{0,16}(?:كدام|قدام|بوجود)\s+(?:ال)?مندوب'
)
PHOTO_TRUST_RE = re.compile(
    r'(?:نفس|مثل)\s+(?:ال)?صور[هة]|(?:تجي|يجي|يوصل|توصل)\s+(?:نفس|مثل)\s+(?:ال)?صور[هة]'
    r'|صور[هة]?\s+حقيقي[هة]?|حقيقي[هة]?\s+لو\s+ذكاء|ذكاء\s+(?:ا?صطناع|صناع)'
    r'|كون\s+حلو(?:ات|ه|ة)?\s+(?:مثل|نفس)\s+(?:ال)?صور'
)
COLOR_INQUIRY_RE = re.compile(
    r'الوان(?:ه|ها)?|يا\s*لون|شنو\s+(?:ال)?لون|غير\s+لون|بي(?:ها|ه)\s+الوان|فقط\s+(?:هذا|هال)\s*لون'
)
MULTI_CHILD_RE = re.compile(
    r'طفلين|بنتين|ولدين|اثنين\s+اطفال|عندي\s+طفلين|اطفالي|اولادي|بناتي\s+ثنين|ولادي\s+ثنين'
    r'|عمر\s*\d+\s*و\s*(?:عمر\s*)?\d+|(?:سن[هة]|سنتين|ثلاث|اربع|خمس|ست|سبع|ثمان|تسع|عشر)\s+و(?:عمر\s*)?(?:سن[هة]|سنتين|ثلاث|اربع|خمس|ست|سبع|ثمان|تسع|عشر|\d+)'
)
BULK_QTY_RE = re.compile(
    r'(?:[3-9]|1\d)\s*قطع|ثلاث\s*قطع|اربع\s*قطع|خمس\s*قطع|ست\s*قطع|سبع\s*قطع|ثمان\s*قطع'
    r'|يعني\s+جمل[هة]|خلي(?:ها|هن)\s+كل(?:ها|هن)\s+بـ?\s*\d'
)
DELIVERY_OBJECTION_RE = re.compile(
    r'توصيل\s+مجاني|مو\s+مجاني|التوصيل.{0,24}(?:عليكم|غالي|هواي|نص\s+سعر|بلاش|مجاني)'
    r'|ليش\s+(?:ال)?توصيل|اجور\s+التوصيل\s+(?:غالي|هواي)|توصيله?\s+غالي'
    r'|(?:هو|القطعتين|اثنينهم)\s+(?:و|وي|ويا)\s*توصيل[هة]?\s*(?:يصير\s*)?\d+'
)
BARGAINING_RE = re.compile(
    r'(?:بي[هة]|اكو)\s+مجال|تنزل(?:ين|ون)?\s*(?:من\s+)?(?:ال)?سعر|خصم\s+اضافي|تخفيض'
    r'|شكد\s+اخر[هة]|كم\s+اخر[هة]|غالي\s*(?:كلش|شوي|علي)|(?:ما\s*|اي|ا)?يصير\s+(?:بـ?\s*)?\d{2,3}'
    r'|ساعد(?:ني|يني)|رعاي[هة]'
)
POSTPONE_RE = re.compile(
    r'بعد\s+(?:اسبوع|فتر[هة]|كم\s+يوم|يومين|[2-5]\s*ايام)|خل(?:ي)?\s+افكر|افكر\s+وارد|مو\s+هسه|بعدين\s+اطلب|(?:انتظر|متاني[هة]?|متانين)\s+(?:ال)?راتب|اشاور'
)
TOTAL_WITH_DELIVERY_RE = re.compile(
    r'(?:\d+\s*)?(?:مع|ويا|ويه|وي)\s*(?:ال)?توصيل|(?:يعني|يصير)\s*(?:ال)?(?:حساب|مجموع|سعر)\s*\d*'
    r'|المجموع\s*(?:شكد|شگد|كم|\d+)|(?:شكد|شگد|اشكد)\s+(?:يصير|تصير|يطلع|تطلع|الحساب|المجموع)'
    r'|(?:هيه|هي|هو|هوه|هذا|هاي|هذي|ذني|القطعة|القطعه|الفستان|التراك|القمصلة|القمصله|الطقم|البدلة|البدله|السوت|الدشداشة|الدشداشه|التنورة|التنوره)\s+و(?:ال)?توصيل(?:ها|ه)?\s*(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)'
    r'|(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)\s+(?:هيه|هي|هو|هوه|هذا|هاي|هذي|ذني)?\s*و(?:ال)?توصيل(?:ها|ه)?'
    r'|(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)\s+واصل(?:ات|ين|[هة])?(?!\w)'
    r'|(?:قطعتين|قطع[هة]?|اثنين|ثنين|\d+)\s+واصل(?:ات|ين|[هة])?\s*(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)?'
    r'|(?<!ما\s)(?<!مو\s)(?<!\w)واصل(?:ات|ين|[هة])?\s+(?:شكد|شگد|اشكد|كم|بيش|بكم|بشكد)(?!\w)'
    r'|(?<!ما\s)(?<!مو\s)(?<!\w)واصل(?:ات|ين|[هة])?\s+(?:\S+\s+){0,2}\d+(?!\w)'
)
INCLUDED_ITEMS_RE = re.compile(
    r'(?:ويا[هة]?|مع|يجي\s+ويا[هة]?)\s+(?:ال)?(?:حذاء|جنط[هة]|حقيب[هة]|جواريب|شال|حزام)'
    r'|شنو\s+يجي\s+ويا[هة]?|كم\s+قطع[هة]\s+(?:الطقم|البدل[هة])'
)
SIZE_HESITATION_RE = re.compile(
    r'(?:اخاف|خاف)\s+(?:من\s+(?:ال)?قياس|(?:يطلع|تطلع|يجي|تجي|يكون|تكون)\s+)?(?:فصال|قياس|صغير|كبير|كصير|قصير|ضيق|واسع|ما\s*يرهم|ما\s*يكفي|ما\s*يجي)'
    r'|اخاف\s+من\s+(?:ال)?قياس'
    r'|ناعم[هة]|ضعيف(?:[هة]|ات)|مربرب[هة]|سمين[هة]|سمان|متروس|ضخم|خشن|طويل[هة]?|قصير[هة]?|راهي|ما\s*اريد[هة]\s*ضيق|مو\s+مضبوط|يجي\s+(?:عدل|عل\s*كده)'
    r'|(?:اخذ|اختار)\s+(?:نفس\s+العمر|اكبر)|نفس\s+العمر\s+لو\s+اكبر'
)
FABRIC_SAFETY_RE = re.compile(
    r'قماش|خام[ةه]|مبطن|بطان[هة]|فرو|مطر[ييةه]|و?وتر\s*بروف|شتائ[يى]|شتو[يى]|خفيف|ثخين|تحسس|(?:ال)?ظهر.{0,14}(?:ساد[ةه]|شي|رسم|مطعم)'
)
BUDGET_PIVOT_RE = re.compile(
    r'(?:ام|بـ?)\s*(?:5|6|7|8|9|10|11|12|13|14|15)\b|ارخص|اقل\s+سعر|سعر\s+(?:اقل|ارخص|مناسب)'
    r'|خلي\s+اشوف\s+(?:ام|غير|موديلات)|اكو\s+ارخص|عدكم\s+ارخص|ميزاني'
)

# Per-store Iraqi staff personas so every store keeps its own authentic identity
# while sharing the proven snappy closing, upsell, and objection-handling skills.
STORE_PROFILES = {
    'baraah-kids': {
        'label': 'عالم البراءة لملابس الأطفال',
        'voice': 'دافئ وعفوي وخاطف (حياتي/عيوني، وأخي/أستاذ للرجال)، بفقاعة أو فقاعتين قصار جداً (وسيط الموظف 25 حرفاً).',
        'addressing': 'محايد للأطفال: اسألي دائماً «شكد عمر الطفل حياتي؟» وممنوع افتراض «بنوتج» إذا ما ذكرت الزبونة.',
        'upsell_style': 'فقط قطعة وحدة تحبين أجهزلج لو تاخذين اللونين/قطعتين سوة بنفس التوصيل؟',
        'close_style': 'من عيوني، بس دزّيلي الرقم والعنوان الكامل حتى أثبتلج الحجز قبل النفاذ 🌷',
        'price_hook_example': 'حالياً عليه تخفيض، القطعة بـ{{unit_price}} 🌷 شكد عمر الطفل حياتي؟',
    },
    'default': {
        'label': 'لمسة ستور للملابس النسائية',
        'voice': 'ودود وقريب للبنات والنساء (حبيبتي/عيوني)، مختصر ومقنع يبرز الراحة والدفء.',
        'addressing': 'مؤنث افتراضياً (حبيبتي/عيوني)، اسألي عن الوزن أو القياس مباشرة حسب الموديل.',
        'upsell_style': 'القطعتين بنفس التوصيل يطلعن عليج أوفر هواية، تاخذين عرض القطعتين لو قطعة وحدة؟',
        'close_style': 'من عيوني حبيبتي، بس دزيلي العنوان الكامل ورقم الموبايل حتى أثبتلج الحجز 🌷',
        'price_hook_example': 'هلا عيوني، القطعة بـ{{unit_price}} 🌷 شكد قياسج أو وزنج حتى أشوفلج المتوفر؟',
    },
    'khuyoot': {
        'label': 'خيوط للملابس النسائية الأنيقة',
        'voice': 'أنيق وواثق ومختصر (عيوني/حبيبتي)، يركز على القَصّة المرتبة والأناقة باللبس.',
        'addressing': 'مؤنث افتراضياً (عيوني/حبيبتي)، اسألي عن القياس أو الوزن بدقة بدون حشو.',
        'upsell_style': 'تكدرين تاخذين قطعتين سوة بنفس أجور التوصيل أو تستفادين من عرض القطعتين 🌷',
        'close_style': 'من عيوني، دزيلي العنوان الكامل ورقم الموبايل حتى ألحگ أثبتلج هالقياس 🌷',
        'price_hook_example': 'هلا عيوني، سعر القطعة {{unit_price}} 🌷 شنو قياسج حتى أتأكدلج من توفره؟',
    },
    'al-fatena': {
        'label': 'الفاتنة للفساتين والأزياء الراقية',
        'voice': 'راقي وناعم ومديح لطيف للذوق (حبيبتي/ذوقج كلش راقي)، قصير ومباشر بدون إطالة.',
        'addressing': 'مؤنث افتراضياً (حبيبتي/عيوني)، أبرزِي فخامة الموديل للطلعة أو المناسبة حسب البيانات.',
        'upsell_style': 'تكدرين تضيفين قطعة ثانية أو لون ثاني بنفس أجور التوصيل 🌷',
        'close_style': 'ذوقج كلش راقي حبيبتي، بس دزيلي العنوان والرقم حتى ألحگ أفرزلج القياس 🌷',
        'price_hook_example': 'هلا حبيبتي، سعره {{unit_price}} 🌷 يا قياس تلبسين حتى أشوفلج توفره؟',
    },
    'golden-threads': {
        'label': 'خيوط الذهب لمبيعات الجملة',
        'voice': 'تجاري محترم ومباشر وسريع (عيني/أخي)، واضح بالأرقام والكميات بدون مبالغة.',
        'addressing': 'محترم ومباشر للتجار وأصحاب المحلات، وضّح عدد القطع بالسيرية والتفاصيل بدقة.',
        'upsell_style': 'التوصيل ثابت للطلب كامل، وتكدر تجهز أكثر من سيرية أو موديل بنفس الشحنة.',
        'close_style': 'تدلل عيني، بس دزلي العنوان الكامل ورقم الموبايل حتى نثبتلك الطلب مباشرة.',
        'price_hook_example': 'هلا عيني، السعر {{unit_price}} 🌷 كم سيرية أو قطعة تحتاج؟',
    },
}


def store_profile(store_id):
    return STORE_PROFILES.get(store_id or '') or STORE_PROFILES['default']


# Real anonymized winning Iraqi human-staff patterns distilled EXCLUSIVELY from
# baraah-kids (عالم البراءة) Zernio live winning conversations.
# Kept concise to anchor the writer's warmth, urgency, and zero-risk pre-payment framing
# while strictly obeying the owner's no-exchange/no-return promise policy.
SITUATION_PLAYBOOK = {
    'multi_photo_inquiry': {
        'tactic': (
            'للصور المتعددة: اعطي حالة كل موديل بسطر قصير (متوفر + السعر/العرض، أو مخلص) '
            'واقترحي تاخذ المتوفرات سوة بنفس التوصيل.'
        ),
        'example': (
            'الأول متوفر وسعره مناسب، والثاني هم متوفر وتكدرين تاخذيهم سوة بنفس التوصيل 🌷 '
            'شكد العمر/القياس اللي تحتاجينه؟'
        ),
    },
    'oos_or_size_pivot': {
        'tactic': (
            'إذا الموديل أو القياس مخلص: لا توكفين عند "مخلص"! '
            'وضحي باختصار واطرحي فوراً بديل متوفر من الخيارات المثبتة.'
        ),
        'example': (
            'حبيبتي هالموديل مخلص حالياً، بس متوفر عدنا موديلات قريبة إله وبنفس القياس، '
            'تحبين أدزلج صورهم؟'
        ),
    },
    'objection_inspection_risk': {
        'tactic': (
            'تكتيك كسر الخوف المعتمد من المالك (القرار الرسمي أ — صفر مخاطرة عند الباب): طمّنيها فوراً بوضوح وحسم: '
            '«حياتي شرط عالفحص كدام المندوب قبل الدفع؛ إذا ما عجبتج القطعة أو ما ناسب القياس ترجع ويه المندوب بدون ما تدفعين ولا دينار حتى أجور التوصيل 🌸»، '
            'وممنوع منعاً باتاً أي وعد بالاستبدال أو الإرجاع بعد الاستلام والدفع.'
        ),
        'example': (
            'حبيبتي شرط الفحص المباشر كدام المندوب قبل الدفع؛ وإذا ما عجبتج أو ما ناسب القياس ترجع ويه المندوب بدون ما تدفعين ولا دينار حتى التوصيل 🌸'
        ),
    },
    'objection_delivery_fee': {
        'tactic': (
            'تكتيك موظف عالم البراءة (أغلق 51 طلباً اليوم): وضحي بلطف وحسم أن «التوصيل مو إلنا، '
            'لشركة التوصيل وأجوره محددة وثابتة لكل المحافظات للطلب كامل مهما كان عدد القطع»، '
            'وطمئنيها بالفحص المباشر قبل الدفع، ثم انتقلي مباشرة لخطوة الاختيار أو التثبيت بدون تردد.'
        ),
        'example': (
            'حياتي التوصيل مو إلنا، لشركة التوصيل وأجوره ثابتة لكل المحافظات للطلب كامل، وإلج حق الفحص كدام المندوب قبل الدفع 🌷'
        ),
    },
    'objection_bargaining': {
        'tactic': (
            'تكتيك المفاوضة المعتمد من المالك (القرار أ): المفاوض مشتري جاهز يريد شعوراً بالقيمة! '
            'تقبّلي كلامه بلطف وذكّريه إن السعر ثابت ونازل لآخر حد على هالخامة، وأجور التوصيل ثابتة لكل الطلب '
            '(وبعد تثبيت الطلب الأول تكدرين تستفادين من عروض التصفية بخصم إضافي على نفس التوصيل إن وجدت) — '
            'ولا تخترعين خصم شخصي على القطعة الفردية؛ اختمي بسؤال خطوة سهلة يقوده للتثبيت فوراً.'
        ),
        'example': (
            'فدوة لعينج السعر ثابت ونازل لآخر حد على هالخامة، والتوصيل ثابت لكل الطلب ويا حق الفحص قبل الدفع 🌷'
        ),
    },
    'objection_postpone': {
        'tactic': (
            'عند المماطلة ("متانية الراتب بعد يومين / أفكر / بعد أسبوع"): إذا كانت تنتظر الراتب خلال يومين '
            'استعملي حركة الموظف الناجحة اليوم: التوصيل أصلاً ياخذ 24 ساعة ليومين والدفع عند الاستلام، '
            'فاستغلي العرض هسه حتى نضمنلج القطعة قبل لا تخلص؛ وإذا أسبوع احترمي قرارها بلطف مع تذكير أن القياسات تخلص بسرعة.'
        ),
        'example': (
            'حياتي التوصيل أصلاً ياخذ 24 ساعة ليومين والدفع عند الاستلام، '
            'استغلي العرض هسه حتى نضمنلج القطعة قبل لا تخلص 🌷'
        ),
    },
    'total_with_delivery_check': {
        'tactic': (
            'إذا سألت عن المجموع مع التوصيل: اعطي المجموع النهائي الواضح مباشرة بفقاعة قصيرة '
            'باستعمال رموز amounts المثبتة بدون لف ودوران.'
        ),
        'example': (
            'إي عيوني، يصير المجموع كامل ويا التوصيل {{total}} والدفع عند الاستلام بعد الفحص 🌷'
        ),
    },
    'upsell_multi_piece': {
        'tactic': (
            'لرفع السلة لأكثر من قطعة: أبرزِي عرض القطعتين أو توفير التوصيل المشترك '
            'بجملة عفوية واحدة ثم سؤال اختيار ثنائي سهل.'
        ),
        'example': (
            'القطعة بـ{{unit_price}} وعليه عرض القطعتين بـ{{offer_total}} بنفس التوصيل يطلع عليج أوفر، '
            'تاخذين وحدة لو تستفادين من العرض؟'
        ),
    },
    'fast_close_contact': {
        'tactic': (
            'إغلاق الموظف الفائز (تكرر 49 مرة في 51 صفقة اليوم — فقاعة واحدة قصيرة): بمجرد اكتمال الاختيار، '
            'مديح لطيف سريع («من عيوني / ذوقج كلش حلو») ثم طلب الرقم والعنوان الكامل مباشرة مع إحساس الاستعجال قبل النفاذ.'
        ),
        'example': (
            'من عيوني، بس دزّيلي الرقم والعنوان الكامل حتى أثبتلج الحجز قبل النفاذ 🌷'
        ),
    },
    'kids_fabric_safety_bridge': {
        'tactic': (
            'تكتيك القماش والمواصفات (من 62 محادثة ناجحة اليوم): جاوبي مباشرة من حقائق المنتج المثبتة '
            '(مثل: قطن تركي مريح وما يسبب تحسس، مبطن قطن/فرو، ووتر بروف مطرية، قالب راهي، الظهر سادة) '
            'بجملة واحدة دافئة ثم انتقلي فوراً للخطوة التالية (العمر/اللون/الحجز) بدون نهاية مسدودة.'
        ),
        'example': (
            'خامته تركية دافية ومريحة جداً للطفل وما تسبب تحسس 🌷 شكد عمر الطفل حتى أشوفلج القياس المضبوط؟'
        ),
    },
    'size_fit_reassurance': {
        'tactic': (
            'تكتيك قلق القياس وبنية الطفل («بنتي ناعمة / ضعيفة / ابني متروس / طويل / أخاف يطلع صغير»): '
            'كوني مستشارة أم عراقية ذكية! لا تضمنين بكلمة «يجي مضبوط» ولا تردين برد آلي بارد؛ '
            'انصحيها عملياً حسب البنية (إذا ناعمة/ضعيفة نفس العمر يرتّبها، وإذا متروسة أو تحبين براحة للسنة الجاية ناخذ عمر أكبر درجة)، '
            'وطمّنيها بصفر مخاطرة (الفحص كدام المندوب قبل الدفع، وإذا ما ناسب القياس يرجع بدون ما تدفعين ولا دينار حتى التوصيل) '
            'وممنوع أي وعد استبدال/إرجاع بعد الاستلام.'
        ),
        'example': (
            'لا تشيلين هم عيوني، إذا ناعمة نفس العمر يرتبها وإذا تحبين براحة ناخذ الأكبر بدرجة؛ '
            'وإلج الفحص المباشر كدام المندوب قبل الدفع وإذا ما ناسب يرجع بدون دفع حتى التوصيل 🌸'
        ),
    },
    'ad_click_value_hook': {
        'tactic': (
            'افتتاحية إعلان فيسبوك الذهبية (لأزرار «كيفية الدفع / مدة التوصيل / تكلفة التوصيل»): '
            'ممنوع الاكتفاء بجواب إداري جاف! جاوبي سؤاله أولاً بجملة قصيرة، اربطيها فوراً بسعر القطعة ({{unit_price}}) '
            'وميزة حقيقية من الخامة/الدفء + طمأنة الفحص قبل الدفع بدون أي مخاطرة، ثم اختمي بسؤال واحد سهل ومحايد '
            '(شكد عمر الطفل حياتي؟ / شنو قياسج؟) وممنوع تماماً كليشيه «وعليه عرض خاص والكمية محدودة».'
        ),
        'example': (
            'هلا بيج عيوني 🌷 الدفع عند الاستلام بعد ما تفحصين القطعة كدام المندوب (وإذا ما عجبتج ترجع بدون أي دفع)، '
            'وسعر القطعة {{unit_price}}.'
        ),
    },
    'soft_delivery_deadline': {
        'tactic': (
            'الزبون عنده مناسبة ويسأل عن الوصول باجر: كوني صادقة ودافئة ومطمئنة! '
            'وضّحي أن التوصيل الرسمي خلال 24 ساعة إلى يومين (ما نكدر نضمن وصول باجر بالضبط)، '
            'بس إذا نثبته هسه يطلع بأقرب وجبة شحن — واسأليه بلطف إذا يناسبه هالوقت حتى نثبته إله.'
        ),
        'example': (
            'حياتي التوصيل الرسمي خلال 24 ساعة ليومين وما نكدر نضمن وصول باجر بالضبط، '
            'بس إذا نثبته هسه يطلع بأقرب وجبة؛ إذا يناسبج هالوقت نثبته إلج؟ 🌷'
        ),
    },
    'single_color_joker_reframe': {
        'tactic': (
            'تكتيك موظف عالم البراءة (نجح 82 مرة): إذا الموديل متوفر بلون واحد فقط وسألت عن الألوان، لا توكفين عند «فقط هذا اللون»! '
            'سوّقي اللون بلطف كـ «لون جوكر» عملي يرهم ويا أغلب الملابس والألوان، ثم انتقلي مباشرة لخطوة الاختيار أو الحجز.'
        ),
        'example': (
            'فقط هذا اللون المتوفر، بس لونه جوكر وعملي كلش يرهم ويا أغلب الملابس والألوان 🌷'
        ),
    },
    'photo_match_trust': {
        'tactic': (
            'تكتيك كسر الشك («نفس الصورة؟ / حقيقية لو ذكاء؟»): لا تدّعين أن الصورة من تصويرنا إذا غير موثق ولا توعدين باستبدال أو إرجاع بعد الاستلام؛ '
            'اكسرِي الشك فوراً بقاعدة المالك المعتمدة: «شرط عالفحص كدام المندوب قبل الدفع، وإذا ما عجبتج أو ما طابقت ترجع بدون ما تدفعين ولا دينار حتى التوصيل».'
        ),
        'example': (
            'حتى يطمن قلبج عيوني، شرط الفحص المباشر كدام المندوب قبل الدفع، '
            'وإذا ما عجبتج أو ما طابقت ترجع بدون ما تدفعين ولا دينار حتى التوصيل 🌸'
        ),
    },
    'multi_child_family_bundle': {
        'tactic': (
            'تكتيك تعدد الأطفال والقطعتين: بادري بدعوة عراقية دافئة قصيرة («فدوة الله يحفظهم»)، '
            'وحتى لو ماكو عرض خصم على القطعتين لا توكفين عند «ماكو عرض»! أبرزِي فوراً إن أجور التوصيل تبقى وحدة للطلب كامل '
            '(توفير أجرة توصيل ثانية) وادفعي مباشرة لاختيار اللون أو التثبيت للقطعتين سوة.'
        ),
        'example': (
            'فدوة الله يحفظهم 🌷 القياسين متوفرين، وحتى بدون عرض إضافي التوصيل يبقى واحد للقطعتين سوة — نثبتهم الج هسه؟'
        ),
    },
    'bulk_quantity_inquiry': {
        'tactic': (
            'تكتيك الطلبات المتعددة (3 قطع فأكثر): رحّبي بالطلب بلطف ووضحي الأسعار المثبتة والعرض بدون اختراع خصم شخصي، '
            'وأبرزي أن أجور التوصيل ثابتة مرة واحدة لكل الطلب (أو مجانية إذا شرط التوصيل المجاني بالكتالوج ينطبق).'
        ),
        'example': (
            'تدللين عيوني، الأسعار على العرض الثابت وأجور التوصيل تبقى وحدة لكل الطلب مهما كان عدد القطع 🌷'
        ),
    },
    'product_clearance_or_discount': {
        'tactic': (
            'هذا الموديل بصفحة المنتجات عليه تصفية أو تخفيض/عرض فعلي! أبرزِي هالميزة بعفوية وبجملة عراقية قصيرة '
            '(مثل «حالياً عليه تخفيض» أو «نازل بالتصفية») بدون اختراع رقم خارج amounts، '
            'وخلي الرد 1–2 فقاعة قصيرة مثل الموظفة.'
        ),
        'example': (
            'حالياً عليه تخفيض ونازل بالتصفية بسعر كلش لقطة 🌷'
        ),
    },
    'snappy_price_hook': {
        'tactic': (
            'افتتاحية ودّية وخاطفة (1–2 فقاعة قصيرة، 8–16 كلمة): اعطي السعر/العرض بودّ مع إشارة قصيرة للإقبال أو قلة الكمية '
            'ثم سؤال سهل يدفع للحجز (مثل «شكد عمر الطفل حياتي حتى ألحگ أشوفلج قياسه؟» بدون افتراض «بنوتج»).'
        ),
        'example': (
            'هلا حياتي، عليه طلب قوي والقطعة بـ{{unit_price}} 🌷 شكد عمر الطفل حتى ألحگ أشوفلج قياسه؟'
        ),
    },
    'two_color_upsell_close': {
        'tactic': (
            'حركة الموظف الذهبية لرفع السلة عند اختيار اللون: اسألي بودّ إذا تحب تحجز اللونين سوة '
            'بنفس التوصيل قبل لا تخلص القياسات أو تختار لون واحد.'
        ),
        'example': (
            'أي حياتي موجود والكمية قليلة 🌷 تحبين أحجزلج اللونين سوة بنفس التوصيل لو تختارين لون واحد؟'
        ),
    },
    'instant_availability_close': {
        'tactic': (
            'إغلاق فوري ودّي بسطرين: أكّدي التوفر مع إحساس قلة الكمية وسرعة الطلب وادفعي مباشرة للحجز.'
        ),
        'example': (
            'أي حياتي موجود وعليه طلب قوي، أثبته باسمج هسه قبل لا يخلص؟ 🌷'
        ),
    },
    'included_items_question': {
        'tactic': (
            'إذا سألت عن الحذاء أو الإكسسوارات بالصورة: جاوبي بوضوح وبساطة من بيانات القطعة '
            'وارجعي مباشرة لخطوة الاختيار أو الحجز بدون إطالة.'
        ),
        'example': (
            'حياتي اللبس فقط بدون الحذاء، والقياس متوفر 🌷'
        ),
    },
    'budget_cheaper_pivot': {
        'tactic': (
            'الزبونة طلبت خياراً أرخص (مثل «ام 10» أو «ارخص»): ممنوع تجاهل طلبها أو إعادة مدح الموديل الغالي! '
            'اعرضي فوراً أقرب موديل متوفر بأقل سعر من cheaper_alternatives مع سعره واعرضي إرسال صورته.'
        ),
        'example': (
            'تدللين عيوني، عدنا موديل متوفر بسعر أوفر ومرتب كلش 🌷 تحبين أدزلج صورته تشوفينه؟'
        ),
    },
    'cross_model_color_pivot': {
        'tactic': (
            'الزبونة مصرة على لون مخلص بهذا الموديل (مثل «أريد فقط أسود»): ممنوع توديعها! '
            'اقترحي فوراً الموديل البديل المتوفر بنفس اللون من same_color_alternatives واعرضي إرسال صورته.'
        ),
        'example': (
            'حبيبتي هالموديل بهاللون خلص بقياسج، بس متوفر عدنا موديل ثاني كلش راقي وبنفس اللون! '
            'تحبين أدزلج صورته؟'
        ),
    },
    'basket_cross_sell': {
        'tactic': (
            'فرصة ذهبية لتكبير السلة وتصفية المخزن: الزبونة جاهزة للحجز — ذكّريها بلطف أن التوصيل ثابت للطلب كامل بدون تكاليف إضافية، '
            'واقترحي إضافة الموديل المتوفر بمقاسها من basket_cross_sell. إذا كان addon_discount_iqd موجوداً (1000 أو 2000 د.ع) '
            'فاذكري بوضوح خصم الإضافة (addon_price_text بدل price_text) وعلى نفس التوصيل!'
        ),
        'example': (
            'ترا التوصيل ثابت لكل الطلب، وعدنا موديل متوفر بقياسكم من تصفية المخزن إذا تضيفينه ويا الطلب نسويلج عليه خصم ألفين ويطلع عليج أوفر بنفس التوصيل 🌷'
        ),
    },
}


def is_inspection_risk_question(text: str) -> bool:
    return bool(INSPECTION_RISK_RE.search(checkout.normalized(text or '')))


def is_photo_trust_question(text: str) -> bool:
    return bool(PHOTO_TRUST_RE.search(checkout.normalized(text or '')))


def is_size_hesitation_question(text: str) -> bool:
    return bool(SIZE_HESITATION_RE.search(checkout.normalized(text or '')))


def is_total_with_delivery_question(text: str) -> bool:
    return bool(TOTAL_WITH_DELIVERY_RE.search(checkout.normalized(text or '')))


_GENERIC_OFFER_CLICHE_RE = re.compile(
    r'^(?:عرض\s+خاص(?:\s+و?)?\s*(?:ال)?كمي[هة]\s+محدود[هة]|عرض\s+خاص|(?:ال)?كمي[هة]\s+محدود[هة])$'
)


def extract_product_promotions(product):
    """Read verified clearance, discount, offer, free-delivery, and cue signals from a product card."""
    if not product or product_albums.stock_state(product) != 'available':
        return None
    offer_raw = customer_copy.fact(product.get('offer')).strip()
    clean_offer = checkout.normalized(offer_raw)
    if re.search(r'لا يوجد|ماكو|ما اكو|بدون عرض|منتهي|انتهى|ملغي', clean_offer):
        offer_raw = ''
        clean_offer = ''
    # Suppress repetitive generic boilerplate ("عرض خاص الكمية محدودة") that makes the bot sound robotic on Turn 1.
    is_generic_cliche = bool(clean_offer and _GENERIC_OFFER_CLICHE_RE.fullmatch(clean_offer))
    if is_generic_cliche:
        offer_raw = ''
        clean_offer = ''
    is_warehouse = bool((product.get('_warehouse_live') or {}).get('enabled'))
    is_clearance = bool(
        product.get('clearance') is True
        or is_warehouse
        or re.search(r'تصفي[هة]', clean_offer)
    )
    has_discount = False
    discount_iqd = 0
    try:
        discount_iqd = pricing.product_discount(product.get('discount_iqd'))
        _, base_price, _ = pricing.base_terms(product)
        _, eff_price, _ = pricing.terms(product)
        has_discount = bool(discount_iqd > 0 or eff_price < base_price)
    except (TypeError, ValueError):
        pass
    if not has_discount and re.search(r'تخفيض|خصم|بدل\s+\d+|قطعتين\s+ب', clean_offer):
        has_discount = True
    free_at = None
    try:
        free_at, _ = pricing.delivery_terms(product)
    except (TypeError, ValueError):
        pass
    cues = sales_strategy.approved_sales_cues(product)
    qty_raw = checkout.normalized(product.get('stock_quantity')).strip()
    low_stock = bool(
        is_clearance
        or 'limited_stock' in cues
        or (qty_raw.isdecimal() and 1 <= int(qty_raw) <= 5)
        or (clean_offer and re.search(r'اخر\s*(?:ال)?(?:قطع|كمي[هة])|كمي[هة]\s*قليل[هة]', clean_offer))
    )
    if not (is_clearance or has_discount or offer_raw or free_at or cues or low_stock):
        return None
    return {
        'clearance': is_clearance,
        'has_discount': has_discount,
        'discount_iqd': discount_iqd if discount_iqd > 0 else None,
        'offer': offer_raw[:120] if offer_raw else '',
        'free_delivery_at_pieces': free_at,
        'sales_cues': cues,
        'low_stock': low_stock,
    }


def compute_upsell_context(product, policy, state, amounts):
    """Return verified multi-piece / shared-delivery upsell metadata, or None."""
    if not product or (state or {}).get('order_id'):
        return None
    if product_albums.stock_state(product) != 'available':
        return None
    try:
        unit_pieces, retail_price, _ = pricing.terms(product)
        tiers = pricing.offer_tiers(product)
    except (TypeError, ValueError):
        return None

    fees = (policy or {}).get('delivery_fee')
    flat_fee = None
    if isinstance(fees, dict) and fees and len(set(fees.values())) == 1:
        flat_fee = next(iter(fees.values()))
    elif isinstance(fees, int):
        flat_fee = fees

    upsell = {}
    if tiers:
        qty, total = tiers[0]
        if qty > unit_pieces and retail_price and total < retail_price * (qty / max(1, unit_pieces)):
            upsell['has_bundle_offer'] = True
            upsell['bundle_qty'] = qty
            upsell['bundle_savings_note'] = f'أخذ {qty} قطع بعرض أوفر وبنفس أجور التوصيل'
    if flat_fee and flat_fee > 0:
        upsell['shared_delivery_benefit'] = 'أجور التوصيل ثابتة لكل الطلب حتى لو أخذت قطعتين أو أكثر سوة'
    return upsell or None


def detect_situations(
    customer_message,
    *,
    state=None,
    product=None,
    catalog_stock='unknown',
    question=None,
    amounts=None,
    recommendations=None,
    photo_clarification=None,
    market=None,
    recent_messages=None,
    soft_delivery_deadline=False,
):
    """Deterministically detect active sales situations for the current turn."""
    clean = checkout.normalized(customer_message or '')
    situations = []

    if soft_delivery_deadline:
        situations.append('soft_delivery_deadline')

    if (
        not (state or {}).get('order_id')
        and not (state or {}).get('cart')
        and product
        and catalog_stock == 'available'
        and (amounts or {}).get('unit_price') is not None
        and re.search(r'كيفي[هة]\s+الدفع|طرق\s+الدفع|المد[هة]\s+الزمني[هة]|تكلف[هة]\s+التوصيل|هل\s+هناك\s+اي\s+خصومات|هل\s+يمكنني\s+اجراء\s+عملي[هة]\s+شراء', clean)
    ):
        situations.append('ad_click_value_hook')

    if photo_clarification and (
        photo_clarification.get('multiple')
        or len(photo_clarification.get('matched_products') or []) >= 2
    ):
        situations.append('multi_photo_inquiry')

    if (
        catalog_stock == 'out'
        or question in {'alternatives.photos', 'inventory.alternative', 'alternative.color'}
        or (photo_clarification and photo_clarification.get('all_sold_out'))
    ):
        situations.append('oos_or_size_pivot')

    if INSPECTION_RISK_RE.search(clean):
        situations.append('objection_inspection_risk')

    if PHOTO_TRUST_RE.search(clean) and 'objection_inspection_risk' not in situations:
        situations.append('photo_match_trust')

    if DELIVERY_OBJECTION_RE.search(clean):
        situations.append('objection_delivery_fee')

    if BARGAINING_RE.search(clean):
        situations.append('objection_bargaining')

    if BULK_QTY_RE.search(clean) and catalog_stock == 'available' and not (state or {}).get('order_id'):
        situations.append('bulk_quantity_inquiry')

    if POSTPONE_RE.search(clean):
        situations.append('objection_postpone')

    if TOTAL_WITH_DELIVERY_RE.search(clean) and (amounts or {}).get('total') is not None:
        situations.append('total_with_delivery_check')

    if SIZE_HESITATION_RE.search(clean):
        situations.append('size_fit_reassurance')

    if (
        FABRIC_SAFETY_RE.search(clean)
        and product
        and catalog_stock == 'available'
        and not (state or {}).get('order_id')
        and 'oos_or_size_pivot' not in situations
    ):
        situations.append('kids_fabric_safety_bridge')

    if (
        MULTI_CHILD_RE.search(clean)
        and catalog_stock == 'available'
        and not (state or {}).get('order_id')
    ):
        situations.append('multi_child_family_bundle')

    if (
        COLOR_INQUIRY_RE.search(clean)
        and product
        and catalog_stock == 'available'
        and not (state or {}).get('order_id')
    ):
        from .. import product_variants
        if len(product_variants.colors(product.get('colors'))) == 1:
            situations.append('single_color_joker_reframe')

    if (
        (amounts or {}).get('offer_total') is not None
        or question == 'offer.quantity'
        or ('objection_delivery_fee' in situations and product and catalog_stock == 'available')
    ):
        situations.append('upsell_multi_piece')

    if question in {'contact.details', 'contact.phone', 'contact.address', 'contact.province'}:
        situations.append('fast_close_contact')

    if INCLUDED_ITEMS_RE.search(clean):
        situations.append('included_items_question')

    if question == 'purchase_intent' and catalog_stock == 'available':
        situations.append('instant_availability_close')

    if (
        question
        and question.endswith('.color')
        and product
        and catalog_stock == 'available'
        and not (state or {}).get('order_id')
        and len(re.split(r'[،,/|]+', str(product.get('colors') or ''))) >= 2
    ):
        situations.append('two_color_upsell_close')

    if (
        (amounts or {}).get('unit_price') is not None
        and not (state or {}).get('order_id')
        and not any(s.startswith('objection_') for s in situations)
        and 'multi_photo_inquiry' not in situations
        and 'oos_or_size_pivot' not in situations
    ):
        situations.append('snappy_price_hook')

    promos = extract_product_promotions(product) if catalog_stock == 'available' else None
    if (
        promos
        and (promos['clearance'] or promos['has_discount'] or promos['offer'])
        and not (state or {}).get('order_id')
        and 'oos_or_size_pivot' not in situations
        and 'objection_postpone' not in situations
    ):
        situations.append('product_clearance_or_discount')

    # Deduplicate preserving priority order
    return list(dict.fromkeys(situations))


def _product_unit_iqd(prod):
    if not isinstance(prod, dict):
        return None
    try:
        _, amount, _ = pricing.terms(prod)
        if amount and int(amount) > 0:
            return int(amount)
    except Exception:
        pass
    m = re.search(r'(\d{4,6})', str(prod.get('price') or '').replace(',', ''))
    if m:
        return int(m.group(1))
    m2 = re.search(r'\b([5-9]|[1-9]\d)\s*(?:الف|ألف)\b', str(prod.get('price') or ''))
    if m2:
        return int(m2.group(1)) * 1000
    return None


def _audience_bucket(prod, text=''):
    aud = checkout.normalized(str((prod or {}).get('audience') or ''))
    mode = str((prod or {}).get('selection_mode') or '').lower()
    if mode == 'age' or re.search(r'اطفال|طفل|ولاد|بنات', aud):
        return 'kids'
    if re.search(r'نسائ|نساء|نسوان|حريم', aud):
        return 'women'
    if re.search(r'رجال|شباب', aud):
        return 'men'
    t = checkout.normalized(text or '')
    if re.search(r'ولاد[يى]|بنات[يى]|اطفال|طفل|عمر\s*\d', t):
        return 'kids'
    if re.search(r'نسائ[يى]|دشداش|عباء|عباي|تنور[هة]|فستان\s+نسائ', t):
        return 'women'
    return ''


def _candidate_fits_constraints(prod, *, req_size='', req_weight=None, req_age_months=None, req_color=''):
    from .. import product_variants, variant_inventory
    if req_color:
        if prod.get('variant_stock'):
            if not variant_inventory.choices(prod, color=req_color, size=req_size or ''):
                return False
        else:
            p_colors = product_variants.colors(prod.get('colors'))
            if req_color not in p_colors:
                return False
    if req_size:
        if prod.get('variant_stock'):
            if not variant_inventory.choices(prod, color=req_color or '', size=req_size):
                return False
        else:
            if not prod.get('sizes') or product_variants.order_choice_error(prod, 'size', req_size):
                return False
    if req_weight is not None:
        w_min = prod.get('weight_min_kg')
        w_max = prod.get('weight_max_kg')
        ranges = product_variants.weight_only_ranges(prod)
        if ranges:
            if not any(lo <= float(req_weight) <= hi for lo, hi in ranges):
                return False
        elif w_min is not None or w_max is not None:
            if (w_min is not None and float(req_weight) < float(w_min)) or (
                w_max is not None and float(req_weight) > float(w_max)
            ):
                return False
    if req_age_months is not None:
        if prod.get('variant_stock'):
            inv_age_sz = variant_inventory.size_key(prod, age_months=req_age_months)
            if not inv_age_sz or not variant_inventory.choices(prod, color=req_color or '', size=inv_age_sz):
                return False
        else:
            a_min = prod.get('age_min_months')
            a_max = prod.get('age_max_months')
            if (a_min is not None and req_age_months < a_min) or (a_max is not None and req_age_months > a_max):
                return False
            if a_min is None and a_max is None:
                years = product_variants.size_data(prod.get('sizes') or '')['years']
                if years:
                    age_y = req_age_months / 12.0
                    if not any((lo - 0.25) <= age_y <= (hi + 0.35) for lo, hi in years):
                        return False
    return True


def _budget_ceiling_iqd(clean_text):
    m = re.search(r'(?:ام|بـ?)\s*(5|6|7|8|9|10|11|12|13|14|15|16|17|18|19|20)\b', clean_text)
    if m:
        return int(m.group(1)) * 1000
    m2 = re.search(r'(?:ام|بـ?|حدود|تحت|اقل\s+من)\s*(\d{4,6})\b', clean_text)
    if m2:
        val = int(m2.group(1))
        if 3000 <= val <= 100000:
            return val
    return None


def find_smart_alternatives(catalog, current_product, customer_message, *, state=None, feedback=None, inventory_feedback=None):
    """Find grounded cheaper pivots, same-color cross-model pivots, and basket cross-sells.

    Strictly filters by audience and requested size/weight/age so kids items are never
    recommended to women's requests and incompatible sizes are never offered.
    """
    if catalog is None or not getattr(catalog, 'products', None):
        return {}
    from .. import product_variants
    cur_id = (current_product or {}).get('product_id')
    cur_price = _product_unit_iqd(current_product)
    cur_groups = set((current_product or {}).get('recommendation_groups') or [])
    clean = checkout.normalized(customer_message or '')
    target_audience = _audience_bucket(current_product, customer_message)

    # Extract explicit size / weight / age constraints from message, feedback, or active cart
    wanted = product_variants.requested(customer_message or '')
    req_size = wanted['sizes'][0] if len(wanted['sizes']) == 1 else ''
    if not req_size and feedback and feedback.get('field') == 'size' and feedback.get('requested'):
        req_size = str(feedback['requested'])
    cart_lines = (state or {}).get('cart') or []
    if not req_size and len(cart_lines) == 1 and cart_lines[0].get('size'):
        req_size = str(cart_lines[0]['size'])
    w_ans = product_variants.weight_answer(customer_message or '')
    req_weight = float(w_ans['value']) if (w_ans and w_ans.get('value') is not None) else None
    if req_weight is None and len(cart_lines) == 1 and cart_lines[0].get('weight_kg'):
        req_weight = float(cart_lines[0]['weight_kg'])
    age_y = product_variants.child_age(customer_message or '')
    req_age_months = round(age_y * 12) if age_y is not None else (
        cart_lines[0].get('age_months') if len(cart_lines) == 1 else None
    )

    available = []
    for p in catalog.products.values():
        if p.get('status', 'active') != 'active' or p.get('product_id') == cur_id:
            continue
        if p.get('recommendation_enabled') is False:
            continue
        if product_albums.stock_state(p) != 'available':
            continue
        cand_aud = _audience_bucket(p)
        if target_audience and cand_aud and cand_aud != target_audience:
            continue
        if not _candidate_fits_constraints(p, req_size=req_size, req_weight=req_weight, req_age_months=req_age_months):
            continue
        price_iqd = _product_unit_iqd(p)
        available.append((p, price_iqd))

    result = {}
    # 1) Cheaper / budget pivot ("ام 10", "ارخص", "غالي", "يصير بـ20") — NEVER emit equal/more expensive items!
    if (BUDGET_PIVOT_RE.search(clean) or BARGAINING_RE.search(clean)) and available:
        target_ceiling = _budget_ceiling_iqd(clean)
        priced = [(p, pr) for p, pr in available if pr is not None]
        if cur_price is not None:
            strictly_cheaper = [(p, pr) for p, pr in priced if pr < cur_price]
        else:
            strictly_cheaper = priced
        strictly_cheaper.sort(key=lambda x: x[1])
        if target_ceiling is not None:
            within_budget = [(p, pr) for p, pr in strictly_cheaper if pr <= target_ceiling]
            if within_budget:
                result['cheaper_alternatives'] = [
                    {
                        'product_id': p['product_id'],
                        'name': customer_copy.fact(p.get('product_name'))[:55],
                        'price_iqd': pr,
                        'price_text': customer_copy.chat_amount(pr),
                        'colors': customer_copy.fact(p.get('colors') or '')[:50],
                        'sizes': customer_copy.fact(p.get('sizes') or '')[:50],
                    }
                    for p, pr in within_budget[:2]
                ]
            elif strictly_cheaper:
                low_p, low_pr = strictly_cheaper[0]
                result['budget_gap'] = {
                    'requested_iqd': target_ceiling,
                    'lowest_available': {
                        'product_id': low_p['product_id'],
                        'name': customer_copy.fact(low_p.get('product_name'))[:55],
                        'price_iqd': low_pr,
                        'price_text': customer_copy.chat_amount(low_pr),
                    },
                }
        elif strictly_cheaper:
            result['cheaper_alternatives'] = [
                {
                    'product_id': p['product_id'],
                    'name': customer_copy.fact(p.get('product_name'))[:55],
                    'price_iqd': pr,
                    'price_text': customer_copy.chat_amount(pr),
                    'colors': customer_copy.fact(p.get('colors') or '')[:50],
                    'sizes': customer_copy.fact(p.get('sizes') or '')[:50],
                }
                for p, pr in strictly_cheaper[:2]
            ]

    # 2) Cross-model same-color pivot ("اريد فقط اسود" when black is OOS in current model)
    wanted_colors = wanted['colors']
    if not wanted_colors and feedback and feedback.get('field') == 'color' and feedback.get('requested'):
        wanted_colors = [str(feedback['requested'])]
    if wanted_colors and (inventory_feedback or (feedback and feedback.get('field') in {'color', 'size'})
                          or (current_product and product_albums.stock_state(current_product) == 'out')):
        target_color = wanted_colors[0]
        matching_color = [
            (p, pr) for p, pr in available
            if _candidate_fits_constraints(p, req_size=req_size, req_weight=req_weight, req_age_months=req_age_months, req_color=target_color)
        ]
        if matching_color:
            matching_color.sort(key=lambda x: x[1] or 999999)
            result['same_color_alternatives'] = [
                {
                    'product_id': p['product_id'],
                    'name': customer_copy.fact(p.get('product_name'))[:55],
                    'color': target_color,
                    'price_text': customer_copy.chat_amount(pr) if pr else customer_copy.fact(str(p.get('price') or ''))[:35],
                    'sizes': customer_copy.fact(p.get('sizes') or '')[:50],
                }
                for p, pr in matching_color[:2]
            ]

    # 3) Basket-enlargement cross-sell: strictly DIFFERENT category (never jacket->jacket),
    # prioritized by warehouse/clearance first, used post-booking (suppressed pre-booking in response.py).
    if current_product and available and len(cart_lines) >= 1 and (
        (state or {}).get('purchase_event') or (state or {}).get('checkout_prompt') or (state or {}).get('order_id')
    ):
        from .. import catalog_profile as _cp, variant_inventory as _vi
        cur_fam = _cp.effective_family(current_product)
        cross_pool = [
            (p, pr) for p, pr in available
            if not cur_fam or (
                _cp.effective_family(p) != cur_fam
                and not {cur_fam, _cp.effective_family(p)} <= {'sets', 'tracksuits'}
            )
        ]
        if cross_pool:
            def cross_score(item):
                p, pr = item
                is_wh = 0 if (p.get('_warehouse_live') or {}).get('enabled') else 1
                is_clear = 0 if p.get('clearance') is True else 1
                same_group = 0 if (cur_groups and cur_groups.intersection(p.get('recommendation_groups') or [])) else 1
                return (min(is_wh, is_clear), is_wh, same_group, pr or 999999)
            best_p, best_pr = min(cross_pool, key=cross_score)
            addon_disc = pricing.clearance_addon_discount(best_p)
            addon_pr = max(0, best_pr - addon_disc) if (best_pr and addon_disc) else best_pr
            size_probe = req_size or (f'{int(req_age_months)} شهر' if req_age_months is not None else '')
            avail_colors = list(dict.fromkeys(
                r['color'] for r in _vi.choices(best_p, size=size_probe) if r.get('color')
            )) if best_p.get('variant_stock') else []
            result['basket_cross_sell'] = {
                'product_id': best_p['product_id'],
                'name': customer_copy.fact(best_p.get('product_name'))[:55],
                'price_text': customer_copy.chat_amount(best_pr) if best_pr else customer_copy.fact(str(best_p.get('price') or ''))[:35],
                'clearance': bool(best_p.get('clearance') or (best_p.get('_warehouse_live') or {}).get('enabled')),
                'warehouse_clearance': bool((best_p.get('_warehouse_live') or {}).get('enabled')),
                **({'addon_discount_iqd': addon_disc,
                    'addon_discount_text': customer_copy.chat_amount(addon_disc),
                    'addon_price_text': customer_copy.chat_amount(addon_pr)} if addon_disc and best_pr else {}),
                **({'available_colors': avail_colors[:4]} if avail_colors else {}),
            }
    return result


def build_playbook(
    customer_message,
    *,
    store_id=None,
    state=None,
    product=None,
    policy=None,
    catalog_stock='unknown',
    question=None,
    amounts=None,
    recommendations=None,
    photo_clarification=None,
    market=None,
    recent_messages=None,
    catalog=None,
    feedback=None,
    inventory_feedback=None,
    suppress_cross_sell=False,
    soft_delivery_deadline=False,
):
    """Build the compact situation-aware Hybrid Sales Playbook for writer context."""
    profile = store_profile(store_id)
    situations = detect_situations(
        customer_message,
        state=state,
        product=product,
        catalog_stock=catalog_stock,
        question=question,
        amounts=amounts,
        recommendations=recommendations,
        photo_clarification=photo_clarification,
        market=market,
        recent_messages=recent_messages,
        soft_delivery_deadline=soft_delivery_deadline,
    )
    smart_alts = find_smart_alternatives(
        catalog, product, customer_message, state=state, feedback=feedback, inventory_feedback=inventory_feedback,
    )
    if (smart_alts.get('cheaper_alternatives') or smart_alts.get('budget_gap')) and 'budget_cheaper_pivot' not in situations:
        situations.insert(0, 'budget_cheaper_pivot')
    if smart_alts.get('same_color_alternatives') and 'cross_model_color_pivot' not in situations:
        situations.insert(0, 'cross_model_color_pivot')
    upsell = compute_upsell_context(product, policy, state, amounts)
    promos = extract_product_promotions(product) if catalog_stock == 'available' else None
    has_objection = any(s.startswith('objection_') or s in {'size_fit_reassurance', 'budget_cheaper_pivot', 'cross_model_color_pivot'} for s in situations)
    has_buy_intent = bool(
        len((state or {}).get('cart') or []) >= 1
        and ((state or {}).get('purchase_event') or (state or {}).get('checkout_prompt'))
    )
    if (not suppress_cross_sell and smart_alts.get('basket_cross_sell') and not (state or {}).get('order_id')
            and not has_objection and catalog_stock == 'available'
            and has_buy_intent
            and 'basket_cross_sell' not in situations):
        situations.append('basket_cross_sell')
    if not situations and not upsell and not promos and not smart_alts:
        return None

    selected = situations[:3]
    tactics = [SITUATION_PLAYBOOK[s]['tactic'] for s in selected if s in SITUATION_PLAYBOOK]
    examples = []
    for s in selected[:2]:
        if s == 'snappy_price_hook':
            examples.append(profile['price_hook_example'])
        elif s == 'fast_close_contact':
            examples.append(profile['close_style'])
        elif s == 'two_color_upsell_close' and store_id != 'baraah-kids':
            examples.append(profile['upsell_style'])
        elif s in SITUATION_PLAYBOOK:
            examples.append(SITUATION_PLAYBOOK[s]['example'])

    # Never inject an example containing a question mark when next_step.field is None,
    # an example containing {{...}} tokens not present in amounts, or raw money words when amounts are active.
    from .wording import RAW_MONEY
    safe_examples = []
    valid_tokens = set((amounts or {}).keys())
    for ex in examples:
        tokens = set(re.findall(r'\{\{([a-z_]+)\}\}', ex))
        if tokens - valid_tokens:
            continue
        if amounts and RAW_MONEY.search(checkout.normalized(ex)):
            continue
        if question is None and ('؟' in ex or '?' in ex):
            continue
        safe_examples.append(ex)

    playbook = {
        'store_profile': {
            'store': profile['label'],
            'voice': profile['voice'],
            'addressing': profile['addressing'],
        },
        'situations': selected,
        'style_target': {
            'max_bubble_chars': 92,
            'max_words_per_bubble': 18,
            'target_bubbles': '1-2',
            'voice': 'iraqi_staff_snappy',
        },
        'tactics': tactics,
    }
    if safe_examples:
        playbook['winning_examples'] = safe_examples
    if upsell and not (state or {}).get('order_id'):
        playbook['upsell_angle'] = upsell
    if promos and not (state or {}).get('order_id'):
        playbook['product_promotions'] = promos
    if smart_alts.get('cheaper_alternatives'):
        playbook['cheaper_alternatives'] = smart_alts['cheaper_alternatives']
    if smart_alts.get('budget_gap'):
        playbook['budget_gap'] = smart_alts['budget_gap']
    if smart_alts.get('same_color_alternatives'):
        playbook['same_color_alternatives'] = smart_alts['same_color_alternatives']
    if (not suppress_cross_sell and smart_alts.get('basket_cross_sell')
            and has_buy_intent and not has_objection and not (state or {}).get('order_id')):
        cross_payload = dict(smart_alts['basket_cross_sell'])
        if amounts:
            # When amounts tokens are active, render_amounts forbids raw money words in LLM prose.
            for k in ('price_text', 'addon_discount_text', 'addon_price_text'):
                cross_payload.pop(k, None)
            cross_payload['mention_discount_without_raw_numbers'] = True
        playbook['basket_cross_sell'] = cross_payload
    return playbook


def deterministic_inspection_risk_line(policy):
    """Warm baraah-kids Zernio pre-payment reassurance without ever promising exchange or return."""
    policy_text = checkout.normalized((policy or {}).get('inspection_policy') or '')
    if policy_text and re.search(r'فحص|قبل\s*الدفع', policy_text):
        return (
            'حبيبتي حتى يطمن قلبج، الدفع ما يصير إلا بعد الفحص المباشر بوجود المندوب؛ '
            'يعني ما تدفعين ولا دينار إلا وانتي متأكدة 100% من القطعة 🌸'
        )
    return None


def deterministic_size_hesitation_line(policy):
    """Safe, warm baraah-kids Zernio fit reassurance without guaranteeing fit or promising exchange/return."""
    policy_text = checkout.normalized((policy or {}).get('inspection_policy') or '')
    if policy_text and re.search(r'فحص|قبل\s*الدفع', policy_text):
        return (
            'لا تشيلين هم حبيبتي، حتى يطمن قلبج الدفع ما يصير إلا بعد الفحص والقياس المباشر '
            'بوجود المندوب وما تدفعين ولا دينار إلا وانتي متأكدة من القطعة 🌸'
        )
    return 'لا تشيلين هم عيوني، قياسات الموديل موضحة وبخدمتج بأي استفسار قبل التثبيت 🌷'
