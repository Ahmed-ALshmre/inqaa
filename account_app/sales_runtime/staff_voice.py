"""Select a sales move for the writer. Examples are style cues, never sent as replies."""

from .. import product_variants


def writer_context(context):
    if context.get('mode') != 'continue':
        return context
    action = context.get('action_results') or {}
    if action.get('order_saved'):
        return context
    progress = context.get('progress') or {}
    field = (context.get('next_step') or {}).get('field') or ''
    play = dict(context.get('hybrid_sales_playbook') or {})
    male = context.get('customer_gender') == 'male'
    fit_avail = (context.get('value_facts') or {}).get('fit_availability') or {}
    scarcity_blocked = bool(fit_avail and not fit_avail.get('limited_stock'))
    voice = dict(target_words_per_bubble=7, field=field or None)
    result = dict(context, staff_turn=voice)
    # Customer statements only. A remembered age helps wording, never authorizes a cart edit.
    if context.get('album_followup') or product_variants.size_data(
            (context.get('current_product') or {}).get('sizes') or '')['years']:
        ages = {age for message in (context.get('recent_messages') or [])[-10:]
                if message.get('actor') == 'customer'
                for age in product_variants.child_ages(message.get('text') or '')}
        if len(ages) == 1:
            voice['previous_age'] = product_variants.age_text(next(iter(ages)))
            voice['age_guidance'] = 'العمر مذكور، لا تسألين عن القياس مرة ثانية لنفس الطفل. إذا تغيّر الطفل أو الموديل يحتاج قياس مختلف استوضحي الفرق بس.'
    if context.get('contacts_already_requested'):
        play.clear()
        result.pop('learned_sales_tactics', None)
        voice.update(move='answer', cue='طلبتي الرقم والعنوان قبل شوي. جاوبي سؤالها فقط أو أكدي فهم آخر اختيار باختصار دون ادعاء الحجز أو إعادة طلب البيانات.')
    elif field.startswith('contact.'):
        # Keep store profile and promotions at checkout with warm urgency to finish booking.
        play = {k: play[k] for k in ('store_profile', 'product_promotions') if k in play}
        result.pop('learned_sales_tactics', None)
        tail = 'بأقرب وجبة 🌷' if scarcity_blocked else 'قبل لا يخلص 🌷'
        voice.update(move='collect', cue={
            'contact.details': (f'تدلل أخي، بس دزلي رقمك وعنوانك حتى ألحگ أثبتها {tail}' if male
                                else f'من عيوني، بس دزّيلي رقمج وعنوانج حتى ألحگ أثبتها {tail}'),
            'contact.phone': (f'باقي بس رقم الموبايل أخي حتى ألحگ أثبتلك الحجز {tail}' if male
                              else f'باقي بس رقم الموبايل حياتي حتى ألحگ أثبتلج الحجز {tail}'),
            'contact.address': (f'باقي بس العنوان الكامل أخي حتى ألحگ أثبتها {tail}' if male
                                else f'باقي بس العنوان الكامل حياتي حتى ألحگ أثبتها {tail}'),
            'contact.province': ('بس يا محافظة أخي حتى ألحگ أثبتلك الطلب؟' if male
                                 else 'بس يا محافظة حياتي حتى ألحگ أثبتلج الطلب؟'),
        }.get(field, 'اطلبي الناقص فقط بود واستعجال لطيف للتثبيت'))
    elif action.get('attached_alternative_photos'):
        voice.update(move='show_alternative', cue='هاي البدائل المتوفرة وعليها طلب' if not field else
                     'سمّي الفرق المهم بين الموجود والمطلوب بحماس وخلي الاختيار للزبون')
    elif progress.get('negotiation'):
        voice.update(move='negotiate', cue='احسبي شكد تصير القطع ويا التوصيل حسب العرض المسموح وركّزي عالقيمة والندرة')
    elif action.get('catalog_stock') == 'out' or context.get('variant_stock_feedback'):
        voice.update(move='check_alternative', cue='إذا عدنا بديل مناسب لنفس القياس اعرضيه بود وحماس، ووضحي شنو المختلف')
    elif field.endswith('.color'):
        c_tail = 'حتى أفرزه باسمك؟' if scarcity_blocked else 'قبل لا يخلص؟'
        c_tail_f = 'حتى أفرزه باسمج؟' if scarcity_blocked else 'قبل لا يخلص؟'
        voice.update(move='choose_color', cue=(f'يا لون نثبتلك أخي {c_tail}' if male else f'يا لون نثبتلج حياتي {c_tail_f}'))
    elif field.endswith('.age_months'):
        voice.update(move='fit', cue='شكد عمر الطفل أخي حتى ألحگ أشوفلك قياسه؟' if male else 'شكد عمر الطفل حياتي حتى ألحگ أشوفلج قياسه؟')
    elif field.endswith(('.weight_kg', '.size')):
        voice.update(move='fit', cue='شكد الوزن تقريباً حتى أضبطلج القياس؟' if field.endswith('.weight_kg') else (
            'شنو قياسك أخي حتى ألحگ أتأكدلك منه؟' if male else 'شنو قياسج عيوني حتى ألحگ أتأكدلج منه؟'))
    elif field == 'purchase_intent':
        p_tail = 'حتى يطلع بأقرب وجبة؟' if scarcity_blocked else 'قبل لا يخلص القياس؟'
        voice.update(move='offer_booking', cue=(f'متوفر وعليه طلب قوي، أثبته باسمك هسه {p_tail}' if male
                                                else f'متوفر وعليه طلب قوي، أثبته باسمج هسه {p_tail}'))
    else:
        voice.update(move='answer')
    # A color question is not consent to a second piece. Keep the verified
    # offer data but don't send a competing example asking for a quantity.
    if field.endswith('.color') and 'two_color_upsell_close' in play.get('situations', []):
        play['situations'] = [s for s in play['situations'] if s != 'two_color_upsell_close']
        play.pop('winning_examples', None)
        play.pop('tactics', None)
    if 'hybrid_sales_playbook' in context:
        result['hybrid_sales_playbook'] = play
    recent = [m for m in (context.get('recent_replies') or []) if isinstance(m, dict)]
    if field and recent and recent[-1].get('question_field') == field:
        voice['repeat'] = True
        voice.pop('cue', None)
        play.pop('winning_examples', None)
    return result
