"""Synthetic replays of the conversations that failed on 22 December (no customer data)."""
import os
import json
import re
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from account_app import app as m, catalog_profile, checkout, child_availability, child_size_index, inbound_media, product_variants, sales_playbook
from account_app.sales_runtime import consistency, live
from account_app.sales_runtime.backup import BackupFailed
from account_app.sales_runtime.contracts import DecisionRejected
from account_app.sales_runtime.intent import exchange_or_return_request, prepurchase_return_question, price_labels
from account_app import sales_answers
from account_app.sales_runtime import contact as contact_rules, intent as intent_rules, negotiation
from account_app.sales_runtime.copy_guard import strip_fake_scarcity, validate_copy, validate_fulfillment
from account_app.sales_runtime.light_turns import build_light_reply
from account_app.sales_runtime.known_facts import detect_post_sale_intent, late_delivery_complaint
from account_app.sales_runtime.response import SHOW_ME, Responses, honest_follow_up, refused_order_complaint
from account_app.sales_runtime import checkout_net
from account_app.sales_runtime.second_item import _SINGLE_RE, leaves_upsell
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from account_app.tests import test_sales_runtime_live as live_fixtures


def model(pid, name, kind, audience, sizes, price, **extra):
    return dict(dict(product_id=pid, store_id='baraah-kids', product_name=name, product_type=kind,
                     audience=audience, sizes=sizes, price=str(price), colors='أسود', stock='متوفر',
                     status='active', ad_ids=[], variant_stock=[], fabric='قطن',
                     image_url=f'https://catalog.test/{pid}.jpg'), **extra)


CATALOG = [
    model('D1', 'فستان تجريبي', 'dresses', 'girls', 'من 1 الى 3 سنوات', 10000),
    model('S1', 'طقم تجريبي', 'sets', 'girls', 'من 2 الى 6 سنوات', 13000),
    model('T1', 'تراك تجريبي', 'tracksuits', 'boys', 'من 1 الى 3 سنوات', 9000),
    model('J1', 'قمصلة خضراء', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000),
    model('J2', 'قمصلة وردة', 'outerwear', 'girls', 'من 5 الى 10 سنة', 18000),
    model('J3', 'قمصلة تصفية', 'outerwear', 'boys', 'من 6 الى 8 سنة', 12000),
]


class ConversationTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def start(self):
        self.replay(store='baraah-kids')
        self.products[:] = [dict(p) for p in CATALOG]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')

    # Fake number; the store must never lose a customer who left one.
    PHONE = '07700000000'

    PLAID = dict(product_id='P1', product_name='تراك فرو كاروهات', price='17000', colors='جوزي، أسود', sizes='38 إلى 52',
                 product_type='tracksuits', image_url='https://catalog.test/first.jpg', status='active', stock='متوفر')
    DRESS = dict(PLAID, product_id='P3', product_name='فستان قديفة', price='12000', colors='أخضر',
                 product_type='dresses', image_url='https://catalog.test/third.jpg')

    def reviewed(self, result, turns, products=None):
        seen = []

        def review(context, photo=None):
            seen.append(context)
            if isinstance(result, Exception):
                raise result
            return dict(dict(need='', verdict='good', reply=[], show_products=[], keeps_question=False), **result)
        real = Responses.save
        def save(pipeline, *args):
            pipeline.reviewer = review
            return real(pipeline, *args)
        with patch.object(Responses, 'save', save):
            sent = self.talk(products or [self.PLAID, self.DRESS], turns, store='default')
        return ' '.join(p.get('text') or '' for p in sent[-1][1]), sent[-1][1], seen

    def test_a_reply_that_missed_the_question_is_answered_before_it_leaves(self):
        text, parts, seen = self.reviewed(
            dict(verdict='wrong_product', reply=['عدنا فستان قديفة سعره 12 ألف.', 'يعجبج هالموديل؟'],
                 show_products=[dict(product_id='P3', color='أخضر')]),
            [('', 'IMG:P1'), ('عدكم فساتين غير هذا', 'شنو القياس اللي يناسبج؟')])
        self.assertIn('فستان قديفة سعره 12 ألف', text)
        self.assertEqual(['P3'], [p['product_id'] for p in parts if p['type'] == 'image'])
        self.assertEqual('عدكم فساتين غير هذا', seen[-1]['customer_message'])

    def test_a_review_that_invents_or_fails_leaves_the_draft(self):
        turns = [('', 'IMG:P1'), ('عدكم فساتين غير هذا', 'عدنا موديلات تراك')]
        for result in (dict(verdict='missed_question', reply=['سعره 9 آلاف']),
                       dict(verdict='missed_question', reply=['ثبتتلج الطلب']),
                       dict(verdict='missed_question', reply=['دزيلي رقم الموبايل']),
                       dict(verdict='missed_question', reply=['ننزل وجبة جديدة قريباً']),
                       dict(verdict='missed_question', reply=['هاي الصور عيوني']),
                       dict(verdict='good', reply=['شي ثاني']), RuntimeError('402')):
            with self.subTest(result=str(result)):
                self.tearDown(); self.setUp()
                plain = self.reviewed(dict(verdict='good'), turns)[0]
                self.tearDown(); self.setUp()
                self.assertEqual(plain, self.reviewed(result, turns)[0])

    KIDS = dict(product_id='P1', product_name='قمصلة فرو', price='12000 او بكج قطعتين ب 20000', colors='رصاصي، فستقي',
                sizes='4 الى 12 سنة', size_system='age', selection_mode='age', product_type='outerwear',
                audience='children', image_url='https://catalog.test/first.jpg', status='active', stock='متوفر')
    SMALL = dict(KIDS, product_id='P3', product_name='قمصلة جلد', sizes='1 الى 5 سنة',
                 image_url='https://catalog.test/third.jpg')

    def style(self, message, *texts, pid='P1', products=(), **facts):
        from types import SimpleNamespace
        from account_app.sales_runtime import reply_style
        products = {p['product_id']: p for p in products or (self.KIDS, self.SMALL, dict(self.DRESS, product_id='P4'))}
        state = dict(dict(focus_product_id=pid, cart=[], contact={}, known_facts={}), **facts.pop('state', {}))
        facts = dict(dict(recent=[], gender='female', ages=[], size_told=False), **facts)
        return reply_style.polish(
            [t if isinstance(t, dict) else dict(type='text', text=t) for t in texts], message=message, state=state,
            catalog=SimpleNamespace(products=products),
            policy=dict(inspection_policy='الفحص قبل الدفع بوجود المندوب', delivery_fee=facts.pop('fee', None)),
            photos=lambda p, _: [dict(type='image', product_id=p['product_id'])], **facts)

    def test_every_reply_keeps_the_owner_style_through_the_engine(self):
        sent = self.talk([self.KIDS, self.SMALL], [
            ('', 'IMG:P1'), ('موجود قياس 9 سنة؟', 'القياسات المتوفرة 4 إلى 12 سنوات عيوني، عليه طلب قوي وسعره 12 ألف عيوني')])
        text = self.text(sent[-1][1])
        self.assertIn('9 سنوات', text)
        self.assertNotRegex(text, 'طلب قوي|قبل ما يخلص|محدود')
        self.assertLessEqual(len(re.findall('عيوني|حياتي|حبيبتي', text)), 1)
        self.assertEqual(1, len(re.findall('؟', text)))

    def test_the_asked_size_is_answered_and_the_choice_is_easy(self):
        parts = self.style('موجود قياس ٩ سنه', 'القياسات المتوفرة 4 إلى 12 سنوات عيوني 🌷 سعر القطعة 12 ألف عيوني.',
                           dict(type='text', text='تحبين نثبتلج الحجز هسه قبل ما يخلص القياس؟', question_field='purchase_intent'),
                           ages=[108])
        self.assertEqual(['إي، قياس 9 سنوات متوفر 🌷 سعر القطعة 12 ألف عيوني.', 'يا لون نثبتلج، الرصاصي لو الفستقي؟'],
                         [p['text'] for p in parts])
        self.assertEqual('product.P1.color', parts[-1]['question_field'])
        self.assertNotIn('إي', self.text(self.style('اكبر قياس ١٢ سنه؟', 'القياسات المتوفرة 4 إلى 12 سنوات')))

    def test_greeting_or_availability_carries_the_price_and_the_saving(self):
        for message, reply in (('السلام عليكم', 'وعليكم السلام والرحمة عيوني، أهلاً وسهلاً بيچ 🌸'),
                               ('متوفر', 'إي عيوني متوفر، وعليه طلب قوي 🌷')):
            text = self.text(self.style(message, reply))
            self.assertRegex(text, 'القطعة بـ12 ألف والقطعتين بـ20 ألف، توفّرين 4 آلاف.*عمر')

    def test_a_model_that_does_not_fit_shows_one_that_does(self):
        parts = self.style('عمرها 9 سنوات', 'هالموديل ما يلبس 9 سنوات، حده لعمر 5 سنوات.', pid='P3')
        self.assertEqual(['P1'], [p['product_id'] for p in parts if p['type'] == 'image'])
        self.assertEqual(['P1'], parts[-1]['offered_match_ids'])
        # A dress is no answer to a jacket.
        parts = self.style('عمرها 9 سنوات', 'هالموديل ما يلبس 9 سنوات.', pid='P3', products=(self.SMALL, self.DRESS | {'product_id': 'P4'}))
        self.assertFalse([p for p in parts if p['type'] == 'image'])

    def test_no_pressure_on_a_customer_who_is_thinking_or_ignored_the_question(self):
        self.assertEqual(1, len(self.style('خل افكر', 'براحتج عيوني 🌷')))
        asked = [dict(type='text', text='يا لون؟', question_field='product.P1.color')]
        self.assertEqual(1, len(self.style('شنو القماش', 'قماشه تركي.', ages=[108], recent=asked)))
        self.assertEqual(1, len(self.style('شكرا', 'تدللين 🌷', state=dict(order_id=5))))

    def test_a_complete_choice_asks_for_the_address_not_yes_or_no(self):
        line = dict(line_id='l1', product_id='P1', color='رصاصي', age_months=108, size_system='age')
        part = self.style('اوكي', dict(type='text', text='تحبين نثبتلج الحجز هسه؟', question_field='purchase_intent'),
                          ages=[108], state=dict(cart=[line]))[-1]
        self.assertEqual(('contact.details', 'checkout_contacts'), (part['question_field'], part['purpose']))
        self.assertIn('العنوان ورقم الموبايل', part['text'])

    def test_three_pieces_cost_what_the_invoice_charges(self):
        for message, said, right in (('اذا اخذ ٣ قطع اشكد', 'والـ 3 قطع تطلع 36 ألف.', '32 ألف'),
                                     ('٣ قطع مع التوصيل', 'المجموع 41 ألف مع التوصيل.', '37 ألف')):
            text = self.text(self.style(message, said, fee=5000))
            self.assertIn(right, text)
            self.assertNotRegex(text, '36|41')
        # One piece keeps its price.
        self.assertIn('12 ألف', self.text(self.style('اشكد', 'القطعة بـ12 ألف.')))

    def test_a_complaint_about_a_late_order_gets_no_sales_question(self):
        for message, reply in (('ليش تنشرون اذا ما تلتزمون', 'نعتذر جداً منج على هذا التأخير، هسة دا أتابع طلبج.'),
                               ('صار اكثر من 10 ايام وصيت وماكو', 'حقج علينا عيوني.')):
            self.assertEqual(1, len(self.style(message, reply)))

    def test_fit_is_never_guaranteed(self):
        text = self.text(self.style('عمره ٩ سنوات', 'إي يرهم لعمره ومضبوط عليه.', ages=[108]))
        self.assertIn('يرهم', text)
        self.assertNotIn('مضبوط', text)

    def test_scarcity_is_said_only_when_the_warehouse_counts_two(self):
        for quantity, kept in ((2, True), (9, False)):
            stock = [dict(color='رصاصي', size='9 سنوات', quantity=quantity)]
            item = dict(self.KIDS, variant_stock=stock)
            text = self.text(self.style('تمام', 'سعره 12 ألف والكمية قليلة عيوني', products=(item,)))
            self.assertEqual(kept, 'الكمية قليلة' in text)
        self.assertTrue(all(p['text'] for p in self.style('تمام', 'والكمية كلش قليلة بهذا السعر وما تتفوت.')))
        self.assertEqual(['سعره 12 ألف.'], [p['text'] for p in self.style(
            'افكر', 'سعره 12 ألف.', 'والكمية كلش قليلة بهذا السعر وما تتفوت.')])

    def test_free_delivery_for_two_reaches_the_reader(self):
        from account_app.sales_runtime import understanding
        facts = understanding.card(dict(self.PLAID, price='15000 او بكج قطعتين ب 25000', delivery='توصيل مجاني لي القطعتين'))
        self.assertEqual((['2 قطع بـ 25000'], 'توصيل مجاني من 2 قطعة'), (facts['offers'], facts['delivery']))

    def test_this_one_means_the_pictured_colour(self):
        for text in ('اريد هذا', 'اريد هذا اللون وزني 60', 'وثنين من هذا', 'متوفر هذا اللون؟', 'اريد وحده من هذا'):
            self.assertEqual('أسود', intent_rules.referred_photo_color(text, 'أسود'), text)
        for text in ('اريد غير هذا', 'مو هذا اللون', 'ما اريد هذا', 'هذا بيش', 'اريد هذا العرض', 'اريد هذا اللون احمر'):
            self.assertEqual('', intent_rules.referred_photo_color(text, 'أسود'), text)

    def test_unlabelled_plaid_colour_is_read_from_the_models_own_colours(self):
        from account_app import photo_color
        from types import SimpleNamespace
        def answer(color, status=200):
            return lambda *_a, **_k: SimpleNamespace(status_code=status, json=lambda: dict(
                choices=[dict(message=dict(content=json.dumps(dict(color=color))))]))
        read = lambda post: photo_color.read('https://x.test/a.jpg', self.PLAID, api_key='k', model='m', post=post)
        self.assertEqual('أسود', read(answer('أسود')))
        self.assertEqual('', read(answer('أحمر')))
        self.assertEqual('', read(answer('أسود', 402)))

    def test_total_with_delivery_needs_no_separate_subtotal(self):
        from account_app.sales_runtime.wording import render_amounts
        amounts = dict(subtotal=25000, delivery_fee=0, total=25000)
        self.assertTrue(render_amounts([dict(type='text', text='قطعتين بـ {{total}} والتوصيل {{delivery_fee}}')], amounts))
        with self.assertRaises(ValueError):
            render_amounts([dict(type='text', text='سعرهن {{subtotal}}')], amounts)

    def talk(self, products, turns, store='baraah-kids'):
        """Replay with a decision model that never helps: only the engine itself can save the sale."""
        self.replay(store=store)
        self.products[:] = [dict(p, store_id=store) for p in products]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.product_photos = lambda product, *_, **__: [
            dict(type='image', url=product['image_url'], product_id=product['product_id'])] if product else []
        said, sent = [''], []
        self.entry.responses.writer = lambda _context: [dict(type='text', text=said[0])]
        for text, reply in turns:
            if reply.startswith('IMG:'):
                pid, said[0] = reply[4:], 'متوفر'
                self.entry.media = lambda *_: dict(status='matched', product_ids=[pid], latest_match=pid, product_id=pid)
                outcome, parts = self.send('', kind='image', refs=[f'photo-{self.mid}'], ad=False)
            else:
                self.entry.media = lambda *_: None
                said[0] = reply
                outcome, parts = self.send(text, ad=False)
            sent.append((outcome, parts))
        return sent

    def order_count(self):
        return self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0]

    def checkout_reviews(self):
        return [row[0] for row in self.db.execute(
            'SELECT status FROM human_reviews WHERE reason=?', (checkout_net.REASON,))]

    def test_age_city_and_phone_in_one_word_reach_an_order(self):
        jacket = model('Z', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر', size_system='legacy')
        sent = self.talk([jacket], [
            ('', 'IMG:Z'), ('عمر7سماوه' + self.PHONE, 'متوفر والتوصيل للسماوة خلال يومين'),
            ('السماوة حي المعلمين قرب الجامع', 'تدللين')])
        self.assertIn('العنوان', self.text(sent[1][1]))
        self.assertEqual(['pending'], self.checkout_reviews())
        self.assertIn('أخضر قياس 7 سنوات هسه؟', self.text(sent[2][1]))
        outcome, _ = self.send('اي', ad=False)
        self.assertEqual(('booked', 1, ['reviewed']), (outcome['action'], self.order_count(), self.checkout_reviews()))

    def test_the_only_model_shown_is_proposed_and_booked(self):
        suit = model('N', 'تراك 3 قطع', 'tracksuits', 'children', 'من 6 الى 14 سنة', 16000,
                     colors='رصاصي اسود', size_system='legacy')
        sent = self.talk([suit], [('اريد عمر ١٢', 'تدللين'), ('اسود', 'تدللين'), ('هذه', 'اختيار يجنن'),
                                  ('بصره الجزائر قرب الجامع', 'كل الهلا'), (self.PHONE, 'كل الهلا بيج بأهل البصرة')])
        self.assertIn('تراك 3 قطع أسود قياس 12 سنة هسه؟', self.text(sent[-1][1]))
        outcome, _ = self.send('اي', ad=False)
        self.assertEqual(('booked', 1), (outcome['action'], self.order_count()))

    def test_unknown_model_with_a_phone_is_asked_for_and_shown_to_staff(self):
        skirt = model('Y', 'تنورة', 'skirts', 'women', '38 الى 48', 16000, colors='جوزي اسود', size_system='legacy')
        sent = self.talk([skirt], [
            ('السلام عليكم', 'هلا'), ('اريد احجز', 'تدللين'),
            ('سماوه الوركاء على سريع قرب مدرسة البراعم الابتدائي', 'محجوزة لحضرتك'),
            (self.PHONE, 'كل التفاصيل صارت كاملة يمي'), ('زين', 'التوصيل ياخذ يومين')], store='khuyoot')
        said = ' '.join(self.text(parts) for _, parts in sent)
        self.assertNotIn('محجوزة', said)
        self.assertNotIn('صارت كاملة', said)
        self.assertIn('الموديل', self.text(sent[3][1]))
        self.assertEqual((0, ['pending']), (self.order_count(), self.checkout_reviews()))
        self.assertEqual('active', self.mode())

    def test_a_customer_who_declines_is_not_chased(self):
        jacket = model('Z', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر', size_system='legacy')
        sent = self.talk([jacket], [('', 'IMG:Z'), (self.PHONE, 'تدللين'), ('ما اريد خلص', 'تدللين عيوني')])
        self.assertNotIn('أثبت', self.text(sent[2][1]))
        self.assertNotIn('pending', self.checkout_reviews())

    def test_photos_made_ready_are_not_a_false_booking(self):
        for text in ('جهزتلج صور الألوان', 'جهزتلج كل الموديلات المتوفرة', 'اللون محجوز؟'):
            self.assertEqual(text, checkout_net.honest_booking([dict(type='text', text=text)], {})[0]['text'])
        self.assertNotIn('جهزت', checkout_net.honest_booking(
            [dict(type='text', text='تدللين. جهزتلج نفس القطعة قياس 3XL.')], {})[0]['text'])

    def pending(self):
        return self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0]

    def mode(self):
        return self.entry.store.snapshot(self.scope)['data']['control_mode']

    def test_mosul_delivery_question_is_not_a_late_order(self):
        for text in ('اكو توصيل للموصل', 'توصلون الموصل؟', 'التوصيل لموصل شكد'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts = self.send(text, ad=False)
                self.assertNotEqual('order_tracking', result.get('reason'), result)
                self.assertNotIn('نتابع طلب', self.text(parts))

    def test_late_order_still_reaches_tracking(self):
        for text in ('ما وصل الطلب', 'ماوصلني', 'وموصلت', 'لهسه موصل', 'الطلب موصل', 'اذا موصل بالموعد ماريده'):
            self.assertEqual('order_tracking', detect_post_sale_intent(text), text)
        self.assertTrue(checkout.is_existing_order_followup('الطلب موصل'))
        self.assertFalse(checkout.is_existing_order_followup('اريد طلب توصيل للموصل'))
        self.start()
        result, _ = self.send('ما وصل الطلب', ad=False)
        self.assertEqual('order_tracking', result['reason'])

    def test_return_question_before_buying_is_answered(self):
        for text in ('اكو ترجيع؟', 'اذا متعجبنا نرجعها', 'اذا مارهم عادي ارجعه'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts = self.send(text, ad=False)
                self.assertEqual('continue', result['action'], result)
                self.assertIn('قبل الدفع', self.text(parts))
                self.assertEqual('active', self.mode())
                self.assertEqual(0, self.pending())

    def test_return_if_unlike_the_video_does_not_stop_the_sale(self):
        for text in ('بس اذا طلع مو نفس الفيديو ارجعه', '9\nبس اذا طلع مو نفس الفيديو ارجعه',
                     'اذا طلعت غير شكل ارجعها'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts = self.send(text, ad=False)
                self.assertEqual('continue', result['action'], result)
                self.assertIn('قبل الدفع', self.text(parts))
                self.assertEqual(('active', 0), (self.mode(), self.pending()))
        for text in ('طلع مو نفس الفيديو ارجعه', 'وصلني مو نفس الفيديو اذا ممكن ارجعه', 'اذا مو نفس اللون ابدله'):
            self.assertFalse(prepurchase_return_question(text), text)

    def test_unavailable_age_is_written_correctly(self):
        for alternative in (False, True):
            with self.subTest(alternative=alternative):
                self.tearDown()
                self.setUp()
                self.start()
                if alternative:
                    self.products.append(dict(self.products[0], product_id='J9', product_name='جاكيت صوف',
                                              sizes='من 10 الى 14 سنة'))
                self.entry.media = lambda *_: dict(status='matched', product_ids=['J1'])
                self.send('', kind='image', refs=['photo'], ad=False)
                _, parts = self.send('عمر 12 سنه', ad=False)
                self.assertIn('عمر 12 سنة', self.text(parts))
                self.assertNotIn('12 سنوات', self.text(parts))
                self.assertEqual(alternative, 'بدائل' in self.text(parts), self.text(parts))

    def boys_only(self, *extra):
        self.start()
        self.products[:] = [model('D9', 'فستان كروهات', 'dresses', 'women', 'من 2 الى 6 سنة', 12000), *extra]

    def test_boy_is_never_offered_a_dress_filed_under_women(self):
        self.boys_only()
        _, parts = self.send('اريد ملابس\nولدي\nيلبس عمر 3 سنوات ونص', ad=False)
        self.assertEqual([], [p for p in parts if p['type'] == 'image'])
        self.assertNotIn('فستان', self.text(parts))
        self.tearDown()
        self.setUp()
        self.boys_only()
        _, parts = self.send('اريد ملابس بناتي عمر 3 سنوات', ad=False)
        self.assertEqual(['D9'], [p['product_id'] for p in parts if p['type'] == 'image'])

    def test_short_request_shows_pictures_instead_of_a_promise(self):
        for ask in ('ممكن ادزلي', 'اريد اشوفهم', 'انت دزلي', 'صورهم\nخلي اشوف'):
            with self.subTest(ask):
                self.tearDown()
                self.setUp()
                self.start()
                boy = model('B1', 'تراك ولادي', 'tracksuits', 'boys', 'من 2 الى 6 سنة', 15000)
                self.boys_only()
                self.send('ولدي عمره 3 سنوات', ad=False)
                _, parts = self.send(ask, ad=False)
                self.assertIn('حالياً ما عندي', self.text(parts))
                self.products.append(boy)
                _, parts = self.send(ask, ad=False)
                self.assertEqual(['B1'], [p['product_id'] for p in parts if p['type'] == 'image'], parts)
        for text in ('دزلي الطلب اليوم', 'دزيلي رقمج', 'اي', 'اريد اشوف القماش'):
            self.assertIsNone(SHOW_ME.fullmatch(text), text)

    def test_late_delivery_without_saved_order_reaches_staff(self):
        for text in ('التوصيل ما اجاني  ليش اتاخرت', 'صار 5ايام اني من يوم السبت حاجزه', 'المندوب ماجاني'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts = self.send(text, ad=False)
                self.assertEqual('order_tracking', result.get('reason'), result)
                self.assertNotIn('آلاف', self.text(parts))
        for text in ('التوصيل كم يوم', 'اذا الطلب ما اجاني شسوي', 'التوصيل ما جاي مجاني؟', 'صار 5 سنوات عمره'):
            self.assertFalse(late_delivery_complaint(text), text)

    def test_colour_question_after_models_shown_is_answered(self):
        self.start()
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        _, parts = self.send('ما هي الالوان المتوفره', ad=False, kind='image', refs=['unknown'])
        self.assertIn('هاي الصورة من يا موديل', self.text(parts))
        self.send('ولد 5 سنوات القمصله', ad=False)
        _, parts = self.send('شكم لون بيها', ad=False)
        self.assertNotIn('هاي الصورة من يا موديل', self.text(parts))
        self.assertIn('قمصلة خضراء', self.text(parts))
        self.assertIn('لونها أسود', self.text(parts))

    def seed(self, *texts, **extra):
        """Replies already sent to the customer."""
        store = self.entry.store
        self.seeded = getattr(self, 'seeded', 0) + 1
        store.enqueue_reply(self.scope, f'seed-{self.seeded}', store.snapshot(self.scope)['version'],
                            [dict(type='text', text=text, **extra) for text in texts])
        self.db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE status!='accepted'")
        self.db.commit()

    def focus_on(self, pid):
        self.entry.media = lambda *_: dict(status='matched', product_ids=[pid], latest_match=pid, product_id=pid)
        self.send('هاي بيش', kind='image', refs=['a'], ad=False)

    def test_two_ages_keep_the_garment_the_customer_asked_for(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[])
        self.products[:] = [
            dict(base, product_id='J1', product_name='قمصلة ثلج', product_type='outerwear', sizes='من 4 الى 9 سنة', price='18000'),
            dict(base, product_id='T1', product_name='تراك سحاب', product_type='tracksuits', sizes='من 2 الى 8 سنوات', price='12000'),
            dict(base, product_id='T2', product_name='تراك ثلاث قطع', product_type='sets', sizes='من 6 الى 14 سنة', price='16000')]
        self.focus_on('J1')
        self.assertIn('قمصلة ثلج', self.text(self.send('عمر ٥ وعمر ٩', ad=False)[1]))
        self.send('تراك ماكو عدكم', ad=False)
        said = self.text(self.send('عمر ٥ وعمر ٩', ad=False)[1])
        self.assertIn('تراك سحاب', said)
        self.assertIn('تراك ثلاث قطع', said)
        self.assertNotIn('قمصلة', said)
        # A new picture outranks the garment named before it.
        self.send('هاي بيش', kind='image', refs=['new'], ad=False)
        self.assertIn('قمصلة ثلج', self.text(self.send('عمر ٥ وعمر ٩', ad=False)[1]))

    def ready_to_book(self, offer='حلوة عليها. تحبين أثبتلج الحجز عليها هسة؟'):
        self.start()
        self.products[:] = [dict(CATALOG[0], product_id='S1', product_name='بدلة تجريبية', product_type='sets', ad_ids=[],
                                 sizes='من 1 الى 3 سنة', colors='أسود وكريمي', price='10000', variant_stock=[],
                                 stock='متوفر', status='active')]
        self.focus_on('S1')
        self.send('سنة', ad=False)
        row = self.db.execute("SELECT id,payload FROM sales_v2_outbox ORDER BY id DESC LIMIT 1").fetchone()
        said = dict({k: v for k, v in json.loads(row[1]).items() if not k.startswith('question')}, type='text', text=offer)
        self.db.execute('UPDATE sales_v2_outbox SET payload=? WHERE id=?', (json.dumps(said, ensure_ascii=False), row[0]))
        self.db.commit()
        # The model breaks every wording rule: the sale must not depend on it.
        self.entry.responses.writer = lambda _: [dict(type='text', text='شكد عمر الطفل؟ ودزيلي صورة الموديل')]

    def test_yes_to_the_booking_offer_asks_for_the_delivery_details(self):
        for yes in ('ي نعم', 'اي نعم', 'اي', 'نعم', 'تمام'):
            with self.subTest(yes):
                self.doCleanups()
                self.setUp()
                self.ready_to_book()
                result, out = self.send(yes, ad=False)
                self.assertEqual('continue', result['action'], result)
                self.assertRegex(self.text(out), 'رقم الموبايل.*العنوان|العنوان.*رقم الموبايل')
                self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])

    def test_asking_what_to_send_gets_the_delivery_details(self):
        self.ready_to_book()
        self.send('توصيل شكد', ad=False)
        self.send('شوكت يوصل', ad=False)
        self.assertRegex(self.text(self.send('دز رقم عنوان\nها', ad=False)[1]), 'العنوان.*رقم الموبايل')
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])

    def test_question_not_allowed_now_is_dropped_and_the_answer_kept(self):
        self.ready_to_book()
        self.send('توصيل شكد', ad=False)
        self.send('شوكت يوصل', ad=False)
        self.entry.responses.writer = lambda _: [
            dict(type='text', text='القماش ناعم ومرتب على البنوتة. شكد عمر الطفل؟')]
        result, out = self.send('هاي حلوة', ad=False)
        self.assertEqual('continue', result['action'], result)
        self.assertIn('القماش ناعم ومرتب', self.text(out))
        self.assertNotIn('شكد عمر', self.text(out))

    def test_asking_to_see_tracksuits_never_shows_a_jacket(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[])
        self.products[:] = [
            dict(base, product_id='T1', product_name='تراك تطعيم', product_type='sets', sizes='من 2 الى 3 سنوات', price='7000'),
            dict(base, product_id='T2', product_name='تراك سحاب', product_type='tracksuits', sizes='من 2 الى 8 سنوات', price='15000'),
            dict(base, product_id='J1', product_name='قمصلة', product_type='outerwear', sizes='72 إلى 84 أشهر', price='12000'),
            dict(base, product_id='J2', product_name='قمصلة اخضر', product_type='outerwear', sizes='من 4 الى 9 سنة', price='18000')]
        for row in self.products:
            row.update(image_url=f"https://catalog.test/{row['product_id']}.jpg", image_urls=[])
        self.focus_on('T1')
        self.send('عمره 4 سنوات', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='عدنا لعمر 4 سنوات تراك بـ 15 ألف، وقمصلة اخضر بـ 18 ألف 🌷')]
        self.send('شنو عدكم بعد', ad=False)
        shown = {part.get('product_id') for part in self.send('تراكات بس اشوفهم', ad=False)[1] if part['type'] == 'image'}
        self.assertEqual({'T2'}, shown)

    def test_another_child_gets_a_new_search_after_pictures(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[])
        girl, boy = dict(base, audience='girls', gender='girls'), dict(base, audience='boys', gender='boys')
        self.products[:] = [
            dict(girl, product_id='D1', product_name='بدلة بناتي', product_type='dresses', sizes='من 1 الى 3 سنة', price='10000'),
            dict(girl, product_id='D2', product_name='فستان بناتي', product_type='dresses', sizes='من 2 الى 6 سنوات', price='12000'),
            dict(girl, product_id='D3', product_name='طقم بناتي', product_type='sets', sizes='من 2 الى 6 سنوات', price='13000'),
            dict(boy, product_id='B1', product_name='طقم ولادي', product_type='sets', sizes='من 1 الى 2 سنوات', price='15000'),
            dict(boy, product_id='B2', product_name='تراك ولادي', product_type='tracksuits', sizes='من 1 الى 2 سنوات', price='14000'),
            dict(boy, product_id='B3', product_name='تراك ولادي تطعيم', product_type='tracksuits', sizes='من 2 الى 7 سنوات', price='7000')]
        for row in self.products:
            row.update(image_url=f"https://catalog.test/{row['product_id']}.jpg", image_urls=[])
        self.focus_on('D1')
        pictures = lambda text: {p.get('product_id') for p in self.send(text, ad=False)[1] if p['type'] == 'image'}
        self.assertEqual({'D2', 'D3'}, pictures('عمر ٤ سنوات بناتي'))
        self.assertEqual({'B1', 'B2'}, pictures('اريد ولادي عمر سنه'))
        self.assertEqual({'B3'}, pictures('ولادي عمر ٣'))

    def test_customer_total_with_delivery_is_confirmed(self):
        self.start()
        self.products[0].update(price='10000', stock='متوفر')
        self.focus_on(self.products[0]['product_id'])
        said = lambda text: ' '.join(p.get('text') or '' for p in self.send(text, ad=False)[1])
        reply = said('يعني يصير ب ١٥')
        self.assertIn('إي نعم، 15 ألف', reply)
        self.assertIn('التوصيل 5 آلاف', reply)
        self.assertNotIn('إي نعم', said('يعني يصير ب ١٢'))

    def test_spoken_teen_ages_are_read(self):
        from account_app import product_variants
        for text, age in (('شكد سعر عمر ثنعش موجودة', 12), ('عمر اثنعش سنة', 12), ('عمره احدعش', 11), ('حدعش سنه', 11),
                          ('عمرها ثلطعش', 13), ('عمر اربعطعش سنة', 14), ('عمر خمسطعش', 15), ('عمر ثمنيه', 8),
                          ('عمره عشر سنوات', 10), ('عمر ثلاث سنين', 3), ('عمر ست سنوات', 6), ('عمر خمس', 5)):
            self.assertEqual(age, product_variants.child_age(text), text)
        self.assertIsNone(product_variants.child_age('خمسطعش الف'))

    def counted_jacket(self):
        self.start()
        self.products[0].update(product_name='تراك طباقات', product_type='tracksuits', stock='متوفر', price='15000',
                                selection_mode='age', sizes='من 1 الى 6 سنة', colors='وردي، كريمي، أحمر',
                                variant_stock=[dict(color='كريمي', size='36 شهر', quantity=4), dict(color='وردي', size='36 شهر', quantity=3),
                                               dict(color='أحمر', size='60 شهر', quantity=2)])
        self.focus_on(self.products[0]['product_id'])

    def test_sold_out_colour_is_said_before_asking_for_the_address(self):
        self.counted_jacket()
        said = lambda text: ' '.join(p.get('text') or '' for p in self.send(text, ad=False)[1])
        said('عمر ٣ سنوات')
        reply = said('اريد فقط الاحمر')
        self.assertIn('الأحمر لعمر 3 سنوات مخلص', reply)
        self.assertIn('كريمي', reply)
        self.assertNotIn('العنوان', reply)
        self.assertNotIn('مخلص', said('اريد كريمي'))

    def test_wrong_stock_claims_end_with_the_counted_stock(self):
        self.counted_jacket()
        responses = self.entry.responses
        context = dict(customer_message='العمر ٣', state=dict(focus_product_id=self.products[0]['product_id']), known_facts={})
        catalog = type('C', (), dict(products={p['product_id']: p for p in self.products}))
        parts = responses.recover_wording(context, catalog, True, last_error='reply.variant_stock: confirm only')
        self.assertIn('لعمر 3 سنوات متوفر كريمي، وردي', parts[0]['text'])
        parts = responses.recover_wording(dict(context, customer_message='عمر ٦ سنوات'), catalog, True, last_error='reply.variant_stock: x')
        self.assertIn('لعمر 6 سنوات مخلص', parts[0]['text'])

    def test_but_same_as_picture_is_not_one_piece_only(self):
        from account_app.sales_runtime.second_item import _ONE_PIECE_RE
        for text in ('بس كون نفس الي بصوره ونفس القياس', 'بس خلي اللون نفسه'):
            self.assertIsNone(_ONE_PIECE_RE.search(text), text)
        for text in ('بس وحده', 'فقط الاولى', 'لا بس عمر ٤'):
            self.assertIsNotNone(_ONE_PIECE_RE.search(text), text)

    def test_unclear_answer_never_books_half_of_two_children(self):
        self.start()
        self.products[0].update(product_name='جاكيت صوف', product_type='outerwear', stock='متوفر', price='16000',
                                selection_mode='age', sizes='من 6 الى 12 سنة', colors='نيلي', variant_stock=[])
        self.focus_on(self.products[0]['product_id'])
        self.send('رايد نيلي عمر عشر سنوات', ad=False)
        self.send('ولادي نيلي. عدد ٢ واحد عمر ١٢ والثاني ١٠', ad=False)
        self.send('زين بالله', ad=False)
        self.assertNotEqual('booked', self.send('الكل نيلي\n07700000001 البصره الجنينه شارع البهو', ad=False)[0]['action'])
        result, parts = self.send('بس كون نفس الي بصوره ونفس القياس', ad=False)
        self.assertNotEqual('booked', result['action'])
        self.assertIn('القطعتين', ' '.join(p.get('text') or '' for p in parts))

    def test_clear_yes_books_both_children_pieces(self):
        self.start()
        self.products[0].update(product_name='جاكيت صوف', product_type='outerwear', stock='متوفر', price='16000',
                                selection_mode='age', sizes='من 6 الى 12 سنة', colors='نيلي', variant_stock=[])
        self.focus_on(self.products[0]['product_id'])
        self.send('ولادي نيلي. عدد ٢ واحد عمر ١٢ والثاني ١٠', ad=False)
        self.send('تمام', ad=False)
        self.assertEqual('booked', self.send('07700000001 البصره الجنينه شارع البهو', ad=False)[0]['action'])
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual(['10 سنوات', '12 سنة'], sorted(line['size'] for line in cart), cart)

    def test_month_range_keeps_one_unit(self):
        from account_app.sales_runtime.wording import natural_weight_wording
        for text, said in (('قياساته 72 إلى 84 أشهر', 'قياساته 6 إلى 7 سنوات'), ('من 6 الى 24 شهر', 'من 6 الى 24 شهر'),
                           ('من 12 شهر إلى 36 شهر', 'من 1 إلى 3 سنوات'), ('متوفر 84 شهر', 'متوفر 7 سنوات')):
            self.assertEqual(said, natural_weight_wording(text))

    def test_sure_yes_is_a_confirmation(self):
        from account_app import checkout
        for text in ('اكيد نعم', 'اكيد', 'نعم اكيد'):
            self.assertTrue(checkout.is_confirmation(text), text)
        for text in ('اكيد؟', 'اكيد لا', 'مو اكيد', 'اكيد متوفر'):
            self.assertFalse(checkout.is_confirmation(text), text)

    def test_offered_addon_does_not_swallow_other_requests(self):
        track, last = dict(product_name='تراك تجريبي', product_type='tracksuits'), 'من عيوني حياتي، يا لون تختارين لـتراك (رصاصي لو أسود)؟'
        for text in ('اكو نفس البلوز المعروض ويا القمصله', 'اني اريد بلوز', 'اي ثبتي قمصله', 'لا قماصل بناتي اريد',
                     'اريد نفس لون صوره'):
            self.assertTrue(leaves_upsell(text, track, last), text)
        for text in ('رصاصي', 'اي ضيفه عمر 6', 'اريد التراك الاسود', 'لا شكرا', 'لا اريد بس القمصلة',
                     'ما عندي اطفال القمصلة رايدتها هدية'):
            self.assertFalse(leaves_upsell(text, track, last), text)
        self.assertFalse(leaves_upsell('اريد نفس لون صوره', track, 'تحبين أضيفه ويا شحنتج ويا لون تفضلين؟'))

    def test_other_colour_for_the_addon_is_not_an_exchange(self):
        self.start()
        self.products[2].update(colors='رصاصي، اسود', sizes='من 1 الى 9 سنوات')
        self.focus_on('J1')
        self.send('عمر 6 سنوات', ad=False)
        result, _ = self.send('ثبتها بغداد العامرية شارع المنظمة 07700000001', ad=False)
        self.assertEqual('booked', result['action'], result)
        self.seed('يا لون تختارين لـتراك تجريبي (رصاصي لو اسود)؟',
                  post_booking_upsell=dict(order_id=result['order_id'], product_id='T1', price_iqd=9000))
        result, parts = self.send('بس اريد غير لون', ad=False)
        self.assertEqual('continue', result['action'], result)
        self.assertIn('متوفر بس ب', self.text(parts))
        self.assertEqual('continue', self.send('اسود', ad=False)[0]['action'])
        self.assertEqual('human', self.send('وصلني غير لون', ad=False)[0]['action'])

    def test_ok_to_a_new_picture_leaves_the_unfinished_model(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', sizes='من 6 الى 12 سنة')
        self.products[:] = [dict(base, product_id='W1', product_name='جاكيت صوف', colors='رصاصي نيلي ابيض', price='16000'),
                            dict(base, product_id='B1', product_name='قمصلة جوزي', colors='بني', price='12000')]
        self.focus_on('W1')
        self.send('اريد 6 سنوات ونفس الموديل', ad=False)
        self.focus_on('B1')
        self.assertNotIn('نيلي', self.text(self.send('تمام', ad=False)[1]))
        self.send('بغداد العامرية شارع المنظمة 07700000001', ad=False)
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual(['B1'], [line['product_id'] for line in cart])

    def test_refused_only_colour_gets_other_models_not_the_address(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', audience='children', sizes='من 5 الى 10 سنة')
        self.products[:] = [dict(base, product_id='G1', product_name='قمصلة خضراء', colors='اخضر', price='18000'),
                            dict(base, product_id='N1', product_name='قمصلة مدرسة', colors='نيلي', price='17000'),
                            dict(base, product_id='S1', product_name='قمصلة بيبي', colors='نيلي', price='10000', sizes='من 1 الى 4 سنوات')]
        for row in self.products:
            row.update(image_url=f"https://catalog.test/{row['product_id']}.jpg", image_urls=[])
        self.focus_on('G1')
        self.send('اريد لعمر ٧ سنوات', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='عندي موديلات للمدرسة تناسب عمره، تحبين أدزلج صورهن؟ 🌷')]
        self.assertNotIn('ذوقج', self.text(self.send('الأخضر مامقبول بالمدرسه', ad=False)[1]))
        pictures = lambda parts: {p.get('product_id') for p in parts if p['type'] == 'image'}
        self.assertEqual({'N1'}, pictures(self.send('اي ولله ياريت', ad=False)[1]))
        _, parts = self.send('اريد لون بيجي او نيلي اذا متوفر', ad=False)
        self.assertEqual({'N1'}, pictures(parts))
        self.assertNotIn('العنوان', self.text(parts))

    def test_jacket_asked_after_booking_is_not_answered_with_the_offered_tracksuit(self):
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', audience='children', sizes='من 5 الى 10 سنة')
        ask = 'يا لون تختارين لـتراك'

        def booked():
            self.tearDown()
            self.setUp()
            self.start()
            self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
            self.products[:] = [dict(base, product_id='G1', product_name='قمصلة خضراء', colors='اخضر', price='18000'),
                                dict(base, product_id='N1', product_name='قمصلة مدرسة', colors='نيلي، اسود', price='17000'),
                                dict(base, product_id='T1', product_name='تراك 3 قطع', colors='رصاصي، اسود', price='16000',
                                     product_type='tracksuit')]
            for row in self.products:
                row.update(image_url=f"https://catalog.test/{row['product_id']}.jpg", image_urls=[])
            self.focus_on('G1')
            self.send('عمر 8 سنوات', ad=False)
            result, _ = self.send('ثبتها بغداد العامرية شارع المنظمة 07700000001', ad=False)
            self.assertEqual('booked', result['action'], result)
            self.seed('شوفي وياج (تراك 3 قطع) بلون (رصاصي، أسود)، تحبين أضيفه ويا شحنتج ويا لون تفضلين؟',
                      post_booking_upsell=dict(order_id=result['order_id'], product_id='T1', price_iqd=16000))

        for turns in (('دزيلي قمصله',), ('لا رايد قماصل',), ('شكد التوصيل', 'هوايه شويه ديرو بالكم')):
            with self.subTest(turns):
                booked()
                for text in turns:
                    result, parts = self.send(text, ad=False)
                    self.assertEqual('continue', result['action'], result)
                    self.assertNotIn(ask, self.text(parts))
                    self.assertNotIn('T1', [p.get('product_id') for p in parts])
                    self.assertNotIn('طلبج الأول مثبت كما هو', self.text(parts))
        booked()
        self.focus_on('N1')
        self.assertNotIn(ask, self.text(self.send('اي ثبتيها لعمر 8', ad=False)[1]))
        booked()
        self.assertIn(ask, self.text(self.send('اي ضيفيه', ad=False)[1]))

    def test_yes_booking_said_as_a_noun_is_a_purchase(self):
        for text in ('نعم تثبيت', 'اي تثبيت الطلب', 'نعم حجز', 'تثبيت', 'اريد تثبيت الحجز'):
            self.assertTrue(checkout.explicit_purchase(text), text)
        for text in ('ماكو تثبيت', 'لا تثبيت', 'شلون التثبيت', 'تثبيت بعدين', 'حجز لو توصيل'):
            self.assertFalse(checkout.explicit_purchase(text), text)
        self.start()
        self.products[0].update(colors='اخضر', sizes='من 4 الى 9 سنوات')
        self.focus_on('J1')
        self.send('متوفر لعمر 6 سنوات', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.send('نعم تثبيت', ad=False)
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual(['J1'], [line['product_id'] for line in cart])

    def test_ages_that_do_not_fit_are_never_booked_or_offered(self):
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', audience='children', size_system='age', selection_mode='age')
        rows = [dict(base, product_id='G1', product_name='قمصلة خضراء', colors='اخضر', price='18000', sizes='من 5 الى 9 سنوات'),
                dict(base, product_id='B1', product_name='قمصلة بيبي', colors='نيلي', price='10000', sizes='من 1 الى 4 سنوات'),
                dict(base, product_id='K1', product_name='جاكيت صوف', colors='ابيض', price='16000', sizes='من 10 الى 12 سنة'),
                dict(base, product_id='T1', product_name='تراك 3 قطع', colors='اسود', price='16000', sizes='من 6 الى 14 سنة',
                     product_type='tracksuit')]

        def fresh(writer='تدللين عيوني.'):
            self.tearDown()
            self.setUp()
            self.start()
            self.products[:] = [dict(row, image_url=f"https://catalog.test/{row['product_id']}.jpg", image_urls=[]) for row in rows]
            self.focus_on('G1')
            say(writer)

        def say(text):
            self.entry.responses.writer = lambda _: [dict(type='text', text=text)]

        pictures = lambda parts: {p.get('product_id') for p in parts if p['type'] == 'image'}
        # «تمام» while the pictured jacket does not come in the age: show what fits, no address yet.
        fresh('لعمر سنة متوفر الطقم بسعر 15 ألف.')
        self.send('سنة', ad=False)
        self.seed('لعمر سنة متوفر الطقم بسعر 15 ألف.')
        _, parts = self.send('تمام', ad=False)
        self.assertNotIn('العنوان', self.text(parts))
        self.assertEqual({'B1'}, pictures(parts))
        # «ياريت» to models offered for 12, from a father.
        fresh()
        self.send('١٢', ad=False)
        self.seed('إذا 12 سنة قياساتها لحد 9 سنوات، تحبين أشوفلج موديلات ثانية ترهم لعمر 12.')
        _, parts = self.send('ياريت\nبالمناسبه اني والد\nمو ام', ad=False)
        self.assertLessEqual({'K1'}, pictures(parts))
        self.assertNotIn('B1', pictures(parts))
        self.assertIn('أخي', self.text(parts))
        # A refused tracksuit for 14 is not replaced by toddler sets.
        fresh()
        self.send('العمر 14الوزن50الطول130 اريد قاط كامل', ad=False)
        _, parts = self.send('لا تراك ما اريد', ad=False)
        self.assertEqual(set(), pictures(parts))

    def test_nearest_age_is_never_the_age_we_just_said_we_lack(self):
        row = dict(product_id='A', product_name='تراك', status='active', stock='متوفر', selection_mode='age',
                   size_system='age', sizes='من 1 الى 6 سنوات',
                   variant_stock=[dict(color='أحمر', size='36 شهر', quantity=2), dict(color='أحمر', size='18 شهر', quantity=0)])
        self.assertEqual('3 سنوات', child_size_index.closest_available_age_hint({'A': row}, 18))

    def test_refused_piece_never_costs_the_delivery(self):
        with self.assertRaisesRegex(ValueError, 'return_fee'):
            validate_copy([dict(type='text', text='وإذا ما والمه تدفعين بس التوصيل 5 آلاف.')], None)
        validate_copy([dict(type='text', text='إذا ما عجبج يرجع مع المندوب بدون ما تدفعين، والفحص كدام المندوب قبل الدفع.')], None)

    def test_received_piece_that_does_not_fit_goes_to_staff(self):
        for text in ('بلا زحمة القمصلة طلعت جبيرة', 'بس من طلبت كلتو موجود القياس ليش هسة من ردت ابدل كلتو ماكو؟؟',
                     'وردت ابدلها باصغر بس المندوب ما ياخذها', 'لان الي عندي طلعت جبيرة'):
            self.assertTrue(exchange_or_return_request(text), text)
        for text in ('خاف تطلع جبيرة', 'اذا طلعت صغيرة شلون', 'هذا يطلع جبير على عمر 5؟', 'اريد قياس اكبر', 'طلعت حلوة'):
            self.assertFalse(exchange_or_return_request(text), text)

    def test_reason_for_refusing_an_order_is_not_answered_with_a_price(self):
        self.start()
        self.focus_on('J1')
        follow_up = dict(actor='store', text='معاكم قسم المتابعة\nبلغونا رفضتوا الطلب ممكن اعرف السبب وشنو الخلل؟')
        self.entry.responses.history_loader = lambda *_: [follow_up]
        _, parts = self.send('كبيره تلبس ١٢ سنه واني ابني ٨ واكدت عليكم بس تعرفون تاخذون توصيل ٥٠٠٠', ad=False)
        self.assertIn('سجلت ملاحظتج', self.text(parts))
        self.assertNotIn('ألف', self.text(parts))
        # A new wish after the same follow-up stays a sale.
        self.assertFalse(refused_order_complaint([follow_up, dict(actor='customer', text='القياس كبير، اريد عمر ٨')]))

    def test_feminine_colours_are_read_and_addresses_are_not(self):
        for text, colour in (('الخضرا', 'أخضر'), ('ثبتي الخضراء', 'أخضر'), ('اريد حمره', 'أحمر'), ('السوداء', 'أسود'),
                             ('تراك بني', 'جوزي'), ('البيضا', 'أبيض')):
            self.assertEqual([colour], product_variants.colors(text), text)
        for text in ('ناصريه سوق الشيوخ كرمه بني سعيد', 'السماوه حي الخضراء', 'بابل بني مسلم'):
            self.assertEqual([], product_variants.colors(text), text)

    def test_address_with_a_tribe_name_books_instead_of_offering_colours(self):
        self.start()
        self.focus_on('J1')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.send('اريد عمر ٧ سنوات', ad=False)
        self.send('ثبتي', ad=False)
        _, parts = self.send('٠٧٨٠١٢٣٤٥٦٧ ناصريه سوق الشيوخ كرمه بني سعيد', ad=False)
        self.assertNotIn('جوزي', self.text(parts))
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_picked_model_by_feminine_colour_does_not_get_the_list_again(self):
        self.start()
        self.products[:] = [dict(CATALOG[3], product_id='J1', product_name='قمصلة z', colors='اخضر'),
                            dict(CATALOG[3], product_id='J2', product_name='قمصلة بنفسجي', colors='بنفسجي',
                                 image_url='https://catalog.test/J2.jpg')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.assertIn('قمصلة بنفسجي', self.text(self.send('اريد قمصله عمر ٦/٧', ad=False)[1]))
        _, parts = self.send('هاي\nالخضرا\nعمر ٧ سنين', ad=False)
        self.assertNotIn('قمصلة بنفسجي', self.text(parts))
        self.assertEqual('J1', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])

    def test_waiting_for_an_order_written_in_pieces_is_a_late_delivery(self):
        for text in ('رح يصير٣\nتيام طلب ماكو', 'صالي ٣\nتبام\nمن طالب منكم',
                     'لا\nماكوو\nاي طلب\nصالي ٣\nتيام\nطال طلب', 'صارلي 3 ايام طلبي ماكو'):
            self.assertTrue(late_delivery_complaint(text), text)
        self.assertFalse(late_delivery_complaint('اكو توصيل لو ماكو'))
        for text in ('صارلي 3 ايام اريد اطلب منكم', 'طول الطفل 90', 'اي طلب يوصل للبصرة؟'):
            self.assertFalse(late_delivery_complaint(text), text)

    def test_two_children_quote_asks_no_colour_when_there_is_only_one(self):
        for colors, asked in (('اخضر', False), ('اخضر، بيج', True)):
            with self.subTest(colors):
                self.tearDown()
                self.setUp()
                self.start()
                self.products[:] = [dict(CATALOG[3], product_id='J1', product_name='قمصلة z', colors=colors)]
                self.focus_on('J1')
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
                _, parts = self.send('٦و٧\nسنه', ad=False)
                text = self.text(parts)
                self.assertIn('متوفر لكل طفل', text)
                self.assertEqual(asked, 'يا ألوان' in text, text)
                if not asked:
                    self.assertIn('أثبتلج القطعتين؟', text)
                    self.send('اي', ad=False)
                    self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
                    cart = self.entry.store.snapshot(self.scope)['data']['cart']
                    self.assertEqual(['6 سنوات', '7 سنوات'], sorted(line['size'] for line in cart), cart)
                    self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_refused_tracksuit_keeps_the_jacket_and_books_it(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    audience='children', size_system='age', selection_mode='age', image_urls=[],
                    age_min_months=48, age_max_months=120)
        self.products[:] = [
            dict(base, product_id='B1', product_name='قمصلة مدرسة', product_type='outerwear', colors='اسود، نيلي', sizes='من 5 الى 10 سنة',
                 price='17000', image_url='https://catalog.test/B1.jpg'),
            dict(base, product_id='G1', product_name='قمصلة خضراء', product_type='outerwear', colors='اخضر', sizes='من 4 الى 9 سنة',
                 price='18000', image_url='https://catalog.test/G1.jpg'),
            dict(base, product_id='T1', product_name='تراك 3 قطع', product_type='tracksuits', colors='رصاصي، اسود', sizes='من 6 الى 14 سنة',
                 price='16000', image_url='https://catalog.test/T1.jpg'),
            dict(base, product_id='T2', product_name='تراك سحاب', product_type='tracksuits', colors='وردي', sizes='من 6 الى 12 سنة',
                 price='12000', image_url='https://catalog.test/T2.jpg')]
        self.focus_on('B1')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.send('عمر تسع سنوات', ad=False)
        self.seed('شوفي قمصلة خضراء وتراك 3 قطع، يا موديل منهم يعجبج؟', offered_match_ids=['G1', 'T1'])
        self.seed('سعر التراك الـ 3 قطع 16 ألف عيوني 🌷', 'يعجبج نثبته باللون الرصاصي لو الأسود؟')
        _, parts = self.send('لاماريد التراك فقط قمصله', ad=False)
        self.assertNotIn('تراك', self.text(parts))
        self.assertFalse([p for p in parts if p.get('product_id') in {'T1', 'T2'}])
        self.assertEqual('G1', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])
        # The model answers with a booking that does not exist: ask for the details, never «ثواني وأرجعلج».
        self.entry.responses.writer = lambda _: [dict(type='text', text='تم تثبيت حجزج عيوني.')]
        result, parts = self.send('شكرا جزيلا\nأنطيك العنوان والرقم', ad=False)
        self.assertEqual('continue', result['action'], result)
        self.assertIn('رقم الموبايل والعنوان', self.text(parts))
        self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def test_two_wanted_colours_say_which_is_sold_out_before_the_address(self):
        self.counted_jacket()
        self.send('عمر ٣ سنوات', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='الألوان وردي، كريمي، أحمر. دزّيلي العنوان الكامل ورقم الموبايل.')]
        for text in ('اريد الاحمر\nوالكريمي', 'اريد كريمي واحمر'):
            reply = self.text(self.send(text, ad=False)[1])
            self.assertIn('الأحمر لعمر 3 سنوات مخلص', reply)
            self.assertIn('كريمي', reply)
            self.assertNotIn('العنوان', reply)
        self.assertNotIn('مخلص', self.text(self.send('اريد كريمي ووردي', ad=False)[1]))

    def test_only_colour_left_for_the_age_is_named_before_the_address(self):
        for offer in ('', 'قطعتين ب 20 الف'):
            with self.subTest(offer):
                self.tearDown()
                self.setUp()
                self.start()
                self.products[0].update(
                    product_name='تراك ولادي', product_type='tracksuits', stock='متوفر', price='12000', offer=offer,
                    selection_mode='age', sizes='من 5 الى 13 سنة', colors='رصاصي، فستقي',
                    variant_stock=[dict(color='فستقي', size='156 شهر', quantity=4), dict(color='رصاصي', size='96 شهر', quantity=3)])
                self.focus_on(self.products[0]['product_id'])
                asked = []
                photos = self.entry.responses.product_photos
                self.entry.responses.product_photos = lambda product, colors, **kw: (
                    asked.append(list(colors)), photos(product, colors, **kw))[1] if photos else []
                self.entry.responses.writer = lambda _: [dict(type='text', text='عيوني، دزّيلي العنوان الكامل ورقم الموبايل حتى أثبتلج الحجز 🌷')]
                self.decide.return_value = dict(intent='buy', changes=[])
                said = self.text(self.send('متوفر قياس عمر 13 سنه', ad=False)[1])
                said += self.text(self.send('لا بس وحدة ثبتيها' if offer else 'اي اريده ثبتي', ad=False)[1])
                self.assertIn('العنوان', said)
                self.assertIn('فستقي', said.split('العنوان')[0], said)
                self.assertNotIn('رصاصي', said)
                self.assertEqual(1, said.count('المتوفر لعمر 13 سنة'), said)

    def test_asking_for_a_person_goes_to_staff_without_a_word(self):
        for text in ('هل يمكنني الدردشة مع شخص ما؟', 'اريد احچي ويه مسؤول', 'ممكن اتواصل مع صاحب المحل',
                     'اريد موظفة حقيقية ترد عليه'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts = self.send(text, ad=False)
                self.assertEqual(('human', 'customer_requested_human'), (result['action'], result['reason']))
                self.assertEqual([], parts)
                self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])
        for text in ('اريد احجز لشخص ثاني', 'اتواصل وياكم باجر', 'اريد واحد مع التراك', 'ممكن واحد بيج',
                     'هل يمكنك إخباري بالمزيد عن إعلانك؟', 'المندوب شخص محترم'):
            self.assertFalse(sales_playbook.human_requested(text), text)

    def test_kut_city_is_not_a_coat(self):
        for text in ('توصيل للكوت', 'شكد توصيل كوت', 'كوت الحي قرب الجامع', 'الكوت شارع النهر'):
            self.assertEqual([], catalog_profile.query_types(text), text)
        for text in ('اريد كوت ولادي', 'بيش الكوت وشكد التوصيل', 'اي كوت هيج عمر ماكو؟', 'يعني الكوت الاحمر ممتوفر'):
            self.assertEqual(['outerwear'], catalog_profile.query_types(text), text)

    def test_address_after_an_unanswered_colour_says_which_is_sold_out(self):
        self.counted_jacket()
        self.send('عمر ٣ سنوات', ad=False)
        self.seed('تدللين عيوني')
        writer = lambda _: [dict(type='text', text='تحبين أشوفلج لون أو قياس ثاني متوفر يناسبج؟')]
        self.entry.responses.writer = writer
        reply = self.text(self.send('اريد الاحمر والكريمي\nكوت الحي قرب الجامع\n07801234567', ad=False)[1])
        self.assertIn('الأحمر لعمر 3 سنوات مخلص', reply)
        self.assertIn('كريمي', reply)
        self.assertNotIn('مخلص', self.text(self.send('كوت الحي قرب الجامع 07801234567', ad=False)[1]))
        # The colour was asked while the bot was silent; only the address reaches it now.
        self.tearDown()
        self.setUp()
        self.counted_jacket()
        self.send('عمر ٣ سنوات', ad=False)
        self.entry.responses.writer = writer
        with patch.object(Responses, '_color_gone', lambda *a, **k: None):
            self.send('الاحمر والكريمي', ad=False)
        self.assertIn('الأحمر لعمر 3 سنوات مخلص', self.text(self.send('كوت الحي قرب الجامع\n07801234567', ad=False)[1]))

    def test_refusal_after_the_garment_keeps_the_jackets(self):
        self.assertEqual(['tracksuits'], catalog_profile.excluded_types('تراك سود ماريده'))
        for text in ('القمصلة حلوة بس ما اريدها جبيرة', 'اريد قمصله لون الجوزي ماحبه'):
            self.assertEqual(['outerwear'], catalog_profile.query_types(text), text)
        self.start()
        self.products[:] = [
            dict(CATALOG[3], product_id='J1', product_name='قمصلة z', colors='اخضر'),
            dict(CATALOG[3], product_id='J2', product_name='قمصلة', colors='جوزي', image_url='https://catalog.test/J2.jpg'),
            dict(CATALOG[3], product_id='J3', product_name='قمصلة مدرسة', colors='نيلي', image_url='https://catalog.test/J3.jpg'),
            dict(CATALOG[3], product_id='T1', product_name='تراك سحاب', product_type='tracksuits', colors='اسود',
                 image_url='https://catalog.test/T1.jpg')]
        self.focus_on('J1')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.send('عمره ٦ سنوات', ad=False)
        _, parts = self.send('لون الجوزي ماحبه\nاريد غير لون\nتراك سود ماريده', ad=False)
        self.assertEqual(['J3'], [p['product_id'] for p in parts if p['type'] == 'image'], self.text(parts))
        self.assertNotIn('تراك', self.text(parts))

    def booked_green_with_a_black_one_in_stock(self):
        self.tearDown(); self.setUp(); self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', audience='children', sizes='من 4 الى 9 سنة', image_urls=[])
        self.products[:] = [dict(base, product_id='G1', product_name='قمصلة خضراء', colors='اخضر', price='18000',
                                 image_url='https://catalog.test/G1.jpg'),
                            dict(base, product_id='N1', product_name='قمصلة فرو', colors='نيلي، اسود', price='17000',
                                 image_url='https://catalog.test/N1.jpg')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('G1')
        self.send('عمر 8 سنوات', ad=False)
        self.assertEqual('booked', self.send('ثبتها بغداد العامرية شارع المنظمة ' + self.PHONE, ad=False)[0]['action'])

    def picture(self, pid, text=''):
        self.entry.media = lambda *_: dict(status='matched', product_ids=[pid], latest_match=pid, product_id=pid)
        return self.send(text, kind='image', refs=[pid], ad=False)

    def test_only_the_booked_colour_refuses_the_add_on(self):
        def offered():
            self.booked_green_with_a_black_one_in_stock()
            self.products.append(dict(self.products[1], product_id='T1', product_name='سوت', colors='جوزي، احمر', price='17000'))
            order = self.db.execute('SELECT id FROM orders').fetchone()[0]
            self.seed('شوفي وياج (سوت) بلون (جوزي، أحمر)، تحبين أضيفه ويا شحنتج ويا لون تفضلين؟',
                      post_booking_upsell=dict(order_id=order, product_id='T1', price_iqd=17000))
        for turns in (('نعم بس اخضر',), ('بس الاخضر',), ('هذا ردت', 'نعم بس اخضر')):
            with self.subTest(turns=turns):
                offered()
                for message in turns:
                    result, parts = self.send(message, ad=False)
                    self.assertEqual('continue', result.get('action'), result)
                    if message == 'هذا ردت':
                        self.assertRegex(self.text(parts), 'بس قمصلة خضراء.*المسجل، لو .*نضيف وياه سوت؟')
                self.assertIn('طلبج الأول مثبت كما هو', self.text(parts))
        offered()
        self.send('هذا ردت', ad=False)
        self.assertNotIn('طلبج الأول مثبت كما هو', self.text(self.send('ضيفيه بس الاحمر', ad=False)[1]))

    def test_waiting_since_a_weekday_and_a_goodbye_are_heard(self):
        for text in ('من السبت طالبين', 'طلبي لسه موصل شنو السبب', 'من يوم الاحد حاجزة'):
            self.assertTrue(late_delivery_complaint(text), text)
        for text in ('طلبي للموصل', 'من السبت افتح المدرسة', 'توصلون موصل'):
            self.assertFalse(late_delivery_complaint(text), text)
        self.assertEqual(1, len(self.style('اشكرج النور نورج عيوني', 'وبيوتنا مفتوحة الج بأي وقت 🌷')))
        self.assertEqual(1, len(self.style('اسفه ع الزعاج', 'ماكو أي إزعاج أبد 🌷')))

    def test_an_old_order_does_not_keep_a_returning_customer_with_the_old_engine(self):
        from datetime import datetime, timedelta
        from account_app.sales_runtime import live
        self.start()
        import sqlite3
        self.db.execute('CREATE TABLE IF NOT EXISTS menger_deliveries(order_id INTEGER, remote_status TEXT)')
        rows, self.db.row_factory = self.db.row_factory, sqlite3.Row
        self.addCleanup(setattr, self.db, 'row_factory', rows)
        for days, blocked in ((2, True), (17, False)):
            self.db.execute('DELETE FROM orders')
            self.db.execute("INSERT INTO orders(sender_id,store_id,status,created_at) VALUES('x','s','new',?)",
                            ((datetime.now().astimezone() - timedelta(days=days)).isoformat(),))
            self.assertEqual(blocked, bool(live.open_order(self.db, 's', 'x')), days)

    def test_boy_after_the_age_shows_the_shelf_when_every_draft_fails(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    size_system='age', selection_mode='age', image_urls=[])
        self.products[:] = [dict(base, product_id='B1', product_name='تراك ولادي', product_type='tracksuits', audience='boys',
                                 colors='جوزي', sizes='من 1 الى 3 سنوات', price='15000', image_url='https://catalog.test/B1.jpg'),
                            dict(base, product_id='D1', product_name='فستان', product_type='dresses', audience='girls',
                                 colors='وردي', sizes='من 1 الى 3 سنوات', price='10000', image_url='https://catalog.test/D1.jpg')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='الطفل ولد لو بنية؟')]
        self.send('عمره ٢ سنه شنو المتوفر', ad=False)
        from account_app.sales_runtime.cart import Catalog
        responses, version = self.entry.responses, self.entry.store.snapshot(self.scope)['version']
        turn = self.db.execute('SELECT MAX(id) FROM sales_v2_events WHERE scope=?', (self.scope.key,)).fetchone()[0]
        def refused(*_args, **_kwargs):
            raise BackupFailed('primary_reply_failed_after_consultation')
        def write(message):
            context = dict(mode='continue', customer_message=message, facts=[], progress={}, state={}, known_facts={}, question_field='')
            with patch.object(responses, 'validate_parts', side_effect=ValueError('reply.question: unrelated')), \
                    patch('account_app.sales_runtime.response.consult', refused):
                return responses.write(context, responses.catalog_loader(self.scope.store), self.scope, turn, version)
        with patch.object(responses, 'recover_wording', return_value=None):
            parts = write('ولد')
            self.assertEqual(['B1'], [p['product_id'] for p in write('تركات اطفال ولاديه عمر ٢ سنه') if p['type'] == 'image'])
            self.assertEqual(['B1'], [p['product_id'] for p in parts if p['type'] == 'image'])
            with self.assertRaises(Exception):
                write('ليش التوصيل غالي؟')

    def test_the_fur_on_the_card_is_never_denied(self):
        from account_app.sales_runtime.checkout_net import fur_is_recorded
        said = lambda text, **card: fur_is_recorded([dict(type='text', text=text)], card)[0]['text']
        self.assertEqual('عيوني القمصلة قماشها تركي دافي ومبطن فرو.',
                         said('عيوني القمصلة قماشها تركي دافي بس ما بيها فرو.', lining='مبطن فرو'))
        self.assertEqual('قماش تركي دافي ومبطن فرو، تحبين؟', said('قماش تركي دافي بدون فرو، تحبين؟', lining='مبطن فرو'))
        for card in (dict(lining='لا'), dict(lining='بدون فرو'), {}):
            self.assertIn('ما بيها فرو', said('ما بيها فرو', **card))

    def test_tracksuits_misspelled_are_understood(self):
        from account_app import catalog_profile
        self.assertEqual(['tracksuits'], catalog_profile.query_types('تركات اطفال بناتيه'))
        for text in ('تركت الطلب', 'ماركات', 'تركي'):
            self.assertEqual([], catalog_profile.query_types(text), text)

    def test_the_add_on_is_priced_from_its_own_card(self):
        self.booked_green_with_a_black_one_in_stock()
        self.products.append(dict(self.products[1], product_id='T1', product_name='تراك 3 قطع', colors='رصاصي، اسود',
                                  price='16000', product_type='tracksuits', image_url='https://catalog.test/T1.jpg'))
        order = self.db.execute('SELECT id FROM orders').fetchone()[0]
        self.seed('شوف وياك (تراك 3 قطع) بلون (رصاصي، أسود) بـ16 ألف، تحب أضيفه ويا شحنتك ويا لون تفضل؟',
                  post_booking_upsell=dict(order_id=order, product_id='T1', price_iqd=16000))
        self.entry.responses.writer = lambda _: [dict(type='text', text='سعر التراك 18 ألف عيوني.')]
        self.send('لا مو هاي القمصلة اللي ناشريها اني رايدها مو التراك', ad=False)
        said = self.text(self.send('التراك شكد سعره هذا اللون', ad=False)[1])
        self.assertIn('16 ألف', said)
        self.assertNotIn('سعر التراك 18', said)
        said = self.text(self.send('يعني شكد يصير مع التوصيل القطعتين', ad=False)[1])
        self.assertIn('39 ألف', said)

    def test_a_picture_of_another_piece_after_booking_asks_instead_of_guessing(self):
        for words in ('هاي ردت', 'عمري اريد هاي سوده', 'نفس هاي'):
            for answer, said in (('بدالها', 'تبديل'), ('وياها', 'إضافة')):
                with self.subTest(words=words, answer=answer):
                    self.booked_green_with_a_black_one_in_stock()
                    before = self.db.execute('SELECT order_items FROM orders').fetchall()
                    self.picture('N1')
                    text = self.text(self.send(words, ad=False)[1])
                    self.assertRegex(text, 'قمصلة فرو.*المسجل هسه: قمصلة خضراء.*بداله لو وياه؟')
                    text = self.text(self.send(answer, ad=False)[1])
                    self.assertRegex(text, said + '.*بعده ما مسجل')
                    self.assertEqual(before, self.db.execute('SELECT order_items FROM orders').fetchall())
                    self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

    def test_the_booked_piece_or_a_price_question_is_not_a_swap(self):
        for pid, words in (('G1', 'هاي ردت'), ('N1', 'هاي بيش'), ('N1', 'هاي وصلت غلط')):
            with self.subTest(words=words, pid=pid):
                self.booked_green_with_a_black_one_in_stock()
                self.picture(pid)
                self.assertNotIn('بداله لو وياه', self.text(self.send(words, ad=False)[1]))

    def test_ok_after_a_late_order_apology_is_not_congratulated(self):
        self.booked_green_with_a_black_one_in_stock()
        self.seed('حقج علينا، هسه نتابع طلبج ويا شركة التوصيل ونرجعلج 🌷')
        self.assertNotRegex(self.text(self.send('ماشي', ad=False)[1]), 'العافية|نورت')

    def test_a_yes_while_the_address_is_missing_is_reminded_of_it(self):
        line = dict(line_id='l1', product_id='P1', color='رصاصي', age_months=108, size_system='age')
        asked = [dict(type='text', text='دزيلي العنوان ورقم الموبايل', question_field='contact.details')]
        for message in ('تم', 'لون رصاصي اريد'):
            parts = self.style(message, 'صار عيوني، بانتظار التفاصيل.', ages=[108], recent=asked,
                               state=dict(cart=[line], checkout_prompt=dict(x=1)))
            self.assertEqual('contact.details', parts[-1].get('question_field'), message)
        self.assertEqual(1, len(self.style('شنو القماش', 'قماشه تركي.', ages=[108], recent=asked, state=dict(cart=[line]))))
        self.assertNotIn('مضبوط', self.text(self.style('80', 'كلش يرهم وياج ومضبوط لقياسج', ages=[108])))

    def test_a_delivery_question_is_not_answered_with_the_age_again(self):
        asked = [dict(type='text', text='شكد عمر الطفل حتى أشوفلك القياس؟')]
        parts = self.style('شكد التوصيل للديوانية', 'التوصيل للديوانية 5 آلاف.', 'شكد عمر الطفل حتى أشوف قياسه؟', recent=asked)
        self.assertEqual(['التوصيل للديوانية 5 آلاف.'], [p['text'] for p in parts])
        self.assertIn('عمر', self.text(self.style('شكد التوصيل', 'التوصيل 5 آلاف.', 'شكد عمر الطفل حتى أشوف قياسه؟')))

    def test_a_colour_that_is_not_in_the_saved_order_is_never_called_booked(self):
        self.start()
        base = dict(CATALOG[0], ad_ids=[], variant_stock=[], stock='متوفر', status='active', related_product_ids=[],
                    product_type='outerwear', audience='children', sizes='من 4 الى 9 سنة')
        self.products[:] = [dict(base, product_id='G1', product_name='قمصلة خضراء', colors='اخضر', price='18000',
                                 image_url='https://catalog.test/G1.jpg', image_urls=[])]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('G1')
        self.send('عمر 8 سنوات', ad=False)
        self.assertEqual('booked', self.send('ثبتها بغداد العامرية شارع المنظمة ' + self.PHONE, ad=False)[0]['action'])
        order = self.db.execute('SELECT id FROM orders').fetchone()[0]
        scope = self.scope
        turn = self.db.execute('SELECT MAX(id) FROM sales_v2_events WHERE scope=?', (scope.key,)).fetchone()[0]
        checked = lambda text: self.text(self.entry.responses._consistent(scope, turn, [dict(type='text', text=text)]))
        self.assertEqual(order, self.entry.store.snapshot(scope)['data']['order_id'])
        for claim in ('تدللين ثبتنالكم السودة قياس 8 سنوات وطلبكم مسجل كامل', 'القمصلة باللون الأسود ثبتناها الج'):
            self.assertIn('التبديل بعده ما مسجل', checked(claim))
            self.assertIn('أخضر', checked(claim))
        for true in ('طلبج مثبت بالأخضر', 'الأسود مخلص عيوني', 'نثبتلج الأسود بداله؟'):
            self.assertNotIn('التبديل', checked(true))

    def test_piece_named_after_booking_is_never_called_unavailable(self):
        self.start()
        self.send('هلو', ad=False)
        snap = self.entry.store.snapshot(self.scope)
        self.entry.store.apply(self.scope, 'booked', snap['version'], {}, lambda st: st.update(order_id=77) or {})
        event = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
        with patch.object(Responses, 'options_for_need', lambda *a, **k: ([], True)):
            result = self.entry._continue_after_unresolved_photo(self.scope, event)
        self.assertEqual(('human', 'booked_cart_requires_order_change_service'), (result['action'], result['reason']))

    def two_colour_tracksuit(self):
        self.start()
        self.products[:] = [dict(CATALOG[3], product_id='T3', product_name='تراك 3 قطع', product_type='tracksuits',
                                 colors='رصاصي، اسود', sizes='من 6 الى 14 سنة', price='16000')]
        self.focus_on('T3')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]

    def test_colour_given_per_child_is_not_asked_again(self):
        self.two_colour_tracksuit()
        text = self.text(self.send('الأسود قياس ١٢ سنه\nالأبيض قياس ٧ سنوات', ad=False)[1])
        self.assertIn('أبيض لعمر 7 سنوات ما متوفر', text)
        text = self.text(self.send('الرصاصي عمر ٧ سنوات\nالأسود عمر ١٢ سنه', ad=False)[1])
        self.assertNotIn('يا ألوان', text)
        self.assertIn('رصاصي لعمر 7 سنوات وأسود لعمر 12 سنة، تحبين أثبتلج القطعتين؟', text)
        self.send('اي', ad=False)
        self.assertEqual('booked', self.send('بغداد حي الجامعة قرب المركز 07801234567', ad=False)[0]['action'])
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual({('رصاصي', '7 سنوات'), ('أسود', '12 سنة')}, {(l['color'], l['size']) for l in cart})

    def test_customer_who_will_come_back_is_not_pushed(self):
        for text in ('لا اريد تراك فقط\nماشي بس أشاور الأهل و ارجعلج جواب', 'إني بالدوام\nخلي أنزل للبيت وراسلكم',
                     'خلي ارسل موديل للبيت وانطيك خبر'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.two_colour_tracksuit()
                self.send('عمر ٨ سنوات', ad=False)
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين. دزّيلي العنوان الكامل ورقم الموبايل؟')]
                reply = self.text(self.send(text, ad=False)[1])
                self.assertIn('راسلينا', reply)
                self.assertNotIn('العنوان', reply)
                self.assertNotIn('؟', reply)
        for text in ('اذا ما عجبتني ارجعها', 'المندوب ما وصل ارجعلكم', 'أشاور الأهل، بس شكد التوصيل', 'ثبتيها وارجعلج'):
            self.assertFalse(intent_rules.will_return(text), text)

    def test_one_child_with_the_article_before_age_is_one_child(self):
        for text, ages in (('العمر 7 سنة', [7]), ('العمر ٩ سنه', [9]), ('العمر سنتين', [2]), ('العمر سنة', [1]),
                           ('العمر 7 سنة\nوالثاني 9 سنة', [7, 9])):
            self.assertEqual(ages, product_variants.child_ages(text), text)
        self.two_colour_tracksuit()
        text = self.text(self.send('العمر 7 سنة', ad=False)[1])
        self.assertNotIn('لكل طفل', text)

    def test_price_the_customer_assumes_is_corrected(self):
        self.two_colour_tracksuit()
        self.send('رصاصي عمر ٨ سنوات', ad=False)
        text = self.text(self.send('يعني والتوصيل 19 الف', ad=False)[1])
        self.assertIn('المجموع مع التوصيل 21 ألف: القطعة 16 ألف والتوصيل 5 آلاف', text)
        text = self.text(self.send('ماشي اريده بس على 14 اذا ماكو زحمة', ad=False)[1])
        self.assertIn('16 ألف', text)
        result = self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)[0]
        self.assertNotEqual('booked', result['action'])
        for text in ('اريده على ١٠ بالشهر', 'اريده على 10 سنوات', 'اريد على عمر 10', 'اريد على 10'):
            self.assertIsNone(negotiation.request(text), text)

    def test_goodbye_naming_cities_is_not_an_address(self):
        self.two_colour_tracksuit()
        self.send('رصاصي عمر ٨ سنوات', ad=False)
        text = self.text(self.send('اني من بغداد وحاليا بالبصرة فد ٣ ايام  وارجع واراسلكم', ad=False)[1])
        self.assertIn('راسلينا', text)
        self.assertFalse(self.entry.store.snapshot(self.scope)['data']['contact'].get('address'))

    def test_return_worry_before_buying_is_answered(self):
        button = 'هل يمكنني إرجاع القطعة إذا لم تناسبني؟'
        for text in (f'ما هي المدة الزمنية للتوصيل إلى محافظتي؟\n{button}\n{button}', 'واذا طلعت كبيره',
                     'زين اذا معجبني\nاعطي بس فلوس التوصيل\nوما اخذهن\nعادي؟؟'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.two_colour_tracksuit()
                policy = self.entry.responses.policy_loader
                self.entry.responses.policy_loader = lambda sid: {**policy(sid), 'delivery_time': 'خلال يومين'}
                result, parts = self.send(text, ad=False)
                self.assertEqual('continue', result['action'])
                self.assertIn('بدون ما تدفعين ولا دينار حتى أجور التوصيل', self.text(parts))
                self.assertEqual('المدة' in text, 'خلال يومين' in self.text(parts))
        for text in ('طلعت كبيره', 'وصلني الطلب واذا طلع كبير ارجعه', 'اريد ارجاع القطعة'):
            self.assertTrue(exchange_or_return_request(text), text)
            self.assertFalse(prepurchase_return_question(text), text)

    def test_child_height_and_shop_place_topics(self):
        self.assertNotIn('length', sales_answers.topics('ثلاث سنوات بس طوله الطفل ٩٦ سم ووزنه ١٧ كيلو'))
        self.assertIn('length', sales_answers.topics('شكد طوله'))
        self.assertIn('length', sales_answers.topics('الفستان طوله ٩٦ لو اقصر'))
        for text in ('عنوانكم وين', 'وين مكانكم'):
            self.assertIn('location', sales_answers.topics(text), text)
        self.two_colour_tracksuit()
        self.send('رصاصي عمر ٨ سنوات', ad=False)
        self.assertIn('المجموع مع التوصيل 21 ألف', self.text(self.send('اذا هي والتوصيل ١٦ اريد وحده', ad=False)[1]))

    def test_wrong_mobile_number_is_named_not_promised_a_booking(self):
        self.two_colour_tracksuit()
        self.send('رصاصي عمر ٨ سنوات', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='صار، هسه أثبتلج الطلب ونجهزه إلج')]
        for text in ('08912345678\nبغداد الكرادة قرب الساحة', 'دزيته', '،'):
            reply = self.text(self.send(text, ad=False)[1])
            self.assertIn('الرقم 08912345678 بيه غلط', reply, text)
            self.assertNotIn('نجهزه', reply)
        contact = self.entry.store.snapshot(self.scope)['data']['contact']
        self.assertFalse(contact.get('phone'))
        self.assertNotIn('0891', contact['address'])
        self.assertEqual('booked', self.send('07801234567', ad=False)[0]['action'])
        for text in ('07701234567', '7701234567', '+964 770 123 4567', 'سعره 18000', 'محلة 715 زقاق 12'):
            self.assertEqual('', contact_rules.wrong_phone(text), text)
        self.assertEqual('0770123456', contact_rules.wrong_phone('0770123456'))

    def test_one_colour_completes_every_waiting_piece(self):
        for answer in ('اللون الأسود', 'اسود كلهن'):
            with self.subTest(answer):
                self.tearDown()
                self.setUp()
                self.two_colour_tracksuit()
                changes = [dict(new_line=True, values=dict(product_id='T3', quantity=1, size=f'{age} سنوات', size_system='legacy')) for age in (8, 10, 12)]
                self.decide.return_value = dict(intent='buy', changes=changes)
                result, parts = self.send('رايد ثلاثة القياس 8/ 10 /12 بغداد الكرادة قرب الساحة 07801234567', ad=False)
                self.assertTrue(result.get('held_for_color') or result['action'] == 'booked', result)
                self.assertIn('القطع الثلاث', self.text(parts))
                self.decide.return_value = dict(intent='continue')
                result, parts = self.send(answer, ad=False)
                self.assertEqual('booked', result['action'])
                row = self.db.execute('SELECT status, order_items FROM orders').fetchone()
                self.assertEqual('new', row[0])
                self.assertEqual({'أسود'}, {item['color'] for item in json.loads(row[1])})

    def test_two_colours_split_the_waiting_pair(self):
        for answer, status in (('رصاصي واسود', 'new'), ('رصاصي\nواسود', 'new')):
            with self.subTest(answer):
                self.tearDown()
                self.setUp()
                self.two_colour_tracksuit()
                self.send('متوفر 8 سنوات', ad=False)
                self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                    product_id='T3', quantity=2, size='8 سنوات', size_system='legacy'))])
                self.send('رايد قطعتين 8 سنوات', ad=False)
                self.decide.return_value = dict(intent='buy')
                self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
                total = self.db.execute('SELECT total_amount FROM orders').fetchone()[0]
                self.decide.return_value = dict(intent='continue')
                self.assertEqual('booked', self.send(answer, ad=False)[0]['action'])
                row = self.db.execute('SELECT status, order_items, total_amount FROM orders').fetchone()
                self.assertEqual((status, total), (row[0], row[2]))
                self.assertEqual([('رصاصي', 1, '8 سنوات'), ('أسود', 1, '8 سنوات')],
                                 [(i['color'], i['quantity'], i['size']) for i in json.loads(row[1])])
                self.assertEqual(2, len(self.entry.store.snapshot(self.scope)['data']['cart']))

    def test_customer_waiting_for_an_unrecorded_order_reaches_staff(self):
        for text in ('مرحبا اشو موصل طلبي', 'حبي اني حجزت هاي وكلتيلي باجر يوصلج لحد هسه موصل',
                     'ليش ما يوصل البريد\nكل يوم يكول اليوم باجر', 'يعني صار يومين', 'هو طلع الطلب من يمكم'):
            self.assertTrue(late_delivery_complaint(text), text)
        for text in ('موصل', 'شكد التوصيل للموصل', 'ليش ما يوصل التوصيل لاربيل', 'اذا طلبت اليوم شوكت يوصل',
                     'عمره صار يومين', 'هو طلع مو نفس اللون'):
            self.assertFalse(late_delivery_complaint(text), text)

    def test_garment_missing_for_one_age_is_not_swapped_for_a_dress(self):
        self.two_colour_tracksuit()
        self.products.append(dict(CATALOG[1], product_id='D9', product_name='فستان كروهات', product_type='dresses',
                                  colors='احمر', sizes='من 1 الى 6 سنوات', price='11000'))
        reply = self.text(self.send('شلون سعر التراك عمر سنتين وعمر 8 سنوات', ad=False)[1])
        self.assertNotIn('فستان', reply)
        self.assertIn('مخلص حالياً لعمر سنتين', reply)
        self.assertIn('تراك 3 قطع', reply)
        self.assertNotIn('لكل طفل', self.text(self.send('رايده ٣ قطع وحده عمر 8 سنوات و٢ عمر سنتين', ad=False)[1]))

    def test_wish_without_a_picture_is_asked_which_model(self):
        for text in ('عايز الطلب\nده', 'اريد هذا', 'اريد اطلب'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدلل أخي، دزلي صورة الموديل وشكد العمر؟')]
                result, parts = self.send(text, ad=False)
                self.assertEqual('continue', result['action'])
                self.assertIn('يا موديل', self.text(parts))
                self.assertEqual(0, self.pending())

    def test_nudge_after_a_follow_up_promise_stays_with_staff(self):
        for text in ('الوو', 'وينكم', 'هذا طلبي', 'شصار عيني', '؟'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                self.assertIn('نتابع طلب', self.text(self.send('يعني صار يومين', ad=False)[1]))
                result, parts = self.send(text, ad=False)
                self.assertEqual(('human', 'human'), (result['action'], self.mode()))
                self.assertEqual('', self.text(parts))
        self.tearDown()
        self.setUp()
        self.start()
        self.send('يعني صار يومين', ad=False)
        self.assertEqual('continue', self.send('شكد التوصيل', ad=False)[0]['action'])
        self.assertEqual('continue', self.send('الوو', ad=False)[0]['action'])
        self.tearDown()
        self.setUp()
        self.start()
        self.assertEqual('continue', self.send('الوو', ad=False)[0]['action'])

    def test_address_on_the_same_number_asks_for_the_unseen_phone(self):
        self.start()
        self.two_colour_tracksuit()
        self.send('متوفر 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='T3', quantity=1, size='8 سنوات', size_system='legacy', color='أسود'))])
        self.send('ثبتي الاسود 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        reply = self.text(self.send('بغداد الكرادة قرب الساحة عله نفس الرقم هذه\nشگد تصير ويه التوصيل', ad=False)[1])
        self.assertIn('رقم الموبايل', reply)
        self.assertIn('ألف', reply)
        self.assertNotIn('نفس', self.entry.store.snapshot(self.scope)['data']['contact'].get('address', ''))

    def test_go_ahead_and_book_is_asked_for_the_delivery_details(self):
        self.start()
        self.two_colour_tracksuit()
        self.send('متوفر 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='T3', quantity=1, size='8 سنوات', size_system='legacy', color='أسود'))])
        self.send('اريد الاسود 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني، كل الهلا بيج 🌷')]
        self.assertRegex(self.text(self.send('تمام\nيلله ثبتي', ad=False)[1]), 'رقم الموبايل|العنوان')

    def test_wrong_piece_received_and_formal_late_order_reach_staff(self):
        for text in ('للاسف ماجاني نفس الصورة\nجاني لون بنفسجي', 'اشون تجيني بنفسجي', 'جتني مو مثل الصورة'):
            self.assertTrue(intent_rules.exchange_or_return_request(text), text)
        for text in ('اخاف يجيني مو مثل الصورة', 'يجيني نفس الصورة؟', 'اذا ما يجيني نفس اللون ارفضه', 'شلون يوصلني الطلب',
                     'القمصلة جاهزة لون ازرق'):
            self.assertFalse(intent_rules.exchange_or_return_request(text), text)
        self.assertTrue(late_delivery_complaint('ارجوا الاجابه\nاين الطلب لم يصل\nماهو السبب'))
        self.assertFalse(late_delivery_complaint('اذا الطلب لم يصل شنو اسوي'))

    def test_end_of_the_month_is_not_a_child_age(self):
        from account_app import product_variants
        for text in ('جعب شهر', 'لا والله مو هسه\nجعب شهر\nشنو السعر', 'اخر الشهر اطلب', 'نهاية الشهر'):
            self.assertEqual((None, []), (product_variants.child_age(text), product_variants.child_ages(text)), text)
        self.assertAlmostEqual(1 / 12, product_variants.child_age('عمره شهر'))
        self.assertEqual([1.25], product_variants.child_ages('عمره سنة و3 اشهر'))
        self.assertTrue(intent_rules.will_return('لا والله مو هسه\nجعب شهر'))

    def test_promised_follow_up_is_recorded_for_staff(self):
        for words, count in (('راح نرجع نرتب ويه المندوب حتى يوصل الطلب.', 1),
                             ('حولت المشكلة هسة لقسم المتابعة حتى يتواصلون وياك.', 1),
                             ('المندوب راح يتصل بيك قبل لا يوصل.', 0)):
            with self.subTest(words):
                self.tearDown()
                self.setUp()
                self.start()
                self.entry.responses.writer = lambda _, w=words: [dict(type='text', text=w)]
                self.assertEqual('continue', self.send('صار عندي ظرف واني بالمستشفى', ad=False)[0]['action'])
                self.assertEqual((count, 'active'), (self.pending(), self.mode()))
        self.assertTrue(late_delivery_complaint('العفو كان عندي ظرف اني ما رفضت الطلب'))

    def test_delivery_time_with_the_phone_still_missing_asks_for_it(self):
        self.start()
        self.two_colour_tracksuit()
        self.send('متوفر 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='T3', quantity=1, size='8 سنوات', size_system='legacy', color='أسود'))])
        self.send('ثبتي الاسود 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        self.send('بغداد الكرادة قرب الساحة', ad=False)
        self.entry.responses.writer = lambda _: [dict(type='text', text='التوصيل خلال 24 ساعة إلى يومين بالكثير.')]
        self.assertIn('رقم الموبايل', self.text(self.send('تمام\nشوكت توصل', ad=False)[1]))

    def brown_and_green_jackets(self):
        base = dict(CATALOG[0], product_type='outerwear', audience='children', status='active', stock='متوفر', variant_stock=[])
        self.products[:] = [
            dict(base, product_id='J1', product_name='قمصلة', colors='بني', price='12000', size_system='age',
                 selection_mode='age', sizes='72 إلى 84 أشهر', age_min_months=72, age_max_months=84),
            dict(base, product_id='J2', product_name='قمصلة خضراء', colors='اخضر', price='18000', size_system='legacy',
                 selection_mode='age', sizes='من 4 الى 9 سنة', age_min_months=48, age_max_months=108),
            dict(base, product_id='J3', product_name='قمصلة كروهات', colors='ازرق احمر', price='12000', size_system='legacy',
                 selection_mode='age', sizes='من 4 الى 12 سنة', age_min_months=48, age_max_months=144)]
        self.focus_on('J1')

    def test_a_colour_and_an_age_for_each_piece_is_quoted_and_booked(self):
        self.start()
        self.brown_and_green_jackets()
        reply = self.text(self.send('تمام لعد اريد الجوزي ٦ والخضرة ٥\nسنوات', ad=False)[1])
        self.assertIn('30 ألف', reply)
        self.assertIn('جوزي لعمر 6 سنوات وأخضر لعمر 5 سنوات', reply)
        self.send('اي', ad=False)
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual([('J1', 'جوزي'), ('J2', 'أخضر')], [(i['product_id'], i['color']) for i in cart])
        self.assertEqual('booked', self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)[0]['action'])

    def test_coloured_ages_reads_only_a_colour_beside_each_age(self):
        from account_app.sales_runtime.second_item import coloured_ages
        self.assertEqual([('أزرق', 5.0), ('أحمر', 6.0)], coloured_ages('الازرق ٥\nوالاحمر ٦ سنوات'))
        for text in ('اريد ٢ ازرق و ٣ احمر', 'الاسود 12 الف والاحمر 5', 'احمر ٦', 'اسود 6 احمر 6', 'عمر 5 و 6'):
            self.assertEqual([], coloured_ages(text), text)

    def test_a_span_of_two_ages_counts_as_a_known_age(self):
        from account_app.sales_runtime.consistency import known_ages
        self.assertEqual([144], known_ages({}, ['دزلي صور', 'متوفر عمر ١١ الى ١٢ سنة']))
        self.assertEqual([], known_ages({}, ['القياسات من 4 الى 12 سنة']))

    def test_album_answer_names_the_age_each_model_lacks(self):
        from account_app.sales_runtime.wording import fact_recovery_parts
        item = dict(photo_number=1, product_id='J2', name='قمصلة خضراء', stock='available', price_summary='القطعة بـ 18 ألف',
                    sizes='من 4 إلى 9 سنوات', age_answer='ما متوفر لعمر 3 سنوات، قياساته من 4 إلى 9 سنوات')
        other = dict(item, product_id='J4', name='طقم', age_answer='متوفر لعمر 3 سنوات')
        text = self.text(fact_recovery_parts(dict(mode='continue', question_field='photo.reference', amounts={},
                         photo_clarification=dict(matched_products=[item, other], per_model_photos=True))))
        self.assertIn('قمصلة خضراء: ما متوفر لعمر 3 سنوات، قياساته من 4 إلى 9 سنوات.', text)
        self.assertIn('طقم: متوفر لعمر 3 سنوات (القطعة بـ 18 ألف).', text)

    def test_delivery_fee_is_known_to_the_writer_after_a_list_of_models(self):
        self.two_colour_tracksuit()
        seen = []
        self.entry.responses.writer = lambda c: seen.append(c.get('amounts')) or [
            dict(type='text', text='التوصيل {{delivery_fee}} حبيبتي 🌷')]
        outcome = dict(state_version=1, shown_alternatives=['T3'])
        parts = self.entry.responses.album_followup(
            self.scope, 1, outcome, self.entry.load_catalog(self.scope.store), self.entry.policy_loader(self.scope.store),
            'شكد سعر توصيل', [dict(actor='customer', text='شكد سعر توصيل')], [], dict(omit_welcome=True, omit_return_salam=True), ['T3'])
        self.assertEqual({'delivery_fee': 5000}, seen[0])
        self.assertIn('5 آلاف', self.text(parts))

    def test_reason_for_a_refused_order_with_tanween_is_not_a_new_request(self):
        from account_app.sales_runtime.response import refused_order_complaint
        asked = dict(actor='store', text='بلغونا رفضتوا الطلب ممكن اعرف السبب وشنو الخلل؟')
        said = 'المقاس كان كبيرًا جدًا. طلبت لطفل عمره 7 سنوات ووصل يناسب طفلًا عمره 11 سنة'
        self.assertTrue(refused_order_complaint([asked, dict(actor='customer', text=said)]))
        self.assertFalse(refused_order_complaint([asked, dict(actor='customer', text='كبيرا اريد عمر 5')]))

    def test_sulaymaniyah_with_a_final_alif_maqsura_is_a_province(self):
        from account_app import checkout
        self.assertEqual('السليمانية', negotiation.destination('سليمانى رزكارى'))
        self.assertIn('سليمانى', checkout.PROVINCES['السليمانية'])

    def test_another_size_for_the_refused_order_goes_to_staff(self):
        for text in ('عليكم السلام \nمارفضنة الطلب \nبس القياس كبييير \nياريت قياس ازغر',
                     'رفضته لان صغير، اريد قياس اكبر'):
            self.assertTrue(exchange_or_return_request(text), text)
        for text in ('القياس كبير، اريد عمر 8', 'سبب رفضي للطلب المقاس كان كبيرًا جدًا', 'اريد قياس ازغر',
                     'اذا رفضت الطلب لان كبير ممكن قياس ثاني'):
            self.assertFalse(exchange_or_return_request(text), text)
        self.start()
        self.focus_on('J1')
        self.assertEqual('human', self.send('مارفضنة الطلب بس القياس كبييير ياريت قياس ازغر', ad=False)[0]['action'])

    def test_total_covers_the_piece_in_the_cart_and_the_one_just_shown(self):
        for replies, pieces in ((('اي', 'بغداد الكرادة قرب الساحة 07801234567'), 2),
                                (('تمام', 'بغداد الكرادة قرب الساحة 07801234567'), 2),
                                (('بغداد الكرادة قرب الساحة 07801234567', 'اي القطعتين'), 2),
                                (('لا بس الاولى', 'بغداد الكرادة قرب الساحة 07801234567'), 1)):
            with self.subTest(replies):
                self.tearDown()
                self.setUp()
                self.start()
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين.')]
                self.brown_and_green_jackets()
                self.send('عمر ٦ سنوات', ad=False)
                self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                    product_id='J1', quantity=1, age_months=72))])
                self.send('اي اريده وحدة', ad=False)
                self.decide.return_value = dict(intent='continue')
                self.entry.media = lambda *_: dict(status='matched', product_ids=['J2'], latest_match='J2', product_id='J2')
                self.send('هاي ٥ سنوات', kind='image', refs=['b'], ad=False)
                self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
                reply = self.text(self.send('تمام شكد ويا التوصيل', ad=False)[1])
                self.assertIn('30 ألف ومع التوصيل يصير 35 ألف', reply)
                self.assertNotIn('23 ألف', reply)
                for text in replies:
                    self.send(text, ad=False)
                rows = self.db.execute('SELECT order_items FROM orders').fetchall()
                self.assertEqual([pieces], [sum(i['quantity'] for i in json.loads(row[0])) for row in rows])

    def test_two_pieces_agreed_in_words_are_not_booked_as_one(self):
        for replies in (('تمام', 'ديالى المقدادية 07801234567'), ('ديالى المقدادية 07801234567', 'اي القطعتين')):
            with self.subTest(replies):
                self.tearDown()
                self.setUp()
                self.start()
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين.')]
                self.brown_and_green_jackets()
                self.send('عمر ٦ سنوات', ad=False)
                self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                    product_id='J1', quantity=1, age_months=72))])
                self.send('اي اريده وحدة', ad=False)
                self.decide.return_value = dict(intent='continue')
                self.entry.media = lambda *_: dict(status='matched', product_ids=['J2'], latest_match='J2', product_id='J2')
                self.send('هاي ٥ سنوات', kind='image', refs=['b'], ad=False)
                self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
                self.entry.responses.writer = lambda _: [
                    dict(type='text', text='صار تدللين نثبتلج الخضراء قياس 5 سنوات والجوزي قياس 6 سنوات.')]
                self.send('مايخالف خلي وياهة الجوزي\nمرات يلبس مال ٦\nسنوات', ad=False)
                self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين.')]
                for text in replies:
                    self.send(text, ad=False)
                rows = self.db.execute('SELECT order_items FROM orders').fetchall()
                self.assertEqual([['J1', 'J2']], [[i['product_id'] for i in json.loads(row[0])] for row in rows])

    def test_booked_customer_is_answered_after_the_product_card_changed(self):
        self.start()
        self.brown_and_green_jackets()
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين.')]
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='J2', quantity=1, size='5 سنوات', size_system='legacy'))])
        self.entry.media = lambda *_: dict(status='matched', product_ids=['J2'], latest_match='J2', product_id='J2')
        self.send('اريد هاي عمر ٥ سنوات', kind='image', refs=['b'], ad=False)
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        self.decide.return_value = dict(intent='continue')
        self.assertEqual('booked', self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)[0]['action'])
        # Eleven days later the card starts at seven years, and last week's add-on is not what «هاي» means.
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-?', (11 * 86400,))
        self.db.commit()
        next(p for p in self.products if p['product_id'] == 'J2').update(sizes='من 7 الى 9 سنة', age_min_months=84)
        result, parts = self.send('هلو اريد هاي قياس 6 سنه', ad=False)
        self.assertEqual('continue', result['action'], result)
        self.assertNotIn('إضافة', self.text(parts))
        self.assertEqual('active', self.mode())

    def test_second_order_in_one_message_reaches_staff(self):
        self.start()
        self.brown_and_green_jackets()
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين.')]
        for pid, text in (('J2', 'اريد هاي عمر ٥ سنوات'), ('J3', 'شكد هاي')):
            self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                product_id='J2', quantity=1, size='5 سنوات', size_system='legacy'))]) if pid == 'J2' else dict(intent='continue')
            self.entry.media = lambda *_, p=pid: dict(status='matched', product_ids=[p], latest_match=p, product_id=p)
            self.send(text, kind='image', refs=[pid], ad=False)
            self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
            self.decide.return_value = dict(intent='continue')
            if pid == 'J2':
                self.assertEqual('booked', self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)[0]['action'])
        result, _ = self.send('اني اريدهاي قياس 6 سنه. اني من دهوك منطقه مالطا 07801234567', ad=False)
        self.assertEqual(('human', 1), (result['action'], self.pending()), result)

    def test_picture_answer_to_the_colour_question_asks_for_the_name(self):
        self.start()
        self.brown_and_green_jackets()
        self.entry.responses.writer = lambda _: [dict(type='text', text='وصلت عيوني، تدللين.')]
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='J3', quantity=1, size='12 سنة', size_system='legacy'))])
        self.entry.media = lambda *_: dict(status='matched', product_ids=['J3'], latest_match='J3', product_id='J3')
        self.send('اريد هاي عمر ١٢ سنة', kind='image', refs=['a'], ad=False)
        self.decide.return_value = dict(intent='continue')
        self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
        _, parts = self.send('', kind='image', refs=['b'], ad=False)
        self.assertRegex(self.text(parts), 'اكتبيلي اللون.*لو.*؟')
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        self.assertEqual('booked', self.send('الاحمر', ad=False)[0]['action'])

    def test_third_general_menu_goes_to_staff(self):
        self.start()
        self.brown_and_green_jackets()
        for number in range(3):
            self.send('شنو المتوفر', ad=False)
            event = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
            result = self.entry._continue_after_unresolved_photo(self.scope, event)
            self.assertEqual('continue' if number < 2 else 'human', result['action'], (number, result))
        self.assertEqual(1, self.pending())

    def test_promise_of_models_is_replaced_by_the_models(self):
        self.start()
        self.brown_and_green_jackets()
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين هسة جهزتلج الموديلات المناسبة لعمره 🌸')]
        self.send('اريد قمصلة عمر 5 سنوات', ad=False)
        parts = self.entry.responses._keep_model_promise(self.scope, 1, self.entry.responses.writer({}))
        self.assertTrue(any(p.get('type') != 'text' for p in parts), parts)
        self.assertIn('قمصلة', parts[-1]['text'])
        for text in ('صار هسه اشوفلج شنو يعجبج؟', 'تدللين عيوني'):
            kept = [dict(type='text', text=text)]
            self.assertEqual(kept, self.entry.responses._keep_model_promise(self.scope, 1, kept))
        self.products[:] = [dict(p, stock='نفذ') for p in self.products]
        parts = self.entry.responses._keep_model_promise(self.scope, 1, self.entry.responses.writer({}))
        self.assertIn('ما عندي موديل متوفر', parts[-1]['text'])

    def test_model_refused_by_name_is_not_offered_again(self):
        self.start()
        self.brown_and_green_jackets()
        next(p for p in self.products if p['product_id'] == 'J3')['product_name'] = 'قمصلة كاروهات'
        self.entry.responses.product_photos = lambda p, colors: [dict(type='image', url=f"https://images.test/{p['product_id']}")]
        self.send('اريد قمصلة عمر 6 سنوات', ad=False)
        shown = lambda: {p['product_id'] for p, _ in self.entry.responses.options_for_need(
            self.scope, self.entry.load_catalog(self.scope.store), 'اريد قمصلة عمر 6 سنوات', limit=8)[0]}
        self.assertIn('J3', shown())
        self.send('حبيبتي ماريد الكاروهات', ad=False)
        self.assertNotIn('J3', shown())
        self.assertTrue(shown())
        self.send('ماريد البنية اريد الكاروهات', ad=False)
        self.assertIn('J3', shown())
        self.send('ماريد كاروهات', ad=False)
        self.assertNotIn('J3', shown())
        self.send('لا خلص اريد الكاروهات', ad=False)
        self.assertIn('J3', shown())

    def test_no_i_want_them_tomorrow_is_not_a_refusal(self):
        from account_app.sales_runtime.intent import purchase_declined
        for text in ('لا اريدهم باجر\nيوصلن\nمحتاجتهم', 'لا اريدها توصل اليوم'):
            self.assertFalse(purchase_declined(text), text)
        for text in ('لا اريدهم', 'لا اريد', 'ما اريدهم باجر', 'لا اريدهم باجر خلص بطلت'):
            self.assertTrue(purchase_declined(text), text)

    def test_new_list_keeps_the_stated_age_and_refused_garments(self):
        self.start()
        self.brown_and_green_jackets()
        self.send('ما اريد قمصلة', ad=False)
        self.send('عمرها ٧ سنوات', ad=False)
        request = self.entry.responses._browse_request(self.scope, dict(category='sets', categories=['sets']))
        self.assertEqual((7, ['outerwear']), (request['age_years'], request['excluded_categories']))
        request = self.entry.responses._browse_request(self.scope, dict(category='outerwear', categories=['outerwear'], age_years=5))
        self.assertEqual((5, []), (request['age_years'], request['excluded_categories']))
        self.send('زين اريد قمصلة', ad=False)
        self.assertEqual([], self.entry.responses._browse_request(self.scope, {})['excluded_categories'])

    def test_can_i_see_it_with_a_fabric_question_shows_the_named_model(self):
        self.start()
        self.brown_and_green_jackets()
        named = next(p for p in self.products if p['product_id'] == 'J2')
        catalog = self.entry.load_catalog(self.scope.store)
        said = [dict(actor='assistant', text=f"تدللين، {named['product_name']} متوفر لعمر 7 سنوات")]
        find = lambda text: (self.entry.responses._just_named_model(
            catalog, 'J1', text, said + [dict(actor='customer', text=text)], []) or {}).get('product_id')
        for text in ('ممكن اشوفه\nوكم قطعة وشنو قماشه', 'ممكن اشوفه', 'وينه'):
            self.assertEqual('J2', find(text), text)
        for text in ('ممكن اشوفه\nواريد فستان', 'شكد سعره'):
            self.assertIsNone(find(text), text)

    def test_address_that_starts_with_to_basra_is_kept(self):
        from account_app.sales_runtime.contact import declarations
        self.assertEqual(dict(province='البصرة', address='البصرة التحسينيه'), declarations('للبصرة التحسينيه', {}))
        self.assertEqual('بابل', declarations('للحلة', {}).get('province'))
        for text in ('للبصرة شكد التوصيل', 'للبصرة؟', 'للبنات'):
            self.assertEqual({}, declarations(text, {}), text)

    def test_saying_the_order_is_being_booked_without_one_alerts_staff(self):
        for reply, alerts in (('حقج عيوني هسه أثبت الطلب وتوصلج بأقرب وقت', 1), ('هسه أثبت الطلب باسمج؟', 0)):
            with self.subTest(reply):
                self.tearDown()
                self.setUp()
                self.start()
                self.brown_and_green_jackets()
                self.send('شكد سعر القمصلة', ad=False)
                version = self.entry.store.snapshot(self.scope)['version']
                event = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
                self.entry.responses.save(self.scope, 'k', 'r', event, version, [dict(type='text', text=reply)])
                self.assertEqual(alerts, self.pending())

    def checkered_pair(self, colors, chosen):
        self.start()
        self.products[:] = [dict(product_id='K1', store_id=self.products[0]['store_id'], product_name='قمصلة كاروهات',
                                 sizes='من 4 الى 12 سنة', colors='ازرق احمر', price='12000 قطعتين ب 20000',
                                 stock='متوفر', status='active', ad_ids=[])]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني 🌷')]
        self.decide.return_value = dict(intent='continue')
        self.entry.media = lambda *_: dict(status='matched', product_ids=['K1'], product_id='K1')
        self.send('هاي متوفره قياس 4', kind='image', refs=['k0'])
        self.entry.media = lambda *_: dict(status='matched', product_ids=['K1'], product_id='K1',
                                           positions=[dict(product_id='K1', color=color) for color in colors])
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='K1', quantity=2, size='4', color=chosen, size_system='legacy'))])
        self.send('دزيلي اثنين رقم 4', kind='image', refs=['k1', 'k2'])
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        return sorted((line.get('color') or '', line['quantity']) for line in cart)

    def test_two_pictures_in_two_colours_are_one_piece_of_each(self):
        self.assertEqual([('أحمر', 1), ('أزرق', 1)], self.checkered_pair(['أزرق', 'أحمر'], 'أزرق'))
        # The booked total is repeated from the saved order, not from one piece's price.
        self.decide.return_value = dict(intent='buy', changes=[], contact={})
        self.send('07801234567 تكريت / القادسيه / حي الجامعه')
        self.decide.return_value = dict(intent='continue')
        _, parts = self.send('بس الطلب الي ب 25\nثبتي')
        self.assertIn('المجموع 25 ألف مع التوصيل', self.text(parts))
        self.assertIn('أحمر', self.text(parts))

    def test_unread_picture_colours_are_not_guessed(self):
        self.assertEqual([('', 2)], self.checkered_pair([None, None], 'أزرق'))

    def test_missing_size_is_not_followed_by_an_address_request(self):
        self.start()
        self.products[:] = [dict(product_id='K8', store_id=self.products[0]['store_id'], product_name='قمصلة وردي',
                                 sizes='8 سنوات', colors='وردي', price='18000', stock='متوفر', status='active', ad_ids=[])]
        asked = []
        self.entry.responses.writer = lambda x: asked.append(x.get('question_field')) or [
            dict(type='text', text='القياسات المتوفرة 8 سنوات عيوني 🌷')]
        self.entry.media = lambda *_: dict(status='matched', product_ids=['K8'], product_id='K8')
        self.decide.return_value = dict(intent='continue')
        _, parts = self.send('السلام عليكم\nهذة موجوده\nاريد قياس ١٢', kind='image', refs=['k8'])
        self.assertNotIn('العنوان', self.text(parts))
        self.assertFalse([field for field in asked if str(field).startswith('contact.')])

    def test_no_i_want_twelve_years_is_not_a_refusal(self):
        from account_app.sales_runtime.intent import purchase_declined
        self.assertFalse(purchase_declined('لا اريد ١٢ سنة'))
        self.assertTrue(purchase_declined('لا اريد'))

    def test_an_order_the_courier_took_back_goes_to_staff_without_promises(self):
        from account_app.sales_runtime.entrypoint import courier_took_it_back
        for text in ('حبي المندوب مرجع الطلب بدون مااستلمه', 'اريد الطلب دزيه مرة ثانيه'):
            self.assertTrue(courier_took_it_back(text), text)
        self.start()
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني 🌷')]
        result, parts = self.send('السلام عليكم\nهذا المندوب رجع الطلب بدون مااشوفه', ad=False)
        self.assertEqual('exchange_or_return', result.get('reason'), result)
        self.assertFalse(parts)
        self.assertEqual('human', self.mode())

    def test_return_policy_question_is_still_answered(self):
        from account_app.sales_runtime.entrypoint import courier_took_it_back
        for text in ('اذا ما عجبني المندوب يرجع الطلب', 'المندوب يرجعه بدون فلوس', 'هل المندوب رجع الطلب مجانا',
                     'دزيلي صورته مرة ثانية'):
            self.assertFalse(courier_took_it_back(text), text)

    def test_second_delivery_is_never_claimed(self):
        from account_app.sales_runtime.copy_guard import validate_copy
        for text in ('صار تدللين ثبتت إعادتها بنفس بياناتج', 'سجلت يمي يجيج مندوب ثاني',
                     'هسة نتابع الموضوع ونرجع ندزلج الطلب من جديد'):
            with self.assertRaisesRegex(ValueError, 'second delivery'):
                validate_copy([dict(type='text', text=text)], None, dict(order_saved=True))

    def test_one_child_between_two_sizes_is_one_child(self):
        from account_app import product_variants
        for text in ('عمره 6 سنه وبين 7 سنه', 'عمره بين 6 و 7 سنوات'):
            self.assertEqual(product_variants.child_ages(text), [], text)
        for text in ('يعني راح يدخل ل7 سنه', 'ل7 سنوات', 'لعمر7سنوات'):
            self.assertEqual(product_variants.child_ages(text), [7.0], text)
        for text in ('عمره 6 وعمرها 7 سنوات', 'واحد ل6 سنوات وواحد ل7 سنوات'):
            self.assertEqual(product_variants.child_ages(text), [6.0, 7.0], text)

    def test_draft_never_confirms_an_age_the_model_does_not_have(self):
        from types import SimpleNamespace
        from account_app.sales_runtime.response import deny_unsold_age
        coat = model('A', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000)
        plaid = model('B', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000)
        catalog = SimpleNamespace(products=dict(A=coat, B=plaid))
        context = dict(mode='continue', state=dict(focus_product_id='A', cart=[]))
        def said(*texts, **extra):
            parts = deny_unsold_age([dict(type='text', text=t) for t in texts], dict(context, **extra), catalog)
            return ' '.join(p['text'] for p in parts)
        for texts in (('إي نعم متوفر لعمر 11 سنة.',),
                      ('إي نعم القمصلة الخضرة متوفرة لعمر 11 سنة.', 'ترهم ولادي وبناتي، وتدللين بالقطعتين.')):
            reply = said(*texts)
            self.assertIn('ما متوفر لعمر 11 سنة', reply)
            self.assertIn('من 4 الى 9', reply)
            self.assertNotIn('تدللين', reply)
        self.assertIn('18 ألف', said('سعرها 18 ألف.', 'متوفرة لعمر 11 سنة.'))
        for text in ('متوفر لعمر 7 سنوات.', 'ما متوفر لعمر 11 سنة.', 'قمصلة كاروهات متوفرة لعمر 11 سنة.',
                     'تقصدين متوفر لعمر 11 سنة؟'):
            self.assertEqual(said(text), text)
        text = 'متوفر لعمر 11 سنة.'
        self.assertEqual(said(text, attached_alternative_products=[plaid]), text)
        # Sold out inside its own range is another matter: never deny it with a range that contains it.
        coat['stock'] = 'نفذ'
        self.assertEqual(said('متوفر لعمر 7 سنوات.'), 'متوفر لعمر 7 سنوات.')

    def test_two_colours_after_a_friendly_word_complete_the_held_pair(self):
        import json
        self.start()
        self.products.append(model('P044', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000,
                                   colors='أزرق، أحمر'))
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='P044', quantity=2, size='12 سنة', size_system='legacy'))])
        self.send('اريد كاروهات عدد 2 لعمر 12 سنة بغداد الشعب حي التجار 07801234567', ad=False)
        self.decide.return_value = dict(intent='continue')
        result, _ = self.send('عيني اريد احمر وازرق', ad=False)
        self.assertEqual(result.get('action'), 'booked', result)
        status, items = self.db.execute('SELECT status,order_items FROM orders').fetchone()
        self.assertEqual(status, 'new')
        self.assertEqual([(i['color'], i['quantity']) for i in json.loads(items)], [('أحمر', 1), ('أزرق', 1)])

    def test_missing_colour_names_the_model_that_has_it(self):
        self.start()
        self.products[:] = [model('B1', 'قمصلة', 'other', 'children', 'من 6 الى 7 سنة', 12000, colors='بني'),
                            model('G1', 'قمصلة خضراء', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر'),
                            model('P1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='ازرق احمر')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('B1')
        text = self.text(self.send('لون احمر قطعه وحده عمر 7 سنوات', ad=False)[1])
        self.assertIn('بس متوفر بـقمصلة كاروهات', text)
        self.assertNotIn('قمصلة خضراء', text)

    def test_described_garment_after_no_is_a_correction(self):
        from account_app import catalog_profile
        self.assertEqual(catalog_profile.excluded_types('لا القمصله الخضرة وبيضة وسودة'), [])
        for text in ('لا قمصلة', 'لا القمصله', 'ما اريد القمصلة الخضرة', 'لا القمصله الخضرة ماريدها'):
            self.assertEqual(catalog_profile.excluded_types(text), ['outerwear'], text)

    def test_courier_returned_it_to_the_company_goes_to_staff(self):
        self.start()
        result, parts = self.send('عفيه طلبي المندوب ممكن دزولياه\nالمندوب كال رجعته للشركة', ad=False)
        self.assertEqual(('human', 'exchange_or_return'), (result['action'], result['reason']))
        self.assertFalse(parts)
        from account_app.sales_runtime.entrypoint import courier_took_it_back
        for text in ('اذا المندوب رجعه للشركة شنو يصير', 'ممكن المندوب يرجعه للشركة'):
            self.assertFalse(courier_took_it_back(text), text)

    def test_waiting_for_the_promised_answer_is_left_to_staff(self):
        for text in ('رجعولنه جواب اذا ماكو بلغونه', 'انتظر الجواب'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                self.assertEqual('order_tracking', self.send('لهسه ماوصل الطلب', ad=False)[0]['reason'])
                result, parts = self.send(text, ad=False)
                self.assertEqual('order_follow_up', result.get('reason'), result)
                self.assertFalse(parts)
        for text in ('صار يومين وما جبتوا الحجز ليش', 'حجزت وماجه'):
            self.assertTrue(late_delivery_complaint(text), text)

    def test_bare_reason_after_the_refusal_question_is_not_a_size_question(self):
        follow_up = dict(actor='store', text='معاكم قسم المتابعة\nبلغونا رفضتوا الطلب ممكن اعرف السبب وشنو الخلل؟')
        self.start()
        self.focus_on('J1')
        self.entry.responses.history_loader = lambda *_: [follow_up]
        _, parts = self.send('القياس', ad=False)
        self.assertIn('سجلت ملاحظتج', self.text(parts))
        self.assertNotIn('المتوفرة', self.text(parts))
        self.assertFalse(refused_order_complaint([follow_up, dict(actor='customer', text='القياسات المتوفرة؟')]))
        self.assertFalse(refused_order_complaint([dict(actor='store', text='هلا'), dict(actor='customer', text='القياس')]))
        for text in ('اني متفقه وياكم ٧ سنوات\nكلش كبيره اجتني', 'قمصله كلش جبيره\nرجعناه بيد المندوب'):
            self.assertTrue(exchange_or_return_request(text), text)
        for text in ('اذا كبيره اجتني شلون', 'اريد كبيره'):
            self.assertFalse(exchange_or_return_request(text), text)
        self.assertEqual('human', self.send('كلش كبيره اجتني', ad=False)[0]['action'])

    def test_invented_calls_to_the_courier_become_a_note_for_staff(self):
        from account_app.sales_runtime.response import honest_follow_up
        for words in ('وهسة رفعت إشعار استعجال مباشر لشركة الشحن حتى يتصل بيج المندوب.', 'دقايق ونتواصل وياج برقمج مباشرة.',
                      'ودا أتواصل هسة مباشرة ويا إدارة الشحن.', 'وإن شاء الله نتصل بيج بأقرب وقت.',
                      'المندوب راح يعاود الاتصال بيكم.'):
            with self.subTest(words):
                self.tearDown()
                self.setUp()
                self.start()
                self.entry.responses.writer = lambda _, w=words: [dict(type='text', text='حقج علينا. ' + w)]
                _, parts = self.send('صار عندي ظرف واني بالمستشفى', ad=False)
                self.assertEqual('حقج علينا. ملاحظتج وصلت للموظفين حتى يتابعون طلبج ويا شركة التوصيل 🌷', self.text(parts))
                self.assertEqual((1, 'active'), (self.pending(), self.mode()))
        for words in ('المندوب يتصل بيج قبل لا يوصل.', 'التوصيل خلال 24 ساعة ويا شركة التوصيل.', 'دقايق وأثبتلج الحجز.'):
            parts = [dict(type='text', text=words)]
            self.assertEqual(parts, honest_follow_up(parts, dict(mode='continue')))

    def test_waiting_customer_stays_with_staff_after_the_bot_spoke_again(self):
        self.start()
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.assertEqual('order_tracking', self.send('لهسه ماوصل الطلب', ad=False)[0]['reason'])
        self.send('خوش', ad=False)
        result, parts = self.send('وين الجواب\nووين المندوب', ad=False)
        self.assertEqual('order_follow_up', result.get('reason'), result)
        self.assertFalse(parts)

    def add_on_after_booking(self):
        self.start()
        self.products[:] = [model('K1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='ازرق'),
                            model('T9', 'تراك 3 قطع', 'tracksuits', 'children', 'من 6 الى 14 سنة', 16000, colors='رصاصي اسود')]
        self.entry.responses.product_photos = lambda p, colors, **_: [dict(
            type='image', url=p['image_url'], product_id=p['product_id'], color='رصاصي' if p['product_id'] == 'T9' else 'أزرق')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('K1')
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='K1', quantity=1, size='10 سنوات', color='أزرق', size_system='legacy'))])
        self.send('اريد وحده عمر 10 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        result, parts = self.send('العنوان بغداد الكرادة قرب الساحة 07801234567', ad=False)
        self.assertEqual('booked', result['action'], result)
        self.assertIn('يا لون', self.text(self.send('حلو\nضيفيه', ad=False)[1]))

    def test_the_shown_piece_itself_answers_the_colour_question(self):
        self.add_on_after_booking()
        result, parts = self.send('لا هذا المعروض نفسه\nهم عمر 11', ad=False)
        self.assertNotIn('ولا يهم', self.text(parts))
        self.assertIn('رصاصي', self.text(parts))
        self.assertNotIn('اسود', self.text(parts).replace('أ', 'ا'))

    def test_plain_no_still_declines_the_add_on(self):
        for text in ('لا شكرا', 'لا ما اريد المعروض'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.add_on_after_booking()
                self.assertIn('ولا يهم', self.text(self.send(text, ad=False)[1]))

    def test_ready_advert_questions_are_all_answered(self):
        self.start()
        self.focus_on('J1')
        text = self.text(self.send('كم سعر التوصيل؟\nما هي المواد المستخدمة في صناعة الملابس؟\n'
                                   'هل يمكنني استبدال المنتج إذا لم يناسب المقاس؟', ad=False)[1])
        for words in ('تفحصين', 'التوصيل 5 آلاف', 'القماش قطن'):
            self.assertIn(words, text)

    def test_age_alternatives_still_answer_price_and_delivery(self):
        self.start()
        self.products[:] = [model('G9', 'قمصلة مطر', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000),
                            model('W9', 'قمصلة صوف', 'outerwear', 'children', 'من 8 الى 14 سنة', 16000)]
        self.entry.responses.product_photos = lambda p, colors, **_: [dict(
            type='image', url=p['image_url'], product_id=p['product_id'])]
        self.focus_on('G9')
        text = self.text(self.send('شكد السعر والتوصيل للحله عمر عشر سنوات', ad=False)[1])
        for words in ('18 ألف', 'التوصيل 5 آلاف', 'قمصلة صوف'):
            self.assertIn(words, text)

    def test_both_colours_named_end_the_clearer_picture_request(self):
        self.start()
        self.products[:] = [model('K1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='ازرق احمر')]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدلل أخي.')]
        self.entry.media = lambda *_: dict(status='ambiguous', product_ids=['K1'], latest_match='K1', positions=[
            {}, dict(product_id='K1', color='أحمر', fingerprint='B')])
        self.send('اريد ذني القطعتين عمر 4', kind='image', refs=['a', 'b'], ad=False)
        for color, mark in (('أزرق', 'A'), ('أحمر', 'B')):
            self.entry.media = lambda *_, found=dict(product_id='K1', color=color, fingerprint=mark): dict(
                status='matched', product_ids=['K1'], latest_match='K1', positions=[found])
            self.send('', kind='image', refs=[mark], ad=False)
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='K1', quantity=1, size='4 سنوات', color=color, size_system='legacy')) for color in ('أزرق', 'أحمر')])
        self.send('اريد اللونين', ad=False)
        self.decide.return_value = dict(intent='continue')
        result, _ = self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
        state = self.entry.store.snapshot(self.scope)['data']
        self.assertEqual('booked', result['action'], (result, state['cart'], state['conditions']))

    def ask_ages(self):
        self.start()
        self.products[:] = [model('G9', 'قمصلة مطر', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000),
                            model('W9', 'قمصلة صوف', 'outerwear', 'children', 'من 8 الى 14 سنة', 16000)]
        self.entry.responses.product_photos = lambda p, colors, **_: [dict(
            type='image', url=p['image_url'], product_id=p['product_id'])]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('G9')
        return self.text(self.send('اريد احجز عمر 10', ad=False)[1])

    def test_days_waited_are_a_late_order(self):
        for text in ('بس اني صالي 3ايام\nمن طالبته', 'من طالبته', 'صار اربع ايام', 'صارلي خمسة ايام'):
            self.assertTrue(late_delivery_complaint(text), text)
        for text in ('صارلي 3 ايام ادور على قمصلة', 'عمره 3 ايام', 'من طلبت سعره چان 12', 'صار عمره اربع سنوات'):
            self.assertFalse(late_delivery_complaint(text), text)
        self.start()
        self.focus_on('J1')
        self.assertIn('شركة التوصيل', self.text(self.send('بس اني صالي 3ايام\nمن طالبته', ad=False)[1]))
        self.send('شنو هسه', ad=False)
        self.assertTrue(any('order_follow_up' in reason for reason in self.reasons()))

    def test_a_coat_is_not_the_city_of_kut(self):
        from account_app.sales_runtime.contact import declarations
        for text in ('كوت كروهات عدد اثنين عمر4سنه', 'كوت ولادي عمر 6', 'عدكم كوت اطفال'):
            self.assertFalse(declarations(text, {}), text)
        for text in ('كوت الحيدرية قرب الجامع', 'الكوت الموفقية', 'واسط كوت حي الربيع'):
            self.assertEqual('واسط', declarations(text, {}).get('province'), text)

    def test_checking_the_shipment_route_is_an_invented_contact(self):
        from account_app.sales_runtime.response import _INVENTED_CONTACT_RE
        self.assertTrue(_INVENTED_CONTACT_RE.search('هسة دا اشوف مسار الشحنة وابلغج بالتفاصيل'))
        self.assertFalse(_INVENTED_CONTACT_RE.search('دا اشوف المتوفر لعمر 4 سنوات'))

    def women(self, *counts):
        self.replay(store='khuyoot')
        rows = [dict(color=color, size='3XL', quantity=n) for color, n in zip(('أسود', 'جوزي'), counts)]
        self.products[:] = [dict(model('W1', 'تراك فرو', 'tracksuits', 'women', 'قياسات من وزن 60 كيلو إلى 130 كيلو.', 15000, variant_stock=rows,
                                       offer='عرض خاص سعر القطعة ب 15 قطعتين ب 25 الف', delivery='توصيل مجاني لي القطعتين',
                                       colors='أسود جوزي', size_system='legacy'), store_id='khuyoot')]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')

    def test_one_piece_left_is_never_offered_as_a_pair(self):
        from account_app import pricing
        from account_app.sales_runtime.second_item import real_two_piece_offer, without_unfillable_bundles
        for counts, offered in (((1, 0), False), ((1, 1), True)):
            self.tearDown()
            self.setUp()
            self.women(*counts)
            catalog = self.entry.load_catalog('khuyoot')
            shown = without_unfillable_bundles(catalog, {}).products['W1']
            self.assertEqual(offered, bool(real_two_piece_offer(shown)))
            self.assertEqual(15000, pricing.terms(shown)[1])
            self.assertEqual([(2, 25000)], pricing.offer_tiers(catalog.products['W1']))
            self.assertTrue(real_two_piece_offer(without_unfillable_bundles(catalog, dict(order_id=1)).products['W1']))
            seen = []
            self.entry.responses.writer = lambda context: seen.append(context) or [dict(type='text', text='سعر القطعة 15 ألف.')]
            self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
            text = self.text(self.send('شكد السعر', kind='image', refs=['a'], ad=False)[1])
            said = text + json.dumps(seen, ensure_ascii=False, default=str)
            self.assertEqual(offered, bool(re.search('25 ألف|25000|offer_total', said)), said[:900])

    def test_our_own_picture_without_a_colour_reaches_staff_not_a_loop(self):
        for mapped in (False, True):
            self.tearDown()
            self.setUp()
            self.women(1, 1)
            if mapped:
                self.products[0]['image_colors'] = {'https://catalog.test/W1.jpg': 'أسود'}
            self.entry.responses.writer = lambda _: [dict(type='text', text='يا لون يعجبج أثبتلج؟', question_field='product.W1.color')]
            self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
            self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                product_id='W1', quantity=1, size='3XL', size_system='legacy'))])
            self.send('اريد هذا قياس 3XL', kind='image', refs=['a'], ad=False)
            self.decide.return_value = dict(intent='continue')
            for text, kind, refs in (('بغداد حي الجهاد شارع المدارس', 'text', None), ('هذا', 'image', ['b']),
                                     ('07801234567', 'text', None), ('هذا', 'text', None), ('هذا هذا', 'text', None)):
                self.send(text, kind=kind, refs=refs, ad=False)
            self.assertEqual(not mapped, any('photo_colour_unmapped' in reason for reason in self.reasons()))

    def test_womens_shop_is_never_asked_for_a_childs_age(self):
        for audience, asked in (('women', False), ('boys', True)):
            self.tearDown()
            self.setUp()
            self.women(1, 1)
            self.products[0]['audience'] = audience
            self.send('هل يمكنني شراء قطعة واحدة؟', ad=False)
            event = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
            self.entry._continue_after_unresolved_photo(self.scope, event)
            said = self.entry.store.claim_reply(self.scope)
            texts = []
            while said:
                texts.append(said['payload'].get('text') or '')
                self.entry.store.settle_reply(self.scope, said['id'], 'accepted', f'r-{said["id"]}')
                said = self.entry.store.claim_reply(self.scope)
            last = texts[-1]
            self.assertIn('ما گدرت أعرف الموديل', last)
            self.assertEqual(asked, 'عمر' in last, last)

    def test_no_size_is_refused_before_a_model_or_size_was_named(self):
        self.women(1, 1)
        catalog = self.entry.load_catalog('khuyoot')
        for text, focus, refused in (('اكو قياس خاص', None, False), ('اكو قياس 5xl', None, True), ('اكو قياس خاص', 'W1', True)):
            context = dict(mode='continue', customer_message=text, state=dict(focus_product_id=focus), customer_gender='female',
                           attached_alternative_products=[dict(name='دشداشة', price='12 ألف'), dict(name='سوت', price='15 ألف')])
            with patch.object(self.entry.responses, 'validate_parts', side_effect=lambda parts, *_: parts):
                said = ' '.join(p['text'] for p in self.entry.responses.recover_wording(context, catalog, False))
            self.assertEqual(refused, 'ما متوفر' in said, said)
            self.assertIn('دشداشة (12 ألف)', said)

    def test_asking_to_see_the_pieces_shows_them(self):
        for text, shown in (('اكدر اشوف القطع', True), ('اكدر اشوف الصور\nحته اكلج', True), ('دزلي صور', True),
                            ('صور مالتهن بلا زحمه', True), ('اريد اشوف كلشي اول.', True), ('اريد اشوف الجودة بعيني', False)):
            self.tearDown()
            self.setUp()
            self.women(1, 1)
            self.products.append(dict(self.products[0], product_id='W2', product_name='دشداشة', sizes='من 55 كيلو الى 85 كيلو',
                                      image_url='https://catalog.test/W2.jpg'))
            self.entry.responses.product_photos = lambda product, *_, **__: [dict(type='image', url=product['image_url'])]
            self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
            self.send('البس وزن 96', ad=False)
            _, parts = self.send(text, ad=False)
            urls = [part.get('url') for part in parts if part.get('type') == 'image']
            self.assertEqual(['https://catalog.test/W1.jpg'] if shown else [], urls, text)

    def test_weight_before_any_model_is_not_answered_with_an_age(self):
        self.women(1, 1)
        self.entry.responses.product_photos = lambda product, *_, **__: []
        self.entry.responses.writer = lambda _: [dict(type='text', text='يا موديل تقصدين حتى أكلج قياساته؟')]
        _, parts = self.send('يلبس وزن 90', ad=False)
        self.assertNotIn('لهالعمر', ' '.join(part.get('text', '') for part in parts))

    def test_insisting_on_the_sold_out_dress_is_answered(self):
        self.replay(store='khuyoot')
        self.products[:] = [dict(p, store_id='khuyoot') for p in CATALOG]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.product_photos = lambda product, *_, **__: [dict(type='image', url=product['image_url'])]
        class Writer:
            structured_sales = True

            def __call__(self, context):
                return [dict(type='text', text='حياتي الفستان مخلص لعمر 6 سنوات.')]

            def repair(self, context, parts, error):
                return self(context)

        self.entry.responses.writer = Writer()
        self.entry.media = lambda *_: dict(status='matched', product_ids=['D1'], latest_match='D1', product_id='D1')
        self.send('شكد السعر', kind='image', refs=['a'], ad=False)
        self.send('عمر 6 سنوات', ad=False)
        out, parts = self.send('فستان\nكلبي', ad=False)
        self.assertEqual('continue', out['action'])
        self.assertIn('مخلص', ' '.join(part.get('text', '') for part in parts))

    def test_okay_after_no_size_for_the_weight_asks_no_colour(self):
        self.women(1, 1)
        catalog = self.entry.load_catalog('khuyoot')
        state = dict(cart=[dict(line_id='l1', product_id='W1', size='3XL')], contact={}, checkout_prompt=True)
        for last, closed in (('فأكيد ما يرهم لوزن 140 كيلو .', True), ('قياس 3XL يرهم لوزن 90 كيلو.', False)):
            for gender in ('male', 'female'):
                part = build_light_reply('ack', state, catalog, last_reply=dict(text=last), gender=gender)[0]
                self.assertEqual(closed, 'لون' not in part['text'] and not part.get('question_field'), last)

    def test_choosing_the_other_garment_leaves_the_advertised_one(self):
        self.replay(store='khuyoot')
        self.products[:] = [dict(p, store_id='khuyoot') for p in (
            model('J', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', '12000 قطعتين ب 20000',
                  colors='ازرق احمر', size_system='legacy', ad_ids=['ad-audit']),
            model('A', 'تراك 3 قطع', 'tracksuits', 'children', 'من 6 الى 14 سنة', 16000, colors='رصاصي اسود', size_system='legacy'),
            model('B', 'تراك ولادي بناتي', 'sets', 'boys', 'من 5 الى 13 سنة', '12000 قطعتين ب 20 الف', colors='رصاص فستقي', size_system='legacy'))]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.product_photos = lambda product, *_, **__: [dict(type='image', url=product['image_url'])]
        self.entry.responses.writer = lambda _: [dict(type='text', text='التراكات قياس 13 سنة، تراك 3 قطع لو الولادي البناتي؟')]
        self.send('عمر البنية ثلاثة عشر')
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='B', quantity=1, size='13 سنوات', size_system='legacy'))])
        self.send('نعم تراك بناتي راهي قياس عمر 13سنة', ad=False)
        self.assertEqual('B', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])
        self.decide.return_value = dict(intent='continue')
        _, parts = self.send('اريد اللون الاسود هذي الالوان ماترهم للمدرسة', ad=False)
        self.assertNotIn('قمصلة كاروهات', self.text(parts))
        self.assertIn('تراك 3 قطع', self.text(parts))

    def test_a_correct_but_long_draft_is_shortened_not_stalled(self):
        self.replay(store='khuyoot')
        self.products[:] = [dict(p, store_id='khuyoot') for p in CATALOG]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')

        class Writer:
            structured_sales = True

            def __call__(self, context):
                return [dict(type='text', text='القمصلة شتوية ومرتبة للدوام كل يوم. ' + ' '.join(
                    f'والتراك مريح للبيت وقماشه ناعم ويتحمل الغسل الكثير نقطة {word}.' for word in
                    'اولى ثانية ثالثة رابعة خامسة سادسة سابعة ثامنة تاسعة عاشرة'.split()))]

            def repair(self, context, parts, error):
                return self(context)

        self.entry.responses.writer = Writer()
        out, parts = self.send('اريد قمصلة للدوام وتراك للبيت', ad=False)
        self.assertEqual('continue', out['action'])
        self.assertIn('للدوام', self.text(parts))

    def test_one_piece_then_yes_asks_for_the_address(self):
        for answer, buys in (('لا رايده\nهذه\nقطعه', True), ('وحدة بس', True), ('لا شكرا ما اريد', False)):
            self.tearDown()
            self.setUp()
            self.women(2, 2)
            asked = []
            self.entry.responses.product_photos = lambda product, *_, **__: [dict(type='image', url=product['image_url'])]
            self.entry.responses.writer = lambda c: asked.append(c.get('question_field')) or [
                dict(type='text', text='تدللين عيوني، قطعة وحدة لون جوزي قياس 3XL.')]
            self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
            self.send('مرحبا', kind='image', refs=['a'], ad=False)
            self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                product_id='W1', quantity=1, size='3XL', color='جوزي'))])
            self.assertTrue(self.send('٣اكسات', ad=False)[1][-1].get('second_item_offer'))
            self.decide.return_value = dict(intent='continue')
            asked.clear()
            self.send(answer, ad=False)
            self.assertEqual(['contact.details' if buys else None], asked, answer)
        for text, recap in (('تدللين عيوني، قطعة وحدة لون جوزي قياس 3XL.', True), ('قياس 3XL لون جوزي مخلص.', False),
                            ('تدللين عيوني.', False)):
            line = dict(product_id='W1', quantity=1, size='3XL', color='جوزي')
            self.assertEqual(recap, intent_rules.recapped_line(dict(cart=[line]), dict(text=text)), text)

    def test_plural_send_us_its_picture_sends_the_named_model(self):
        claim = 'تدللين عيوني، هسة دزيتلج صورتها تفضلي شوفيها.'
        for in_cart in (False, True):
            for ask in ('دزولي صورتها', 'ارسلولي صورتها', 'دزيلي صورتها'):
                with self.subTest(ask, in_cart=in_cart):
                    self.tearDown()
                    self.setUp()
                    self.women(2, 2)
                    self.products.append(dict(model('W2', 'دشداشة قديفة تطريز', 'dresses', 'women', 'من 55 كيلو الى 85', 12000,
                                                    colors='ماروني', size_system='legacy'), store_id='khuyoot'))
                    self.entry.responses.product_photos = lambda product, *_, **__: [dict(type='image', url=product['image_url'])]
                    draft = ['متوفر.']
                    self.entry.responses.writer = lambda _: [dict(type='text', text=draft[0])]
                    self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
                    self.send('مرحبا', kind='image', refs=['a'], ad=False)
                    if in_cart:
                        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
                            product_id='W1', quantity=1, size='3XL', color='جوزي'))])
                        self.send('اريد جوزي ٣اكسات', ad=False)
                        self.decide.return_value = dict(intent='continue')
                    self.send('اريد دشداشه خلي اشوف', ad=False)
                    draft[0] = claim
                    parts = self.send(ask, ad=False)[1]
                    self.assertEqual(['https://catalog.test/W2.jpg'], [p['url'] for p in parts if p['type'] == 'image'])

    def test_just_sent_its_picture_needs_an_attachment(self):
        from account_app import sales_recovery
        for text, promised in (('تدللين عيوني، هسة دزيتلج صورتها تفضلي شوفيها.', True), ('دزيتلج صورتها، تفضلي شوفيها', True),
                               ('دزيتلج صورتها فوك عيوني', False), ('ما دزيتلج صورتها بعد', False)):
            self.assertEqual(promised, sales_recovery.promises_photo_attachment(text), text)

    def test_refused_drafts_still_state_the_counted_stock(self):
        self.women(1, 0)
        product = self.entry.load_catalog('khuyoot')
        for text, told in (('قياس اكبر 3xl موجود؟', True), ('بس ذني اللوان', True), ('شكرا', False)):
            part = Responses._stock_facts_part(dict(mode='continue', customer_message=text), product,
                                               dict(focus_product_id='W1'), 'reply.size_label')
            self.assertEqual(told, bool(part), text)
            if part:
                self.assertIn('أسود 3XL', part['text'].replace('اسود', 'أسود'))
                self.assertIn('15 ألف', part['text'])
        self.assertIsNone(Responses._stock_facts_part(
            dict(mode='continue', customer_message='قياس 3xl موجود؟'), product, dict(focus_product_id='W1'), 'credit'))

    def test_asking_for_the_sold_out_pair_gets_the_truth(self):
        for counts, gone in (((1, 0), True), ((1, 1), False)):
            self.tearDown()
            self.setUp()
            self.women(*counts)
            self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
            self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
            first = self.text(self.send('هذا العرض بعده متوفر اثنين ب25 لو خلص', kind='image', refs=['a'], ad=False)[1])
            again = self.text(self.send('ذاكرين قطعتين 25\nوتوصيل مجاني مو', ad=False)[1])
            for said in (first, again):
                self.assertEqual(gone, 'باقية قطعة وحدة' in said, said)
                self.assertNotIn('30 ألف', said)
            if gone:
                self.assertIn('15 ألف', again)
                self.assertIn('3XL', again)

    def test_no_i_want_that_colour_is_not_a_refusal(self):
        self.women(1, 1)
        seen = []
        self.entry.responses.writer = lambda context: seen.append(context) or [dict(type='text', text='تدللين عيوني.')]
        self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
        self.send('قصدج هذا', kind='image', refs=['a'], ad=False)
        seen.clear()
        self.send('لا اريد ذاك الون خلصان مو', ad=False)
        self.assertNotIn('withdrawn', [context.get('mode') for context in seen])
        self.assertFalse(intent_rules.purchase_selected('ما اريد ذاك اللون'))

    def test_return_question_asked_again_is_confirmed_once(self):
        self.women(1, 1)
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.entry.media = lambda *_: dict(status='matched', product_ids=['W1'], latest_match='W1', product_id='W1')
        self.send('هاي بيش', kind='image', refs=['a'], ad=False)
        self.send('متوفر قياس وزن 85', ad=False)
        first = self.text(self.send('اذا مو على القياس نرجعه بيد المندوب وما ندفع', ad=False)[1])
        self.assertIn('شرط عالفحص', first)
        self.assertNotIn('شنو القياس', first)
        again = self.text(self.send('يعني اذا صغير نرجعه بيد المندوب وما ندفع توصيل مو صحيح', ad=False)[1])
        self.assertIn('صحيح', again)
        self.assertNotIn('شرط عالفحص', again)
        self.assertNotIn('شنو القياس', again)

    def test_pressing_the_delivery_office_is_an_invented_contact(self):
        parts = [dict(type='text', text='حقج علينا، هسه دا أضغط مباشرة على إدارة التوصيل حتى يحرك المندوب طلبج اليوم.')]
        text = honest_follow_up(parts, dict(mode='continue', customer_gender='female'))[0]['text']
        self.assertNotIn('أضغط', text)
        self.assertNotIn('اليوم', text)
        self.assertIn('وصلت للموظفين', text)
        kept = [dict(type='text', text='اضغطي على الصورة حتى تشوفين اللون.')]
        self.assertEqual(kept, honest_follow_up(kept, dict(mode='continue', customer_gender='female')))

    def picture_after(self, seconds):
        self.start()
        self.products[:] = [
            model('Z1', 'قمصلة خضراء', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر', size_system='legacy'),
            model('L1', 'قمصلة جلد', 'outerwear', 'boys', 'من 3 الى 9 سنة', 17000, colors='اسود', size_system='legacy'),
            model('M1', 'قمصلة مدرسة', 'outerwear', 'children', 'من 5 الى 10 سنة', 17000, colors='نيلي', size_system='legacy')]
        self.products[1]['stock'] = 'نفذ'
        self.entry.responses.product_photos = lambda p, colors, **_: [dict(
            type='image', url=p['image_url'], product_id=p['product_id'])]
        self.focus_on('Z1')
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='Z1', quantity=1, size='8 سنوات', color='اخضر'))])
        self.send('اريد عمر 8 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-?', (seconds,))
        self.db.commit()
        self.entry.media = lambda *_: dict(status='matched', product_ids=['L1'], latest_match='L1')
        self.send('', kind='image', refs=['other'], ad=False)
        self.entry.media = lambda *_: None
        self.send('بيش', ad=False)
        return self.send('ديالى بعقوبة الهويدر 07801234567', ad=False)[0]

    def test_an_old_selection_is_not_booked_for_a_new_picture(self):
        self.assertNotEqual('booked', self.picture_after(11 * 86400)['action'])
        self.assertEqual([], self.entry.store.snapshot(self.scope)['data']['cart'])

    def test_a_picture_in_the_same_chat_keeps_the_selection(self):
        self.assertEqual('booked', self.picture_after(600)['action'])

    def test_shown_alternatives_are_not_denied_next_time(self):
        self.assertIn('قمصلة صوف', self.ask_ages())
        self.assertNotIn('ما متوفر بديل', self.text(self.send('هاي اريدها عمر 10 سنوات', ad=False)[1]))

    def test_missing_pictures_are_sent_again_not_tracked(self):
        self.ask_ages()
        self.send('اريد الصور حتى احجز', ad=False)
        result, parts = self.send('خل اشوف لسه ماوصلن', ad=False)
        self.assertTrue(any(part['type'] == 'image' for part in parts), parts)
        self.assertNotIn('شركة التوصيل', self.text(parts))

    def test_missing_order_is_still_tracked(self):
        self.ask_ages()
        for text in ('طلبي ماوصل', 'لهسه ماوصلت الطلبية'):
            self.assertIn('شركة التوصيل', self.text(self.send(text, ad=False)[1]))

    def test_same_unknown_picture_with_new_words_reaches_staff(self):
        self.start()
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        self.send('اريد هذا الطقم', kind='image', refs=['same'], ad=False)
        self.send('عزيزتي رايده هذا عمر سنتين', kind='image', refs=['same'], ad=False)
        self.assertTrue(any('product_image_unresolved' in reason for reason in self.reasons()))

    def test_calling_the_shipping_manager_is_an_invented_contact(self):
        for text in ('هسة خابرت مسؤول الشحن مباشرة وبنفسي دا اشوف شحنتج وين وصلت.', 'كلمت المندوب حتى يستعجل.'):
            kept = honest_follow_up([dict(type='text', text=text)], dict(mode='continue', customer_gender='female'))
            self.assertIn('وصلت للموظفين', kept[0]['text'])
            self.assertNotRegex(kept[0]['text'], 'خابرت|كلمت|اشوف')
        for text in ('التوصيل 5 آلاف لكل المحافظات.', 'دا أشوف الموديلات الي تناسبها.'):
            self.assertEqual(text, honest_follow_up([dict(type='text', text=text)], dict(mode='continue'))[0]['text'])

    def reasons(self):
        return [row[0] for row in self.db.execute('SELECT reason FROM human_reviews')]

    def test_no_empty_offer_beside_a_held_piece(self):
        self.start()
        self.products[:] = [model('G9', 'قمصلة مطر', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر')]
        self.entry.responses.product_photos = lambda p, colors, **_: [dict(
            type='image', url=p['image_url'], product_id=p['product_id'])]
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        self.focus_on('G9')
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(
            product_id='G9', quantity=1, size='4 سنوات', color='أخضر', size_system='legacy'))])
        self.send('احجزيلي وحده عمر 4 سنوات', ad=False)
        self.decide.return_value = dict(intent='continue')
        text = self.text(self.send('وياها قمصلة ولادي عمر سنتين اكو موديل حلو', ad=False)[1])
        self.assertIn('ما متوفر بديل', text)
        self.assertIn('نكمّللج حجز قمصلة مطر وحدها؟', text)
        self.assertNotIn('شي ثاني', text)

    def test_age_inside_the_written_range_is_not_refused(self):
        from account_app.sales_runtime.response import age_is_sold
        rows = [dict(size=f'{m} شهر', color='فستقي', quantity=1) for m in (96, 120, 132, 156)]
        product = dict(product_id='X', stock='متوفر', sizes='من 8 سنوات إلى 13 سنة', variant_stock=rows)
        self.assertEqual([False, True, True, True, False], [age_is_sold(product, a) for a in (6, 8, 12, 13, 15)])
        gap = dict(product, sizes='سنة، 5 سنوات', variant_stock=[dict(rows[0], size='12 شهر'), dict(rows[0], size='60 شهر')])
        self.assertFalse(age_is_sold(gap, 3))

    def test_discussed_pictures_answer_the_age_for_each_model(self):
        self.start()
        self.brown_and_green_jackets()
        self.entry.responses.writer = lambda _: [dict(type='text', text='قمصلة متوفر، قمصلة خضراء متوفر')]
        parts = self.entry.responses.album_followup(
            self.scope, 1, dict(state_version=1), self.entry.load_catalog(self.scope.store),
            self.entry.policy_loader(self.scope.store), 'لعد ياهو ٤ سنه', [dict(actor='customer', text='لعد ياهو ٤ سنه')],
            [], dict(omit_welcome=True, omit_return_salam=True), ['J1', 'J2'])
        self.assertIn('ما متوفر لعمر 4 سنوات', parts[0]['text'])
        self.assertIn('متوفر لعمر 4 سنوات', parts[1]['text'])
        self.assertNotIn('ما متوفر', parts[1]['text'])

    def test_booked_customer_is_not_asked_the_addon_colour_again(self):
        self.start()
        self.products[2].update(colors='رصاصي، اسود', sizes='من 1 الى 9 سنوات')
        self.focus_on('J1')
        self.send('عمر 6 سنوات', ad=False)
        result, _ = self.send('ثبتها بغداد العامرية شارع المنظمة 07700000001', ad=False)
        self.assertEqual('booked', result['action'], result)
        self.seed('يا لون تختارين لـتراك تجريبي (رصاصي لو اسود)؟',
                  post_booking_upsell=dict(order_id=result['order_id'], product_id='T1', price_iqd=9000))
        for text in ('اني اريد بلوز', 'اي ثبتي قمصله'):
            _, parts = self.send(text, ad=False)
            self.assertNotIn('يا لون تختار', self.text(parts), text)

    def test_picture_of_the_model_we_just_named_is_sent(self):
        for reply, request, pid in (
                ('حبيبتي القمصلة ترهم. وعندنا همين قمصلة وردة تجنن للبنات', 'ممكن دزيه\nصوره', 'J2'),
                ('المتوفر: تراك تجريبي (9 آلاف)، قمصلة وردة (18 ألف) يا موديل يعجبج؟', 'ممكن صورة التراك', 'T1')):
            with self.subTest(request):
                self.tearDown()
                self.setUp()
                self.start()
                self.focus_on('J1')
                self.seed(reply)
                _, parts = self.send(request, ad=False)
                self.assertEqual([pid], [p['product_id'] for p in parts if p['type'] == 'image'], parts)
        with self.assertRaises(ValueError):
            validate_copy([dict(type='text', text='تدللين هسة أدزلج صورتها.')], None)

    def test_garment_word_is_not_a_mention_of_the_model_with_that_name(self):
        catalog = type('C', (), dict(products={p['product_id']: p for p in CATALOG + [
            model('J0', 'قمصلة', 'outerwear', 'children', 'من 6 الى 7 سنة', 12000)]}))
        self.assertTrue(Responses._generic_name(catalog, 'J0'))
        self.assertFalse(Responses._generic_name(catalog, 'J2'))

    def test_price_after_one_pictured_alternative_is_its_price(self):
        self.start()
        self.focus_on('J1')
        store = self.entry.store
        store.enqueue_reply(self.scope, 'alt', store.snapshot(self.scope)['version'], [
            dict(type='image', url='https://catalog.test/S1.jpg', product_id='S1'),
            dict(type='text', text='القمصلة لهالعمر مخلصة، ودزيتلج صورة طقم تجريبي. يعجبج؟')])
        self.db.execute("UPDATE sales_v2_outbox SET status='accepted' WHERE status!='accepted'")
        self.db.commit()
        _, parts = self.send('شكد سعره', ad=False)
        self.assertIn('13 ألف', self.text(parts))
        self.assertNotIn('18', self.text(parts))

    def test_missing_colour_is_said_instead_of_a_stock_list(self):
        items = [dict(name='قمصلة خضراء', stock='available', colors='أخضر'),
                 dict(name='قمصلة وردة', stock='available', colors='بنفسجي')]
        context = dict(album_followup=items, customer_message='يعني ما عدكم احمر', customer_gender='female')
        text = Responses.recover_wording(None, context, None, True)[0]['text']
        self.assertIn('ما متوفر', text)
        self.assertNotIn('خضراء متوفر', text)
        context['customer_message'] = 'اريد اخضر'
        self.assertNotIn('ما متوفر', Responses.recover_wording(None, context, None, True)[0]['text'])

    def test_late_plural_complaint_reaches_staff_without_a_courier_claim(self):
        self.assertTrue(late_delivery_complaint('وين الفساتين هوايه تاخرتو'))
        self.assertFalse(late_delivery_complaint('ليش تاخرتو بالرد'))
        with self.assertRaises(ValueError):
            validate_fulfillment([dict(type='text', text='هسة استعجلت المندوب وبس يوصل يمج يتصل بيج')], {})
        self.start()
        result, _ = self.send('وين الفساتين هوايه تاخرتو', ad=False)
        self.assertEqual('order_tracking', result['reason'], result)

    def test_tiktok_message_photo_host_is_readable(self):
        self.assertTrue(inbound_media.trusted_source('https://media.zernio.com/tiktok-dm-media/a.jpg'))
        for url in ('http://media.zernio.com/a.jpg', 'https://media.zernio.com.evil.test/a.jpg',
                    'https://evilmedia.zernio.com/a.jpg', 'https://zernio.com/a.jpg'):
            self.assertFalse(inbound_media.trusted_source(url), url)

    def test_old_order_never_proves_a_new_piece_or_a_dispatch(self):
        for text in ('صار ثبتتلك القطعة الثانية بقياس 6 سنوات على نفس عنوانك ورقمك',
                     'الطلب طالع للموصل وبإذن الله يوصلچ اليوم أو باجر'):
            with self.assertRaises(ValueError, msg=text):
                validate_fulfillment([dict(type='text', text=text)], dict(order_saved=True))
        validate_fulfillment([dict(type='text', text='طلبك مثبت ويوصلك خلال يومين')], dict(order_saved=True))

    def test_removed_scarcity_leaves_a_whole_sentence(self):
        self.assertEqual('متوفرة ونازلة بالتصفية 🌷', strip_fake_scarcity('متوفرة ونازلة بالتصفية وآخر قطع منها 🌷'))
        self.assertEqual('متوفرة 🌷', strip_fake_scarcity('متوفرة، آخر قطعة 🌷'))

    def test_reply_cannot_claim_the_carrier_was_arranged(self):
        for text in ('ثبتت يم الشركة والمندوب التسليم بعد الـ 3 عصراً', 'صار قياس 13 سنة باللونين مسجل يمي'):
            with self.assertRaises(ValueError, msg=text):
                validate_fulfillment([dict(type='text', text=text)], {})
        validate_fulfillment([dict(type='text', text='المندوب يتصل بيك قبل ما يوصل')], {})

    def test_two_children_order_is_never_booked_as_one_piece(self):
        def orders():
            return self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0]
        for reply, booked in (('بس وحدة', True), ('لا بس عمر 8', True), ('اي القطعتين', False)):
            with self.subTest(reply):
                self.tearDown()
                self.setUp()
                self.start()
                before = orders()
                self.entry.media = lambda *_: dict(status='matched', product_ids=['J1'], latest_match='J1', product_id='J1')
                self.send('هاي بيش', ad=False, kind='image', refs=['a'])
                _, parts = self.send('قطعه عمر 10سنة\nقطعه عمر 8سنة', ad=False)
                self.assertIn('متوفر لكل طفل', self.text(parts))
                self.decide.return_value = dict(intent='buy', changes=[dict(values=dict(
                    product_id='J1', size='8 سنوات', color='أسود', quantity=1))])
                asked = ''
                for text in ('بغداد الكرادة شارع 62 قرب الجامع', '07700000001', 'نعم'):
                    _, parts = self.send(text, ad=False)
                    asked += self.text(parts)
                    if 'القطعتين:' in asked:
                        break
                self.assertIn('القطعتين:', asked)
                self.assertEqual(before, orders())
                self.send(reply, ad=False)
                self.assertEqual(before + booked, orders())

    def test_one_piece_per_child_wording_is_two_pieces(self):
        self.assertEqual(2, len(_SINGLE_RE.findall('وحده وردي ووحده اخضر')))

    def test_ages_and_units_sent_as_separate_messages(self):
        self.assertEqual([3, 7], product_variants.child_ages('٣\n٧\nسنه\nسنه'))
        self.assertEqual([3, 7], product_variants.child_ages('٣\n٧\nسنه\nسنه\nنفس الشي'))
        self.assertEqual([3, 7], product_variants.child_ages('٣ سنه\n٧ سنه'))
        self.assertEqual([7], product_variants.child_ages('7\nسنه'))

    def test_technical_review_names_the_rejection(self):
        self.start()
        self.send('هلو', ad=False)
        event = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
        try:
            raise BackupFailed('primary_reply_failed_after_consultation') from ValueError('unverified_size_claim')
        except BackupFailed as error:
            self.entry.record_failure(self.scope, event, error)
        reason = self.db.execute('SELECT reason FROM human_reviews ORDER BY id DESC').fetchone()[0]
        self.assertTrue(reason.endswith('primary_reply_failed_after_consultation:unverified_size_claim'), reason)

    def test_age_written_before_the_word_is_known(self):
        for text in ('١٣ عمرة', '13 عمره', 'نفس اللون\n١٤\nطويل ضعيف\n١٣ عمرة'):
            self.assertEqual(13, product_variants.child_age(text), text)
            self.assertEqual([13], product_variants.child_ages(text), text)
        for text in ('قطعتين 2 عمره 5', '2 عمره 5'):
            self.assertEqual([5], product_variants.child_ages(text), text)

    def test_exchange_and_received_piece_still_go_to_staff(self):
        for text in ('اكو استبدال اذا ما عجبني؟', 'اريد ارجع القطعة', 'وصلني غلط اكو ترجيع', 'اذا رهم اخذه'):
            self.assertFalse(prepurchase_return_question(text), text)
        self.start()
        result, _ = self.send('اريد استبدال القطعة', ad=False)
        self.assertEqual(('human', 'exchange_or_return'), (result['action'], result['reason']))

    def test_exchange_question_before_buying_gets_the_owner_answer(self):
        for text in ('اكو استبدال اذا ما عجبني؟', 'اكو تبديل؟', 'هل يمكنني استبداله إذا لم يناسب المقاس؟',
                     'اذا ما رهم ابدله؟'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                self.focus_on(CATALOG[0]['product_id'])
                result, parts = self.send(text, ad=False)
                self.assertEqual('continue', result['action'], result)
                self.assertIn('لأي سبب ترجع القطعة وياه', self.text(parts))
                self.assertIn('كدام المندوب', self.text(parts))
                self.assertNotIn('استبدال', self.text(parts))
        for text in ('وصلني صغير اكو تبديل؟', 'اكو استبدال بعد الاستلام؟', 'اريد استبدال القطعة'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                self.assertEqual('human', self.send(text, ad=False)[0]['action'])

    def test_unknown_photo_then_garment_shows_only_that_garment(self):
        self.start()
        self.send('السلام عليكم اريد قمصله', ad=False)
        self.send('', kind='image', refs=['unknown-photo'], ad=False)
        _, parts = self.send('دزيتلكم الصوره', ad=False)
        reply = self.text(parts)
        self.assertNotIn('فستان', reply)
        self.assertNotIn('تراك', reply)
        self.assertTrue(all(p['product_id'].startswith('J') for p in parts if p['type'] == 'image'), parts)

    def test_need_filters_audience_age_and_reports_no_match(self):
        self.start()
        self.send('اريد قمصلة ولادي عمر 5 سنوات', ad=False)
        rows, known = self.entry.responses.options_for_need(
            self.scope, self.entry.load_catalog('baraah-kids'), 'شنو المتوفر')
        self.assertTrue(known)
        self.assertEqual(['J1'], [p['product_id'] for p, _ in rows])
        rows, known = self.entry.responses.options_for_need(
            self.scope, self.entry.load_catalog('baraah-kids'), 'لا اريد عمر 15 سنة')
        self.assertEqual(([], True), (rows, known))

    def test_refused_garment_is_not_offered_again(self):
        self.start()
        self.send('اريد عمر سنة', ad=False)
        self.send('', kind='image', refs=['unknown-photo'], ad=False)
        _, parts = self.send('اني ما اريد فستان', ad=False)
        self.assertNotIn('فستان', self.text(parts))
        self.assertNotIn('D1', [p.get('product_id') for p in parts])

    def test_age_alone_keeps_the_garment_and_child_already_stated(self):
        self.start()
        self.send('متوفر قماصل ولادي', ad=False)
        _, parts = self.send('٥ سنوات', ad=False)
        self.assertEqual(['J1'], [p['product_id'] for p in parts if p['type'] == 'image'], parts)

    def test_photo_request_by_price_sends_that_model(self):
        self.start()
        self.entry.responses.writer = lambda context: [dict(type='text', text=(
            'القماصل الولادية بسعر 18 ألف وموديل التصفية بـ 12 ألف.'))]
        self.send('قمصله ولاديه', ad=False)
        _, parts = self.send('دزيلي شكله ام ١٢', ad=False)
        self.assertEqual(['J3'], [p['product_id'] for p in parts if p['type'] == 'image'], parts)

    def test_model_reply_keeps_the_address_the_customer_asked_for(self):
        self.start()
        self.entry.responses.writer = lambda context: [dict(type='text', text='تدللين حياتي، تحبين أدزلج الصور؟')]
        _, before = self.send('السلام عليكم شلونكم', ad=False)
        self.assertIn('حياتي', self.text(before))
        for text in ('يابه اني رجال', 'زين شنو عندكم جديد', 'القماش شلونه'):
            _, parts = self.send(text, ad=False)
            self.assertNotEqual('female', consistency.used_address(self.text(parts)), parts)
            self.assertNotRegex(self.text(parts), 'حياتي|حبيبتي|تحبين')

    def test_unknown_customer_keeps_the_first_form_of_address(self):
        self.start()
        said = iter(['تدللين عيوني، يعجبج الموديل؟', 'تدلل أخي، يعجبك الموديل؟'])
        self.entry.responses.writer = lambda context: [dict(type='text', text=next(said, 'تدلل أخي'))]
        self.send('هلو', ad=False)
        _, parts = self.send('زين شنو عندكم جديد', ad=False)
        self.assertNotRegex(self.text(parts), 'أخي|تدلل(?!ين)|يعجبك')

    def test_address_rewrite_leaves_colours_garments_and_receipts(self):
        fix = consistency.align_address
        self.assertEqual('اللون بيج يلبس من 5 سنوات، يعجبك؟', fix('اللون بيج يلبس من 5 سنوات، يعجبج؟', 'male'))
        self.assertEqual('أهلاً وسهلاً بيك أخي', fix('أهلاً وسهلاً بيج حبيبتي', 'male'))
        self.assertEqual('تدللين عيوني، أثبتلج إياه باسمج؟', fix('تدلل أخي، أثبتلك إياه باسمك؟', 'female'))
        receipt = 'تم تثبيت الطلب. يرجى فحص الطلب بحضور المندوب'
        self.assertEqual(receipt, fix(receipt, 'male'))
        self.assertEqual('تحبين نثبته؟', fix('تحبين نثبته؟', ''))

    def test_known_age_is_never_asked_again(self):
        self.start()
        self.send('اريد قمصلة ولادي عمر 6 سنوات', ad=False)
        self.entry.responses.writer = lambda context: [dict(
            type='text', text='خامتها دافية، شكد عمر الطفل حياتي حتى أشوفلج قياسه؟')]
        for text in ('شنو خامتها', 'زين والقماش'):
            _, parts = self.send(text, ad=False)
            self.assertIsNone(consistency.AGE_QUESTION.search(self.text(parts)), parts)

    def test_age_split_over_two_messages_is_known(self):
        self.assertEqual([72], consistency.known_ages({}, ['زين', 'سنوات', '6']))
        self.assertEqual([72, 108], consistency.known_ages({}, ['٦ سنوات و٩ سنوات']))
        self.assertEqual([], consistency.known_ages({'children': [{'age_months': 72}]}, ['وبنتي هم اريد الها']))

    def test_age_question_is_replaced_and_the_rest_kept(self):
        drop = consistency.drop_known_age_question
        self.assertEqual('سعرها 18 ألف، نثبته لعمر 6 سنوات؟',
                         drop('سعرها 18 ألف، شكد عمر الطفل حتى أشوفلج قياسه؟', [72], 'نثبته لعمر 6 سنوات؟'))
        self.assertEqual('دزّيلي صورة الموديل؟', drop('دزّيلي صورة الموديل أو گوليلي شكد العمر المطلوب؟', [72]))
        self.assertEqual('شكد عمر الطفل الثاني؟', drop('شكد عمر الطفل الثاني؟', [72]))
        self.assertEqual('شكد عمر الطفل؟', drop('شكد عمر الطفل؟', []))

    def test_single_photo_caption_uses_the_known_age(self):
        self.start()
        self.entry.responses.writer = lambda context: [dict(type='text', text=(
            'القماصل الولادية بسعر 18 ألف وموديل التصفية بـ 12 ألف.'))]
        self.send('اريد قمصلة ولادي عمر 6 سنوات', ad=False)
        for text in ('ام ١٨', 'دزيلي غير موديل', 'دزيلي صورته'):
            _, parts = self.send(text, ad=False)
            self.assertIsNone(consistency.AGE_QUESTION.search(self.text(parts)), parts)

    def test_price_label_selects_the_model_for_this_child(self):
        self.start()
        self.send('اريد قمصله ولاديه', ad=False)
        state = self.entry.store.snapshot(self.scope)['data']
        catalog = self.entry.load_catalog('baraah-kids')
        self.assertEqual(['J1'], self.entry.runtime.models_by_price_label(
            self.scope, catalog, state, 'اريد القمصلة ام ١٨'))
        self.send('ولادي قمصلة ام ١٨', ad=False)
        self.assertEqual('J1', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])

    def test_price_label_picks_among_offered_models(self):
        self.start()
        catalog = self.entry.load_catalog('baraah-kids')
        pick = self.entry.runtime.resolved_multi_photo_picks
        self.assertEqual(['J1'], pick(catalog, ['J1', 'J3'], 'ام ١٨'))
        self.assertEqual(['J3'], pick(catalog, ['J1', 'J3'], 'دزيلي شكله ابو 12'))
        self.assertEqual(set(), price_labels('ام 5 سنوات'))
        self.assertEqual(set(), price_labels('غالية ب18'))
        self.assertEqual(set(), price_labels('ام علي 07700000018'))

    def test_failed_decision_keeps_the_chat_open_for_the_next_message(self):
        self.start()
        failure = DecisionRejected('backup_model_failed')
        with patch.object(self.entry.runtime, 'turn', side_effect=failure):
            result, _ = self.send('اريد وحده', ad=False)
        self.assertEqual('needs_review', result['action'])
        self.assertEqual((1, 'active'), (self.pending(), self.mode()))
        result, _ = self.send('اكو ترجيع؟', ad=False)
        self.assertEqual('continue', result['action'], result)


class AgeTests(unittest.TestCase):
    def test_written_ages(self):
        for text, expected in (
                ('٧ـ٨سنوات', [8]), ('عمر 7-8 سنوات', [8]), ('11و10سنه', [11, 10]), ('8 و 10 سنوات', [8, 10]),
                ('6ونص', [6.5]), ('واحد ٦ واللخ ٩', [6, 9]), ('6 سنوات و 3 اشهر', [6.25]),
                ('عدد 2 و 5 سنوات', [5]), ('من 5 الى 10 سنوات', [])):
            self.assertEqual(expected, product_variants.child_ages(text), text)

    def test_warehouse_list_keeps_the_missing_size_missing(self):
        years = product_variants.size_data('7 سنوات، 8 سنوات، 10 سنوات')['years']
        self.assertEqual([(7, 8), (10, 10)], years)
        shown = product_variants.display('7 سنوات، 8 سنوات، 10 سنوات', 'sizes')
        self.assertEqual(years, product_variants.size_data(shown)['years'])
        self.assertEqual([(7, 10)], product_variants.size_data('من 7 سنوات إلى 10 سنوات')['years'])
        self.assertEqual([(5, 10)], product_variants.size_data('من 5 الى 10 سنة')['years'])

    def test_sold_out_age_gets_an_alternative_not_silence(self):
        source = model('J4', 'قمصلة مدرسية', 'outerwear', 'children', '7 سنوات، 8 سنوات، 10 سنوات', 17000)
        reply = child_availability.reply(source, [source, *CATALOG], 'متوفر عمر ٥سنوات')
        self.assertFalse(reply['requires_human'])
        self.assertIn('لعمر 5 سنوات مو ضمن قياساته', reply['reply'])
        self.assertIn('قمصلة خضراء', reply['reply'])
        self.assertIn('لعمر 9 سنوات مو ضمن قياساته',
                      child_availability.reply(source, [source], 'متوفر عمر 9 سنوات')['reply'])

    def test_a_body_weight_is_not_a_child_height(self):
        for text in ('يلبس وزن 90', 'وزني ٩٠', 'الوزن 80 الى 100', 'وزن من 80 الى 100', 'وزنها تقريبا 110'):
            self.assertIsNone(child_size_index.parse_age_range(text), text)
        for text in ('قياس 120', '80, 90, 100', 'عمر 6 سنوات', 'من 2 الى 6 سنوات'):
            self.assertEqual(child_size_index.parse_age_range(text),
                             child_size_index.parse_age_range(text + ' وزنه 90'), text)
            self.assertIsNotNone(child_size_index.parse_age_range(text), text)

    def test_a_boy_is_not_offered_the_girls_set(self):
        from types import SimpleNamespace
        from account_app.sales_runtime.second_item import audience_per_age, build_two_children_parts
        girls = model('G1', 'طقم بناتي احمر', 'sets', 'girls', 'من 4 الى 10 سنة', 19000)
        boys = model('B1', 'تراك ولادي', 'tracksuits', 'boys', 'من 6 الى 12 سنة', 15000)
        for text in ('اريد ملابس لفتاة بعمر 7 سنوات وولد بعمر 10 سنوات', 'البنت اريد لعمر 7 سنوات\nواريد لولد عمر 10 سنوات',
                     '7 سنوات بنت و 10 سنوات ولد'):
            self.assertEqual({7.0: 'girls', 10.0: 'boys'}, audience_per_age(text), text)
            with m.app.app_context():
                both = build_two_children_parts(m.get_db(), 'baraah-kids', SimpleNamespace(products={'G1': girls, 'B1': boys}), None, text)
                alone = build_two_children_parts(m.get_db(), 'baraah-kids', SimpleNamespace(products={'G1': girls}), None, text)
            self.assertIn('لعمر 10 سنوات (تراك ولادي)', both[-1]['text'])
            self.assertIn('لعمر 7 سنوات (طقم بناتي احمر)', both[-1]['text'])
            self.assertIsNone(alone)
        for text in ('عمر 7 سنوات و 10 سنوات', 'بنت عمر 7 سنوات و 10 سنوات', 'بنات 7 سنوات و 10 سنوات'):
            self.assertEqual({}, audience_per_age(text), text)


class EnrollTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming

    def routed_with(self, reason):
        with m.app.app_context():
            db = m.get_db()
            db.execute("INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at) "
                       "VALUES(?,'khuyoot','x',?,'pending','2026-12-22T14:00:00+03:00')", (self.sender, reason))
            db.commit()
        self.incoming(10, 'متوفر؟')
        with m.app.app_context():
            return live.route(m.get_db(), self.sender) is not None

    def test_note_from_a_switched_off_store_does_not_divert_the_chat(self):
        self.assertTrue(self.routed_with('AI متوقف (ai_globally_disabled); رسالة جديدة من الزبون تحتاج تدخل بشري'))

    def test_age_written_while_the_store_was_off_is_known(self):
        self.start_patch(patch.dict(os.environ, SALES_RUNTIME_MODE='all'))
        stamp = datetime.now(m.BAGHDAD_TZ)
        with m.app.app_context():
            db = m.get_db()
            for number, text, days in ((1, 'عمر 9 سنوات', 5), (2, '6سنة', 0)):
                db.execute("INSERT INTO messages(sender_id,store_id,direction,message_type,text,created_at) "
                           "VALUES(?,'khuyoot','incoming','text',?,?)",
                           (self.sender, text, (stamp - timedelta(days=days, hours=1)).isoformat()))
            db.commit()
        self.incoming(10, 'لا ردت بنطرون ويا')
        with m.app.app_context():
            data = m.get_db().execute('SELECT data FROM sales_v2_scopes').fetchone()[0]
        self.assertEqual([72], [child['age_months'] for child in json.loads(data)['known_facts']['children']])

    def test_real_staff_review_still_diverts(self):
        self.assertFalse(self.routed_with('خدمة مطلوبة: exchange_or_return'))


if __name__ == '__main__':
    unittest.main()
