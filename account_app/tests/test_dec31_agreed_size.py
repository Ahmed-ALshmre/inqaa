"""The size we chose together is the size booked, and small misreadings around it. Synthetic text only."""
import unittest
from unittest.mock import patch

from account_app import app as m, product_variants
from account_app.sales_runtime import copy_guard, intent, reply_style
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_after_booking_replies import AfterBooking


class AgreedSize(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    start = base.ConversationTests.start
    seed = base.ConversationTests.seed
    focus_on = base.ConversationTests.focus_on
    order_count = base.ConversationTests.order_count
    book = AfterBooking.book

    SET = base.model('R1', 'طقم رباط', 'sets', 'boys', 'من 1 الى 6 سنة', 17000, colors='رصاصي')
    ADVICE = 'ما دام خشن عيوني، ناخذله قياس 3 سنوات حتى يجي مرتاح عليه.\nتحبين نثبتلج إياه؟'

    def booked_size(self, *replies):
        self.tearDown()
        self.setUp()
        self.talk([self.SET], [('', 'IMG:R1'), ('عمر ٢سنه بس خشن', self.ADVICE)])
        for text in (*replies, 'بغداد شارع تجريبي قرب محل تجريبي', '07700000001'):
            self.send(text, ad=False)
        return self.db.execute('SELECT size FROM orders').fetchone()[0]

    def test_the_larger_size_we_advised_is_booked(self):
        self.assertEqual('3 سنوات', self.booked_size('مع التوصيل السعر', 'تمام'))

    def test_the_customer_can_still_keep_the_childs_age(self):
        self.assertEqual('2 سنوات', self.booked_size('لا خليه عمر سنتين', 'تمام'))

    def test_a_misspelt_year_still_changes_the_size(self):
        for text in ('واذا قالبه صغير خل يكون مالت ٥ ينوات\nسنوات', 'لا خليه 5 سنرات', 'لا خليه 5 سنوت'):
            self.assertEqual('5 سنوات', self.booked_size(text, 'تمام'), text)
        self.assertEqual([], product_variants.child_ages('اريد 5 حلوات'))

    def test_an_old_order_never_proves_a_new_one(self):
        for text in ('ملبوس الهنا 🌸 وطلب قمصلة كاروهات الجديدة هم تثبت يمنا ويوصلج بأقرب وقت.', 'طلبج الجديد مثبت عيوني'):
            with self.assertRaises(ValueError):
                copy_guard.validate_order_claims(text, dict(order_saved=True))
        for text in ('طلبج الأول مثبت كما هو', 'الطلب الجديد بعده مو مثبت، دزيلي العنوان', 'تحبين أثبتلج الطلب الجديد؟'):
            copy_guard.validate_order_claims(text, dict(order_saved=True))

    def test_only_the_black_coat_after_booking_is_no_late_order(self):
        self.book()
        result, _ = self.send('لا\nإذا ماكو حجزيلي بس الكوت الأسود', ad=False)
        self.assertNotEqual('order_tracking', result.get('reason'))
        result, _ = self.send('الكوت أسود ما أريد غير  لون', ad=False)
        self.assertNotEqual('human', result['action'])
        self.assertEqual('exchange_or_return', self.send('اريد غير لون وصلني غلط', ad=False)[0].get('reason'))

    def test_a_condition_before_buying_is_not_a_return(self):
        for text in ('تمام حبيبي بس ذا مو اصلي ارجعه', 'اذا مو اصلي ارجعه'):
            self.assertTrue(intent.prepurchase_return_question(text), text)
        self.assertFalse(intent.prepurchase_return_question('وصلني مو اصلي ارجعه'))

    def test_a_reminder_reads_a_list_of_ages(self):
        card = dict(product_id='P1', store_id='nasmat-tifl', product_name='فستان تجريبي', price='12000', stock='متوفر',
                    status='active', sizes='1، 2، 3', colors='اسود', size_system='legacy', audience='girls')
        with patch.object(m, 'load_active_products', return_value=[card]), \
                patch.object(m.variant_inventory, 'with_stock', side_effect=lambda _db, _store, rows: rows):
            said = [m._build_smart_followup_message(None, 'nasmat-tifl', 'x', card, dict(
                known_facts=dict(children=[dict(age_months=months)]), last_open_point='confirm')) for months in (48, 24)]
        self.assertIsNone(said[0])
        self.assertIn('متوفرة', said[1])

    def test_another_models_colour_never_gets_this_models_price(self):
        class Catalog:
            products = {'A': base.model('A', 'قمصلة محير', 'outerwear', 'children', 'من 9 الى 14 سنة', 15000, colors='وردي')}
        def said(text):
            parts = reply_style.polish([dict(type='text', text=text)], message='اكو بعد غير لون متوفر',
                                       state=dict(focus_product_id='A', cart=[]), catalog=Catalog, policy={}, recent=[],
                                       gender='female', ages=[], size_told=False)
            return ' '.join(p['text'] for p in parts)
        self.assertNotIn('15', said('متوفر منها بس هذا اللون البنفسجي حالياً.'))
        self.assertIn('15', said('إي متوفرة باللون الوردي.'))


if __name__ == '__main__':
    unittest.main()
