"""«نثبتلك قياس 6 سنوات للكوت الأسود، دزلي الرقم والعنوان» — and when the address came the bot said the coat
does not fit a five-year-old. After a booking it also asked «أثبتلك الطلب هسه؟» under a question it could not answer."""
import json
import unittest

from account_app.sales_runtime.contact import declarations
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

COAT = base.model('B1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')
ADDRESS = 'تمام\nبغداد شارع تجريبي قرب محل تجريبي\n07700000001'


class OfferedSizeThenAddress(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def after(self, *said, answer=ADDRESS):
        self.talk([COAT], [('', 'IMG:B1'), ('عمر 5 سنوات', 'الكوت يبدأ قياسه من 6 سنوات'), ('احجزلي\nالكوت\nالاسود', 'صار')])
        scope = self.scope.key
        last = self.db.execute("SELECT id,payload FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT 1", (scope,)).fetchone()
        self.db.execute('UPDATE sales_v2_outbox SET payload=? WHERE id=?',
                        (json.dumps(dict(json.loads(last[1]), text=' '.join(said)), ensure_ascii=False), last[0]))
        self.db.commit()
        return self.send(answer, ad=False)

    def test_the_size_we_offered_is_booked(self):
        result, _ = self.after('أخي، نثبتلك قياس 6 سنوات للكوت الأسود.', 'بس دزلي رقم الموبايل والعنوان حتى نثبت الطلب')
        self.assertEqual('booked', result['action'], result)
        items = json.loads(self.db.execute('SELECT order_items FROM orders').fetchone()[0])
        self.assertEqual([('B1', '6 سنوات')], [(item['product_id'], item['size']) for item in items])

    def test_nothing_is_booked_from_a_question_or_their_own_age(self):
        for said, answer in (('تحبين نثبتلج قياس 6 سنوات؟', ADDRESS), ('إذا يناسبها نثبتلج قياس 6 سنوات.', ADDRESS),
                             ('نثبتلج قياس 6 سنوات.', 'عمرها 5 سنوات\n' + ADDRESS)):
            with self.subTest(said):
                self.after(said, answer=answer)
                self.assertEqual(0, self.order_count())
                self.tearDown()
                self.setUp()

    def test_the_coat_they_name_is_not_swapped_for_an_alternative(self):
        others = [base.model('O1', 'قمصلة بنفسجي', 'outerwear', 'girls', 'من 4 الى 9 سنة', 18000, colors='بنفسجي'),
                  base.model('R1', 'طقم بناتي', 'sets', 'girls', 'من 4 الى 9 سنة', 17000, colors='رصاصي')]
        for said, expected in (('احجزلي\nالكوت\nالاسود', 'B1'), ('احجزلي القمصلة البنفسجي', 'O1')):
            with self.subTest(said):
                self.talk([COAT, *others], [('', 'IMG:B1'), ('عمر 5 سنوات', 'الكوت يبدي من 6'), (said, 'صار')])
                self.assertEqual(expected, self.entry.store.snapshot(self.scope)['data']['focus_product_id'])
                self.tearDown()
                self.setUp()

    def test_the_coat_is_not_the_city(self):
        self.assertEqual({}, declarations('احجزلي\nالكوت\nالاسود', {}))
        self.assertEqual('واسط', declarations('الكوت', {})['province'])
        self.assertEqual('واسط', declarations('اني من\nالكوت\nحي تجريبي', {})['province'])


class UnknownFactAfterBooking(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def ask(self, *before):
        self.talk([COAT], [('', 'IMG:B1'), ('عمر 8 سنوات', 'إي متوفر'), *before])
        snap = self.entry.store.snapshot(self.scope)
        event = self.db.execute('SELECT MAX(id) FROM sales_v2_events WHERE scope=?', (self.scope.key,)).fetchone()[0]
        self.entry.handoff_fact(self.scope, event, snap['version'], dict(product_id='B1', field='closure'))
        return json.loads(self.db.execute('SELECT payload FROM sales_v2_outbox ORDER BY id DESC LIMIT 1').fetchone()[0])

    def test_a_booked_order_is_not_offered_again(self):
        part = self.ask((ADDRESS, 'تمام'))
        self.assertEqual(1, self.order_count())
        self.assertIn('أتأكد', part['text'])
        self.assertNotIn('أثبت', part['text'])
        self.assertFalse(part.get('question_field'))

    def test_before_booking_the_sale_goes_on(self):
        self.assertTrue(self.ask().get('question_field'))


if __name__ == '__main__':
    unittest.main()
