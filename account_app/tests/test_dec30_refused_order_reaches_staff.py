"""A refused piece, a swap we offered, and the total of a saved order. Synthetic text only."""
import unittest

from account_app.tests import test_dec22_live_conversations as base


class RefusedOrder(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def begin(self, said='تدللين.'):
        self.talk([dict(base.model('K1', 'قمصلة كاروهات', 'outerwear', 'boys', 'من 4 الى 12 سنة', 12000, colors='احمر',
                                   size_system='legacy'), ad_ids=['ad-audit'])], [])
        self.said = [said]
        self.entry.responses.writer = lambda _c: [dict(type='text', text=self.said[0])]
        self.decide.return_value = dict(intent='continue')

    def reviews(self):
        return [r[0] for r in self.db.execute('SELECT reason FROM human_reviews ORDER BY id')]

    def test_size_reason_is_noted_even_beside_an_old_note(self):
        self.begin()
        self.db.execute("""INSERT INTO human_reviews(sender_id,store_id,message_text,reason,status,created_at)
            VALUES(?,?,'','خدمة مطلوبة: order_tracking','pending','2026-12-01T10:00:00+03:00')""", (self.scope.sender, self.scope.store))
        self.db.commit()
        self.entry.responses.history_loader = lambda *_: [dict(actor='store', text='بلغونا رفضتوا الطلب ممكن اعرف السبب وشنو الخلل؟')]
        _, parts = self.send('كلش جبيره', ad=False)
        self.assertIn('سجلت ملاحظتج', self.text(parts))
        self.assertEqual(1, self.reviews().count('خدمة مطلوبة: exchange_or_return'))

    def test_yes_to_our_swap_goes_to_staff_without_a_promise(self):
        self.begin('قياس 9 سنوات متوفر. تحبين نثبت طلب التبديل هسه؟')
        self.send('والله ما انتبهت عليه', ad=False)
        result, parts = self.send('اي\nقلتو\nثبتوو', ad=False)
        self.assertEqual(('human', 'exchange_or_return'), (result.get('action'), result.get('reason')))
        self.assertFalse(parts)

    def test_no_to_our_swap_is_not_a_handoff(self):
        self.begin('قياس 9 سنوات متوفر. تحبين نثبت طلب التبديل هسه؟')
        self.send('والله ما انتبهت عليه', ad=False)
        self.said[0] = 'تدللين.'
        self.assertNotEqual('human', self.send('لا شكرا', ad=False)[0].get('action'))

    def test_total_of_the_saved_order_includes_delivery(self):
        self.begin()
        self.decide.return_value = dict(intent='buy', changes=[dict(values=dict(
            product_id='K1', size='8 سنوات', size_system='legacy'))], contact={}, answer=dict(facts=[], question_field=None))
        self.send('اريد عمر ٨ سنوات')
        self.decide.return_value = dict(intent='continue')
        self.send('ثبتي', ad=False)
        self.send('07700000000 بغداد الكرادة', ad=False)
        total = self.db.execute('SELECT total_amount FROM orders').fetchone()[0]
        self.assertEqual(17000, total)
        self.said[0] = 'سعر القطعة 12 ألف.'
        for asked in ('كم اجمالي سعر الطلب مالتي', 'ايش قد سعر الطلب'):
            _, parts = self.send(asked, ad=False)
            self.assertIn('المسجل قمصلة كاروهات', self.text(parts), asked)
            self.assertIn('17 ألف', self.text(parts), asked)


if __name__ == '__main__':
    unittest.main()
