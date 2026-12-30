"""«يم العمارة الخضراء» is an address; «تمام» to «أثبتلج … هسه؟» books that cart. Synthetic text only."""
import json
import unittest

from account_app import product_variants
from account_app.sales_runtime.store import digest
from account_app.tests import test_dec22_live_conversations as base


class GreenBuilding(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    order_count = base.ConversationTests.order_count

    BLACK = base.model('K1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')
    GREEN = base.model('G1', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر')

    def test_landmarks_are_not_colours(self):
        for text in ('بغداد الحي يم العمارة الخضره', 'قرب المجمع الابيض', 'مقابل البناية الحمراء', 'يم جامع الاحمر'):
            self.assertEqual([], product_variants.colors(text), text)
        for text, colour in (('القمصلة الخضره', 'أخضر'), ('اريد الكوت الابيض', 'أبيض'), ('قمصلة مدرسة خضره', 'أخضر')):
            self.assertEqual([colour], product_variants.colors(text), text)

    def test_the_address_brings_no_other_model(self):
        sent = self.talk([self.BLACK, self.GREEN], [
            ('', 'IMG:K1'), ('قياس ٩سنوات اسود', 'متوفر، دزيلي العنوان ورقم الموبايل'),
            ('العنوان بغداد الحميدية يم العمارة الخضره', 'تمام'), ('07700000000', 'تمام')])
        self.assertNotIn('أخضر', self.text(sent[2][1]))
        self.assertEqual(('booked', 1), (sent[-1][0]['action'], self.order_count()))

    def test_the_closing_question_carries_its_cart(self):
        self.talk([self.BLACK, self.GREEN], [
            ('', 'IMG:K1'), ('قياس ٩سنوات اسود', 'متوفر، دزيلي العنوان ورقم الموبايل'),
            ('العنوان بغداد الحميدية يم الجامع', 'تحبين أجهزلج الطلب؟')])
        store = self.entry.store

        def phone(state):
            state['contact']['phone'] = '07700000000'
            state['contact_events']['phone'] = self.db.execute('SELECT MAX(id) FROM sales_v2_events').fetchone()[0]
            return {}
        store.apply(self.scope, 'phone', store.snapshot(self.scope)['version'], {}, phone)
        self.entry.responses.writer = lambda _context: [dict(type='text', text='هذا كوت اسود قياس 9 سنوات')]
        self.send('هذا', ad=False)
        part = json.loads(self.db.execute(
            "SELECT payload FROM sales_v2_outbox WHERE reply_key LIKE 'checkout-net:%' ORDER BY id DESC LIMIT 1").fetchone()[0])
        self.assertEqual(digest(store.snapshot(self.scope)['data']['cart']), part['cart_key'])
        outcome, _ = self.send('تمام', ad=False)
        self.assertEqual(('booked', 1), (outcome['action'], self.order_count()))


if __name__ == '__main__':
    unittest.main()
