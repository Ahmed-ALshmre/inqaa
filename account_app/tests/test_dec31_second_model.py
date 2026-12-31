"""«تحبين تشوفين الموديل الثاني؟» «ابعثي»: the other model is sent, not the one already refused. Synthetic text only."""
import unittest

from account_app.sales_runtime.intent import purchase_selected
from account_app.tests import test_dec22_live_conversations as base


class SecondModel(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    PINK = base.model('J1', 'قمصلة محير', 'outerwear', 'children', 'من 9 الى 14 سنة', 15000, colors='وردي')
    BROWN = base.model('J3', 'قمصلة محير', 'outerwear', 'children', '150، 160', 15000, colors='جوزي، وردي')
    OFFER = 'عندنا موديل ثاني بيه جوزي ووردي بـ15 ألف. تحبين تشوفين الموديل الثاني بالجوزي؟'

    def after(self, said, reply, products=None):
        self.tearDown()
        self.setUp()
        return self.talk(products or [self.PINK, self.BROWN], [
            ('', 'IMG:J1'), ('12\nسنة', 'إي متوفر'), ('اكو لون غير الوردي', 'لا حياتي بس الوردي'),
            ('اريد قمصلة', said), (reply, 'هاي القمصلة.')])[-1][1]

    def pictures(self, parts):
        return [part['product_id'] for part in parts if part.get('type') == 'image']

    def test_yes_to_the_second_model_sends_it(self):
        for reply in ('ابعثي', 'اي', 'دزي صورته'):
            parts = self.after(self.OFFER, reply)
            self.assertEqual(['J3'], self.pictures(parts), reply)
            self.assertIn('جوزي', self.text(parts))

    def test_nothing_is_guessed(self):
        third = base.model('J4', 'قمصلة صوف', 'outerwear', 'children', 'من 9 الى 14 سنة', 15000, colors='جوزي')
        self.assertNotIn('الموديل الثاني', self.text(self.after(self.OFFER, 'اي', [self.PINK, self.BROWN, third])))
        self.assertNotIn('J3', self.pictures(self.after('متوفر بالوردي، نثبته؟', 'اي')))

    def test_no_then_a_kind_of_piece_is_not_a_purchase(self):
        self.assertFalse(purchase_selected('لا\nاريد قمصلة'))
        for text in ('لا اريد القمصلة', 'اريد قمصلة', 'لا\nاريد قمصلة سودة عمر 6'):
            self.assertTrue(purchase_selected(text), text)


    def test_everything_i_want_is_missing_is_not_a_purchase(self):
        for text in ('كولشي اريده ماكو', 'ياااا\nكل شي اريده ماكو', 'اللي اريده مو موجود'):
            self.assertFalse(purchase_selected(text), text)
        for text in ('اريده', 'كولشي اريده احجزي', 'اي اريدها ماكو مشكلة'):
            self.assertTrue(purchase_selected(text), text)


if __name__ == '__main__':
    unittest.main()
