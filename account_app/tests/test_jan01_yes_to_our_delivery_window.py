"""«اريدهن باجر» then yes to our window: the chat asked «نثبت؟» again after every «تمام» and no order was made.
And «وإذا ما عجبج تدفعين بس 5 آلاف أجور التوصيل»: a refused piece goes back free."""
import unittest

from account_app.sales_runtime.copy_guard import without_refusal_fee
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

COAT = base.model('C1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')


class YesToOurDeliveryWindow(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def before_the_answer(self):
        self.talk([COAT], [('', 'IMG:C1'), ('عمر 10 سنوات', 'إي متوفر قياس 10 سنوات')])
        self.entry.responses.reviewer = None
        for text in ('ثبتي وحده', 'اريدهن باجر عفيه العصر', 'بغداد شارع تجريبي قرب محل تجريبي', '07700000001'):
            self.send(text, ad=False)
        self.assertEqual(0, self.order_count())

    def answer(self, *texts):
        self.before_the_answer()
        for text in texts:
            result, _ = self.send(text, ad=False)
        orders = self.order_count()
        self.tearDown()
        self.setUp()
        return orders

    def test_yes_books_once(self):
        self.assertEqual(1, self.answer('تمام'))
        self.assertEqual(1, self.answer('تمام', 'تمام'))

    def test_a_date_that_is_still_required_is_not_a_yes(self):
        for text in ('لا اريدهن باجر', 'مو عادي', 'يوصل باجر؟'):
            self.assertEqual(0, self.answer(text), text)

    def test_returning_is_free_even_with_the_amount(self):
        said = without_refusal_fee('حقج تفحصين، وإذا ما عجبج يرجع وياه وتدفعين بس 5 آلاف أجور التوصيل.')
        self.assertNotIn('وتدفعين بس', said)
        self.assertIn('بدون ما تدفعين أي شي', said)
        kept = 'إذا عجبج الطلب تدفعين 25 ألف مع التوصيل'
        self.assertEqual(kept, without_refusal_fee(kept))


if __name__ == '__main__':
    unittest.main()
