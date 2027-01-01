"""«ترجعيها وتدفعين بس أجور التوصيل» reached a customer; and «جاكيت / معطف وطقم / سوت» is the editor's heading."""
import unittest

from account_app import checkout, customer_copy
from account_app.sales_runtime import copy_guard, understanding
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

FEE = 'أي نعم عيوني، تفحصيها كدام المندوب وإذا ما عجبتج ترجعيها مباشرة بيده وتدفعين بس أجور التوصيل 🌸'
JACKET = base.model('P1', 'قمصلة بيبي', 'outerwear', 'children', 'من 3 الى 4 سنة', 12000, colors='اخضر')


class RefusalIsFree(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def test_the_reviewer_may_not_write_it(self):
        with self.assertRaises(ValueError):
            understanding.checked_reply(dict(reply=[FEE]), dict(policies=dict(delivery_fee=5000)))

    def test_the_last_look_makes_it_free(self):
        fixed = copy_guard.without_refusal_fee(FEE)
        self.assertIn('بدون ما تدفعين أي شي، حتى أجور التوصيل', fixed)
        self.assertFalse(copy_guard.charges_for_refusal(checkout.normalized(fixed)))
        for text in ('سعرها 12 ألف وتدفعين التوصيل 5 آلاف', 'وإذا ما عجبتج ترجعيها بدون ما تدفعين شي', FEE.replace('وتدفعين بس أجور التوصيل', 'مجاناً')):
            self.assertEqual(text, copy_guard.without_refusal_fee(text))

    def test_it_never_reaches_the_customer(self):
        self.talk([JACKET], [('', 'IMG:P1')])
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=[FEE])
        _, outbox = self.send('يعني اذا ماعجبتني اكدر ارجعها', ad=False)
        self.assertFalse(copy_guard.charges_for_refusal(checkout.normalized(self.text(outbox))), self.text(outbox))

    def test_names_a_customer_would_use(self):
        for name, label, category, wanted in (
                ('قمصلة بنفسجي', 'جاكيت / معطف', '', 'قمصلة'), ('تراك 3 قطع', 'طقم / سوت', '', 'تراك'),
                ('موديل 7', 'طقم / سوت', '', 'طقم'), ('قمصلة محير', 'جاكيت / معطف', 'قمصلة الاميرات', 'قمصلة الاميرات'),
                ('فستان كاروهات', 'فستان', '', 'فستان'), ('', '', '', '')):
            self.assertEqual(wanted, customer_copy.reply_category(
                dict(product_name=name, product_type_label=label, reply_category=category)))


if __name__ == '__main__':
    unittest.main()
