"""«تحب أثبتلك الطلب؟» «أثبت، ناحية كذا 07…»: asked for the address twice more, told it was complete, never booked."""
import unittest

from account_app import checkout, product_variants
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

JACKET = base.model('M1', 'قمصلة مدرسة', 'outerwear', 'children', 'من 5 الى 10 سنة', 17000, colors='اسود نيلي',
                    size_system='legacy')
PHONE = '07700000001'


class YesWithTheAddress(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def agreed(self, offer='المجموع 22 ألف.\nتحب أثبتلك الطلب بهالسعر؟'):
        self.talk([JACKET], [('10 سنوات للولد', 'تحب تشوف صورهن؟'), ('', 'IMG:M1'),
                             ('عندكم من هذا لون اسود', 'إي نعم أخي، متوفر منها اللون الأسود.')])
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=offer.split('\n'))
        self.send('نعطيك 20 ألف مع التوصيل\nلم يبق من الشتاء إلى شهرين', ad=False)
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=['صار أخي 🌷'])

    def test_it_books_at_once(self):
        self.agreed()
        result, _ = self.send(f'أثبت، ناحية تجريبية قضاء شيخان {PHONE}', ad=False)
        self.assertEqual('booked', result['action'])
        self.assertEqual([('10 سنوات', 'أسود')], [tuple(r) for r in self.db.execute('SELECT size,color FROM orders')])

    def test_an_unknown_place_books_once_its_province_is_named(self):
        self.agreed()
        self.send(f'أثبت، ناحية تجريبية قضاء تجريبي {PHONE}', ad=False)
        self.assertEqual(0, self.order_count())
        self.assertEqual('booked', self.send('تابعة للموصل', ad=False)[0]['action'])
        self.assertIn('ناحية تجريبية قضاء تجريبي', self.db.execute('SELECT address FROM orders').fetchone()[0])

    def test_a_question_does_not_book(self):
        self.agreed()
        self.send(f'اثبت لو لا؟ بغداد حي تجريبي {PHONE}', ad=False)
        self.assertEqual(0, self.order_count())

    def test_words(self):
        for text, wanted in ((f'أثبت، ناحية كذا {PHONE}', True), (f'ما اثبت {PHONE}', False), (f'اثبت لو لا {PHONE}', False),
                             ('شوكت اثبت', False)):
            self.assertEqual(wanted, checkout.explicit_purchase(text), text)
        for text, ages in (('لم يبق من الشتاء إلى شهرين', []), ('بنتي شهرين', [2]), ('قمصلة شتوي لعمر 3 اشهر', [3]),
                           ('لولد عشر السنوات', [120]), ('باقي على الشتاء شهر', [])):
            self.assertEqual(ages, [round(age * 12) for age in product_variants.child_ages(text)], text)
        known = dict(address='ناحية كذا قضاء كذا')
        self.assertEqual(dict(province='نينوى'), checkout.contact_fields('هي طابعه لموصل', known))
        self.assertEqual('ناحية كذا قضاء شيخان', checkout.contact_fields(f'أثبت، ناحية كذا قضاء شيخان {PHONE}')['address'])


if __name__ == '__main__':
    unittest.main()
