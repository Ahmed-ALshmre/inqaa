"""The customer took a green jacket and a checked one at the total we quoted, and only the green was booked.
And «شكد يلبس؟» about a card that lists «1، 2، 3» was answered with «أتأكدلك منها»."""
import json
import unittest

from account_app.sales_runtime import checkout_net, facts, second_item
from account_app.sales_runtime.response import refused_for_mourning
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

GREEN = base.model('G1', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر')
CHECKED = dict(base.model('C1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='احمر'), offer='قطعتين ب 20 الف')
COAT = base.model('N1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='نيلي')
TOTAL = 'القمصلة الخضراء بـ 18 ألف والكاروهات بـ 12 ألف، مجموعهن يصير 30 ألف. تحبين نثبتلج القطعتين؟'
CONTACT = 'بغداد شارع تجريبي قرب محل تجريبي 07700000001'


class TwoModelsAtATotal(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def quoted(self, *later):
        self.talk([GREEN, CHECKED, COAT], [('', 'IMG:G1'), ('عمر 7 سنوات', 'إي متوفر'), ('وهذا الموديل الثاني', 'صار')])
        row = self.db.execute('SELECT id,payload FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT 1',
                              (self.scope.key,)).fetchone()
        self.db.execute('UPDATE sales_v2_outbox SET payload=? WHERE id=?', (
            json.dumps(dict(type='text', text=TOTAL), ensure_ascii=False), row[0]))
        self.db.commit()
        return [self.send(text, ad=False) for text in later]

    def booked(self):
        rows = self.db.execute('SELECT order_items FROM orders').fetchall()
        return sorted((i['product_id'], i['size']) for row in rows for i in json.loads(row[0]))

    def test_both_are_named_and_booked(self):
        self.quoted('كل ٣٠ الف', CONTACT)
        self.assertEqual([('C1', '7 سنوات'), ('G1', '7 سنوات')], self.booked())

    def test_the_last_question_names_both(self):
        self.quoted('كل ٣٠ الف')
        lines = checkout_net.agreed_lines(self.db, self.scope, self.entry.load_catalog(self.scope.store))
        self.assertEqual(['G1', 'C1'], [line['product_id'] for line in lines])
        row = self.db.execute('SELECT id,payload FROM sales_v2_outbox ORDER BY id DESC LIMIT 1').fetchone()
        self.db.execute('UPDATE sales_v2_outbox SET payload=? WHERE id=?', (
            json.dumps(dict(type='text', text='أثبتلج؟', checkout_net_lines=lines), ensure_ascii=False), row[0]))
        self.assertEqual(lines, checkout_net.accepted_line(self.db, self.scope, 'نعم'))

    def test_half_of_it_is_never_booked(self):
        self.quoted('كل ٣٠ الف')
        catalog = self.entry.load_catalog(self.scope.store)
        one = dict(cart=[dict(product_id='G1', quantity=1)])
        self.assertTrue(second_item.fewer_than_we_said(self.db, self.scope, one, catalog))
        self.send('بس وحدة', ad=False)
        self.assertFalse(second_item.fewer_than_we_said(self.db, self.scope, one, catalog))

    def test_one_is_enough_when_they_say_so(self):
        self.quoted('بس الخضراء', CONTACT)
        self.send('نعم', ad=False)
        self.assertNotIn('C1', [pid for pid, _ in self.booked()])

    def test_a_death_in_the_family_is_not_answered_with_models(self):
        asked = dict(actor='store', text='بلغونا رفضتوا الطلب ممكن اعرف السبب وشنو الخلل؟')
        self.talk([GREEN, CHECKED, COAT], [('مرحبا', 'هلا')])
        mourning = 'والله صارت عدنه\nفاتحه\nارجو المعذره'
        for kind in ('text', 'image'):
            self.entry.responses.history_loader = lambda *_, **__: [asked, dict(actor='customer', text=mourning)]
            self.entry.media = lambda *_: dict(status='unknown', product_ids=[]) if kind == 'image' else None
            _, parts = self.send(mourning, ad=False, **(dict(kind='image', refs=['p']) if kind == 'image' else {}))
            self.assertIn('البقاء لله', self.text(parts), kind)
        for text in ('اريد الفاتحه', 'اللون فاتحه', 'القياس كبير'):
            self.assertFalse(refused_for_mourning([asked, dict(actor='customer', text=text)]), text)

    def test_listed_sizes_are_an_answer(self):
        from types import SimpleNamespace
        def sizes(value, audience='girls'):
            product = dict(COAT, sizes=value, audience=audience)
            return facts.resolve(SimpleNamespace(products={'N1': product}, get=lambda _: product), 'N1', 'sizes', {})
        self.assertEqual('1، 2، 3 سنوات', sizes('1، 2، 3')['value'])
        self.assertEqual('80، 100، 110، 120', sizes('120، 80، 100، 110')['value'])
        self.assertEqual('38، 40', sizes('38، 40', 'women')['value'])
        self.assertIsNone(sizes(''))


if __name__ == '__main__':
    unittest.main()
