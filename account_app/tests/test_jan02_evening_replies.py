"""Evening of Jan 2: a dress listed as «1، 2، 3» whose age was asked twice, half an order nobody was told about,
two sizes promised «وتختارين» that no order held, the same «أتأكدلج» three times, and two jackets quoted for four pieces."""
import json
import unittest

from account_app.sales_runtime import checkout_net, second_item
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.intent import exchange_or_return_request
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

DRESS = base.model('D1', 'فستان كاروهات', 'dresses', 'girls', '1، 2، 3', 12000, colors='اسود')
COAT = base.model('B1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')
ADDRESS = 'بغداد شارع تجريبي قرب محل تجريبي 07700000001'


class EveningReplies(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def test_a_list_of_years_is_an_age_range(self):
        def view(sizes, audience='girls'):
            product = Catalog('baraah-kids', [dict(DRESS, store_id='baraah-kids', sizes=sizes, audience=audience)]).products['D1']
            return product['sizes'], product['selection_mode']
        self.assertEqual(('من 1 الى 3 سنة', 'age'), view('1، 2، 3'))
        for other, audience in (('1، 3، 9', 'girls'), ('120، 80، 100', 'girls'), ('38، 40', 'women'), ('1، 2، 3', 'women')):
            self.assertEqual(other, view(other, audience)[0])

    def test_eighteen_months_fits_between_one_and_three(self):
        self.talk([DRESS], [('', 'IMG:D1'), ('عمر سنه ونص', 'إي متوفر'), ('تمام ثبتيه\n' + ADDRESS, 'تمام')])
        self.assertEqual(1, self.order_count())

    def test_half_an_order_in_hand_goes_to_staff(self):
        for text in ('قطعه وحده وصلت خويه وإني موصي قطعتين', 'ها خويه القطعة الثانية شنو موضوعها', 'القطعة الثانية ما وصلت'):
            self.assertTrue(exchange_or_return_request(text), text)
        for text in ('اريد قطعه وحده', 'القطعة الثانية شنو سعرها', 'اذا طلبت قطعتين شكد', 'وصلت القطعه شكرا'):
            self.assertFalse(exchange_or_return_request(text), text)

    def test_two_sizes_to_choose_from_are_not_promised(self):
        promise = [dict(type='text', text='صار تدللين راح نجهزلج القياسين 11 و12 سوا ويه المندوب، وتاخذين اللي يناسبها وتدفعين حقه بس.')]
        item = dict(product_name='كوت اسود سحاب', color='اسود', size='12 سنوات', quantity=1)
        part = checkout_net.one_of_two_sizes(promise, [item])
        self.assertIn('قياس 12 سنوات', part['text'])
        self.assertIn('بعده ما مسجل', part['text'])
        self.assertIn('يأكده القسم', checkout_net.one_of_two_sizes(promise, [])['text'])
        self.assertIsNone(checkout_net.one_of_two_sizes(promise, [item, dict(item, size='11 سنوات')]))
        for text in ('دزيتلج القياسين 11 و12 متوفرات', 'تحبين نثبتلج القياسين؟', 'ادزلج صور اثنين تختارين منهم'):
            self.assertIsNone(checkout_net.one_of_two_sizes([dict(type='text', text=text)], []), text)

    def test_the_promise_reaches_staff_and_not_the_customer(self):
        sent = self.talk([COAT], [('', 'IMG:B1'), ('عمر 12 سنة', 'متوفر'),
                                  ('زين ادزيلي قياسين ممكن', 'نكدر ندزلج القياسين وتختارين كدام المندوب.')])
        self.assertNotIn('وتختارين كدام', self.text(sent[-1][1]))
        self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE reason LIKE '%two_sizes%'").fetchone()[0])

    def test_the_same_open_question_is_not_answered_with_the_same_sentence(self):
        self.talk([COAT], [('', 'IMG:B1'), ('عمر 8 سنوات', 'إي متوفر')])
        said = []
        for _ in range(2):
            event = self.entry.store.append(self.scope, f'q{len(said)}', kind='message', actor='customer', payload=dict(text='طوله شكد'))['id']
            self.entry.handoff_fact(self.scope, event, self.entry.store.snapshot(self.scope)['version'], dict(product_id='B1', field='length'))
            said.append(json.loads(self.db.execute('SELECT payload FROM sales_v2_outbox ORDER BY id DESC LIMIT 1').fetchone()[0])['text'])
        self.assertIn('أتأكد', said[0])
        self.assertIn('وصل للموظفين', said[1])

    def test_more_pieces_than_ages_are_not_two_alternatives(self):
        catalog = Catalog('baraah-kids', [dict(p, store_id='baraah-kids') for p in (
            base.model('V1', 'قمصلة بنفسجي', 'outerwear', 'girls', 'من 4 الى 8 سنة', 18000, colors='بنفسجي'), DRESS)])
        quote = lambda text: second_item.build_two_children_parts(self.db, 'baraah-kids', catalog, catalog.products['V1'], text)
        self.assertIsNone(quote('خليلي الكريمي مال اربع سنوات والاحمر خمس سنوات والقمصلة البنفسجية مال خمس سنوات'))
        self.assertTrue(quote('اريد لعمر 4 سنوات وعمر 5 سنوات'))


if __name__ == '__main__':
    unittest.main()
