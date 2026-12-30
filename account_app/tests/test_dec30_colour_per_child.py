"""«واحد رصاصي. واحد نيلي» for two held pieces: we say whose is which, and one yes books it."""
import json
import unittest

from account_app import checkout
from account_app.tests import test_dec18_receipts as base


class ColourPerChild(unittest.TestCase):
    setUp = base.Receipts.setUp
    send = base.Receipts.send
    last = base.Receipts.last
    order = base.Receipts.order

    def hold(self):
        children = [dict(product_id='P034', age_months=72, color=''), dict(product_id='P034', age_months=96, color='')]
        self.entry.runtime.decide = lambda _: dict(intent='buy', changes=[dict(new_line=True, values=c) for c in children],
                                                   contact={}, answer=dict(facts=[], question_field=None))
        self.send(1, 'احجزلي قمصلتين وحدة عمر 6 ووحدة عمر 8 كركوك حي النصر 07700000001',
                  ad=dict(ad_id='120252420612220095'))
        self.assertEqual(self.order()['status'], checkout.COLOR_REVIEW_STATUS)
        self.assertEqual(len(json.loads(self.order()['order_items'])), 2)

    def test_two_colours_are_repeated_back_then_booked(self):
        self.hold()
        self.send(2, 'واحد اسود. واحد نيلي')
        said = self.last()
        self.assertIn('الأسود قياس 6', said['text'])
        self.assertIn('النيلي قياس 8', said['text'])
        self.assertEqual(self.order()['status'], checkout.COLOR_REVIEW_STATUS)
        self.assertEqual(self.send(3, 'اي')['action'], 'booked')
        self.assertEqual(self.order()['status'], 'new')
        self.assertEqual([i['color'] for i in json.loads(self.order()['order_items'])], ['أسود', 'نيلي'])

    def test_one_colour_still_answers_for_both(self):
        self.hold()
        self.assertEqual(self.send(2, 'اسود')['action'], 'booked')
        self.assertEqual([i['color'] for i in json.loads(self.order()['order_items'])], ['أسود', 'أسود'])


if __name__ == '__main__':
    unittest.main()
