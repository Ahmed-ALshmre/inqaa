"""We asked for the address; it came from under another ad, and the order was never saved."""
import unittest

from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

SET = base.model('T1', 'طقم رباط', 'sets', 'boys', 'من 1 الى 6 سنة', 17000, colors='رصاصي نيلي', size_system='legacy')
JACKET = base.model('Z', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر',
                    size_system='legacy', ad_ids=['999'])


class AddressFromAnotherAd(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def asked_for_the_address(self, offer):
        self.talk([SET, JACKET], [('مرحبا', 'مراحب عيوني')])
        self.entry.media = lambda *_: dict(status='matched', product_ids=['T1'], latest_match='T1', product_id='T1')
        self.decide.return_value = dict(intent='continue', changes=[
            dict(values=dict(product_id='T1', size='5 سنوات', color='نيلي'))])
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=[offer])
        self.send('عمر ٥ سنه', kind='image', refs=['photo'], ad=False)
        self.entry.media = lambda *_: None
        self.decide.return_value = dict(intent='continue')

    def from_the_jacket_ad(self, text):
        self.mid += 1
        return self.entry.receive(store_id=self.sid, channel='chatwoot', account_id='audit', sender_id='replay',
                                  message_id=str(self.mid), text=text, media_kind='text', media_ref=None, ad=dict(ad_id='999'))

    def test_the_address_is_for_the_piece_we_asked_about(self):
        self.asked_for_the_address('دزيلي العنوان ورقم الموبايل حتى أطلعه الج وتفحصينه كدام المندوب 🌷')
        result = self.from_the_jacket_ad('بغداد شارع تجريبي قرب محل تجريبي\n07700000001\nاي افحصه')
        self.assertEqual('booked', result['action'])
        self.assertEqual(['طقم رباط'], [row[0] for row in self.db.execute('SELECT product_name FROM orders')])

    def test_a_question_from_the_new_ad_is_about_the_new_ad(self):
        self.asked_for_the_address('دزيلي العنوان ورقم الموبايل حتى أطلعه الج وتفحصينه كدام المندوب 🌷')
        self.from_the_jacket_ad('بيش هاي')
        self.assertEqual('Z', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])
        self.assertEqual(0, self.order_count())


if __name__ == '__main__':
    unittest.main()
