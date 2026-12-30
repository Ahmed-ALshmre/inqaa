"""A black coat waits unbooked in the cart; the customer pictures the navy one and says yes. Synthetic text only."""
import json
import unittest

from account_app.sales_runtime import checkout_net
from account_app.tests import test_dec22_live_conversations as base


class PicturedCoat(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    talk = base.ConversationTests.talk

    def chat(self, offer, answer='تمام'):
        coat = lambda pid, name, colour, **k: dict(base.model(
            pid, name, 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors=colour, size_system='legacy'), **k)
        self.talk([coat('N1', 'كوت نيلي', 'نيلي'), coat('K1', 'كوت اسود سحاب', 'اسود', ad_ids=['ad-audit'])], [])
        said = ['الكوت الأسود متوفر']
        self.entry.responses.writer = lambda _c: [dict(type='text', text=said[0])]
        self.decide.return_value = dict(intent='buy', changes=[dict(values=dict(
            product_id='K1', size='9 سنوات', size_system='legacy'))], contact={}, answer=dict(facts=[], question_field=None))
        self.send('٩ سنوات')
        self.assertEqual(['K1'], [l['product_id'] for l in self.lines()])
        self.decide.return_value = dict(intent='continue')
        self.send('دزلي صوره اله واذا اكو موديلات ثانيه', ad=False)
        self.entry.media = lambda *_: dict(status='matched', product_ids=['N1'], latest_match='N1', observed_color='نيلي')
        self.send('', kind='image', refs=['p1'], ad=False)
        self.entry.media = lambda *_: None
        said[0] = offer
        self.send('هذا الموديل تسع سنين', ad=False)
        self.send(answer, ad=False)

    def lines(self):
        return self.entry.store.snapshot(self.scope)['data']['cart']

    def test_yes_books_the_pictured_coat(self):
        self.chat('إي نعم أخي، الكوت متوفر قياس 9 سنوات بسعر 20 ألف. تحب نثبته إلك؟')
        self.send('07700000000 سماوة حي الحسين', ad=False)
        items = [json.loads(r[0]) for r in self.db.execute('SELECT order_items FROM orders')]
        self.assertEqual([[('N1', 'نيلي')]], [[(i['product_id'], i['color']) for i in row] for row in items])

    def test_a_question_about_both_keeps_the_first(self):
        self.chat('الكوت متوفر قياس 9 سنوات. تحب نثبته ويا الكوت الأول؟')
        self.assertIn('K1', [l['product_id'] for l in self.lines()])


    def test_a_photo_sent_as_a_second_piece_keeps_the_first(self):
        self.chat('الكوت متوفر قياس 9 سنوات. تحب نثبته إلك؟', 'اي الاثنين')
        self.assertIn('K1', [l['product_id'] for l in self.lines()])


class WhenDoesItCome(unittest.TestCase):
    ITEMS = [dict(product_name='قمصلة كاروهات', color='أزرق')]
    SAID = 'طلبج القمصلة الحمرا مسجل عيوني. يوصلج خلال يومين.'

    def check(self, message):
        return checkout_net.honest_change([dict(type='text', text=self.SAID)], self.ITEMS, 'female', message)[0]['text']

    def test_no_swap_is_mentioned_to_someone_asking_when(self):
        said = self.check('حبيبتي شصار ع الطلبية\nيمتى توصل؟')
        self.assertNotIn('التبديل', said)
        self.assertIn('أزرق', said)
        self.assertNotIn('الحمرا', said)
        self.assertIn('خلال يومين', said)

    def test_a_wished_colour_still_goes_to_staff(self):
        self.assertIn('التبديل بعده ما مسجل', self.check('بدليها احمر وشوكت توصل'))


if __name__ == '__main__':
    unittest.main()
