"""A second visit from an ad, a wait since the 19th, and a cancellation we only spoke of. Synthetic text only."""
import unittest

from account_app.sales_runtime.known_facts import late_delivery_complaint
from account_app.tests import test_dec22_live_conversations as base


class ReturningVisit(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def begin(self, said='تدللين.'):
        self.talk([base.model('T1', 'تراك ولادي', 'tracksuits', 'boys', 'من 1 الى 4 سنوات', 10000, colors='اخضر', size_system='legacy'),
                   dict(base.model('D1', 'فستان كروهات', 'dresses', 'girls', 'من 2 الى 6 سنوات', 12000, colors='اسود',
                                   size_system='legacy'), ad_ids=[])], [])
        self.entry.responses.writer = lambda _c: [dict(type='text', text=said)]
        self.decide.return_value = dict(intent='continue')

    def test_the_same_ad_two_weeks_later_replaces_the_old_photo(self):
        self.begin()
        self.entry.media = lambda *_: dict(status='matched', product_ids=['T1'], latest_match='T1', product_id='T1')
        self.send('', kind='image', refs=['p1'], ad=False)
        self.entry.media = lambda *_: None
        self.send('شكد السعر')  # The ad had no product card yet.
        load = self.entry.load_catalog

        def linked(store):
            catalog = load(store)
            catalog.products['D1']['ad_ids'] = ['ad-audit']
            return catalog
        self.entry.load_catalog = self.entry.runtime.catalog_loader = self.entry.responses.catalog_loader = linked
        focus = lambda: self.entry.store.snapshot(self.scope)['data']['focus_product_id']
        self.send('زين والتوصيل')
        self.assertEqual('T1', focus())  # Same visit: the picture still leads.
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-1300000')
        self.db.commit()
        self.send('شكد توصيل')
        self.assertEqual('D1', focus())

    def test_a_click_whose_turn_was_cut_short_still_counts(self):
        self.begin()
        self.products[1]['ad_ids'] = ['ad-audit']
        self.entry.media = lambda *_: dict(status='matched', product_ids=['T1'], latest_match='T1', product_id='T1')
        self.send('', kind='image', refs=['p1'], ad=False)
        self.entry.media = lambda *_: None
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-1300000')
        self.db.commit()
        # The next message arrives before this one is answered.
        self.entry.store.append(self.scope, 'cut-short', kind='message', actor='customer', payload=dict(
            text='السلام عليكم بنوته عمر 5 سنوات', ad={'ad_id': 'ad-audit'}, media_kind='text', media_ref=None))
        self.send('وشنو الالوان المتوفره')
        self.assertEqual('D1', self.entry.store.snapshot(self.scope)['data']['focus_product_id'])

    def test_waiting_since_a_date_is_a_late_order(self):
        for text in ('طلبت هذا الموديل من يوم 19 ولسه ماكو', 'حاجزة من عدكم قمصلة ولحد هسه ماكو', 'طلبت تراك ولسه ما وصلني'):
            self.assertTrue(late_delivery_complaint(text), text)
        for text in ('هذا الموديل لسه ماكو؟', 'طلبت من عمتي وتريد هذا الموديل', 'اذا طلبت اليوم ولسه ما وصل باجر ارجعه'):
            self.assertFalse(late_delivery_complaint(text), text)

    def test_a_late_order_after_an_unread_photo_goes_to_staff(self):
        self.begin()
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        self.send('', kind='image', refs=['p1'], ad=False)
        self.entry.media = lambda *_: None
        self.assertEqual('order_tracking', self.send('طلبت هذا الموديل من يوم 19 ولسه ماكو', ad=False)[0].get('reason'))

    def test_saying_we_cancel_leaves_a_note_for_staff(self):
        self.begin('عيوني، دا نلغي الطلب هسة وتروحين وترجعين بالسلامة 🌷')
        self.send('رفض طلب لو بعد', ad=False)
        self.assertIn('خدمة مطلوبة: order_cancellation_requires_fulfillment_review',
                      [r[0] for r in self.db.execute('SELECT reason FROM human_reviews')])

    def test_asking_about_a_cancellation_leaves_none(self):
        self.begin('تحبين نلغي الطلب لو نبدل القياس؟')
        self.send('شلون اسوي', ad=False)
        self.assertFalse([r for r in self.db.execute('SELECT reason FROM human_reviews') if 'cancellation' in r[0]])


if __name__ == '__main__':
    unittest.main()
