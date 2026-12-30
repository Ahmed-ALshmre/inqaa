"""A customer back after days from a new ad is answered about that ad, not last week's model. Synthetic text only."""
import unittest

from account_app.sales_runtime.light_turns import classify_light_turn
from account_app.tests import test_dec22_live_conversations as base


class BackFromNewAd(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    OLD = base.model('B1', 'قمصلة قديمة', 'outerwear', 'boys', 'من 6 الى 7 سنة', 12000, colors='بني')
    NEW = dict(base.model('R1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 15000, colors='احمر'),
               ad_ids=['120000000000000001'])

    def visit(self, text='سلام', days=5, ad_id='120000000000000001', seen=''):
        self.tearDown()
        self.setUp()
        self.talk([self.OLD, self.NEW], [('', 'IMG:B1'), ('عمر 7 سنوات', 'متوفر')])
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-?', (days * 86400,))
        if seen:
            self.db.execute("UPDATE sales_v2_events SET payload=json_set(payload,'$.ad',json(?))", ('{"ad_id":"%s"}' % seen,))
        self.db.commit()
        self.entry.responses.writer = lambda _context: [dict(type='text', text='القمصلة البنية متوفرة')]
        self.mid += 1
        self.entry.receive(store_id=self.sid, channel='chatwoot', account_id='audit', sender_id='replay',
                           message_id=str(self.mid), text=text, media_kind='text', ad=dict(ad_id=ad_id))
        said = []
        while part := self.entry.store.claim_reply(self.scope):
            said.append(part['payload'])
            self.entry.store.settle_reply(self.scope, part['id'], 'accepted', f'receipt-{part["id"]}')
        return self.text(said), self.entry.store.snapshot(self.scope)['data']

    def test_the_new_ad_opens_a_new_visit(self):
        for text in ('سلام', 'اسلام عليكم', 'السلام عليكم'):
            said, state = self.visit(text)
            self.assertIn('قمصلة كاروهات', said, text)
            self.assertIn('15 ألف', said)
            self.assertEqual(('R1', []), (state['focus_product_id'], state['cart']))

    def test_the_same_visit_or_the_same_ad_keeps_its_model(self):
        for case in (dict(days=0), dict(seen='120000000000000001')):
            said, _ = self.visit(**case)
            self.assertIn('القمصلة البنية', said, case)

    def test_a_common_typing_slip_is_a_greeting(self):
        self.assertEqual('greeting', classify_light_turn('اسلام عليكم'))


if __name__ == '__main__':
    unittest.main()
