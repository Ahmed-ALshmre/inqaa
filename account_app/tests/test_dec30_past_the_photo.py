"""An old picture we could not read never hides the model the chat has moved on to. Synthetic text only."""
import unittest

from account_app.tests import test_dec22_live_conversations as base

AD = '120000000000000002'


class PastThePhoto(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    plain = base.ConversationTests.send

    WOOL = dict(base.model('W1', 'جاكيت صوف', 'outerwear', 'girls', 'من 6 الى 12 سنة', 16000, colors='ابيض'), ad_ids=[AD])

    def send(self, text='', *, kind='text', refs=None, ad=None, **kwargs):
        self.mid += 1
        result = self.entry.receive(store_id=self.sid, channel='chatwoot', account_id='audit', sender_id='replay',
                                    message_id=str(self.mid), text=text, media_kind=kind, media_ref=refs, ad=ad or None, **kwargs)
        parts = []
        while part := self.entry.store.claim_reply(self.scope):
            parts.append(part['payload'])
            self.entry.store.settle_reply(self.scope, part['id'], 'accepted', f'receipt-{part["id"]}')
        return result, parts

    def start(self, days=5):
        self.talk([self.WOOL], [])
        self.entry.media = lambda *_: dict(status='unknown', product_ids=[])
        self.send('', kind='image', refs=['old-photo'])
        self.db.execute('UPDATE sales_v2_events SET received_at=received_at-?', (days * 86400,))
        self.db.commit()
        self.entry.media = lambda *_: None
        self.entry.responses.writer = lambda _c: [dict(type='text', text='الجاكيت متوفر')]

    def test_after_an_ad_the_old_photo_is_over(self):
        self.start()
        self.send('متوفر؟', ad=dict(ad_id=AD))
        for text in ('طيب شكرا', 'التركواه ام سحابه', '12'):
            _, parts = self.send(text)
            self.assertNotIn('ما گدرت أعرف', self.text(parts), text)

    def test_a_photo_of_the_same_visit_still_waits(self):
        self.start(days=0)
        self.send('متوفر؟', ad=dict(ad_id=AD))
        self.assertNotEqual('W1', self.entry.store.snapshot(self.scope)['data'].get('focus_product_id'))

    def test_without_a_known_model_we_still_ask(self):
        self.start()
        _, parts = self.send('طيب بيش')
        self.assertNotIn('متوفر لعمر', self.text(parts))
        self.assertIsNone(self.entry.store.snapshot(self.scope)['data'].get('focus_product_id'))


if __name__ == '__main__':
    unittest.main()
