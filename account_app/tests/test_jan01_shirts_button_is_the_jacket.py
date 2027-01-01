"""Facebook's ready button «كم عدد القمصان المتاحة؟» under a jacket ad: answered «ما عدنا قمصان»."""
import json
import unittest

from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

JACKET = base.model('P1', 'قمصلة محير', 'outerwear', 'girls', 'من 9 الى 14 سنة', 15000, colors='وردي', ad_ids=['999'])
SHIRT = base.model('P2', 'قميص ابيض', 'tops', 'boys', 'من 9 الى 14 سنة', 9000, colors='ابيض')
BUTTON = 'كم عدد القمصان المتاحة؟'


class ShirtsButtonIsTheJacket(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def ask(self, products, text=BUTTON, reviewed=True):
        self.talk(products, [])
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.reviewer = (lambda *_: dict(verdict='wrong', reply=['متوفرة عيوني، من 9 إلى 14 سنة 🌷'])) if reviewed else None
        result = self.entry.receive(store_id=self.sid, channel='chatwoot', account_id='audit', sender_id='replay',
                                    message_id='first', text=text, media_kind='text', media_ref=None, ad=dict(ad_id='999'))
        said = [json.loads(row[0]).get('text') or '' for row in self.db.execute('SELECT payload FROM sales_v2_outbox')]
        heard = json.loads(self.db.execute("SELECT payload FROM sales_v2_events WHERE actor='customer' ORDER BY id DESC LIMIT 1").fetchone()[0])
        return result, '\n'.join(said), heard['text']

    def test_the_jacket_is_answered(self):
        result, said, heard = self.ask([JACKET])
        self.assertEqual('كم عدد القماصل المتاحة؟', heard)
        self.assertNotIn('ما متوفر', said, result)

    def test_the_next_line_is_answered_too(self):
        _, said, _ = self.ask([JACKET], BUTTON + '\nاكو غير الاوان', reviewed=False)
        self.assertIn('وردي', said)

    def test_a_store_with_shirts_and_a_typed_question_stay(self):
        self.assertEqual(BUTTON, self.ask([JACKET, SHIRT])[2])
        self.tearDown()
        self.setUp()
        self.assertEqual('اكو قمصان ولادي؟', self.ask([JACKET], 'اكو قمصان ولادي؟')[2])


if __name__ == '__main__':
    unittest.main()
