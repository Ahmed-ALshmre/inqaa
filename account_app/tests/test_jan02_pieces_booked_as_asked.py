"""«الثانيه عمر ١٤» booked one jacket of two, «كل واحد شكل او لون» booked three navy coats,
and a late customer was told we had «رفعت استعجال فوري لشركة التوصيل» when nothing was filed."""
import json
import unittest

from account_app.sales_runtime import copy_guard, second_item
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

COAT = base.model('N1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='نيلي')
CHECK = dict(type='text', text='تريد القطعتين: الأولى والثانية، لو قطعة وحدة بس؟', two_children_check=True,
             two_children_items=['قطعة لعمر 10 سنوات', 'قطعة لعمر 12 سنة'], quoted_total=45000)


class PiecesBookedAsAsked(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk'):
        locals()[_name] = getattr(Scaffold, _name)

    def holding(self, *lines):
        return dict(cart=[dict(product_id='N1', color=color, quantity=n, size='12 سنة') for color, n in lines])

    def after_check(self, text):
        self.talk([COAT], [('', 'IMG:N1'), ('عمر 10 سنوات', 'إي متوفر')])
        row = self.db.execute('SELECT id FROM sales_v2_outbox WHERE scope=? ORDER BY id DESC LIMIT 1', (self.scope.key,)).fetchone()
        self.db.execute('UPDATE sales_v2_outbox SET payload=? WHERE id=?', (json.dumps(CHECK, ensure_ascii=False), row[0]))
        self.db.commit()
        self.say(text)
        self.db.execute("UPDATE sales_v2_outbox SET status='accepted'")
        return second_item.missing_second_child(self.db, self.scope, self.holding(('نيلي', 1)))

    def say(self, text):
        self.entry.store.append(self.scope, f'e-{text}', kind='message', actor='customer', payload=dict(text=text))

    def test_the_second_piece_gets_another_age(self):
        self.assertEqual(dict(staff=True), self.after_check('اكبر شي الثانيه عمر ١٤'))

    def test_one_age_alone_is_still_one_piece(self):
        self.assertIsNone(self.after_check('عمر ١٤'))

    def test_each_in_its_own_colour(self):
        self.talk([COAT], [('', 'IMG:N1')])
        wants = lambda *lines: second_item.wanted_each_different(self.db, self.scope, self.holding(*lines))
        self.say('اريد ثلاث قطع')
        self.assertFalse(wants(('نيلي', 3)))
        self.say('لا اريد كل واحدشكل او لون')
        self.say('شكد يصيرن كلهن')
        self.assertTrue(wants(('نيلي', 2), ('نيلي', 1)))
        self.assertEqual(dict(staff=True), second_item.missing_second_child(self.db, self.scope, self.holding(('نيلي', 3))))
        self.assertFalse(wants(('نيلي', 1)))
        self.assertFalse(wants(('نيلي', 2), ('اسود', 1)))
        self.say('خلاص كلهن نيلي')
        self.assertFalse(wants(('نيلي', 3)))

    def test_no_urgent_request_is_claimed(self):
        say = lambda text: copy_guard.validate_fulfillment([dict(type='text', text=text)], {})
        for text in ('هسة دخلت للسيستم ورفعت استعجال فوري لشركة التوصيل', 'سويتلج طلب استعجال'):
            with self.assertRaises(ValueError, msg=text):
                say(text)
        say('حقج علينا، هسه نتابع طلبج ونرجعلج')


if __name__ == '__main__':
    unittest.main()
