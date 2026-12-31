"""Two buyers who said yes several times and got no order, and three replies that broke the owner's rules."""
import unittest

from account_app import checkout
from account_app.sales_runtime import copy_guard, intent
from account_app.sales_runtime.checkout_net import honest_booking
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

NAVY = base.model('N1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='نيلي')
BLACK = base.model('B1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')


class RepeatedYes(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def say(self, text, reply):
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=reply.split('|'))
        return self.send(text, ad=False)[0]

    def navy_waiting_black_pictured(self, about_photo):
        """The navy coat waits in the cart; then the customer sends a photo of the black one."""
        self.talk([NAVY, BLACK], [('', 'IMG:N1'), ('اكو توصيل اربيل', 'إي نعم')])
        self.decide.return_value = dict(intent='continue', changes=[
            dict(values=dict(product_id='N1', size='9 سنوات', color='نيلي'))])
        self.say('9 سنوات', 'إي نعم أخي، قياس 9 سنوات متوفر بكوت نيلي.')
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.reviewer = None
        self.entry.responses.writer = lambda _context: [dict(type='text', text=about_photo)]
        self.entry.media = lambda *_: dict(status='matched', product_ids=['B1'], latest_match='B1', product_id='B1')
        self.send('', kind='image', refs=['photo-black'], ad=False)
        self.entry.media = lambda *_: None

    def booked(self):
        return [row[0] for row in self.db.execute('SELECT color FROM orders')]

    def test_yes_to_the_named_piece_books_it_even_after_another_photo(self):
        self.navy_waiting_black_pictured('متوفر')
        self.say('تمام', 'أخي، صار.')
        self.say('عنوان اربيل شارع تجريبي 07700000001', 'أخي، صار.')
        self.assertEqual(0, self.order_count())
        self.assertEqual('booked', self.say('تمام ثبت', 'أخي، صار.')['action'])
        self.assertEqual(['نيلي'], self.booked())

    def test_book_it_under_words_about_the_pictured_coat_takes_that_coat(self):
        self.navy_waiting_black_pictured('هذا كوت اسود تركي سعره 20 ألف، ومتوفر منه قياس لعمر 9 سنوات.')
        self.say('تمام ثبت', 'أخي، صار.')
        self.say('عنوان اربيل شارع تجريبي 07700000001', 'أخي، صار.')
        self.say('تمام ثبت', 'أخي، صار.')
        self.assertEqual(['أسود'], self.booked())

    def test_unusual_yes_is_a_confirmation(self):
        self.assertTrue(checkout.is_confirmation('أثبت'))
        self.assertFalse(checkout.is_confirmation('ما اثبت'))
        self.assertFalse(checkout.is_confirmation('شوكت اثبت'))

    def test_sheikhan_is_a_place_we_know(self):
        for text in ('ناحية كلكجي قضاء شيخان', 'شيخان'):
            self.assertEqual('نينوى', checkout.contact_fields(text, {}).get('province'), text)
        self.assertEqual('دهوك', checkout.contact_fields('دهوك شيخان', {}).get('province'))

    def test_measuring_tomorrow_is_not_a_delivery_deadline(self):
        self.assertIsNone(intent.constraint('حلوات هسه هي نايمه عادي الصبح اشبرها واردلك خبر'))
        for text in ('لازم يوصل باجر', 'واذا يوصل باجر اخذه', 'اريده باجر'):
            self.assertEqual('delivery_deadline', intent.constraint(text)['kind'], text)

    def test_refused_piece_never_costs_the_delivery(self):
        with self.assertRaisesRegex(ValueError, 'return_fee'):
            copy_guard.validate_copy([dict(type='text', text=(
                'إذا طلع بيها أي اختلاف ترجعيها مباشرة ويا المندوب وتدفعين بس أجور التوصيل 5 آلاف.'))], '')

    def test_no_order_is_being_packed_before_it_exists(self):
        for text in ('أخي، الطلب كيد التجهيز', 'طلبك قيد التجهيز'):
            with self.assertRaises(ValueError):
                copy_guard.validate_order_claims(text, {})
            copy_guard.validate_order_claims(text, dict(order_saved=True))
        parts = honest_booking([dict(type='text', text='العنوان صار كامل ومضبوط يمي.')], dict(contact=dict(phone='x')), 'male')
        self.assertEqual('وصلتني بياناتك 🌷', parts[0]['text'])


if __name__ == '__main__':
    unittest.main()
