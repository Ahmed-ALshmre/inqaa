"""«اكبر قياس عدكم دزولي» must be what is booked, and refusals after booking stay refusals. Synthetic text only."""
import unittest

from account_app import product_variants
from account_app.sales_runtime import consistency, intent
from account_app.sales_runtime.checkout_net import fur_is_recorded
from account_app.tests import test_dec22_live_conversations as base


class LargestSize(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    COAT = dict(base.model('C1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, lining='مبطن ستن'), colors='نيلي')
    TRACK = base.model('T1', 'تراك 3 قطع', 'tracksuits', 'children', 'من 6 الى 14 سنة', 16000)

    def booked(self, *after):
        return self.talk([self.COAT, self.TRACK], [
            ('', 'IMG:C1'), ('عمرها سبعه سنوات بس هي دبوبه وزنها ٣٣', 'يناسبها قياس أكبر، تحبين نثبته الج؟'),
            ('اي لون نيلي اريده', 'بس دزيلي العنوان'),
            ('اي والله اكبر قياس عدكم دزولي', 'ندزلها قياس 12 سنة أكبر قياس'),
            ('النجف الكوفة ناحية الحرية قرب مدرسة الحرية 07700000000', 'تمام'), *after])

    def test_the_largest_size_reaches_the_order(self):
        sent = self.booked()
        self.assertEqual('booked', sent[-1][0]['action'])
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual(['12 سنوات'], [line['size'] for line in cart])

    def test_asking_about_the_largest_size_chooses_nothing(self):
        for text in ('شنو اكبر قياس عدكم', 'اكبر قياس متوفر شكد؟', 'اريد اعرف اكبر قياس كم', 'اريد اكبر من هذا'):
            self.assertFalse(intent.wants_largest_size(text), text)
        self.assertTrue(intent.wants_largest_size('اريد اكبر قياس'))

    def test_a_refused_add_on_is_closed_and_arrival_is_answered(self):
        sent = self.booked(('هذا ولادي ماعندي ولد بس بنيه\nشوكت يوصل طلب\nبلازحمه عليكم', 'تمام'), ('واكيد نفس صوره', 'إي نفسه'))
        self.assertNotIn('نتابع', self.text(sent[-2][1]))
        self.assertIn('24', self.text(sent[-2][1]))
        self.assertNotIn('تراك', self.text(sent[-1][1]))

    def test_a_lined_coat_is_never_called_unlined(self):
        fix = lambda text, **card: fur_is_recorded([dict(type='text', text=text)], card)[0]['text']
        said = 'متوفر بس بالأسود، وما بيه بطانة إضافية لأن قماشه تركي ثقيل.'
        self.assertEqual('متوفر بس بالأسود، ومبطن ستن.', fix(said, lining='مبطن ستن'))
        self.assertEqual(said, fix(said, lining='بدون بطانة'))
        self.assertEqual(said, fix(said))

    def test_off_white_is_a_colour(self):
        self.assertEqual(['نيلي', 'أبيض'], product_variants.colors('نيلي أوف وايت'))

    def test_bare_ages_are_not_asked_again(self):
        self.assertEqual([84, 96], consistency.bare_ages(['يعني بس نيلي', 'يلبس 7 و8']))
        self.assertEqual([84], consistency.bare_ages(['شنو الوانه', '7']))
        for text in ('2', '85', '7000', 'اريد 4'):
            self.assertEqual([], consistency.bare_ages([text]), text)

        sent = self.talk([self.COAT], [('', 'IMG:C1'), ('يلبس 7 و8', 'قياس 7 و8 متوفر'), ('يعني بس نيلي', 'إي نعم بس النيلي')])
        for _, parts in sent[1:]:
            self.assertNotIn('شكد عمر', self.text(parts))


if __name__ == '__main__':
    unittest.main()
