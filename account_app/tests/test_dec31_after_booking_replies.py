"""Replies right after a booking, and an age typed with a doubled letter. Synthetic text only."""
import unittest

from account_app import product_variants
from account_app.tests import test_dec22_live_conversations as base


class AfterBooking(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    start = base.ConversationTests.start
    seed = base.ConversationTests.seed
    focus_on = base.ConversationTests.focus_on

    def book(self):
        self.start()
        self.products[2].update(colors='رصاصي، اسود', sizes='من 1 الى 9 سنوات')
        self.focus_on('J1')
        self.send('عمر 6 سنوات', ad=False)
        result, _ = self.send('ثبتها بغداد العامرية شارع المنظمة 07700000001', ad=False)
        self.assertEqual('booked', result['action'], result)
        self.offer = dict(order_id=result['order_id'], product_id='T1', price_iqd=9000)
        self.seed('تحب أضيفه ويا شحنتك ويا لون تفضل؟', post_booking_upsell=self.offer)

    def test_a_corrected_age_is_not_a_yes_to_the_add_on(self):
        self.book()
        result, parts = self.send('عفوا اخي بعمر 8 سنوات', ad=False)
        self.assertNotIn('تراك', self.text(parts))
        self.assertTrue(self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0], result)

    def test_a_landmark_after_booking_is_noted_for_the_courier(self):
        for detail in ('مخبز الزهراء', 'مقابل المسبح', 'بغداد طريق الجزيرة قرية ابو علي'):
            with self.subTest(detail):
                self.tearDown()
                self.setUp()
                self.book()
                result, parts = self.send(detail, ad=False)
                self.assertIn('لعنوان طلب', self.text(parts))
                self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'], result)
                self.assertIn('خدمة مطلوبة: address_addition',
                              [row[0] for row in self.db.execute("SELECT reason FROM human_reviews WHERE status='pending'")])

    def test_other_words_after_booking_are_not_an_address(self):
        from account_app.sales_runtime.contact import adds_to_address
        for text in ('اريد قمصلة مدرسة', 'قمصلة مدرسة رصاصي', 'رصاصي', 'عمر 7', 'شارع فلسطين يوصل؟', 'لا شكرا', 'وين محلكم',
                     'اي', 'تمام', 'اسود قياس 7', 'يمتى يوصل', 'تسلمين حبيبتي',
                     'اخي بدون زحمه الطلب موصل شنو الموضوع'):
            self.assertFalse(adds_to_address(text), text)
        self.assertFalse(adds_to_address('شارع المنظمة', 'العامرية شارع المنظمة'))

    def test_a_plain_age_still_answers_the_add_on(self):
        self.book()
        _, parts = self.send('اي عمر 7 سنوات', ad=False)
        self.assertIn('يا لون', self.text(parts))

    def test_both_colours_are_asked_about_once_then_the_choice_is_added(self):
        self.book()
        self.send('اي عمر 7 سنوات', ad=False)
        _, parts = self.send('رصاصي.اسود', ad=False)
        self.assertIn('قطعة من كل لون', self.text(parts))
        self.assertEqual(0, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])
        _, parts = self.send('رصاصي', ad=False)
        self.assertRegex(self.text(parts), r'إضافة|انضاف')
        self.assertIn('رصاصي', self.text(parts))

    def test_one_of_each_goes_to_staff(self):
        for answer in ('قطعة من كل لون', 'اي ثنينهم', 'رصاصي واسود'):
            with self.subTest(answer):
                self.tearDown()
                self.setUp()
                self.book()
                self.send('اي عمر 7 سنوات', ad=False)
                self.send('رصاصي.اسود', ad=False)
                self.send(answer, ad=False)
                self.assertTrue(self.db.execute(
                    "SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

    def test_a_doubled_letter_does_not_hide_the_age(self):
        self.assertEqual([4.5, 5], product_variants.child_ages('وعمر ٤سنواات ونص تلبسه ام ل٥سنواات'))
        self.assertEqual([3], product_variants.child_ages('عمرها 3 سنوااات'))
        self.assertEqual([1], product_variants.child_ages('عمرها سنةة'))


if __name__ == '__main__':
    unittest.main()
