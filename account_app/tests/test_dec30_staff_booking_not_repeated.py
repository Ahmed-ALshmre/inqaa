"""Staff booked by hand; days later «طلبي ما وصل» must reach staff, never a second order. Synthetic text only."""
import unittest

from account_app import sales_answers, staff_sale
from account_app import app as m
from account_app.sales_runtime import known_facts
from account_app.tests import test_dec26_staff_closed_sale as base
from account_app.tests import test_dec22_live_conversations as live


class StaffBooking(unittest.TestCase):
    for name in ('sender', 'phone', 'address', 'setUp', 'post', 'start_patch', 'incoming', 'work', 'age', 'closed', 'ask', 'reviews'):
        locals()[name] = getattr(base.StaffClosedSaleTests, name)

    def booked_by_staff(self, words):
        self.payload['conversation'].pop('additional_attributes', None)
        self.incoming(701, '٧٨٠١٢٣٤٥٦٧')  # No leading zero.
        with m.app.app_context():
            db = m.get_db()
            m.save_message(db, self.sender, 'outgoing', 'text', words)
            db.execute("UPDATE messages SET store_id='khuyoot'")
            db.commit()
        self.age(47)
        self.incoming(702, 'طلبي ما وصل')

    def test_a_short_staff_confirmation_keeps_the_sale_theirs(self):
        self.booked_by_staff('تم الحجز')
        self.assertTrue(self.closed())

    def test_words_that_confirm_nothing(self):
        for text in ('ما تم الحجز بعد', 'اذا تم الحجز يوصل باجر', 'تم الحجز؟'):
            self.assertFalse(staff_sale.CONFIRMED.search(staff_sale.checkout.normalized(text)), text)

    def test_an_order_that_never_came_is_late(self):
        self.assertTrue(known_facts.late_delivery_complaint('هلو عيني\nطلبي ما وصل'))
        self.assertFalse(known_facts.late_delivery_complaint('اذا طلبي ما وصل ارجعه؟'))
        self.assertFalse(known_facts.late_delivery_complaint('طلبي للموصل'))

    def test_a_stretched_yes_is_a_yes(self):
        for text, yes in (('ااي', True), ('اااي', True), ('ااا', False), ('ااي بس غيري اللون', False)):
            self.assertEqual(yes, staff_sale.checkout.is_confirmation(text), text)

    def test_which_day_it_comes(self):
        for text in ('باجر يجي التوصيل\nالصبح', 'التوصيل يجي باجر الصبح'):
            self.assertTrue(sales_answers.arrival_day(text), text)
        for text in ('شكد التوصيل', 'اليوم بيش التوصيل'):
            self.assertFalse(sales_answers.arrival_day(text), text)


class AgeAlreadyGiven(unittest.TestCase):
    KIDS = live.ConversationTests.KIDS
    SMALL = live.ConversationTests.SMALL
    DRESS = live.ConversationTests.DRESS
    style = live.ConversationTests.style

    def said(self, message, answer):
        return ' '.join(p.get('text') or '' for p in self.style(message, answer, pid='P3'))

    def test_no_age_question_after_the_age(self):
        said = self.said('١١\nاو\n١٠', 'لا هذا الموديل قياساته محددة لعمر 5 سنوات بس وميوالف 10 أو 11 سنة.')
        self.assertNotIn('شكد عمر', said)

    def test_no_age_question_after_goodbye(self):
        self.assertNotIn('شكد عمر', self.said('شوكرن', 'تدللين عيوني بأي وقت، نورتينا'))

    def test_the_age_is_still_asked_when_unknown(self):
        self.assertIn('شكد عمر', self.said('شنو خامته', 'خامته تركي ومرتب'))


if __name__ == '__main__':
    unittest.main()
