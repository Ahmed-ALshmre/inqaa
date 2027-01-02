"""A customer asked to book during a credit outage; a week-old technical note, already followed by
bot replies and never closed by anyone, kept the recovery from ever answering."""
import unittest
from datetime import timedelta

from account_app import app as m
from account_app.tests.test_dec23_outage_recovery import NOON, OutageRecoveryTests as Base

OWN = ('مراجعة تقنية بعد استنفاد تصحيح القرار: primary_reply_failed_after_consultation:reply.booking',
       'سؤال قياس يحتاج جواب الموظفة',
       'AI متوقف (ai_globally_disabled); رسالة جديدة من الزبون تحتاج تدخل بشري',
       'AI متوقف (ai_disabled_for_conversation); رسالة جديدة من الزبون تحتاج تدخل بشري')


class OldNotesDoNotBlockRecovery(unittest.TestCase):
    base, sender, phone, address = Base.base, Base.sender, Base.phone, Base.address
    for _name in ('setUp', 'post', 'start_patch', 'incoming', 'work', 'outage', 'tick', 'answer', 'sent', 'pending',
                  'refused'):
        locals()[_name] = getattr(Base, _name)
    model_response = staticmethod(Base.model_response)

    def note(self, reason, age):
        with m.app.app_context():
            db = m.get_db()
            review = m.create_human_review(db, dict(sender_id=self.sender, store_id='khuyoot', text='-'), reason,
                                           notify_telegram=False)
            db.execute('UPDATE human_reviews SET created_at=? WHERE id=?', ((NOON - age).isoformat(), review))
            db.commit()

    def test_week_old_notes_about_the_bot_itself(self):
        self.outage()
        for reason in OWN:
            self.note(reason, timedelta(days=8))
        self.assertEqual(1, self.tick())
        kind, result = self.answer()
        self.assertEqual('resume', kind)
        self.assertTrue(result.get('deliveries'), result)
        self.assertEqual(0, self.tick(), 'answered once')
        self.assertEqual(len(OWN), self.pending(), 'only the outage note is closed')

    def test_a_conversation_still_switched_off_stays_silent(self):
        self.outage()
        self.note(OWN[3], timedelta(days=3))
        with m.app.app_context():
            m.set_customer_ai_enabled(m.get_db(), self.sender, False, reason='manual')
        self.assertEqual(0, self.tick())

    def test_a_fresh_note_still_belongs_to_staff(self):
        self.outage()
        self.note(OWN[0], timedelta(hours=1))
        self.assertEqual(0, self.tick())

    def test_an_old_service_request_still_belongs_to_staff(self):
        self.outage()
        self.note('خدمة مطلوبة: order_tracking', timedelta(days=8))
        self.assertEqual(0, self.tick())


if __name__ == '__main__':
    unittest.main()
