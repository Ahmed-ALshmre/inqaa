"""Staff answered the waiting customers by hand from the Facebook app while the credit was out.
Those replies are not in our messages, so the top-up would have sent every one of them a second answer."""
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from account_app import app as m, zernio
from account_app.tests.test_dec23_outage_recovery import OutageRecoveryTests as Base


class StaffAnsweredDuringTheOutage(unittest.TestCase):
    base, sender, phone, address = Base.base, Base.sender, Base.phone, Base.address
    for _name in ('setUp', 'post', 'start_patch', 'incoming', 'work', 'outage', 'answer', 'sent', 'pending', 'tick',
                  'refused'):
        locals()[_name] = getattr(Base, _name)
    model_response = staticmethod(Base.model_response)

    def page(self, minutes):
        """A staff reply that many minutes after the customer's last message."""
        with m.app.app_context():
            db = m.get_db()
            db.execute('INSERT OR REPLACE INTO zernio_conversations VALUES(?,?,?,?,?,?)',
                       (self.sender, 'acc', 'conv', 'person', 'facebook', 'khuyoot'))
            db.commit()
            wrote = datetime.fromisoformat(m.latest_incoming_message(db, self.sender)['created_at'])
        moment = (wrote + timedelta(minutes=minutes)).timestamp()
        return patch.object(zernio, 'external_page_replies', return_value=[(moment, 'متوفر عيوني بـ 18 ألف')])

    def test_answered_by_staff_is_not_answered_again(self):
        self.outage()
        with self.page(+5):
            self.assertEqual(0, self.tick())
        self.assertIsNone(self.work())
        self.assertEqual([], self.sent())
        self.assertEqual(0, self.pending(), 'the outage note is done')

    def test_customer_wrote_again_after_the_staff_reply(self):
        self.outage()
        with self.page(-5):
            self.assertEqual(1, self.tick())


if __name__ == '__main__':
    unittest.main()
