"""The small text probe passed, then the picture was refused for credit: the customer was told
«الصورة مو واضحة» and counted as answered, so nobody came back to them after the top-up."""
import unittest
from unittest.mock import patch

from account_app import app as m
from account_app.tests.test_dec23_outage_recovery import OutageRecoveryTests as Base


class PhotoWhileCreditRunsOut(unittest.TestCase):
    base, sender, phone, address = Base.base, Base.sender, Base.phone, Base.address
    for _name in ('setUp', 'post', 'start_patch', 'incoming', 'work', 'tick', 'sent', 'pending', 'refused'):
        locals()[_name] = getattr(Base, _name)
    model_response = staticmethod(Base.model_response)

    def photo(self, credit):
        def match(image, _products):
            if image.endswith('YQ=='):  # Our own catalogue picture: recognised without the service.
                return dict(product_found=True, product_id='P1', observed_color='أزرق')
            if credit:
                return dict(product_found=False, reason='not_in_catalog')
            with self.refused():
                m.ai_transport.post(m.OPENROUTER_URL, json=dict(model='x'))
            return dict(product_found=False, service_error=True)
        m.ai_transport.reset_billing_cooldown()
        self.addCleanup(m.ai_transport.reset_billing_cooldown)
        return (patch.object(m.inbound_media, 'trusted_source', return_value=True),
                patch.object(m, 'match_customer_image_with_catalog', side_effect=match),
                patch.object(m, 'match_customer_album_with_catalog', return_value=dict(product_found=False)),
                patch.object(m, '_archived_incoming_image_data', side_effect=lambda _db, _sender, url:
                             'data:image/png;base64,' + ('YQ==' if url.endswith('a.jpg') else 'Yg==')))

    def two_pictures(self):
        self.payload['conversation']['additional_attributes'] = {}  # No ad: only the pictures say what is wanted.
        self.incoming(100, '', attachments=[dict(file_type='image', data_url=f'https://cdn.example/{name}.jpg')
                                            for name in 'ab'])

    def turn(self, credit):
        one, two, three, four = self.photo(credit)
        with one, two, three, four:
            return self.work()

    def test_silent_then_answered_after_the_top_up(self):
        self.two_pictures()
        self.assertEqual('ai_credit_out', self.turn(credit=False)[1]['reason'])
        self.assertEqual([], self.sent())
        self.assertEqual(1, self.pending())
        # A balance that still passes the small probe must not use up the customer's two attempts.
        for _ in range(4):
            m.ai_transport.reset_billing_cooldown()
            self.assertEqual(1, self.tick())
            self.assertEqual('ai_credit_out', self.turn(credit=False)[1]['reason'])
        self.assertEqual([], self.sent())
        m.ai_transport.reset_billing_cooldown()
        self.assertEqual(1, self.tick())
        self.turn(credit=True)
        said = self.sent()
        self.assertTrue(said)
        # Asking for a clearer picture is an answer: it is not sent again and the chat is not paused.
        m.ai_transport.reset_billing_cooldown()
        self.assertEqual(0, self.tick())
        self.assertIsNone(self.work())
        self.assertEqual(said, self.sent())
        self.assertEqual(0, self.pending())
        with m.app.app_context():
            self.assertTrue(m.is_customer_ai_enabled(m.get_db(), self.sender))

    def test_an_unclear_picture_is_still_asked_about(self):
        self.two_pictures()
        self.turn(credit=True)
        self.assertTrue(self.sent())


if __name__ == '__main__':
    unittest.main()
