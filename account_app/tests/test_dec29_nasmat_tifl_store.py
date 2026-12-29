"""«نسمة طفل»: a second children's store on Zernio, isolated from the first."""
import copy
import json
import os
from unittest.mock import patch

import account_app.app as m
from account_app import baraah, menger, zernio
from account_app.tests import test_zernio

NASMA, KIDS = 'nasmat-tifl', 'baraah-kids'


class NasmatTiflStore(test_zernio.ZernioTests):
    def setUp(self):
        super().setUp()
        self.page, self.insta, self.kids_page = 'd' * 24, 'e' * 24, 'f' * 24
        self.more = patch.dict(os.environ, {
            'ZERNIO_BARAAH_KIDS_ENABLED': '1', 'ZERNIO_NASMAT_TIFL_ENABLED': '1',
            'ZERNIO_NASMAT_TIFL_FACEBOOK_ACCOUNT_ID': self.page,
            'ZERNIO_NASMAT_TIFL_INSTAGRAM_ACCOUNT_ID': self.insta,
            'ZERNIO_ACCOUNTS': json.dumps({self.kids_page: {'store_id': KIDS, 'platform': 'facebook'}})})
        self.more.start()

    def tearDown(self):
        self.more.stop()
        super().tearDown()

    def event(self, account, platform='facebook'):
        data = copy.deepcopy(self.payload)
        data['account'] = {'id': account, 'platform': platform}
        data['message']['platform'] = platform
        return data

    def senders(self):
        with m.app.app_context():
            return [(r['store_id'], r['platform']) for r in m.get_db().execute('SELECT store_id,platform FROM customers ORDER BY rowid')]

    def test_new_store_is_seeded_silent_and_keeps_the_owner_choice(self):
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual('نسمة طفل', m.get_store(db, NASMA)['name'])
            self.assertFalse(m.is_ai_enabled(db, NASMA))
            self.assertTrue(m.is_ai_enabled(db, KIDS))
            m.set_store_ai_enabled(db, NASMA, True)
        m.init_db()
        with m.app.app_context():
            self.assertTrue(m.is_ai_enabled(m.get_db(), NASMA))
            self.assertIn('نسمة طفل', baraah.guide(NASMA))
            self.assertNotIn('عالم البراءة', baraah.guide(NASMA))
            self.assertIn('عالم البراءة', baraah.guide())

    def test_new_store_starts_with_the_models_of_the_first(self):
        with m.app.app_context():
            db = m.get_db()
            m.set_store_setting(db, 'ai_main_model', 'google/gemini-3.8-flash', KIDS)
        m.init_db()
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual('google/gemini-3.8-flash', m.get_app_setting('ai_main_model', '', db, NASMA))
            m.set_store_setting(db, 'ai_main_model', 'google/gemini-3-flash-preview', NASMA)
        m.init_db()
        with m.app.app_context():
            self.assertEqual('google/gemini-3-flash-preview', m.get_app_setting('ai_main_model', '', m.get_db(), NASMA))

    def test_each_account_reaches_its_own_store_from_either_webhook(self):
        for path in ('/zernio/webhook', '/zernio/webhook/' + NASMA, '/zernio/webhook/' + KIDS):
            self.assertEqual(200, self.post(self.event(self.page), path=path).status_code, path)
        self.assertEqual([(NASMA, 'facebook')], self.senders())
        with m.app.app_context():
            self.assertEqual(1, m.get_db().execute("SELECT count(*) FROM messages WHERE direction='incoming'").fetchone()[0])
        self.assertEqual(200, self.post(self.event(self.insta, 'instagram'), path='/zernio/webhook/' + NASMA).status_code)
        self.assertEqual(200, self.post(self.event(self.kids_page), path='/zernio/webhook/' + KIDS).status_code)
        self.assertEqual([(NASMA, 'facebook'), (NASMA, 'instagram'), (KIDS, 'facebook')], self.senders())

    def test_missing_or_conflicting_accounts_never_touch_the_first_store(self):
        with patch.dict(os.environ, ZERNIO_NASMAT_TIFL_FACEBOOK_ACCOUNT_ID=self.kids_page):
            self.assertEqual(KIDS, zernio.account_bindings()[self.kids_page]['store_id'])
        with patch.dict(os.environ, ZERNIO_NASMAT_TIFL_ENABLED='0'):
            self.assertEqual(422, self.post(self.event(self.page), path='/zernio/webhook/' + KIDS).status_code)
            self.assertTrue(zernio.configuration(KIDS)['ready'])
        self.assertTrue(zernio.configuration(NASMA)['ready'])

    def test_menger_destination_is_its_own(self):
        with m.app.app_context():
            self.assertEqual('نسمة طفل', menger.settings(m.get_db(), NASMA)['store_name'])


for _name in dir(test_zernio.ZernioTests):  # Only the setup is reused.
    if _name.startswith('test_') and _name not in NasmatTiflStore.__dict__:
        setattr(NasmatTiflStore, _name, None)
del _name
