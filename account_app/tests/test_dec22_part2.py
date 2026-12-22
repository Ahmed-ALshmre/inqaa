"""Part 2: flexible fit, customer profile, persuasion guards, eval tools, production boot."""
import ast
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from account_app import child_fit, child_size_index, product_variants, variant_inventory
from account_app.sales_runtime import objections
from account_app.sales_runtime.response import Responses
from account_app.sales_runtime.store import Scope
from account_app.sales_runtime.known_facts import update_known_facts
from account_app.tests import test_hybrid_sales_engine as hybrid
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from tools import eval_against_staff, fit_from_staff_orders

APP = pathlib.Path(__file__).resolve().parents[1]


def product(pid, audience='boys', sizes='من 3 الى 9 سنوات', category='jacket', **extra):
    return dict(product_id=pid, product_name=f'قمصلة {pid}', status='active', stock='متوفر', audience=audience,
                sizes=sizes, category=category, colors='وردي، نيلي', price='15000', selection_mode='age',
                size_system='age', **extra)


def facts(*messages):
    state = {}
    for text in messages:
        update_known_facts(state, text)
    return state['known_facts']


class FitFlex(unittest.TestCase):
    def test_flex_accepts_off_range_age(self):
        item = product('P1', size_flex_down_months=6, fit_tendency='large')
        self.assertFalse(product_variants.order_choice_error(item, 'size', '2.5 سنوات'))
        self.assertTrue(child_size_index.available_for_age(item, 30))
        self.assertIn('واسعة', child_fit.flex_note(item, 30, (36, 108)))

    def test_without_flex_still_refused_and_no_cut_claim(self):
        item = product('P1')
        self.assertTrue(product_variants.order_choice_error(item, 'size', '2 سنة'))
        self.assertEqual('near', child_fit.status(item, 30, (36, 108)))
        text = child_fit.strip_unrecorded_cut_claims('قصّته واسعة، ويانا متوفر', item)
        self.assertNotIn('واسعة', text)

    def test_stock_row_uses_nearest_real_size(self):
        item = product('P1', size_flex_down_months=6,
                       variant_stock=[dict(color='نيلي', size='36 شهر', quantity=2)])
        self.assertEqual('36 شهر', variant_inventory.size_key(item, age_months=30))

    def test_small_cut_large_child_goes_up(self):
        item = product('P1', fit_tendency='small')
        self.assertEqual(72, child_fit.suggest_age_months(item, 60, 'large', (36, 108)))

    def test_store_default_only_when_product_has_none(self):
        import sqlite3
        db = sqlite3.connect(':memory:')
        db.execute('CREATE TABLE app_settings(key TEXT PRIMARY KEY, value TEXT)')
        db.execute("INSERT INTO app_settings VALUES('store:baraah-kids:child_default_size_flex_months','6')")
        rows = child_fit.with_store_default(db, 'baraah-kids', [product('A'), product('B', size_flex_up_months=3)])
        self.assertEqual((6, 6), child_fit.flex(rows[0]))
        self.assertEqual((0, 3), child_fit.flex(rows[1]))


class CustomerProfile(unittest.TestCase):
    def test_two_children(self):
        kids = facts('لبنتي عمر 3 وابني عمر 6')['children']
        self.assertEqual([('girl', 36), ('boy', 72)], [(c['gender'], c['age_months']) for c in kids])

    def test_ranking_follows_gender_age_category_stock(self):
        catalog = [product('GIRL', audience='girls'), product('BOY_SET', category='tracksuit'),
                   product('BOY_JACKET'), product('EMPTY', variant_stock=[dict(color='نيلي', size='7', quantity=0)])]
        ids = [p['product_id'] for p in child_size_index.rank_for_customer(
            catalog, facts('اريد قمصلة لابني عمر 7'))]
        self.assertEqual('BOY_JACKET', ids[0])
        self.assertNotIn('GIRL', ids)
        self.assertNotIn('EMPTY', ids)

    def test_refused_color_is_never_offered_again(self):
        known = facts('ما اريد وردي')
        self.assertIn('وردي', known['colors_rejected'])
        only_pink = dict(product('PINK'), colors='وردي')
        self.assertFalse(child_size_index.allowed_for_customer(only_pink, known))


class Persuasion(unittest.TestCase):
    def test_objection_guidance_and_dry_reply(self):
        self.assertIn('ممنوع اختراع خصم', objections.guidance('غالي'))
        self.assertIn('الفحص', objections.guidance('خايفة القياس ما يجي'))
        self.assertTrue(objections.dry_reason('الفحص عند الاستلام.', 'مو قصدي هذا'))
        self.assertFalse(objections.dry_reason('آسفة حياتي، فهمتج هسه. يا لون تريدين؟', 'مو قصدي هذا'))

    def test_popularity_only_when_verified(self):
        claim = 'متوفر حياتي. من أكثر المطلوب هالأسبوع.'
        self.assertNotIn('المطلوب', objections.strip_unverified_social_proof(claim, False))
        self.assertIn('المطلوب', objections.strip_unverified_social_proof(claim, True))


class Tools(unittest.TestCase):
    def test_fit_suggestions_respect_returns(self):
        catalog = [product('GOOD'), product('BAD')]
        orders = [dict(product_id='GOOD', age_months=30, status='delivered')] * 4
        orders += [dict(product_id='GOOD', age_months=60, status='delivered')] * 6
        orders += [dict(product_id='BAD', age_months=30, status='returned')] * 4
        orders += [dict(product_id='BAD', age_months=60, status='delivered')] * 6
        rows = {r['product_id']: r for r in fit_from_staff_orders.analyse(orders, catalog)}
        self.assertEqual(6, rows['GOOD']['size_flex_down_months'])
        self.assertEqual(0, rows['BAD']['size_flex_down_months'])
        self.assertTrue(rows['BAD']['reason'])

    def test_eval_reports_four_numbers_without_contacts(self):
        result = eval_against_staff.evaluate(
            [dict(messages=['لابني عمر 7', '07801234567 حي الجامعة'], order=dict(product_id='A', age_months=84))],
            [product('A')])
        self.assertEqual((1.0, 1.0, 0.0, 1.0), (result['top3_product_match'], result['size_match'],
                                                result['refusal_rate'], result['would_book']))
        self.assertNotIn('0780', eval_against_staff.redact('07801234567'))


class Replies(unittest.TestCase):
    """The same rules through the real engine with a fixture writer."""
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def setup_catalog(self, audience='boys', **extra):
        self.replay(store='baraah-kids', facts=dict(
            product_id='P1', product_name='قمصلة الاعلان', product_type='outerwear', audience=audience,
            sizes='من 3 الى 9 سنوات', colors='أسود، كحلي', price='18000', stock='متوفر',
            image_url='https://catalog.test/p1.jpg', ad_ids=['ad-audit'], **extra))
        self.products = [self.products[0], dict(
            product_id='P2', store_id='baraah-kids', product_name='قمصلة صغار', product_type='outerwear',
            audience='boys', sizes='من 1 إلى 8 سنوات', colors='أزرق، أخضر', price='17000', stock='متوفر',
            status='active', image_url='https://catalog.test/p2.jpg', ad_ids=[])]

    def test_flex_age_is_offered_with_recorded_explanation(self):
        self.setup_catalog(size_flex_down_months=6, fit_tendency='large')
        result, parts = self.send('عمر سنتين ونص')
        self.assertEqual('continue', result['action'], result)
        reply = self.text(parts)
        self.assertNotIn('مو متوفر', reply)
        self.assertIn('واسعة', reply)

    def test_without_flex_asks_body_and_keeps_selling(self):
        self.setup_catalog()
        result, parts = self.send('عمر سنتين ونص')
        self.assertEqual('continue', result['action'], result)
        reply = self.text(parts)
        self.assertIn('ناعم', reply)
        self.assertEqual(1, reply.count('؟'), reply)
        self.assertIn('P2', [p.get('product_id') for p in parts if p.get('type') == 'image'])
        rows = self.db.execute("SELECT topic FROM product_questions WHERE topic='fit'").fetchall()
        self.assertEqual(1, len(rows))

    def test_son_on_girls_ad_gets_boys_alternative(self):
        self.setup_catalog(audience='girls')
        result, parts = self.send('اريد لابني عمر 5 سنوات')
        self.assertEqual('continue', result['action'], result)
        self.assertEqual(['P2'], [p.get('product_id') for p in parts if p.get('type') == 'image'])


    def planned(self, text, colors, photos=True):
        """The real reply planner, for a focused model and a child whose age is already saved."""
        store, catalog, policy = hybrid._make_store_and_catalog()
        catalog.products['p004']['colors'] = colors
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'cust-known')
        turn = store.append(scope, 'e1', kind='message', actor='customer',
                            payload={'text': text, 'media_kind': 'text'})['id']
        def seed(state):
            state['focus_product_id'] = 'p004'
            for said in ('لابني عمر 5 سنوات', text):
                update_known_facts(state, said)
            return {'ok': True}
        store.apply(scope, 'seed', store.snapshot(scope)['version'], {'turn_id': turn}, seed)
        writer = hybrid.CaptureWriter(lambda ctx: [{'type': 'text', 'text': 'تدللين حياتي.'}])
        Responses(store, lambda s: catalog, writer, lambda s: policy,
                  product_photos=lambda prod, colors: [dict(type='image', product_id=prod['product_id'],
                                                            url=prod['image_url'])]).prepare(
            scope, turn, {'action': 'continue', 'state_version': store.snapshot(scope)['version'],
                          'answer_plan': {'facts': [], 'question_field': None}})
        parts = []
        while part := store.claim_reply(scope):
            parts.append(part['payload'])
            store.settle_reply(scope, part['id'], 'accepted', f'r{part["id"]}')
        return writer.contexts, parts

    def test_known_age_is_not_asked_again(self):
        contexts, _ = self.planned('حلو', 'أخضر')
        self.assertEqual('purchase_intent', contexts[0]['question_field'])

    def test_refused_only_color_shows_other_models(self):
        contexts, parts = self.planned('ما اريد بنفسجي، اكو غيرها؟', 'بنفسجي')
        self.assertEqual([], contexts)
        shown = [p['product_id'] for p in parts if p.get('type') == 'image']
        self.assertTrue(shown)
        self.assertNotIn('p004', shown)


class ProductionBoot(unittest.TestCase):
    """The server runs `gunicorn --chdir account_app app:app`, not as a package."""

    def test_top_level_modules_guard_relative_imports(self):
        source = (APP / 'app.py').read_text(encoding='utf-8')
        top = {alias.name for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Try)
               for handler in node.handlers for stmt in handler.body if isinstance(stmt, ast.Import)
               for alias in stmt.names}
        self.assertIn('inbox_queries', top)
        bad = []
        for path in (APP / f'{name}.py' for name in sorted(top) if (APP / f'{name}.py').exists()):
            tree = ast.parse(path.read_text(encoding='utf-8'))
            guarded = {id(n) for t in ast.walk(tree) if isinstance(t, ast.Try)
                       for stmt in t.body for n in ast.walk(stmt)}
            bad += [f'{path.name}:{n.lineno}' for n in ast.walk(tree)
                    if isinstance(n, ast.ImportFrom) and n.level and id(n) not in guarded]
        self.assertEqual([], bad)

    def test_app_boots_and_creates_a_review_like_production(self):
        code = ("import app\n"
                "assert app.app.test_client().get('/health').status_code == 200\n"
                "with app.app.app_context():\n"
                "    assert app.create_human_review(app.get_db(), {'sender_id':'x','text':'07801234567'},"
                " 'boot', notify_telegram=False)\n")
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as data:
            env = dict(os.environ, DB_PATH=os.path.join(data, 'sales.db'), DATA_DIR=data,
                       ENABLE_BACKGROUND_JOBS='0', DISABLE_CLIP='1', PYTHONDONTWRITEBYTECODE='1')
            env.pop('PYTHONPATH', None)
            done = subprocess.run([sys.executable, '-X', 'utf8', '-c', code], cwd=APP, env=env,
                                  capture_output=True, text=True, encoding='utf-8', timeout=240)
        self.assertEqual(0, done.returncode, done.stderr[-2000:])


if __name__ == '__main__':
    unittest.main()
