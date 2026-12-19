import json
import unittest
from unittest.mock import Mock

from account_app.sales_runtime.gateway import WriterGateway
from account_app.sales_runtime.staff_voice import writer_context


class StaffVoiceTests(unittest.TestCase):
    def test_writer_and_repair_keep_cart_and_drop_competing_offers(self):
        response = Mock(status_code=200)
        response.json.return_value = {'choices': [{'message': {'content': 'رقم الموبايل حياتي'}}]}
        post = Mock(return_value=response)
        writer = WriterGateway('test', 'fake', post)
        ctx = dict(mode='continue', next_step={'field': 'contact.phone'},
                   state={'cart': [{'size': '4', 'product_id': 'a'}, {'size': '4', 'product_id': 'b'}]},
                   recent_messages=[dict(actor='customer', text='شكد التوصيل')] * 24,
                   hybrid_sales_playbook={'tactics': ['upsell'], 'winning_examples': ['old']},
                   learned_sales_tactics=['old'])
        writer(ctx)
        writer.repair(ctx, [], 'retry')
        for call in post.call_args_list:
            payload = json.loads(call.kwargs['json']['messages'][-1]['content'])
            self.assertEqual(payload['state'], ctx['state'])
            self.assertEqual(payload['recent_messages'], ctx['recent_messages'])
            self.assertEqual(payload['staff_turn']['move'], 'collect')
            self.assertNotIn('عنوان', payload['staff_turn']['cue'])
            self.assertNotIn('tactics', payload['hybrid_sales_playbook'])
            self.assertNotIn('learned_sales_tactics', payload)
        self.assertIn('tactics', ctx['hybrid_sales_playbook'])

    def test_age_then_alternative_then_color_then_contact(self):
        ctx = dict(mode='continue', customer_gender='male')
        for field, action, expected in [
            ('product.a.age_months', {}, 'fit'),
            (None, {'catalog_stock': 'out'}, 'check_alternative'),
            (None, {'attached_alternative_photos': True}, 'show_alternative'),
            ('product.b.color', {}, 'choose_color'),
            ('contact.address', {}, 'collect'),
        ]:
            ctx.update(next_step={'field': field}, action_results=action)
            plan = writer_context(ctx)['staff_turn']
            self.assertEqual(plan['move'], expected)
            self.assertNotIn('حياتي', plan['cue'])
        self.assertNotIn('رقم', plan['cue'])

    def test_repeat_does_not_seed_old_question_or_second_piece(self):
        field = 'product.a.color'
        payload = writer_context(dict(mode='continue', next_step={'field': field},
            recent_replies=[{'question_field': field}],
            hybrid_sales_playbook=dict(situations=['two_color_upsell_close'],
                                       winning_examples=['old'], tactics=['upsell'])))
        self.assertTrue(payload['staff_turn']['repeat'])
        self.assertNotIn('cue', payload['staff_turn'])
        self.assertNotIn('tactics', payload['hybrid_sales_playbook'])

    def test_preserve_terminal_actions(self):
        for ctx in [dict(mode='continue', action_results=dict(order_saved=True)),
                    dict(mode='withdrawn'), dict(mode='cancelled')]:
            self.assertIs(writer_context(ctx), ctx)

    def test_booking_verbs_need_a_receipt_even_before_a_product_name(self):
        from account_app.sales_runtime.copy_guard import validate_fulfillment
        for phrase in ('ثبتت البدلة البيضاء لعمر سنة', 'حجزنا التراك', 'ثبتتلج القمصلة'):
            parts = [dict(type='text', text=phrase)]
            with self.assertRaisesRegex(ValueError, 'reply.booking'):
                validate_fulfillment(parts, {})
            validate_fulfillment(parts, dict(order_saved=True))
        validate_fulfillment([dict(type='text', text='بس رقمج حتى أثبتلج البدلة')], {})

    def test_named_choice_beats_shared_color_and_related_types(self):
        from types import SimpleNamespace
        from account_app.sales_runtime.runtime import Runtime
        tracksuit = dict(product_name='تراك بناتي', colors='وردي، أحمر', stock='متوفر')
        suit = dict(product_name='بدلة بناتي', colors='وردي، أبيض', stock='متوفر')
        catalog = SimpleNamespace(products={'A': tracksuit, 'B': suit})
        choose = Runtime.resolved_multi_photo_picks
        self.assertEqual(['B'], choose(catalog, ['A', 'B'], 'اريد البدلة وردي عمر سنتين'))
        self.assertEqual(['A', 'B'], choose(catalog, ['A', 'B'], 'اريدهن اثنينهن'))
        self.assertFalse(choose(catalog, ['A', 'B'], 'شكد سعرهن؟'))

    def test_known_album_accepts_employee_style_choice_only_for_known_images(self):
        from account_app.sales_runtime.wording import validate_next_step
        parts = [dict(type='text', text='أي واحد منهم عجبج أكثر أو تحبين تاخذيهم سوية بنفس التوصيل؟')]
        step = dict(field='photo.reference', options=[])
        with self.assertRaises(ValueError):
            validate_next_step(parts, step)
        validate_next_step(parts, dict(step, known_album=True))

    def test_employee_voice_must_stay_within_store_facts(self):
        from types import SimpleNamespace
        from account_app.sales_runtime.response import Responses
        svc = Responses.__new__(Responses)
        context = dict(action_results={}, question_field=None, greeting=dict(omit_welcome=True, omit_return_salam=True), amounts={},
                       current_product=dict(name='تراك بناتي', sizes='1 إلى 12 سنة'),
                       policies=dict(inspection_policy='إذا لم يطابق يرجع بدون دفع'))
        for msg, reply, error in [
            ('هيه ناعمة وزنها 10 كيلو', 'قياس سنة يطلع كلش حلو ومضبوط عليها', 'fit'),
            ('البدلة بدون لون؟', 'بيها نقشتها', 'pattern'),
            ('عمر عشرة', 'الموديل ولادي', 'product'),
            ('عادي؟', 'إذا ما ناسبتج ترجع بيد المندوب', 'inspection'),
        ]:
            with self.subTest(reply=reply), self.assertRaisesRegex(ValueError, 'reply.' + error):
                svc.validate_parts([dict(type='text', text=reply)], dict(context, customer_message=msg),
                                   SimpleNamespace(products={}), True)

    def test_staff_age_memory_excludes_replies_and_ambiguous_siblings(self):
        from account_app.sales_runtime.wording import validate_next_step
        ctx = dict(mode='continue', album_followup=[{'name':'تراك'}],
                   recent_messages=[dict(actor='customer', text='عمر سنة'),
                                    dict(actor='assistant', text='إلى 12 سنة')])
        self.assertIn('previous_age', writer_context(ctx)['staff_turn'])
        ctx['recent_messages'].append(dict(actor='customer', text='الثاني عمر 4 سنوات'))
        self.assertNotIn('previous_age', writer_context(ctx)['staff_turn'])
        validate_next_step([dict(type='text', text='شكد أعمار الأطفال؟')],
                           dict(field='product.a.size', options=[]))
