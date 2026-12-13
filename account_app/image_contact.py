"""Extract verified Iraqi mobile phone numbers and shipping addresses from customer images.

Runs ONLY on incoming customer images that did NOT match a catalog product
(e.g., a screenshot of a phone number, WhatsApp contact card, or handwritten address),
so normal product photos incur zero extra cost or latency.
"""
import json
import os
import re

import requests

from . import checkout

OPENROUTER_URL = 'https://openrouter.ai/api/v1/chat/completions'
DEFAULT_OCR_MODEL = os.environ.get('CATALOG_MATCH_MODEL', 'google/gemini-3.5-flash-lite')

PROMPT = (
    'افحص هذه الصورة بدقة عالية. '
    'هل تحتوي الصورة على رقم موبايل عراقي (يبدأ بـ 077 أو 078 أو 075 أو 079 أو +9647...) '
    'أو عنوان توصيل عراقي مكتوب (مثل لقطة شاشة رقم هاتف، كارت، أو ورقة مكتوبة)؟ '
    'اقرأ الأرقام العربية (٠١٢٣٤٥٦٧٨٩) والإنجليزية بدقة تامة بدون تخمين أي رقم غير واضح. '
    'أرجع JSON فقط بهذا الشكل الحرفي بدون أي نص إضافي:\n'
    '{"has_contact": true, "phone": "07712345678", "address": "", "raw_text": ""}\n'
    'إذا لم توجد بيانات اتصال واضحة أرجع: {"has_contact": false, "phone": "", "address": "", "raw_text": ""}'
)


def _parse_json_response(response_data):
    try:
        content = response_data['choices'][0]['message']['content']
    except (KeyError, IndexError, TypeError):
        return None
    if isinstance(content, list):
        content = ''.join(p.get('text', '') for p in content if isinstance(p, dict))
    if not isinstance(content, str) or not content.strip():
        return None
    text = content.strip()
    if text.startswith('```'):
        text = re.sub(r'^```(?:json)?\s*|\s*```$', '', text, flags=re.S).strip()
    try:
        data = json.loads(text)
    except ValueError:
        match = re.search(r'\{.*\}', text, re.S)
        if not match:
            return None
        try:
            data = json.loads(match.group(0))
        except ValueError:
            return None
    return data if isinstance(data, dict) else None


def verify_extracted_contact(data):
    """Server-side strict verification: accept only valid 11-digit Iraqi phones & addresses."""
    if not isinstance(data, dict):
        return None
    raw_phone = str(data.get('phone') or '').strip()
    raw_address = str(data.get('address') or '').strip()
    raw_text = str(data.get('raw_text') or '').strip()

    combined = '\n'.join(part for part in (raw_phone, raw_address, raw_text) if part)
    if not combined.strip():
        return None

    verified_phone = checkout.phone_number(raw_phone) or checkout.phone_number(combined)
    parsed = checkout.contact_fields(combined)
    if verified_phone:
        parsed['phone'] = verified_phone
    if not parsed.get('phone') and not (parsed.get('province') and parsed.get('address')):
        return None
    result = {k: parsed[k] for k in ('phone', 'province', 'address') if parsed.get(k)}
    if raw_text:
        result['raw_text'] = raw_text[:300]
    return result


def extract_contact_from_image(image_data_url, *, api_key=None, model=None, post=None):
    """Inspect an unmatched customer image for a verified Iraqi phone number or address."""
    key = api_key or os.environ.get('OPENROUTER_API_KEY', '')
    if not key or not image_data_url:
        return None
    http_post = post or requests.post
    payload = {
        'model': model or DEFAULT_OCR_MODEL,
        'temperature': 0,
        'max_tokens': 300,
        'messages': [{
            'role': 'user',
            'content': [
                {'type': 'text', 'text': PROMPT},
                {'type': 'image_url', 'image_url': {'url': image_data_url, 'detail': 'high'}},
            ],
        }],
    }
    try:
        resp = http_post(
            OPENROUTER_URL,
            headers={'Authorization': f'Bearer {key}', 'Content-Type': 'application/json'},
            json=payload,
            timeout=25,
        )
        if getattr(resp, 'status_code', None) != 200:
            return None
        parsed = _parse_json_response(resp.json())
    except Exception:
        return None
    if not parsed or parsed.get('has_contact') is False:
        return None
    return verify_extracted_contact(parsed)
