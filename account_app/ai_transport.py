"""Bounded concurrent OpenRouter requests with finite transient recovery."""
import os
import json
import threading
import time
from contextvars import ContextVar
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone

import requests

LIMIT = max(1, min(32, int(os.environ.get('AI_MAX_CONCURRENT', '8'))))
READ_TIMEOUT = max(30, min(60, float(os.environ.get('AI_READ_TIMEOUT', '60'))))
_slots = threading.BoundedSemaphore(LIMIT)
_metrics = ContextVar('ai_transport_metrics', default=None)
_billing_lock = threading.Lock()
_billing_cooldown_until = 0.0
_credit_refused = False  # Stays set after the cooldown, until a real probe succeeds.
BILLING_COOLDOWN_SECONDS = max(5.0, min(120.0, float(os.environ.get('AI_BILLING_COOLDOWN_SECONDS', '45'))))
TRANSIENT = {408, 429, 500, 502, 503, 504}
FALLBACK_MODELS = {
    'google/gemini-3.8-flash': tuple(
        dict.fromkeys(
            m for m in (
                os.environ.get('AI_FALLBACK_MODEL', '').strip() or 'google/gemini-3.5-flash-lite',
                'openai/gpt-4o-mini',
            ) if m and m != 'google/gemini-3.8-flash'
        )
    ),
    'google/gemini-3.5-flash-lite': ('google/gemini-3.8-flash', 'openai/gpt-4o-mini'),
}
DEPRECATED_MODEL_REMAP = {
    'google/gemini-2.5-flash': 'google/gemini-3.5-flash-lite',
    'google/gemini-2.5-flash-lite': 'google/gemini-3.5-flash-lite',
}
observer = None


def reset_billing_cooldown():
    global _billing_cooldown_until, _credit_refused
    with _billing_lock:
        _billing_cooldown_until = 0.0
        _credit_refused = False


def remember_credit_refused():
    global _credit_refused
    with _billing_lock:
        _credit_refused = True


def credit_refused():
    return _credit_refused


def _synthetic_402(url):
    resp = requests.Response()
    resp.status_code = 402
    resp.url = url
    resp._content = b'{"error":{"message":"billing_cooldown_active","code":402}}'
    return resp


def retry_delay(response):
    value = (response.headers or {}).get('Retry-After', '1')
    try:
        return max(0, float(value))
    except (ValueError, TypeError):
        try:
            return max(0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return 1


def post(url, **kwargs):
    started = time.monotonic()
    _metrics.set({})
    status, error = None, None
    try:
        result = _post(url, **kwargs)
        status = result.status_code
        return result
    except requests.RequestException as exc:
        error = type(exc).__name__
        status = getattr(getattr(exc, 'response', None), 'status_code', None)
        raise
    finally:
        values = metrics()
        values.update(elapsed_ms=round((time.monotonic() - started) * 1000), status=status, error=error)
        _metrics.set(values)
        if observer:
            try:
                observer((kwargs.get('json') or {}).get('model'), values)
            except Exception:
                pass  # Diagnostics cannot turn a valid AI response into a failure.


def _post(url, **kwargs):
    """Never retry billing/auth errors; at most two calls per logical request.

    Timeout measures idle socket time (requests semantics). Workers, rather than
    HTTP dashboard requests, own the potentially long provider wait.
    """
    started = time.monotonic()
    # Advisory work and its final rewrite share the transport/semaphore, while
    # imposing a smaller, explicit budget than a normal primary generation.
    attempts = max(1, min(2, int(kwargs.pop('max_attempts', 2))))
    allow_fallback = bool(kwargs.pop('allow_fallback', True))
    budget = max(5, min(130, float(kwargs.pop('budget_seconds', 130))))
    payload_obj = kwargs.get('json')
    if isinstance(payload_obj, dict) and payload_obj.get('model') in DEPRECATED_MODEL_REMAP:
        kwargs['json'] = dict(payload_obj, model=DEPRECATED_MODEL_REMAP[payload_obj['model']])
    timeout = kwargs.pop('timeout', 30)
    read_timeout = max(READ_TIMEOUT, min(60, float(timeout if isinstance(timeout, (int, float)) else timeout[-1])))
    # requests also applies the connect socket timeout while uploading a body.
    # A catalogue batch can be >1 MB; five seconds caused repeatable TLS write
    # timeouts on the live upload path even though inference itself was healthy.
    payload_bytes = len(json.dumps(kwargs.get('json') or {}, ensure_ascii=True).encode('utf-8'))
    connect_timeout = 15 if payload_bytes >= 512_000 else 5
    deadline = started + budget
    metrics = {'queue_ms': 0, 'attempts': 0, 'elapsed_ms': 0}
    _metrics.set(metrics)
    global _billing_cooldown_until, _credit_refused
    with _billing_lock:
        in_cooldown = time.monotonic() < _billing_cooldown_until
    if in_cooldown:
        metrics['billing_cooldown'] = True
        return _synthetic_402(url)
    last_error = None
    last_response = None
    for attempt in range(attempts):
        waiting = time.monotonic()
        if not _slots.acquire(timeout=max(0, min(15, deadline - waiting))):
            raise requests.Timeout('AI capacity busy; retryable queue wait')
        metrics['queue_ms'] += round((time.monotonic() - waiting) * 1000)
        response = None
        try:
            metrics['attempts'] += 1
            remaining = deadline - time.monotonic()
            if remaining <= connect_timeout:
                raise requests.Timeout('AI request deadline exceeded')
            response = requests.post(url, timeout=(connect_timeout, min(read_timeout, remaining - connect_timeout)), **kwargs)
            last_response = response
            if response.status_code == 402:
                with _billing_lock:
                    _billing_cooldown_until = time.monotonic() + BILLING_COOLDOWN_SECONDS
                    _credit_refused = True
                return response
            if response.status_code not in TRANSIENT:
                return response
            if attempt == attempts - 1:
                break
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = exc
            if attempt == attempts - 1:
                break
        finally:
            _slots.release()
            metrics['elapsed_ms'] = round((time.monotonic() - started) * 1000)
        delay = retry_delay(response) if response is not None else 1.0
        if delay > 2:
            # Do not retry this provider before Retry-After, or stall the inbox for minutes.
            break
        if delay + 5 >= deadline - time.monotonic():
            break
        if response is not None:
            _ = response.content
            response.close()
        time.sleep(delay)

    # Automatic transient fallback chain: if the primary model is throwing HTTP 503/502/504/429
    # or timing out, cycle through healthy fallback models so live chats never go silent.
    payload = kwargs.get('json')
    primary_model = payload.get('model') if isinstance(payload, dict) else None
    raw_fallbacks = FALLBACK_MODELS.get(primary_model) if allow_fallback else None
    fallback_chain = (
        [raw_fallbacks] if isinstance(raw_fallbacks, str)
        else list(raw_fallbacks or ())
    )
    tried_models = {primary_model}
    for fallback_model in fallback_chain:
        if not fallback_model or fallback_model in tried_models:
            continue
        tried_models.add(fallback_model)
        remaining = deadline - time.monotonic()
        if remaining <= connect_timeout + 3:
            break
        waiting = time.monotonic()
        if not _slots.acquire(timeout=max(0, min(10, remaining - connect_timeout))):
            break
        metrics['queue_ms'] += round((time.monotonic() - waiting) * 1000)
        try:
            if last_response is not None:
                _ = last_response.content
                last_response.close()
            fb_kwargs = dict(kwargs, json=dict(payload, model=fallback_model))
            metrics['attempts'] += 1
            metrics['fallback_model'] = fallback_model
            fb_remaining = deadline - time.monotonic()
            if fb_remaining > connect_timeout:
                print(f"[AITransport] Transient failure on {primary_model}; falling back to {fallback_model}", flush=True)
                fb_resp = requests.post(
                    url,
                    timeout=(connect_timeout, min(read_timeout, fb_remaining - connect_timeout)),
                    **fb_kwargs,
                )
                if fb_resp.status_code not in TRANSIENT:
                    return fb_resp
                last_response = fb_resp
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = exc
        finally:
            _slots.release()
            metrics['elapsed_ms'] = round((time.monotonic() - started) * 1000)

    if last_response is not None:
        return last_response
    raise last_error


def metrics():
    return dict(_metrics.get() or {})
