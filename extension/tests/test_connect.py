"""The workspace chooses neither the account nor a token, and learns only its access state."""
from dataclasses import replace

import pytest
import test_extension
from test_extension import HEADERS, OPERATIONS, USER, desk_client, post

desk, gateway = test_extension.desk, test_extension.gateway


@pytest.mark.parametrize('operation', ['access', 'connect'])
def test_only_the_session_account_and_an_empty_body_reach_the_desk(gateway, desk, operation):
    for body in ({'token': 'client-value'}, {'account': USER}, []):
        assert post(gateway, operation, body).status_code == 400
    for missing in ('Origin', 'Cookie', 'X-CSRF-Token'):
        assert post(gateway, operation, {}, {k: v for k, v in HEADERS.items() if k != missing}).status_code == 403
    assert not desk.requests
    desk.prepared[operation] = 200, {'state': 'ready', 'token': 'private-value'}
    result = post(gateway, operation, {})
    request, = desk.requests
    assert request['line'] == f'POST /{USER}/{operation} HTTP/1.1'
    assert request['body'] == {}
    assert result.status_code == 200 and result.json() == {'state': 'ready'}
    assert result.headers['cache-control'] == 'no-store'


@pytest.mark.parametrize(('operation', 'unknown'), [
    ('access', (503, {'code': 'unavailable'})),
    ('connect', (504, {'code': 'no_answer'})),
])
def test_no_private_details_in_errors_or_unknown_states(gateway, desk, operation, unknown):
    for status, expected in [
        (200, unknown), (403, (403, {'code': 'no_access'})),
        (404, (501, {'code': 'unsupported'})), (501, (501, {'code': 'unsupported'})),
        (500, unknown), (502, unknown), (503, (503, {'code': 'unavailable'})), (504, unknown),
    ]:
        desk.prepared[operation] = status, {'state': 'private-value', 'detail': 'private-value'}
        result = post(gateway, operation, {})
        assert (result.status_code, result.json()) == expected, status


@pytest.mark.parametrize(('operation', 'status', 'code'), [('access', 503, 'unavailable'), ('connect', 504, 'no_answer')])
def test_an_oversized_answer_is_not_a_grant(gateway, desk, monkeypatch, operation, status, code):
    monkeypatch.setattr(desk_client, 'ANSWER_LIMIT', 64)
    desk.prepared[operation] = 200, {'state': 'ready', 'extra': 'x' * 64}
    result = post(gateway, operation, {})
    assert (result.status_code, result.json()) == (status, {'code': code})


def test_a_connect_timeout_does_not_retry_or_promise_nothing_changed(gateway, desk, monkeypatch):
    monkeypatch.setitem(OPERATIONS, 'connect', replace(OPERATIONS['connect'], wait=1))
    desk.held.add('connect')
    result = post(gateway, 'connect', {})
    assert (result.status_code, result.json()) == (504, {'code': 'no_answer'})
    assert len(desk.requests) == 1


def test_a_lost_connect_reply_is_not_reported_as_an_unchanged_request(gateway, desk):
    desk.prepared['connect'] = None
    result = post(gateway, 'connect', {})
    assert (result.status_code, result.json()) == (504, {'code': 'no_answer'})
    assert len(desk.requests) == 1


def test_reading_access_does_not_grant_it(gateway, desk):
    for state in ('closed', 'needed', 'ready'):
        desk.prepared['access'] = 200, {'state': state}
        assert post(gateway, 'access', {}).json() == {'state': state}
    assert [r['line'] for r in desk.requests] == [f'POST /{USER}/access HTTP/1.1'] * 3
