import json

import httpx
import pytest

from bot_host.edge.stream_events import MAX_FRAME, encode, follow
from bot_host.units import model_proxy
from bot_host.units.runtime import ProcessRuntime, checked

IDENTITY = {'thread_id': 'bot-heron', 'run_id': 'run-1'}
CONTEXT = {'langgraph_node': 'model', 'ls_model_type': 'chat', 'checkpoint_ns': 'model:private', 'owner': 'private'}
CHUNK = {'type': 'AIMessageChunk', 'id': 'private', 'content': 'private'}


def feed(*frames):
    def request(req):
        assert req.method == 'GET' and req.url.path == '/api/threads/bot-heron/runs/run-1/stream'
        return httpx.Response(200, headers={'content-type': 'text/event-stream; charset=utf-8'}, content=iter(frames))

    with httpx.Client(base_url='http://unit', transport=httpx.MockTransport(request)) as client:
        return list(follow(client, 'bot-heron', 'run-1'))


def test_projection_drops_hidden_content_tools_history_and_untrusted_fields():
    first = encode('metadata', {**IDENTITY, 'credential': 'private'})
    excluded = [{'type': kind} for kind in ('human', 'tool', 'system', 'unknown')]
    excluded.extend([{'tool_calls': ['private']}, {'tool_call_chunks': ['private']},
                     {'additional_kwargs': {'hide_from_ui': True}}, {'response_metadata': {'hidden': True}}])
    blocks = [{'type': 'thinking', 'text': 'private'}, {'type': 'tool_call', 'args': 'private'},
              {'type': 'text', 'hidden': True, 'text': 'private'}, {'type': 'text', 'text': '可见'}]
    actual = feed(encode('messages', [CHUNK, CONTEXT]), first[:10], first[10:],
                  encode('values', {'messages': [CHUNK], 'history': 'private' * MAX_FRAME}),
                  *(encode('messages', [{**CHUNK, **fields}, CONTEXT]) for fields in excluded),
                  *(encode('messages', [CHUNK, {**CONTEXT, **fields}]) for fields in [
                      {'tags': ['langsmith:hidden']}, {'hide_from_ui': True}, {'langgraph_node': 'middleware'},
                      {'checkpoint_ns': 'other:model|model:agent'}]),
                  encode('messages', [{**CHUNK, 'content': blocks}, CONTEXT]),
                  encode('messages', [{**CHUNK, 'content': ' ', 'additional_kwargs': {'reasoning_content': 'private'}}, CONTEXT]),
                  encode('messages', [{**CHUNK, 'type': 'ai'}, CONTEXT]), encode('end', {'opaque': 'private'}))
    assert actual == [encode('metadata', IDENTITY),
                      encode('messages', [{'type': 'AIMessageChunk', 'id': 'run-1-0', 'content': '可见'}, {}]),
                      encode('messages', [{'type': 'AIMessageChunk', 'id': 'run-1-0', 'content': ' '}, {}]),
                      encode('end', None)]


@pytest.mark.parametrize('blocks', [['Hello world'], ['Hello ', {'type': 'text', 'text': 'world'}],
                                    ['Hello', {'type': 'thinking', 'text': 'private'}, ' ',
                                     {'type': 'output_text', 'text': 'world'}]])
def test_stream_preserves_string_items_in_order(blocks):
    actual = feed(encode('metadata', IDENTITY), encode('messages', [{**CHUNK, 'content': blocks}, CONTEXT]))
    assert actual[1:] == [encode('messages', [{'type': 'AIMessageChunk', 'id': 'run-1-0', 'content': 'Hello world'}, {}])]


def test_late_join_projects_only_visible_suffix_after_metadata_eviction():
    def replay(index, **fields):
        frame = encode('messages', [{**CHUNK, **fields}, CONTEXT])
        return frame[:-1] + f'id: 1730000000000-{index}\n\n'.encode()

    retained = [replay(index, content=str(index)) for index in range(346, 601)]
    actual = feed(replay(345, hidden=True), *retained, replay(601, content='live'), encode('end', {}))
    assert actual[0] == encode('metadata', {**IDENTITY, 'partial': True})
    assert actual[1:-1] == [encode('messages', [{'type': 'AIMessageChunk', 'id': 'run-1-0', 'content': text}, {'partial': True}])
                            for text in [*map(str, range(346, 601)), 'live']]
    assert actual[-1] == encode('end', None)
    for invalid in (0, 'not-a-cursor'):
        assert feed(replay(invalid)) == []
    with pytest.raises(ValueError, match='mismatched'):
        feed(replay(345), encode('metadata', {**IDENTITY, 'run_id': 'other'}))
    with pytest.raises(ValueError, match='missing Run metadata'):
        feed(b'event: metadata\n\n', replay(345))


def test_stream_does_not_forward_errors_or_follow_a_different_run():
    for mismatch in [{'thread_id': 'other'}, {'run_id': 'other'}]:
        with pytest.raises(ValueError, match='mismatched'):
            feed(encode('metadata', {**IDENTITY, **mismatch}))
    for event in ('gap', 'error'):
        assert feed(encode(event, {'error': 'sensitive'}), encode('messages', [CHUNK, CONTEXT])) == []
    with pytest.raises(ValueError, match='oversize'):
        feed(encode('messages', 'x' * MAX_FRAME))


def test_real_unit_streams_only_the_requested_turn_and_preserves_admission(tmp_path, monkeypatch):
    monkeypatch.setattr(model_proxy, 'shared', lambda: None)
    unit = ProcessRuntime(tmp_path / 'heron')
    try:
        unit.provision()
        unit.attach_volume()
        unit.resume()
        for seq, text in enumerate(('first turn', '第二轮'), 1):
            event = {'thread': 'bot-heron', 'bot': 'heron', 'source': 'web', 'seq': seq, 'attempt': 1, 'text': text}
            receipt = checked(unit.client.post('/api/bot-unit/admit', headers=unit.headers, json=event))
            frames = list(follow(unit.client, 'bot-heron', receipt['run_id']))
            assert frames[0] == encode('metadata', {'thread_id': 'bot-heron', 'run_id': receipt['run_id']})
            assert frames[-1] == encode('end', None)
            assert [json.loads(frame.splitlines()[1][6:])[0]['content'] for frame in frames[1:-1]] == ['Heron: ' + text]
            repeat = checked(unit.client.post('/api/bot-unit/admit', headers=unit.headers, json=event))
            assert repeat['run_id'] == receipt['run_id'] and repeat['status'] == 'success'
    finally:
        unit.pause()
