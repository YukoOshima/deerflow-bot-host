"""Only used by the process probes, not the normal Bot."""
import json
import time
from pathlib import Path

from bot import PERSONA, OfflineModel
from langchain_core.messages import AIMessage, AIMessageChunk, SystemMessage
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult


class ProbeModel(OfflineModel):
    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        if any(isinstance(msg, SystemMessage) and PERSONA in msg.text for msg in messages):
            return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)
        prompt = '\n'.join(msg.text for msg in messages)
        assert 'newFacts' in prompt and 'prefer cedar notebooks' in prompt
        fact = {'content': 'User prefers cedar notebooks', 'confidence': 1, 'category': 'preference',
                'scope': 'user', 'durability': 'durable', 'authority': 'descriptive'}
        answer = AIMessage(content=json.dumps({'user': {}, 'history': {}, 'newFacts': [fact]}))
        return ChatResult(generations=[ChatGeneration(message=answer)])

    def _stream(self, messages, stop=None, run_manager=None, **kwargs):
        answer = self._generate(messages, stop=stop, run_manager=run_manager, **kwargs).generations[0].message
        assert not answer.tool_calls
        prefix, _, suffix = answer.text.partition(' ')
        yield ChatGenerationChunk(message=AIMessageChunk(content=prefix + ' '))
        if suffix.startswith('hold-'):
            Path('waiting').touch()
            deadline = time.monotonic() + 45
            while not Path('release').exists():
                if time.monotonic() > deadline:
                    raise TimeoutError('fixture gate')
                time.sleep(.025)
        yield ChatGenerationChunk(message=AIMessageChunk(content=suffix))
