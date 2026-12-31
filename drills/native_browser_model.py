"""Deterministic streaming provider for the Classic Gateway of the native browser drill."""
import os
import re
import time
from pathlib import Path

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult

COMMAND = re.compile(r'say (hold-)?(classic-[a-z0-9-]+)')


def wait_for_release(name):
    gates = Path(os.environ['NATIVE_BROWSER_GATES'])
    (gates / (name + '.waiting')).touch()
    deadline = time.monotonic() + 120
    while not (gates / name).exists():
        if time.monotonic() > deadline:
            raise TimeoutError('fixture gate ' + name)
        time.sleep(.025)


class ClassicModel(BaseChatModel):
    @property
    def _llm_type(self):
        return 'native-browser-fixture'

    def bind_tools(self, tools, **kwargs):
        return self

    def _command(self, messages):
        for message in reversed(messages):
            if isinstance(message, HumanMessage) and (found := COMMAND.findall(message.text)):
                return found[-1]
        raise RuntimeError('the fixture received no command')

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        held, name = self._command(messages)
        if held:
            wait_for_release(name)
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content='Classic: ' + name))])

    def _stream(self, messages, stop=None, run_manager=None, **kwargs):
        held, name = self._command(messages)
        yield ChatGenerationChunk(message=AIMessageChunk(content='Classic: '))
        if held:
            wait_for_release(name)
        yield ChatGenerationChunk(message=AIMessageChunk(content=name))
