"""Chat model for a single host-selected DeerFlow profile."""
import os

import httpx
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, messages_to_dict
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool


class NativeModel(BaseChatModel):
    @property
    def _llm_type(self):
        return 'deerflow-host'

    def bind_tools(self, tools, **kwargs):
        return self.bind(tools=[convert_to_openai_tool(tool) for tool in tools])

    def _stream(self, messages, stop=None, run_manager=None, tools=None, **kwargs):
        payload = {'messages': messages_to_dict(messages), 'tools': tools or [], 'stop': stop}
        url = os.environ['BOT_NATIVE_URL'].removesuffix('/invoke') + '/stream'
        with httpx.stream('POST', url, json=payload, headers={'Authorization': 'Bearer ' + os.environ['BOT_NATIVE_KEY']},
                          timeout=600, trust_env=False) as response:
            response.raise_for_status()
            for frame in response.iter_lines():
                yield ChatGenerationChunk(message=AIMessageChunk.model_validate_json(frame))

    def _generate(self, messages, stop=None, run_manager=None, tools=None, **kwargs):
        payload = {'messages': messages_to_dict(messages), 'tools': tools or [], 'stop': stop}
        response = httpx.post(os.environ['BOT_NATIVE_URL'], json=payload,
                              headers={'Authorization': 'Bearer ' + os.environ['BOT_NATIVE_KEY']},
                              timeout=600, trust_env=False)
        response.raise_for_status()
        answer = AIMessage.model_validate(response.json())
        return ChatResult(generations=[ChatGeneration(message=answer)])
