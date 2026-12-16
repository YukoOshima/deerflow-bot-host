"""Offline model with a drainable request and an optional second, extraction gate."""
import logging
import time
from pathlib import Path

from bot import PERSONA, OfflineModel
from deerflow.utils.file_io import await_drained
from fixture import ProbeModel, wait_for_release
from langchain_core.messages import SystemMessage


class ShutdownModel(OfflineModel):
    async def _agenerate(self, *args, **kwargs):
        return await await_drained(super()._agenerate(*args, **kwargs))

    def _generate(self, messages, *args, **kwargs):
        if any(isinstance(msg, SystemMessage) and PERSONA in msg.text for msg in messages):
            if Path('gate').exists() and not Path('release').exists():
                wait_for_release()
                logging.getLogger(__name__).info('Model gate released')
            return super()._generate(messages, *args, **kwargs)
        result = ProbeModel._generate(self, messages, *args, **kwargs)
        if any('less than maple notebooks' in msg.text for msg in messages):
            Path('extracting').touch()
            deadline = time.monotonic() + 45
            while not Path('extracted').exists():
                if time.monotonic() > deadline:
                    raise TimeoutError('extraction gate')
                time.sleep(.025)
            answer = result.generations[0].message
            answer.content = answer.text.replace('cedar', 'maple')
        return result
