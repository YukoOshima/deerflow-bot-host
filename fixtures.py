import time

from bot_host.units.runtime import PLUGIN, ProcessRuntime


def until(read, timeout=15):
    deadline = time.monotonic() + timeout
    while not (result := read()):
        if time.monotonic() >= deadline:
            raise TimeoutError(read)
        time.sleep(.05)
    return result


def turn(text):
    return {'assistant_id': 'lead_agent', 'input': {'messages': [{'role': 'user', 'content': 'IM: ' + text}]}}


class ProbeRuntime(ProcessRuntime):
    passive = False
    settings = ''

    def _launch(self, env, port, log):
        config = (PLUGIN / 'config.yaml').read_text().replace('bot:OfflineModel', 'fixture:ProbeModel')
        if self.passive:
            config = config.replace('mode: tool', 'mode: middleware, backend_config: {debounce_seconds: 300}')
        path = self.root / 'probe.yaml'
        path.write_text(config + self.settings)
        env['DEER_FLOW_CONFIG_PATH'] = str(path)
        return super()._launch(env, port, log)
