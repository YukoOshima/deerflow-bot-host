"""Host-only DeerFlow model factory, isolated from the host and unit environments."""
import json
import os
import secrets
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from multiprocessing import Pipe
from multiprocessing.connection import Connection
from pathlib import Path

from bot_host import process
from bot_host.units import model_proxy
from bot_host.units.runtime import SOURCE

REQUEST_TIMEOUT = 30


@contextmanager
def provider_boundary():
    """Provider/configuration exceptions may quote credentials, including in tracebacks."""
    try:
        yield
    except Exception as error:
        raise RuntimeError(type(error).__name__) from error


class Models:
    def __init__(self, root: Path):
        root = root.resolve(strict=True)
        if not (root / 'config.yaml').is_file():
            raise ValueError('missing DeerFlow config.yaml')
        self.root = root
        self.lock = threading.Lock()
        self.closed = False
        self._start()
        try:
            self.options()
        except Exception:
            self.close()
            raise

    def _start(self):
        root = self.root
        paths = [SOURCE, SOURCE / 'packages/harness', SOURCE / 'packages/extension-api']
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, paths)), DEER_FLOW_PROJECT_ROOT=str(root),
                   DEER_FLOW_CONFIG_PATH=str(root / 'config.yaml'))
        if (root / '.env').is_file():
            env['DEER_FLOW_ENV_FILE'] = str(root / '.env')
        else:
            env.pop('DEER_FLOW_ENV_FILE', None)
            env['PYTHON_DOTENV_DISABLED'] = '1'
        channel, child = Pipe()
        try:
            with child:
                self.worker = subprocess.Popen(process.command('bot_host.units.native_models', str(child.fileno())), env=env, cwd=root,
                                               pass_fds=(child.fileno(),), stdin=subprocess.DEVNULL, start_new_session=True)
        except OSError:
            channel.close()
            raise
        self.channel = channel

    def _running(self):
        return not self.channel.closed and self.worker.poll() is None

    def _end(self):
        """End the worker and with it every grant that it holds. The next request starts another one without grants."""
        self.worker.kill()
        self.channel.close()
        try:
            self.worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            print('DeerFlow model broker did not exit after SIGKILL', file=sys.stderr)

    def _exchange(self, *args):
        try:
            self.channel.send_bytes(json.dumps(args).encode())
            if not self.channel.poll(REQUEST_TIMEOUT):
                self._end()
                raise RuntimeError('DeerFlow model broker timed out')
            result = json.loads(self.channel.recv_bytes())
        except (EOFError, OSError):
            self._end()
            raise RuntimeError('DeerFlow model broker unavailable') from None
        if result is None:
            raise ValueError('DeerFlow model or configuration unavailable')
        return result

    def _request(self, *args):
        with self.lock:
            if self.closed:
                raise RuntimeError('DeerFlow model broker closed')
            if not self._running():
                self._end()
                self._start()
            return self._exchange(*args)

    def options(self):
        return self._request('options')

    def admit(self, root, model, address):
        key, port = self._request('admit', str(root), model)
        return {'BOT_NATIVE_URL': f'http://{address}:{port}/invoke', 'BOT_NATIVE_KEY': key}

    def revoke(self, root):
        with self.lock:
            if not self._running():
                return
            try:
                self._exchange('revoke', str(root))
            except (RuntimeError, ValueError):
                self._end()

    def close(self):
        """End the worker. A request that still waits for it fails, and no later request starts another one."""
        self.closed = True
        while not self.lock.acquire(timeout=.1):
            self.worker.kill()
        try:
            self.channel.close()
            try:
                self.worker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._end()
        finally:
            self.lock.release()


def encode_answer(answer, sent=None):
    """Preserve termination signals for the unit's safety and length middlewares, not provider diagnostics."""
    source = answer.response_metadata
    metadata = {key: source[key] for key in ('finish_reason', 'stop_reason', 'model_name') if isinstance(source.get(key), str)}
    details = source.get('incomplete_details')
    if source.get('status') == 'incomplete' and isinstance(details, dict):
        if details.get('reason') == 'content_filter':
            metadata['finish_reason'] = 'content_filter'
        elif details.get('reason') == 'max_output_tokens':
            metadata.setdefault('finish_reason', 'length')
    if sent is not None:
        for key in sent.keys() & metadata.keys():
            if metadata.pop(key) != sent[key]:
                raise ValueError('conflicting stream metadata')
        sent.update(metadata)
    return answer.model_copy(update={'response_metadata': metadata}).model_dump_json(ensure_ascii=True).encode()


def stream_frames(model, messages, stop):
    from langchain_core.messages import AIMessageChunk

    remaining = model_proxy.LIMIT
    sent = {}
    for chunk in model.stream(messages, stop=stop):
        if not isinstance(chunk, AIMessageChunk):
            chunk = AIMessageChunk(**chunk.model_dump(exclude={'type'}), chunk_position='last')
        frame = encode_answer(chunk, sent) + b'\n'
        remaining -= len(frame)
        if remaining < 0:
            raise ValueError('model stream exceeded response budget')
        yield frame


class Handler(model_proxy.Handler):
    def do_POST(self):
        from langchain_core.messages import messages_from_dict

        if self.path not in ('/invoke', '/stream'):
            return self.reply(404, 'not found')
        scheme, _, key = self.headers.get('Authorization', '').partition(' ')
        unit = self.server.unit(key) if scheme == 'Bearer' else None
        if not unit:
            return self.reply(401, 'unknown boot')
        if not unit.enter(self.connection):
            return self.reply(429, 'too many model requests')
        try:
            try:
                size = int(self.headers.get('Content-Length', ''))
                if not 0 < size <= model_proxy.LIMIT:
                    return self.reply(413, 'unsupported request size')
                payload = json.loads(self.rfile.read(size))
                if set(payload) != {'messages', 'tools', 'stop'}:
                    return self.reply(400, 'unexpected model parameters')
                messages = messages_from_dict(payload['messages'])
                tools = payload['tools']
                if not isinstance(tools, list) or any(tool.get('type') != 'function' for tool in tools):
                    return self.reply(400, 'invalid tool schema')
            except (ValueError, TypeError, AttributeError, KeyError, RecursionError):
                return self.reply(400, 'bad request')
            try:
                with provider_boundary():
                    model = unit.model.bind_tools(tools) if tools else unit.model
                    if self.path == '/stream':
                        return self.stream_reply(unit, stream_frames(model, messages, payload['stop']))
                    answer = model.invoke(messages, stop=payload['stop'])
                    body = encode_answer(answer)
                    if len(body) > model_proxy.LIMIT:
                        raise ValueError('model answer exceeded response budget')
            except RuntimeError as error:
                print('DeerFlow model invocation failed:', error, file=sys.stderr)
                return self.reply(502, 'model provider error')
            self.close_connection = True
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            self.close_connection = True
        finally:
            unit.leave(self.connection)

    def stream_reply(self, unit, frames):
        started = False
        try:
            for frame in frames:
                if not unit.live:
                    return
                if not started:
                    started = self.close_connection = True
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/x-ndjson')
                    self.send_header('Transfer-Encoding', 'chunked')
                    self.send_header('Connection', 'close')
                    self.end_headers()
                self.wfile.write(b'%x\r\n%b\r\n' % (len(frame), frame))
            if not started:
                raise ValueError('empty model stream')
            self.wfile.write(b'0\r\n\r\n')
        except Exception as error:
            if not started:
                raise
            print('DeerFlow model stream interrupted:', type(error).__name__, file=sys.stderr)


class Broker(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(('127.0.0.1', 0), Handler)
        self.units = {}
        self.lock = threading.Lock()

    def unit(self, key):
        with self.lock:
            return self.units.get(key)

    def revoke(self, root):
        with self.lock:
            ended = [self.units.pop(key) for key, unit in list(self.units.items()) if unit.root == root]
        for unit in ended:
            unit.end()

    def handle_command(self, command, root=None, name=None):
        from deerflow.config import get_app_config
        from deerflow.models.factory import create_chat_model

        if command == 'revoke':
            self.revoke(root)
            return True
        config = get_app_config()
        if config.authorization.enabled:
            raise ValueError('single-user model catalog requires authorization disabled')
        if command == 'options':
            return [{'id': model.name, 'label': model.display_name or model.name} for model in config.models]
        self.revoke(root)
        if command != 'admit' or not any(model.name == name for model in config.models):
            raise ValueError('unknown model')
        unit = model_proxy.Unit(root)
        unit.model = create_chat_model(name, app_config=config, attach_tracing=False)
        key = secrets.token_hex(32)
        with self.lock:
            self.units[key] = unit
        return key, self.server_port


def serve(channel):
    from dotenv import load_dotenv

    if path := os.getenv('DEER_FLOW_ENV_FILE'):
        load_dotenv(path, override=False)
    os.environ.setdefault('DEER_FLOW_HOME', str(Path.cwd() / 'backend/.deer-flow'))
    with channel, Broker() as broker:
        threading.Thread(target=broker.serve_forever, daemon=True).start()
        while True:
            try:
                command = json.loads(channel.recv_bytes())
            except EOFError:
                return
            try:
                with provider_boundary():
                    result = broker.handle_command(*command)
            except RuntimeError as error:
                print('DeerFlow model configuration failed:', error, file=sys.stderr)
                result = None
            channel.send_bytes(json.dumps(result).encode())


if __name__ == '__main__':
    serve(Connection(int(sys.argv[1])))
