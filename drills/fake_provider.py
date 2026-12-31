"""A local OpenAI-compatible provider. It records what it receives and answers from the last user command."""
import json
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_POST(self):
        provider = self.server.provider
        raw = self.rfile.read(int(self.headers['Content-Length']))
        provider.raw.append(raw)
        body = json.loads(raw)
        provider.seen.append((self.path, dict(self.headers), body))
        self.close_connection = True
        if provider.fail:
            data = f'bad key {self.headers["Authorization"]}'.encode()
            self.send_response(provider.fail)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        message, finish = provider.answer(body)
        stream = body.get('stream')
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream' if stream else 'application/json')
        self.send_header('Transfer-Encoding', 'chunked')
        self.end_headers()
        base = {'id': 'chatcmpl-1', 'created': 1, 'model': body['model']}
        if not stream:
            choice = {'index': 0, 'message': message, 'finish_reason': finish}
            self.chunk(json.dumps({**base, 'object': 'chat.completion', 'choices': [choice]}).encode())
        else:
            for delta, reason in ((message, None), ({}, finish)):
                choice = {'index': 0, 'delta': delta, 'finish_reason': reason}
                self.chunk(b'data: ' + json.dumps({**base, 'object': 'chat.completion.chunk', 'choices': [choice]}).encode() + b'\n\n')
                if provider.cut:
                    self.connection.close()  # breaks off in the middle of the reply
                    return
                provider.gate.wait(20)
            self.chunk(b'data: [DONE]\n\n')
        self.wfile.write(b'0\r\n\r\n')

    def chunk(self, data):
        self.wfile.write(b'%x\r\n%b\r\n' % (len(data), data))
        self.wfile.flush()


class FakeProvider:
    def __init__(self):
        self.seen, self.raw, self.fail, self.cut, self.gate = [], [], None, False, threading.Event()
        self.gate.set()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.server.provider = self
        self.url = f'http://127.0.0.1:{self.server.server_port}/v1'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @staticmethod
    def answer(body):
        messages = body['messages']
        if 'newFacts' in json.dumps(messages):  # DeerMem asks for facts of the finished turn
            fact = {'content': 'User prefers cedar', 'confidence': 1, 'category': 'preference',
                    'scope': 'user', 'durability': 'durable', 'authority': 'descriptive'}
            return {'role': 'assistant', 'content': json.dumps({'user': {}, 'history': {}, 'newFacts': [fact]})}, 'stop'
        last = max(index for index, message in enumerate(messages) if message['role'] == 'user')
        content = messages[last]['content']
        text = content if isinstance(content, str) else ' '.join(part.get('text', '') for part in content)
        results = [message['content'] for message in messages[last + 1:] if message['role'] == 'tool']
        if 'IM: note ' in text and not results:
            value = text.split('IM: note ', 1)[1].split('\n')[0].strip()
            arguments = json.dumps({'path': '/mnt/user-data/workspace/note.txt', 'content': value})
            call = {'index': 0, 'id': uuid.uuid4().hex, 'type': 'function', 'function': {'name': 'write_file', 'arguments': arguments}}
            return {'role': 'assistant', 'content': None, 'tool_calls': [call]}, 'tool_calls'
        return {'role': 'assistant', 'content': f'provider reply {results}'}, 'stop'

    def close(self):
        self.gate.set()
        self.server.shutdown()
        self.server.server_close()
