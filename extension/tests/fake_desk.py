"""A stand-in for desk.py on 127.0.0.1. It records what arrives, and the name of the Bot chooses how it behaves."""
import asyncio
import json
import threading
import time


def frame(event, data):
    return f'event: {event}\ndata: {json.dumps(data)}\n\n'.encode()


class FakeDesk:
    """Run in its own thread and event loop, so nothing in the Gateway under test can delay it."""

    def __init__(self, port=0):
        self.port, self.requests, self.open, self.peak = port, [], 0, 0
        self.prepared = {}  # operation -> (status, JSON body), or None to hang up without an answer
        self.held = set()  # operations that never get an answer
        self.arrived = 0  # connections, also those whose request cannot be read
        self.location = None  # where a redirect leads
        self.release = threading.Event()
        self.ready = threading.Event()

    def __enter__(self):
        self.thread = threading.Thread(target=lambda: asyncio.run(self.main()), daemon=True)
        self.thread.start()
        assert self.ready.wait(5)
        return self

    def __exit__(self, *_):
        if self.thread.is_alive():
            self.loop.call_soon_threadsafe(self.stopped.set)
            self.thread.join(5)

    @property
    def url(self):
        return f'http://127.0.0.1:{self.port}'

    async def main(self):
        self.loop, self.stopped = asyncio.get_running_loop(), asyncio.Event()
        server = await asyncio.start_server(self.serve, '127.0.0.1', self.port)
        self.port = server.sockets[0].getsockname()[1]
        self.ready.set()
        await self.stopped.wait()
        server.close()

    async def serve(self, reader, writer):
        self.open += 1
        self.arrived += 1
        self.peak = max(self.peak, self.open)
        try:
            head = (await reader.readuntil(b'\r\n\r\n')).decode()
            line, *fields = head.strip().split('\r\n')
            headers = [tuple(field.split(': ', 1)) for field in fields]
            length = int({name.lower(): value for name, value in headers}.get('content-length', 0))
            body = json.loads(await reader.readexactly(length))
            self.requests.append({'line': line, 'headers': headers, 'body': body})
            answer = asyncio.create_task(self.answer(writer, line.split()[1].split('/')[-1], body))
            gone = asyncio.create_task(reader.read())
            await asyncio.wait({answer, gone}, return_when=asyncio.FIRST_COMPLETED)
            for task in (answer, gone):
                task.cancel()
            await asyncio.gather(answer, gone, return_exceptions=True)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            self.open -= 1
            writer.close()

    async def answer(self, writer, operation, body):
        async def send(data):
            writer.write(data)
            await writer.drain()

        mode = body.get('bot', '')
        if mode == 'hang' or operation in self.held:
            await asyncio.sleep(3600)
        if operation in self.prepared:
            if not self.prepared[operation]:
                return
            status, found = self.prepared[operation]
            found = json.dumps(found).encode()
            return await send(f'HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {len(found)}\r\n\r\n'.encode() + found)
        if mode.isdigit():
            page = b'<html>private detail</html>'
            extra = f'Location: {self.location or self.url + "/elsewhere/bots"}\r\n' if mode.startswith('3') else ''
            return await send(f'HTTP/1.1 {mode} X\r\nContent-Type: text/html\r\nConnection: close\r\n{extra}Content-Length: {len(page)}\r\n\r\n'.encode() + page)
        if operation != 'stream':
            answer = json.dumps({'files': [], 'more': False} if operation == 'files' else [] if operation != 'send' else {'bot': mode, 'seq': 1}).encode()
            return await send(f'HTTP/1.1 {202 if operation == "send" else 200} OK\r\nContent-Type: application/json\r\nContent-Length: {len(answer)}\r\n\r\n'.encode() + answer)
        await send(b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nConnection: close\r\n\r\n')
        await send(frame('metadata', {'run_id': body['run_id']}))
        if mode == 'paced':
            for index in range(6):
                await send(frame('messages', [{'id': 'one', 'content': f'part-{index} ', 'sent': time.time() * 1000}, {}]))
                await asyncio.sleep(.5)
        elif mode in ('silent', 'beating'):
            for _ in range(2):
                await asyncio.sleep(17.5)
                if mode == 'beating':
                    await send(b': heartbeat\n\n')
            await send(frame('messages', [{'id': 'one', 'content': 'late', 'sent': time.time() * 1000}, {}]))
        else:
            while not self.release.is_set():
                await asyncio.sleep(.02)
        await send(frame('end', None))
