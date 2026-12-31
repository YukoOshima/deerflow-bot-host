import { Client } from '@langchain/langgraph-sdk';

const status = document.querySelector('p');
const output = document.querySelector('output');
const client = new Client({apiUrl: `${location.origin}/api`});

async function join() {
  const receipt = await (await fetch('/receipt')).json();
  const key = `bot:${receipt.thread_id}:${receipt.run_id}`;
  const saved = JSON.parse(sessionStorage.getItem(key) ?? '{}');
  output.textContent = saved.text ?? '';
  status.textContent = saved.id ? 'Rejoining' : 'Streaming';
  const options = {lastEventId: saved.id ?? '-1', cancelOnDisconnect: false};
  for await (const frame of client.runs.joinStream(receipt.thread_id, receipt.run_id, options)) {
    if (frame.event === 'error' || frame.event === 'gap') throw Error(frame.event);
    if (frame.event === 'messages' && frame.data[0].type === 'AIMessageChunk') {
      output.textContent += frame.data[0].content;
    }
    if (frame.id) sessionStorage.setItem(key, JSON.stringify({id: frame.id, text: output.textContent}));
  }
  status.textContent = 'Complete';
}

join().catch(error => { status.textContent = String(error); });
