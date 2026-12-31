# Signed webhooks

`webhook.py` accepts signed HTTP requests from programs on this machine and queues their text for one Bot. It is a separate process, it is off until you start it, and it listens on `127.0.0.1` only. There is no option for another address.

It covers the clause of [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332) by which Web, IM, signed webhooks, Cron and Worker receipts get their `(bot, seq)` in one `control.db` transaction before the ACK. A webhook message joins the same order as the others, with source `webhook`. A [Worker receipt](#worker-receipts) comes through the same adapter, with source `worker`.

## Setup

1. Create a secret for each sender, in its own file outside the state directory. The file must belong to you with mode 0600 and hold one value of at least 32 characters.

```sh
mkdir -p "$HOME/bot-webhooks" && chmod 700 "$HOME/bot-webhooks"
(umask 077 && openssl rand -hex 32 > "$HOME/bot-webhooks/builds")
```

2. With the Host running and the Bot registered, bind the secret to the Bot. The command prints the rule and its path.

```sh
webhook() { .venv/bin/python webhook.py --root .state "$@"; }
webhook bind heron chat-1 --secret-file "$HOME/bot-webhooks/builds"
webhook serve --port 8788
webhook list
```

In an installed release use `botctl call webhook bind …` and `botctl call webhook list`. Turn the adapter on in `config.toml`, then run `botctl start`:

```toml
[webhook]
enabled = true
port = 8788
```

`bind`, `unbind` and a new value in the secret file take effect at the next request, without a restart. In owner mode `bind` works only while the Host can verify the owner of the Bot.

## Request

```text
POST /webhooks/<rule>
Content-Length: <bytes of the body>
X-Webhook-Timestamp: <Unix time in seconds, 10 digits>
X-Webhook-Signature: sha256=<lowercase hexadecimal HMAC digest using SHA-256>

{"id": "build-1742", "text": "Build 1742 failed"}
```

The key is the secret as text. The signed bytes are these four parts, joined by single line feeds:

```text
v1
<rule>
<timestamp>
<exact bytes of the body>
```

The body has exactly the fields `id` and `text`; that of a [Worker receipt](#worker-receipts) differs. The ID has 1 to 128 characters of `A-Z a-z 0-9 . _ : -`. The body has at most 60,000 bytes. The text can be refused below that, because the limit also covers its escaped form for the Host socket, in which most characters outside ASCII take six bytes. `Transfer-Encoding` is not supported.

A sender with the Python standard library. It reads the secret from its file and the text from standard input, so neither is on the command line:

```python
import hashlib
import hmac
import http.client
import json
import sys
import time
from pathlib import Path

port, rule, secret_file, event_id = sys.argv[1:]
secret = Path(secret_file).read_text().strip().encode()
body = json.dumps({'id': event_id, 'text': sys.stdin.read()}).encode()
timestamp = str(int(time.time()))
signed = b'\n'.join([b'v1', rule.encode(), timestamp.encode(), body])
headers = {
    'X-Webhook-Timestamp': timestamp,
    'X-Webhook-Signature': 'sha256=' + hmac.new(secret, signed, hashlib.sha256).hexdigest(),
}
connection = http.client.HTTPConnection('127.0.0.1', int(port), timeout=30)
connection.request('POST', f'/webhooks/{rule}', body, headers)
response = connection.getresponse()
print(response.status, response.read().decode())
sys.exit(response.status != 202)
```

```sh
echo 'Build 1742 failed' | python3 -I send.py 8788 RULE "$HOME/bot-webhooks/builds" build-1742
```

## Answers

| Status | Meaning | What the sender does |
| --- | --- | --- |
| 202 `{"seq": n}` | The Host has committed the message. | Done |
| 400, 411, 413 | Malformed, without a length, or too large | Correct the request |
| 401 | Unknown rule, wrong signature, or a timestamp more than 300 seconds from the clock of this machine. The answer does not say which. | Check the secret, the rule and the clock |
| 404 | Not a webhook path | Correct the path |
| 409 | This rule already used the ID with another text, or the Item already has another receipt. The first message stays. | Use a new ID for a new event. Send no other outcome for the Item. |
| 410 | The Bot was deleted. | Stop. The operator removes the rule. |
| 503 | Not accepted for now: the Host is stopped, the owner is not verified, or the secret file or rule is unusable. | Repeat it later |
| No answer | Unknown | Repeat it |

To repeat a request, keep the ID and the text and sign it again with the current time. If the Host already has the message, the answer is the same sequence number, also after a restart, and the Bot gets it once. The adapter stores no message, so a request without a 202 is the responsibility of its sender.

Event IDs belong to their rule. Two rules can use the same ID, and a webhook ID never collides with one from Web, IM or Cron.

## Rules

- A rule pins the Bot, the route and the `registration_id` that the Host had at `bind`. Nothing refreshes it, and no command changes it.
- If the Bot is deleted, the rule stays refused, also when a Bot is registered again under the same names. The new Bot needs a new `bind`. The random rule is part of the signature, so a request for the old rule is not valid for the new one, even with the same secret.
- `webhook unbind <rule>` ends a rule. Messages that the Host already accepted stay in its queue. `webhook list` shows each rule with the state of its registration, `live`, `deleted` or `unknown`.
- Rules are in `<root>/webhook/`, so `botctl backup` includes them. They hold the path of the secret file, not the secret.
- The operator can let the next event of a rule end a [one-shot wait](REFERENCE.md#one-shot-waits) of the Bot. The Host does that when it commits the event. The answer to the sender is the same with or without a wait.
- To replace a secret, write a new private file and rename it over the old one. Only the new value is valid from then on.

## Worker receipts

A Worker is a program that carries out one [Item](REFERENCE.md#items) outside the turns of the Bot. Its receipt says once how that work ended. The RFC asks for "durable Worker completion receipts" and does not define a Worker, so this meaning is a choice of this repository. Nothing here starts, schedules or watches a Worker.

1. The operator creates the Item and binds a rule to it. Give each Worker its own secret file.

```sh
bot item heron create build-1 'Build 1.4'      # prints the id of the Item
webhook bind heron chat-1 --secret-file "$HOME/bot-webhooks/builder" --item <id>
```

2. The Worker does the work. Then it sends one request, signed like every other one, with this body:

```text
{"item": "<id>", "outcome": "completed", "text": "Build 1.4 is ready"}
```

3. On a 202 the receipt is stored. On a 503 or without an answer, the Worker repeats the same body with a new timestamp and signature. If the first request was stored, the answer has the same sequence number. If another receipt for the Item was stored in the meantime, the answer is 409.

The body has exactly these three fields, once each, and all are strings. `outcome` is `completed` or `failed`. `text` has 1 to 4,000 characters, is not blank and has no NUL. Anything else is refused, queues nothing and wakes no Bot. The answer is 400, or 413 if the request is over the [size limits](#request). The Host checks the registration and the owner before `outcome` and `text`, so a wrong value there can also get 410 or 503.

The receipt becomes one message, which wakes the Bot and starts one turn like any other. The model sees one JSON object after the prefix `IM: `. The text of the Worker stays a string inside it:

```text
{"worker_receipt": {"item": "<id>", "outcome": "completed", "text": "Build 1.4 is ready"}}
```

- **One rule, one Item.** The rule pins the Item together with the Bot, the route and the registration. It takes no other Item and no events, and an event rule takes no receipt. It cannot end a one-shot wait.
- **One receipt per Item.** The ID of the Item is the identity of its receipt, whichever rule or secret it comes with. So `completed` and `failed` cannot both be accepted, also not from two Workers at the same moment. The first one stays, and any other outcome or text gets 409. To try failed work again, create a new Item.
- **The Item does not change.** A receipt informs the Bot and moves nothing. To close the Item, the operator or owner moves it as usual, with its current revision. There are three reasons:
  - Items are in the database of the unit and the queue is in `control.db`. No transaction covers both, so a kill could leave a move without its receipt, or the reverse. A receipt that is only a message needs one commit, and the usual replay after a crash covers the rest.
  - The Item can have moved on while the Worker was busy. A receipt that writes nothing cannot overwrite a newer revision.
  - The outcome is the claim of a Worker. No state means "failed", and `done` cannot be undone.
- **Not checked.** The Host cannot look into the unit, so it checks the form of the ID only. A rule for an Item that does not exist, or that is already closed, still delivers its receipt.

## Trust

- The Host socket gets the text and the event ID. It gets neither the secret nor its path, and neither does `control.db` or a unit. The adapter logs a rule and a status for each request, and no ID, text, signature or secret.
- A webhook message grants nothing. It waits for the same owner check, order and grants as every other message, and external writes still need a grant.
- Everybody who holds the secret can write to the Bot as if they were its user. The text can contain instructions, so give a secret only to a sender that you trust with the tools and memory of that Bot.
- This also holds for the text of a Worker receipt. The JSON keeps it apart from the outcome, but a model can still follow what it reads.
- A message from Web, IM or a webhook can contain text that looks like a receipt. The model cannot tell them apart. The source `worker` in the host history proves a real one.

## Limits

- Senders must run on this machine. Requests in the format of another service, such as GitHub, are not accepted. A public address, TLS and a forwarder are not part of this adapter; do not tunnel it to a network.
- Unlike the example, a real sender needs its own retry schedule and must keep an event until it gets a 202.
- The model sees webhook text and Worker receipts with the prefix `IM: `, like Cron messages, because the unit only distinguishes Web. The host history and `bot receipt` show the source `webhook` or `worker`.
- The reply stays in the Host. The adapter does not send it back.
- There is no rate limit per rule and no limit on waiting messages. At most 16 requests run at once, further connections are closed, and a request must arrive within 10 seconds. A local program can occupy these places without a secret.
- On the `process` backend a unit runs as your account and could read the secret file. Use an isolated backend with real secrets.

## What the Host must provide

The adapter uses `im-binding` and `im-registrations` from [IM.md](IM.md#what-the-host-must-provide) and two commands of its own on `control.sock`:

| Command | Answer |
| --- | --- |
| `["webhook-send", bot, route, registration_id, event_id, text]` | `{"bot": str, "seq": int}`, the same answer for a repeat, or `{"conflict": str}` for an ID with another text |
| `["worker-receipt", bot, route, registration_id, item, outcome, text]` | The same answers, with the conflict for an Item that has another receipt, or `{"invalid": str}` for a value that is never accepted |

Both check the registration and the owner like `im-send`, and check the registration again in the transaction that assigns the sequence number.

For `bot wait` the Host also reads the rule file, to take the Bot, route and registration from it. It does not open the secret file that the rule names, and it refuses the rule of a Worker.

## Tests

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -I -m pytest -q tests/test_webhook.py
```

The suite is offline. It uses the real Host socket, `control.db` and loopback HTTP, with synthetic secrets and without a unit. One test kills a Host between the 202 and the delivery. `tests/test_items.py` sends a Worker receipt to a real unit and counts its Runs.
