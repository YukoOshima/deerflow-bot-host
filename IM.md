# Telegram and Feishu private chats

`im_bridge.py` connects private chats of Telegram and Feishu to Bots of a running Host. It is a separate trusted process on the machine of the Host. It uses the Host's private socket only, so the Host, its units and `control.db` never see a provider credential.

The adapters call the real provider APIs. The tests run offline against loopback stand-ins. **No run against the live Telegram or Feishu service has been done yet**; use the [acceptance steps](#live-acceptance) before you rely on it.

## Setup

1. Install the dependencies if `setup.sh` did not: `uv pip install --python .venv/bin/python -r requirements-im.txt`.
2. Create a dedicated app for this bridge. Do not share it with a DeerFlow Gateway channel or another client.
   - **Telegram:** create a bot with BotFather. It must have no webhook. The bridge does not remove an existing one.
   - **Feishu or Lark:** create a self-built app with the bot capability. Grant `im:message.p2p_msg:readonly` and `im:message:send_as_bot`. Choose the long connection as the subscription mode, subscribe to `im.message.receive_v1` only, publish the app and make it available to the user.
3. Put each credential in its own file, readable by your user only (`chmod 600`), outside this repository and outside the state directory.
4. Write a config file. It holds paths, not credentials. Leave out the provider that you do not use.

```json
{
  "telegram": {"token_file": "/private/im/telegram-token"},
  "feishu": {"app_id": "cli_example", "secret_file": "/private/im/feishu-secret", "domain": "https://open.feishu.cn"}
}
```

`domain` is optional; use `https://open.larksuite.com` for Lark. Then, with the Host running and the Bot registered:

```sh
bridge() { .venv/bin/python im_bridge.py --root .state --config /private/im/im.json "$@"; }
bridge serve                                   # terminal 1
bridge bind telegram 123456789 heron chat-1    # terminal 2: provider, sender, Bot, route
bridge status
```

The sender is the numeric user ID on Telegram and the `open_id` (`ou_…`) of this app on Feishu. If you do not know it, let the user write to the bot once. `serve` prints `ignored sender <ID>` and stores nothing. Confirm with that person that the ID is theirs before you bind it. A user name or display name is not an identity here. When the Host runs in owner mode, `bind` works only while the Host can verify the owner of the Bot.

## Bindings

A binding pins the provider, the app or bot account, the sender, the Bot, the route and the Host's `registration_id`. `bind` reads the registration once. Nothing changes a binding later, and a restart does not renew it.

- A sender has at most one Bot, and a Bot has at most one IM sender. So one person cannot use the same Bot from Telegram and Feishu. The bridge cannot prove that two accounts are one person, and a mistake would expose the Bot's memory.
- If the Bot was deleted, the binding ends and its waiting messages are dropped, also when a Bot was registered again under the same names. The new Bot gets nothing of it. See [Deleted Bots](#deleted-bots).
- If the Host refuses for another reason, for example `owner not verified`, or does not answer, the messages stay in the ledger and the bridge tries again. `status` shows the reason as `problem`.
- A new binding inherits nothing. A message that was sent before the binding is refused by its provider timestamp and confirmed to the provider, so keep the clock of this machine correct. Feishu timestamps are compared in milliseconds. Telegram gives whole seconds only, so every message of the second in which you bind is refused, even one sent just after it: it may have been meant for the previous Bot. Let the user wait a moment after `bind`.
- A token of another bot or app leaves the bindings of the old account idle.

### Deleted Bots

A delete on the Host is final from its first commit on, before the cleanup of the Bot ends. From then on the Host reports the `registration_id` as `deleted`, and it keeps a permanent record of it in `control.db`. The record holds the ID and a time, without a Bot name. The bridge asks for exactly the IDs that it has pinned, so a new Bot under the same names is never mistaken for the old one.

When the Host reports a deletion, the bridge does this in one commit to `im.db`:

- The binding ends for good. Its sender and its Bot name are free for a new `bind`.
- Every message and reply that is still open is dropped, also those under `attention`, and waiting texts are removed.
- The event IDs stay for 30 days. If the provider offers a message again, a later binding refuses it as a duplicate.

New messages of the sender are then confirmed to the provider and ignored, like those of any sender without a binding. The user gets no notice. `serve` prints one line with the number of dropped entries, and `status` lists the last 20 such bindings under `ended`.

| Situation | When the binding ends |
| --- | --- |
| Host and bridge run | Within about five seconds, or as soon as the Host refuses a message or a reply. This includes idle and `stale` bindings and those of another account. A message that arrives before that is stored, confirmed and then dropped. |
| The bridge was stopped during the delete | At the next `serve`, before it reads new messages, or at the next `bind` |
| The Host is down when the bridge starts | About five seconds after the Host answers again. Until then messages are stored. |
| The Host stopped during the delete | The Host reports the deletion as soon as it runs again, even while its cleanup is blocked. |

Only the explicit answer `deleted` for the pinned ID ends a binding. An unverified owner, a stopped or unreachable Host, an error and an unreadable answer end nothing: the messages wait, and duplicates are recognised as before. The question needs no owner check, so a deletion is found while the classic Gateway is down. `serve` prints `deleted Bots are not detected` once while it gets no usable answer.

A part of a reply that already passed its check can still arrive in the chat after the delete. No further part follows.

**Rollout.** Update the Host and the bridge in any order. The Host adds its table at the first start, and `im.db` keeps its format.

- A new bridge with an older Host prints `deleted Bots are not detected` and ends nothing. An older bridge with a new Host works as before. Automatic cleanup needs both.
- The Host has no record of a Bot that an older release deleted completely. Such a binding shows the problem `the Host has no record of this registration`. It is held, because a wrong or restored `control.db` looks the same. If you know that the Bot was deleted, run `unbind`. If a Bot was registered again under the same names, the binding becomes `stale` at its next message; run `unbind` then too.
- An older release opens `control.db` only after you [restore the backup](DEPLOY.md#back-up-upgrade-and-roll-back) from before the upgrade. If that release is from before this table, it records none of its deletes. Run `unbind` for those Bots.
- Back up and restore `control.db` and `im.db` together, as [`botctl backup`](DEPLOY.md#back-up-upgrade-and-roll-back) does. If only `control.db` goes back to a time before a delete, the Bot returns but its binding does not. Run `bind` again.

## Delivery

| Step | Guarantee |
| --- | --- |
| Receive | Telegram: the `getUpdates` offset moves after the commit. Feishu: the SDK answers 200 after the commit and 500 when it failed. A full queue counts as a failure, see [Full queue](#full-queue). The commit goes to `<root>/im/im.db`, so a Host outage does not lose the message. |
| Hand over | `im-send` carries a stable event ID (`telegram:<bot>:<user>:<message>` or `feishu:<message>`). A repeat after a crash gets the same sequence number. The text leaves `im.db` when the Host has it. |
| Reply | The bridge reads the stored reply with `im-receipt` and sends it to the bound sender, never to an address from an event. Replies follow the order of the messages. Long replies are split, and every part has its own record. The Host is asked again before every further part. |

The bridge commits a record before each send request. What follows depends on the outcome:

| Outcome | Telegram | Feishu |
| --- | --- | --- |
| Not connected, rate limit, refused credential | Certainly not sent. Repeated with a growing delay. | The same. |
| Another refusal by the provider | `rejected` | `rejected` |
| Timeout, broken connection, 5xx, unreadable answer, or the bridge stopped during the request | `unknown`. Not repeated: Telegram has no idempotency key. | Repeated with the same `uuid` for 50 minutes, because Feishu keeps one message per `uuid` for an hour. Then `unknown`. |

An `unknown` or `rejected` reply does not hold later replies, so the chat stays usable. A reply that you send again can therefore arrive after newer ones. `status` lists it under `attention`. Look at the chat, then decide:

```sh
bridge settle 17 arrived   # the part is in the chat; continue with the rest
bridge settle 17 retry     # it is not there; send it again
bridge settle 17 drop      # give up on this reply
```

If the owner is revoked or the Bot is deleted during a long reply, the next check stops it. Parts that were sent stay in the chat, and a request that already passed its check can still arrive. The rest was never requested. After a revocation it is held and not `unknown`, and it continues when the Host accepts the same registration again. After a delete, or when you run `unbind`, it is dropped. An earlier part without a known outcome keeps the rules of the table while the binding lasts.

### Full queue

At most 100 messages of a binding can wait for the Host or for their reply. A further valid message is not stored and not confirmed, so the provider keeps it and offers it again. `status` shows the number as `waiting`, and `serve` prints one line per sender until a message is stored again. Messages that would be refused anyway are still confirmed.

- **Telegram** has one queue for the whole bot. The first message without a place holds back every later update, **also those of other senders and bindings**. The listener shows `updates are held back` and asks again every five seconds. Telegram drops an update after 24 hours, so a longer blockage loses messages of all senders.
- **Feishu** offers each event on its own, so other senders are not held back. Feishu decides when and how often it repeats an event, and a message is lost if the queue is still full at the last attempt. A repeated message can be stored after newer ones, and then the Bot gets it after them.

A queue stays full while the Bot does not answer, for example during a Host outage or after its owner was revoked. Repair the Host first. If one binding blocks the others and cannot be repaired, `unbind` frees the queue, but its waiting messages and replies are dropped. The end of a [deleted Bot](#deleted-bots) frees the queue in the same way.

## Operation

- `serve` ends with an error when a worker thread dies. Run it under a supervisor that restarts it. One `serve` per state directory; a second one is refused.
- `status` reads the ledger. After a `SIGKILL` the listener rows still show the last state, so check the process as well.
- `unbind <binding>` stops delivery and removes waiting texts. A request that is already on its way can still arrive.
- Deleting a Bot on the Host also ends its binding, see [Deleted Bots](#deleted-bots). A script that runs `unbind` after the delete still succeeds.
- `im.db` keeps sender IDs, event IDs and outcomes, and the text of messages that the Host has not accepted. It never stores a reply. Finished event IDs are removed at a start after 30 days.
- Logs name sender IDs. They contain no message text, user name or credential. Library logs are off, because the Telegram token is part of each request URL.

## Limits

- Text messages in private chats only. To bind somebody other than the owner, use an [external route](REFERENCE.md#owner-and-external-conversations) of the Bot and not the owner's. A Bot still has one IM sender, so its owner cannot be bound as well. The Host accepts groups on such a route too, but this bridge reads none. Groups, edits, images, files, voice, cards and Feishu rich text (`post`) are confirmed to the provider and ignored, and the user gets no notice. `serve` prints a line for an unsupported message of a bound sender, but not for groups and edits. A message above about 60 kB is refused too.
- Replies are plain text, without streaming, a typing indicator or Markdown. Telegram link previews are off, so a link in a reply is not fetched by Telegram.
- Only the reply to an IM message goes to IM. Replies to Web messages and alarms stay in the Host.
- At most 100 messages of a binding can wait. Further ones stay with the provider, which has its own limits and can hold back other senders; see [Full queue](#full-queue).
- Telegram keeps an unconfirmed update for 24 hours. Feishu repeats an event only a limited number of times. A bridge that is down, or a queue that is full, for longer misses messages.
- On the `process` backend a unit runs as the same user as the bridge and could read the credential files. Use an isolated backend with real credentials.
- The bridge connects out only and opens no port. HTTPS requests follow the proxy variables of the environment. The Feishu long connection does not use a proxy.
- One process serves one Feishu app, because the SDK keeps its event loop in a module. `bot_host/im/im_feishu.py` overrides three private methods of the SDK, so `lark-oapi` is pinned. Run the tests before you change the version.

## What the Host must provide

The bridge uses four commands on `control.sock`, one JSON line each. Anything that changes them needs a run of `tests/test_im_host.py`.

| Command | Answer |
| --- | --- |
| `["im-binding", bot, route]` | `{"registration_id": str}`, with `"external": true` for an external route |
| `["im-registrations", registration_id, …]`, 1 to 100 IDs | `{"registrations": {registration_id: "live" \| "deleted" \| "unknown"}}` |
| `["im-send", bot, route, registration_id, event_id, text]` | `{"bot": str, "seq": int}`, and the same answer for a repeat |
| `["im-receipt", bot, route, registration_id, seq]` | the receipt with `bot`, `seq`, `event_id` and `reply` (`null` until the turn ended) |

- The same commands work for an [external route](REFERENCE.md#owner-and-external-conversations) of the Bot. Its `registration_id` is that of the Bot, and `im-receipt` answers for messages of the asking route only. If such a message failed, its `reply` is the fixed failure text. Send only `reply` to a chat: `failure` is for the operator.
- A registration ID never changes and is never used again. `im-send` and `im-receipt` check it in the same transaction or lock as their work.
- An error is `{"error": str}`. The bridge does not interpret the text. It ends a binding only when `im-registrations` answers `deleted`, and treats it as stale only when `im-binding` returns a different ID.
- `deleted` is final and must never be answered for a Bot that can still run. `im-registrations` is called every five seconds, needs no owner check and does not ask the classic Gateway.
- `im-receipt` is called every one to five seconds while a turn runs, and again before each further part of a long reply. It must refuse once the owner is revoked or the Bot is deleted. In owner mode each call asks the classic Gateway twice, so a short cache in the Host would lower that load.

## Tests

```sh
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
.venv/bin/python -m pytest -q tests/test_im_core.py tests/test_im_host.py
.venv/bin/python -m pytest -q tests/test_im_telegram.py tests/test_im_feishu.py
```

`tests/test_im_host.py` uses the real Host socket and `control.db`. The Feishu tests run the real SDK client on a loopback WebSocket. One Telegram test kills the bridge with `SIGKILL` during a send and restarts it.

## Live acceptance

Use a disposable Bot, test accounts and synthetic text, once per provider:

1. Write from an account without a binding. Expect one `ignored sender` line and no entry in the Host.
2. Bind the account, wait two seconds and write. Expect exactly one reply in the chat.
3. Stop the Host, write, start the Host. Expect the reply.
4. Stop the bridge, write, start the bridge. Expect the reply.
5. Ask for a reply above 4096 characters. Expect all parts in order.
6. Delete and register the Bot, then write. Expect no reply, no entry in the new Bot, and the old binding under `ended`.
