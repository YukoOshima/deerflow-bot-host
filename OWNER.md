# Owner mode

[RFC #9332](https://github.com/bytedance/deer-flow/issues/9332), "Hardened in-unit attack surface": the unit holds only an internal principal, while the classic Gateway re-verifies the real owner before each wake and every 30 seconds while awake. Revocation stops streams and pauses the unit.

Owner mode is opt-in through `--owner-gateway`. Without it the host and the desk stay in the local single-user mode of [REFERENCE.md](REFERENCE.md), which has no login. Neither process falls back to local mode when an owner setting is missing or malformed: it refuses to start.

## What is verified

| Question | Credential | When |
| --- | --- | --- |
| May this Bot be awake? | The owner's personal access token (PAT), from a private file | Before each wake, then every 30 seconds until the unit is stopped |
| Who sends this browser request? | The DeerFlow session cookie | Every request, and every 30 seconds of an open stream |
| May this IM adapter reach the Bot? | `registration_id`, and the owner's PAT | Every `im-*` command |
| May this webhook sender or [Worker](WEBHOOK.md#worker-receipts) reach the Bot? | The signature, `registration_id`, and the owner's PAT | Every request |
| May the operator read or change [Items](REFERENCE.md#items)? | The owner's PAT | Every `items` and `item` command, and again before a wake |
| May this browser read or change Items? | The session cookie, and the owner's PAT | On arrival, before a wake, right before the request reaches the unit, and before its answer leaves the host. See the [Item API](REFERENCE.md#item-api-of-the-desk). |

Both credentials go to `GET /api/v1/auth/me` of the classic Gateway, which rejects a revoked or expired token, a changed session version and a disabled account. The account ID comes from that answer only. An administrator gets no access to the Bots of others.

Only a `200` that names an account by UUID, with `needs_setup` and `disabled` false, is a yes. A timeout, redirect, server error or any other answer is a refusal, and there is no cached yes. A Gateway with `DEER_FLOW_AUTH_DISABLED=1` authorizes nobody: a PAT check first requires that an anonymous request gets `401`.

On a refusal while awake the host ends the unit's write key, the stream and the consumer, then kills the unit until its stop is confirmed. Mail and alarms stay queued. The host checks a Bot with waiting mail again every 5 seconds and wakes it once the owner is verified. It does not wake the Bot before every step of the earlier revocation has ended, so a late step cannot reach the new unit. An interrupted turn runs again as a new attempt, so its tools can run twice. This is the same recovery as after a host restart, with the same limit of three attempts.

## Deploy

1. Use a new state directory. The host refuses a directory whose Bots were registered in the other mode, because nobody can prove who owns them. Unset `BOT_DEERFLOW_ROOT`: that catalog is single-user and the host refuses it in owner mode.
2. Run the host and the desk as one dedicated system user on the same machine, with the same `--root`. The desk listens on `127.0.0.1` only.

   ```sh
   .venv/bin/python host.py --root /srv/bots --owner-gateway http://127.0.0.1:8001 serve
   .venv/bin/python desk.py --root /srv/bots --owner-gateway http://127.0.0.1:8001 --workspace-origin https://deerflow.example.com
   ```

   `--owner-gateway` takes an exact origin. It must use HTTPS unless it is `localhost` or `127.0.0.1`, because credentials travel over it. `--workspace-origin` is the exact address in the browser, under the same rule.
3. Set `DEER_FLOW_INTERNAL_BOT_DESK_URL=http://127.0.0.1:8787` for the DeerFlow frontend, **both for `next build` and at run time**. Next.js fixes its rewrites at build time. The frontend then proxies `/bot-desk/*` to the desk on the workspace origin, so the session cookie reaches it. The stock nginx sends that path to the frontend and needs no change. Leave `NEXT_PUBLIC_BOT_DESK_PORT` unset.

   The desk accepts only `Host: 127.0.0.1:<port>`. Next.js sets it. Another proxy must set it, keep `Origin`, `Cookie` and `X-CSRF-Token`, and not buffer responses.
4. Enroll each owner, or let the owners do it [on the Bots page](#let-owners-enroll-themselves). To enroll one yourself: while signed in, the owner creates a PAT on the classic Gateway. `subagents:read` is a narrow scope, and `/me` needs none in particular:

   ```http
   POST /api/v1/auth/pats
   {"name": "Bot Host", "scopes": ["subagents:read"], "expires_in_days": 90}
   ```

   The operator stores it in a file of the service user and enrolls it. The host reads the account from the Gateway:

   ```sh
   chmod 600 /srv/bot-tokens/alice
   .venv/bin/python host.py --root /srv/bots enroll-owner /srv/bot-tokens/alice
   ```

   `control.db` stores the path, never the token. Replace the file to rotate the token; no restart is needed. The new token must belong to the same account.

   The host checks the file on every read, not only at enrollment. It must be a regular file, or a link to one, without any permission for group or others. Anything else is a refusal and pauses the Bots of that owner. Write the new token to a private file in the same directory, then rename it over the old one. `cat` waits for the token; end the input with Ctrl-D:

   ```sh
   (umask 077 && cat > /srv/bot-tokens/alice.new)
   mv /srv/bot-tokens/alice.new /srv/bot-tokens/alice
   ```

The owner can now create Bots at `/workspace/bots`, or on the Bots page of the extension after a reload. An operator can also run `register-for ACCOUNT BOT ROUTE`. In `status`, `held` states why a Bot is not verified. "the Gateway does not require authentication" means that the anonymous request got a `200` with a JSON body. "the Gateway check failed: …" means that the Gateway gave no usable verdict. It ends with the HTTP status, the error type such as `ConnectError`, or `deadline`, and never contains a credential.

The desk reads its Bot list with one query that selects the account in SQL, so the host never loads a Bot of another owner for it. That list has no `registration_id`, and no `fenced`, `snapshot` or cloud boot details. Only the operator's `status` shows those. A Bot that is being deleted stays in both lists without its profile.

### Let owners enroll themselves

`host.py --self-enroll … serve`, or `self_enroll = true` under `[edge]` for `botctl`, adds a button to the [Bots page](https://github.com/deer-flow/deerflow-extension-bots). It is off by default, because it opens the Host to every account of the Gateway, and all of them use the host model and its key. DeerFlow lets anybody register unless the operator turned that off.

- **What the button does.** The desk creates a PAT with the session of the user: name `Bots page (Bot Host)`, scope `subagents:read`, 90 days. The host asks the Gateway whose token it is, and enrolls the account only if it is the one of the session. The token is in no answer to the browser.
- **Where the token is.** In `<root>/owners/`, one private file per account. `control.db` stores its name only. `botctl backup` leaves the files out, so after a restore the owners press the button again.
- **Renewal.** The page shows the button again when the Gateway refuses the token with 401 or 403, or when its file is gone. A Gateway that does not answer, or gives an unusable answer, is no reason for a new token.
- **Failures.** If the host does not take the token, the desk tries to revoke it. When the Gateway stores a token and its answer is lost, nobody knows the ID of that token, so it stays valid until it ends. The desk writes a line to its log when a revocation was not confirmed. `GET /api/v1/auth/pats` lists the tokens of an account, and `DELETE /api/v1/auth/pats/{id}` revokes one.
- **Turning it off** stops new enrollments only. Accounts that enrolled stay until their token ends or is revoked.

The desk has two routes for this, with the same checks as the others and the body `{}`: `POST /<account>/access` and `POST /<account>/connect`. Both answer `{"state": "ready" | "needed" | "closed"}`; `closed` means that only the operator can enroll. 503 means that nobody could tell, and 504 that the end of a `connect` is unknown.

To end an authorization, disable the account, or revoke the PAT with `DELETE /api/v1/auth/pats/{id}`. Removing the token file has the same effect. With self-enrollment on, only disabling the account keeps the owner out.

## Interface for a trusted local IM adapter

The adapter runs as the service user and talks to `<root>/control.sock` (mode 0600). A request is one JSON array on one line, and the answer is one JSON line. Python code can call `host.request_host(path, command)`. The same commands work as `host.py --root ROOT im-send …`, but arguments are visible in the process list, so send message text over the socket.

| Command | Answer |
| --- | --- |
| `["im-binding", bot, route]` | `{"registration_id": "…"}`, with `"external": true` for an [external route](REFERENCE.md#owner-and-external-conversations) |
| `["im-registrations", registration_id, …]` | `{"registrations": {"…": "live"}}` with one state per ID (1–100 IDs) |
| `["im-send", bot, route, registration_id, event_id, text]` | `{"bot": "…", "seq": 1}`, the same as `send` |
| `["im-receipt", bot, route, registration_id, seq]` | The same as `receipt`; `reply` is `null` until the turn is done. `failure` says why an external message got the failure text; never send it to a chat. |

- `registration_id` is 256 random bits, created with the Bot and never changed. Rows from before this version get one at the next host start. Bot IDs and routes can be used again after a deletion, but a new registration has another ID. Store the binding once, when the user connects, and never refresh it automatically.
- Bot, route and ID are compared in the transaction that stores the message, and under the lock that reads the receipt. A mismatch or a deletion in progress answers `{"error": "unknown binding"}`. Check the pinned ID with `im-registrations` instead of assuming deletion.
- Only `deleted` for that ID authorizes automatic retirement. Neither `live` nor `unknown` permits rebinding. See [Deleted Bots](IM.md#deleted-bots) for retries and manual cleanup after an upgrade.
- In owner mode `im-binding`, `im-send` and `im-receipt` verify the owner on the Gateway first. A refusal answers `{"error": "owner not verified: …", "denied": true}` and stores nothing. The cause can be a short Gateway outage, so keep the event and retry. The local registration lookup needs no Gateway authorization and does not grant message access.
- `im-send` returns after the message is durable. Acknowledge the provider only then. Repeat it with the same `event_id` after a lost answer: the same text returns the same `seq`, and another text is an error.
- **The adapter must authenticate the sender.** The host knows the owner of a Bot, not who typed an IM message. Bind one provider account and sender to one registration, and refuse all others. Never send a message of a group or of another person to the owner's route; the operator adds an [external route](REFERENCE.md#owner-and-external-conversations) for each such conversation.

The older operator command `send ROUTE EVENT_ID TEXT` still queues a message for an unverified owner. The Bot stays asleep until the owner is verified. Adapters should use `im-send`.

## Limits

- A verdict can be up to 30 seconds old. A Gateway that hangs adds up to 10 seconds, and ending a local unit about 3 more. A Kubernetes Pod also gets its termination grace period, and its boot wait can delay the stop.
- One failed check pauses the unit, so a Gateway restart interrupts running turns. Three interruptions of one turn block its queue until the owner retries it.
- A PAT survives a logout and a password change. The classic Gateway also accepts a copied session cookie after a logout until it expires. Disable the account or revoke the PAT to stop the Bots. For the same reason an Item request that waits during a plain logout still counts as signed in: the desk sees only what the Gateway refuses. A page must drop its pending Item requests and answers when its user signs out.
- An external write that was already sent cannot be recalled.
- The frontend process must reach the desk at `127.0.0.1`. The stock Compose frontend cannot: it runs in its own network namespace, and its image was built without the `/bot-desk/` rewrite. Run the frontend on the host, or build an image and share the network namespace.
- When a stop fails twice, the Bot is `blocked` and may still run. Stop it by hand, then use `confirm-stop`. The host shows the `stop_token` for it once the revocation has ended. It remembers the interrupted Run until a stop is confirmed and records it before the queue continues. That memory ends with the host process.
- If the host process is killed, a running unit can outlive it, and nobody verifies its owner until the operator stops it. Supervise the host together with its units.
- Anyone who can read the state directory or the token files, or use `control.sock`, is trusted. The host cannot tell the desk from another process of the same user.
- All owners share the host model and its key. There is no quota per owner, and no conversion of local Bots to owner mode.

## Test

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q tests/test_owner.py tests/test_desk.py tests/test_control.py
```

`tests/test_owner.py` also starts the pinned classic Gateway with synthetic accounts, to check revocation, suspension and auth-disabled mode against the real routes.
