# Owner-mode browser drill

[RFC #9332](https://github.com/bytedance/deer-flow/issues/9332), "Hardened in-unit attack surface": the classic Gateway re-verifies the real owner, and revocation stops streams and pauses the unit. [OWNER.md](OWNER.md) states how this is built. This drill shows it to signed-in users in a real browser. [BROWSER.md](BROWSER.md) covers local single-user mode only.

Real parts: the native DeerFlow frontend (`next build` and `next start`), a Classic Gateway with authentication, `host.py` and `desk.py` in owner mode, one native Gateway per Bot, SQLite, and Chromium. No request is intercepted or answered by the test. The only fixture is the model provider, in the Classic Gateway and in the Bot units. It is offline and can hold a reply open after its first word.

## Run

```sh
.venv/bin/python -I owner_browser.py all --source /path/to/deer-flow       # snapshot, build and run
.venv/bin/python -I owner_browser.py run --source /path/to/deer-flow       # again with the same build
node --test owner_browser_audit.test.mjs                                   # the detector rules alone
```

It needs `setup.sh` to have run, the frontend packages installed in the source checkout, and Playwright's Chromium. A build takes about 1.5 minutes. A run takes a few minutes, because it waits for the product's real 30-second owner checks. The exit code is 0 only if every verdict passes.

**What is tested.** `prepare` copies the *working trees* of both repositories, including uncommitted edits and new files that Git does not ignore. It copies again if a file changes during the copy. Ignored files (`config.yaml`, `.env`, state directories) never enter, and an untracked file with a private-looking name stops the build. The evidence records the commit, a SHA-256 over all copied files, the hash of each uncommitted file, the pinned unit runtime, and the drill's own files. `changed_since_build` lists files that changed after the build. **If it is not empty, run `all` again**: the evidence describes the older code.

**Isolation.** The build is in `.state-owner-browser/` and each run in a new `.state-ob-*/`, both private (0700), ignored by Git, and inside this checkout. All servers listen on `127.0.0.1`. Chromium resolves no other host. Every process gets a clean environment. The drill's Python processes use `python -I`; the Bot units are started by the product's own runtime, which does not.

**Credentials.** Accounts, session keys and tokens are random for each run. They travel over pipes, and are not printed. The Bot Host requires a token file, so the tokens are in private files during the run. The run directory is deleted at the end, also after a failure. `--keep` keeps it for diagnosis. Before the evidence is written, all logs and state files are searched for each credential, and identifiers are replaced by labels.

## Scenario

Three synthetic accounts: users A and B, and an administrator in a separate browser profile. A and B share one profile, like two people at one computer. All sign-ups, sign-ins and sign-outs use the native pages.

1. **A → B → A in one tab, without a reload.** Each user creates a Classic chat and a private Bot. A signs out while its Bot is answering. B then sends every desk operation to A's address, and to A's Bot from B's own address, with B's real session. B also reads A's Classic chat by ID. Later A tries the reverse on Classic. The administrator repeats the desk calls.
2. **Stale tab.** A's conversation and an unsent draft stay open while another tab signs in as B, and then as A again.
3. **Suspension with an open stream.** The administrator disables A while a reply is streaming. A second tab opens the login page with A's suspended session, and B signs in there.
4. **Gateway outage.** The Classic Gateway stops. A's tab from step 3 stays open, and a third tab is opened during the outage. The Gateway starts again while A is still suspended, and B continues. Then A is restored and its interrupted turn runs again.
5. **Token revocation.** A deletes the token of the Bot Host while a reply is streaming, and later enrolls a new one.
6. **Negative control.** Data of B is planted in A's page, query cache and browser storage. The audit must report each.

## What is checked

- **Every request of the browser profile**, by the account in its own session cookie: the desk accepts a request only at the address of that account; no accepted response that can be read holds an ID, name, message or Run of another account; no Bot data goes to Classic and no Classic data to the desk; no third origin.
- **Every change of the visible text**, including text fields. The tab that signs out must be clean within 250 ms of the answer. Another tab must be clean within 1 second of its first refused desk request, and at most 10 seconds after the change.
- **What a page holds** at each step: text, the live QueryClient, and browser storage. For the switches in one tab this covers Classic chats as well as Bots, and so do the text rules above.
- **What was stored**, after all processes stopped: the owner of each Bot, exactly the messages its owner sent, one reply per message, one extra attempt per interruption, the user of each Classic Run, and no Bot path in the Classic log.

Each check of absence follows a check that the same data was visible before, or returns afterwards.

## Limits

- Chromium only, on one machine, with the process backend. Nginx, HTTPS, Docker and Kubernetes are not in this drill.
- Tokens are created, and accounts suspended, by HTTP calls with the real session. The drill does not use a page for them.
- The unit's model is the fixture from `BROWSER.md`. It replaces only the model class in the unit's configuration.
- The Bot units run the revision in `.runtime/revision`, not the Classic Gateway's commit.
- A page is observed once per animation frame. Text shown for less than a frame is not seen.
- A response that the browser cancels cannot be read. `unread_responses` counts them by kind: mostly page data that Next.js loads in advance, and reply streams that end early. What they put on the page is still covered by the text and residue checks.
- The address bar keeps the random ID of a Bot after its data is hidden. The drill does not count this as Bot data.
- A page repeats its own address, so the response rule ignores an identifier that the request's own URL contains. All other foreign text in that response still counts.
- The open tab checks its session every 15 seconds, and leaves the page when the account is suspended. The drill suspends A right after such a check, to observe the page itself first.
- Classic text that stays in a stale tab after a switch in another tab is listed in `classic_text_after_switch`, but does not fail the drill. Owner mode does not control Classic pages.
- The login page remembers the last email address on purpose, so email addresses are not counted as leaked text.
- Blocking other hosts applies to Chromium. The server processes have no external service configured, but their traffic is not captured.

## Finding in this repository

- **The reason for a pause is misleading during an outage.** While the Gateway is down, `held` in `status` can say "the Gateway does not require authentication". `owner.Gateway.token` gives this reason for every answer to its anonymous check except `401`, and also for no answer. The refusal itself is correct.

## Findings outside this repository

- **The login page crashes for a suspended account.** Open `/login` with the session cookie of a disabled account: the server fails with "Element type is invalid … undefined", and the browser shows "This page couldn't load". The probable cause, from reading the code: `frontend/src/app/(auth)/layout.tsx` is a server component and renders `<AuthDisabledContext.Provider>`, but the context comes from a `"use client"` module, so `.Provider` is `undefined` there. A page that is open during the suspension crashes too, when its next session check sends it to `/login`. No Bot data is shown, but nobody can sign in with this browser profile until its cookies are deleted. This code is older than owner mode. `main` has the same source, but was not run. **The drill fails on this** until it is fixed. It then deletes the cookies, notes it in `workaround`, and continues.
- **Settings open for the next user.** Sign out from the Settings dialog, then sign in again in the same tab: the dialog is open again and covers the page. No data of the earlier user is in it. The drill closes it and counts it in `settings_dialog_reopened`.
