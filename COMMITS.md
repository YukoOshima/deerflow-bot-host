# Old and new commit IDs

On 2026-12-30 the commit messages of this repository were rewritten. The content, the authors and the dates of the commits stayed the same, but nearly all IDs changed. Documents, code comments and the files with test evidence still name the old IDs. If a command here uses an old ID, replace it with the new one.

| Old | New | Subject |
| --- | --- | --- |
| `c74bb671d6dd` | `bea856dcb04e` | Wait for the thread slot before retrying a cancelled Run in the admission probe |
| `4882d9263c25` | `3156aa5f5e46` | Drill graceful Gateway shutdown and reproduce successful Run extraction loss |
| `1212daa25fa6` | `7620bcfd0be9` | State that the shutdown extraction loss sits in a window DeerFlow documents as best-effort |
| `c4e9cab2a70e` | `73599dd664a2` | Drill Gateway shutdown with Run drain before the memory flush |
| `9138eca3884d` | `b6a0f5a05e8c` | Run native tools in AIO sandbox cells and drain before every stop |
| `e430ee4f6e2c` | `f661398c9454` | Delete a Bot completely while it runs, is stopped or lost its host |
| `14352f31bb39` | `ee9be5fa28de` | Keep the model provider key on the host |
| `1d9269480af3` | `a7ebbbbfffe5` | Harden the host against hostile and broken units |
| `a345a9f9c77d` | `69e39225bfeb` | Send external writes from the host and fence a resource on an unknown outcome |
| `a8f31a786ad2` | `3624924ff5b9` | Ask DeerFlow for FULL on the unit database and read it back after every boot |
| `9b2ff162ec80` | `978f9eb616ca` | Refuse external writes of an earlier boot and end keys before a stop |
| `b95e283d442e` | `7993931b49b5` | Merge pull request #1 from YukoOshima/feat/aio-sandbox-cells |
| `7320a77cedd2` | `624be0210feb` | Merge pull request #2 from YukoOshima/feat/verifiable-delete |
| `79d54af89e02` | `556eedda019c` | Merge pull request #3 from YukoOshima/feat/model-key-proxy |
| `c8cc75524cf6` | `f417e4ee6883` | Merge pull request #4 from YukoOshima/fix/host-hardening |
| `74498f23c31d` | `88163e2d6194` | Merge pull request #6 from YukoOshima/feat/outbound-sentinel |
| `e31653ba01ba` | `ab56c0ce320e` | Merge pull request #7 from YukoOshima/feat/sqlite-full-durability |
| `d0bb604e1302` | `c766d46c5095` | Merge pull request #8 from YukoOshima/feat/boot-fence |
| `9d9ddc1a2171` | `cc0ad6b4d8f7` | Replay a consumer that is killed around its job and drill four more cuts |
| `7934e5ac5eb6` | `5e85d76bf5db` | Queue Web submissions alongside IM and verify ordered replay after tab close |
| `74a3d554a9be` | `74906ae4b079` | Verify overdue alarms wake a stopped Bot once and recover atomically |
| `f615b55507f5` | `880d2dd7b40d` | Verify Classic history survives Bot deletion with a matching thread ID |
| `0af2b9175d09` | `5b6fac45f0f1` | Run Bot Gateways on exclusive Kubernetes volumes and verify S3 cleanup on deletion |
| `6a2c20af3220` | `b8e6e8a27e50` | Create and switch isolated Bots from a local desk alongside Classic Threads |
| `4736f54f675f` | `321d5bc03d0a` | Persist Bot profiles and allow a configured local DeerFlow workspace to create and chat with Bots |
| `481e49590856` | `eac1d90e4828` | feat: persist editable Bot profiles and enforce per-Bot model and tool policies |
| `610676591834` | `21d2346fc6a0` | feat(host): broker DeerFlow models, skills and MCP tools and recover blocked Bot turns |
| `5d3e9f622ca9` | `a6a8744992d1` | feat(host): stream scoped Bot Run replies and track persona revisions per attempt |
| `0a4b65340b99` | `fb23c5737e58` | fix(host): recover long and structured turns, late stream joins and idle stops |
| `0fe0733ac149` | `6682d53249cd` | fix(host): preserve mixed text, bound turn shutdown and recover unconfirmed idle stops |
| `075edb2dbc01` | `8b28b162a55d` | Recover confirmed shutdown interruptions and flag stale MCP catalogs |
| `def999ab8373` | `3efcac20e375` | Reconcile pre-import shutdown and reconnect known Runs on the same Pod |
| `ae338804803d` | `306f426538fb` | Observe active Runs at reconnect shutdown and preserve the polling deadline |
| `31f7f9d33201` | `68397a627a38` | Recover a tunnel lost during shutdown and reconcile expired Run status |
| `7364acadd9ac` | `aae8bc8d99a9` | Reconcile deadline transport failures and separate reconnect from crash replay |
| `1112658dcce7` | `bd4e153c26b5` | Exercise Classic and dual Bot isolation in Chromium with cache crossing controls |
| `c5a41e77494d` | `fdab0822a65b` | feat(host): verify Bot owners, bridge IM, fence cloud writers and package releases |
| `e672dbc4663f` | `f6ee10a5225b` | Clarify owner token rotation and identify failed stop retries |
| `9c1ae4a2bdf8` | `62ffdc724055` | test(owner): exercise account isolation and reproduce suspended-session login failure in Chromium |
| `b4c7a25b06b2` | `bbf22c0ad339` | fix(owner): distinguish unavailable Gateway from disabled authentication |
| `caf0fa9ff03d` | `d49415b697e8` | test(owner): record all 34 signed-in Chromium checks passing without cookie reset |
| `428d9cae58be` | `f1c39ef0ef71` | feat(storage): publish verified epoch snapshots manifest last and restore without overwriting |
| `b37e1b33c95b` | `2510090d0ec9` | feat(cloud): report fenced boots and retry refused provisioning per Bot |
| `d22a91b766f1` | `77ef3eb7955c` | feat(snapshot): archive stopped Bot units and verify restores in staging |
| `357f34b94388` | `5ac12cb78749` | feat(snapshot): publish verified process unit backups after idle stops |
| `bc720e15b5fe` | `e7ba5da59286` | fix(snapshot): reconcile late uploads to retired Bot prefixes across restarts |
| `ffb3337883d7` | `e20fba41fb62` | feat(snapshot): bound idle publishers and cancel queued backups on wake |
| `cd67c10b7c59` | `24de782e0e21` | feat(snapshot): recover a missing local unit from its verified idle epoch |
| `f160e42621c1` | `734e9118cf0d` | fix(snapshot): preserve recovery on missing volume wakes and claim restore paths |
| `a5e3e266cfa9` | `51d31a22686e` | fix(runtime): validate local volume identity and epoch before provisioning |
| `cafe6e77a2b2` | `1bc50c0880c3` | feat(cloud): snapshot stopped Kubernetes Bot volumes through a fenced maintenance Pod |
| `5a8ac0959d11` | `768ba42b2dcb` | fix(cloud): preserve open boots during maintenance and reject short snapshot transfers |
| `ebeb0bc5cdd8` | `eda8406e9c81` | feat(cloud): verify lost-volume snapshots and attachment evidence before recovery |
| `202c258055e9` | `da52c32e2a6a` | feat(cloud): restore verified snapshots onto fresh volumes in the maintenance Pod |
| `3434a6ac03c1` | `7eb13d2bc752` | feat(cloud): restore lost Bot volumes with fenced provisioning and atomic registration |
| `939bce7e17fe` | `00d73ac5f27c` | test(cloud): verify owner revocation and process death during volume recovery |
| `09bacd2db084` | `fa08b13586eb` | feat(cloud): opt in to idle snapshots after verified Gateway drain and stop |
| `9359a2a72d11` | `e87e2add5745` | test(cloud): exercise native Gateway drain, volume loss and restored delivery offline |
| `bdaeec5c915e` | `e27a7a1621d5` | feat(host): schedule persistent UTC Cron messages with bounded catch-up |
| `ab2d6d08422b` | `172824450fbc` | Merge pull request #9 from YukoOshima/feat/gate-cuts |
| `23604a8b7f09` | `b1094c4eaa32` | fix(bots): fence stale workers, write receipts, settings drafts and replacement volumes |
| `21f145acced6` | `f646a9da9c9b` | fix(host): isolate slow catalog queries, batch status reads and retire deleted IM bindings |
| `15c9e05a217e` | `d5833cd46df2` | fix(host): prepare a replacement before consuming a blocked Bot retry |
| `df3c9da25720` | `f6fa932fd031` | feat(edge): queue signed loopback webhooks with durable per-rule receipts |
| `7cbdf4bf1caa` | `2971a6d71d91` | test(snapshot): trigger the publication deadline only after upload starts |
| `3a01cc3a9e67` | `02a734b65f9c` | feat(edge): deliver one-shot waits on webhook match or deadline |
| `54d76dc798a6` | `73c7c855a130` | feat(unit): persist revisioned Bot Items and bound pending owner prompts |
| `0c982e4a23eb` | `df8f92439ba4` | feat(host): wake Bot units for serialized operator Item commands |
| `87fc5e477bd6` | `4b25b1a067b0` | feat(desk): expose Item commands with session and selection rechecks |
| `b8b34572fa34` | `ad3ac217e459` | test(browser): verify Item wakeup, stale revisions and account isolation across native sessions |
| `44fb8eedc56e` | `a40cd87eea71` | feat(edge): queue durable Worker completion receipts per Item |
| `c63ffcc75151` | `75bf45760bd3` | test(browser): pair page calls with requests by time and record Gate 1 passing |
| `6b7acb282687` | `6578696dd3f9` | feat(bots): isolate external conversations from the owner's thread and memory |
| `90500f334284` | `5cf87c110785` | fix(bots): settle failed external messages and close the gaps of a ledger downgrade |
| `9be29f943ced` | `b953600114b2` | docs(bots): state the limits of the audience guard and the ledger fence |
| `ff362e2dd724` | `5d3bee624652` | fix(bots): hold the queue on a malformed answer and keep unsent text out of external threads |
| `a6523a214aa5` | `9a1df4c8ef10` | fix(bots): decide in one place what a chat sees of an answer |
| `21314eb07b89` | `2488383c39e4` | fix(bots): refuse numeric visibility flags and state what a retry leaves in a thread |
| `122ba027120e` | `cb651422ec08` | docs(bots): name the case of an unparseable tool call exactly |
| `dc64c8d1f80b` | `67434fa45c57` | feat(extension): add a trial Bots page as a DeerFlow extension |
| `899feb189d44` | `f126d47d3863` | test(extension): measure the stream through Next.js and nginx |
| `d352d3550080` | `d8626837a518` | test(extension): drill the Bots page with real accounts in a browser |
| `de45dd1a2605` | `f58ffe55bd53` | test(extension): audit every recorded frame and correct the README |
| `a3c715fbfc69` | `6eb9a51da096` | fix(extension): drop answers that belong to an earlier state of the page |
| `671e4b7d4b37` | `e4f588ecfae7` | fix(extension): forget the drawn list and every join timer |
| `8805750f6cab` | `f85e54859d10` | fix(extension): answer odd headers, slow bodies and early leavers |
| `b07781153c4d` | `939ce6897f16` | fix(extension): keep an unsent message safe to repeat, and the keys in its field |
| `ab2320d4dffa` | `70eee86d7161` | docs(extension): record the drills of the final version |
| `6e55fd62dc8b` | `fa346a5098d2` | Merge pull request #11 from YukoOshima/fix/host-recovery-and-catalog |
| `34d4cd2cf92d` | `f5c81355399d` | Merge pull request #12 from YukoOshima/feat/webhooks-and-waits |
| `643922c12534` | `9c6cdd999ddb` | Merge pull request #13 from YukoOshima/feat/bot-items |
| `c9fa423759f4` | `4855703e8d91` | Merge pull request #14 from YukoOshima/test/gate-1-browser-drill |
| `7c51231f11f9` | `faf3137f9210` | Merge pull request #15 from YukoOshima/feat/external-conversations |
| `cb4b584c6ada` | `a00ca2d40a84` | Merge main into feat/workspace-extension |
| `75d7bf95fb6c` | `73607d4bba0d` | docs: link the extension trial with its full address |
| `fb1c03a4a571` | `2d77198f8ce9` | test(extension): judge the calls of the Bots page with the Gate 1 rules |
| `3d06a76a2ab4` | `96ab3740f030` | test(extension): drive Gate 1 with the plugin off and on in a real browser |
| `c5fe0e17e018` | `f490a5e30dc0` | fix(extension): let the Gate 1 drill wait for the end of Back and Forward |
| `d9956ca3eb11` | `7d14206213ef` | fix(extension): press Back and Forward one at a time in the Gate 1 drill |
| `e4842756c5a8` | `22133ca91cae` | test(extension): count late replies, open streams and first replies in Gate 1 |
| `33ba04f5f032` | `08cf253fdfca` | test(extension): record three Gate 1 runs and the diagnosis of late replies |
| `d2628f5c4bab` | `ce9d4820dc00` | docs(extension): describe the Gate 1 drill, its results and limits |
| `4b268dde50a2` | `1a32c6531ed7` | docs(extension): correct the time of a Gate 1 run |
| `4e174d6e9ecd` | `5381e5371c40` | feat(bots): accept avatars made of a shape and a color |
| `3477392fa311` | `3e05220a0b06` | feat(extension): forward every operation of the Bots page and make creating safe to repeat |
| `533839e927c8` | `7cecc66e0547` | fix(extension): say that nothing changed when an Item request never arrived |
| `c53c654be498` | `474ad57a63d9` | test(extension): exempt only two known reads in Gate 1 and watch headers, cookies, mutations and all text |
| `8f3702d948b7` | `46430618aba5` | test(extension): require the whole Gate 1 scenario in both variants and judge requests, times and errors |
| `08e030f0be08` | `93a2dad93159` | docs(extension): record one Gate 1 run with the stricter rules and name what it does not decide |
| `3b50470021cb` | `cf1736c48fc4` | docs(extension): say which reads of DeerFlow's frame Gate 1 leaves open |
| `56c74208c69e` | `d4ac8bc08cc6` | docs: point to the commits by their new IDs |
| `aab7de5c71f6` | `3b5a501fdb2a` | Merge remote-tracking branch 'origin/main' into feat/workspace-extension |
| `fc964f346fa6` | `073177ec45ba` | docs(extension): point the Gate 1 evidence to the new commit IDs |
| `60b619c74ee2` | `42f6b4afe007` | Merge branch 'feat/workspace-extension' into feat/extension-full-ui |
| `615fb688f9fb` | `2de1c5623412` | feat(extension): create, configure and delete Bots and use their Items on the page |
| `43e7fdb1ad2c` | `70e70ff7abbf` | test(extension): allow two reads of DeerFlow's frame in Gate 1 and notice a text that comes back |
| `8d04e3638ca8` | `f8db861f3d0b` | fix(extension): space the pages like the approved look and keep an open choice of an Item in sight |
| `03c152587aaf` | `064b4268eee7` | test(extension): create, change, use and delete Bots through the page in the browser drill |
| `b644738387dc` | `7d6c9318ff63` | test(extension): put the new faults of Gate 1 where the audit alone has to find them |
| `818c5a9f722b` | `1626167fa9d2` | fix(host): never call a creation refused when its Bot can be stored |
| `b71482eed4b3` | `9291427043ca` | Merge branch 'fix/extension-create-outcome' into feat/extension-full-ui |
| `1f7f5599899f` | `193280ff9049` | fix(extension): say when the Host did nothing, and offer that request again |
| `d81045f46bae` | `aede49b44e0b` | feat(host): let an account have at most 20 Bots |
| `580cd4b69ee3` | `b2fae11b6002` | Merge the limit of 20 Bots for each account into feat/extension-full-ui |
| `f9e047974bc1` | `bd54947022d4` | docs(extension): describe the full page and record the final runs |
| `06776170a4d2` | `2e0f268182c5` | fix(extension): keep what has no sure result when a page is left |
| `4d4893e99edd` | `ca0bf94a6cb9` | docs(extension): record the browser runs of the final page |
| `aa761af45035` | `ee877884ec7b` | docs(extension): record a manual run with a real model |
| `831ce1ef1153` | `69a444cf7965` | feat(extension): format replies and open the files of a Bot |
| `608517f441f8` | `d1d9bfcfe6d9` | docs(extension): record the browser runs with formatted replies and files |
| `437cc50ac489` | `b0c3ad764ade` | feat(extension): add the license and require a host that can run the page |
| `1b3fbc45d105` | `f04893644786` | docs(extension): record the browser runs of the licensed package |
| `0a2bff8d8604` | `63a9cb4ed449` | docs(extension): bring the measured numbers up to date |
| `0aecc6e05aeb` | `30b83b513e5f` | refactor(extension): make the package directory stand on its own |
| `2576331113f9` | `ba9d0c3177bd` | docs(extension): record the browser runs after the move |
| `dab83e2a9f90` | `1297a9b1ac8b` | docs(extension): correct the date and the reason of the older runs |
| `81ed8faeca5c` | `8a21911a8d7d` | feat(extension): give the Bots a new face that moves |
| `fcf4507d76d5` | `9ec5482e3372` | test(extension): record the drills with the new face |
| `f2f218af3599` | `93ccc2a84297` | feat: let owners enroll themselves on the Bots page (#17) |
| `69aad0d9c8e6` | `6e28da763727` | feat: set up a Bot Host with one command |
| `a29cc3a9d035` | `d562c9e16f25` | feat: let owners enroll themselves on the Bots page |
| `0e93f66f6f67` | `46262c42647e` | feat: set up a Bot Host with one command (#18) |
