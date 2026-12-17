# IRCv3 hydra in GoBNC

GoBNC implements the client side of the IRCv3 `hydra` work-in-progress
specification (`extensions/hydra.md` on the `hydra` branch of the
ircv3-specifications repository). Hydra lets one IRC session be attached
through several connections, normally to different servers of one network: a
**primary** that may send, and passive **standbys** that mirror everything the
primary receives. If the primary's connection or server fails, the network
promotes a standby and nobody sees a `QUIT`.

For GoBNC this covers the failure the keeper/brain split does not: the keeper
keeps uplinks alive across brain restarts, hydra keeps the IRC session alive
across the loss of the IRC server the uplink is connected to.

Configure it per network with `network add/mod … --hydra=N` (0–3 standbys).
The network must use SASL. Downlink clients never see hydra itself: they keep
one session, and get a bouncer `NOTICE` prefixed `hydra:` when something
happens (session enabled, standby attached, primary lost, takeover).

## What GoBNC does

- **Capability.** With standbys configured, the primary requests `draft/hydra`,
  or the first implementation's `undernet.org/hydra` when only that is offered
  (`registration.HydraCapNames`). The cap is what makes the session a hydra
  session: a registration that negotiated it, logged in with SASL before
  `CAP END` and sent no `HYDRA ATTACH` becomes one, and the server says so
  after the welcome burst with `HYDRA SESSION`, `PRIMARY`, `TOKEN` and
  `SERVERS` (GoBNC accepts them anywhere after 001). If it cannot
  (`ACCOUNT_REQUIRED`, `NEED_CAPS`, `TOO_MANY_SESSIONS`, `NOT_ELIGIBLE`,
  `NOT_REACHABLE`, or any other code) it says `FAIL HYDRA <code>`, the
  session is an ordinary one, and GoBNC shows the code and runs without
  standbys. GoBNC sends nothing for it and waits for one of the two; it
  also checks that `message-tags` and `echo-message` were acked (hydra
  requires both).
- **Standbys.** Standbys are attached to the servers of the `HYDRA SERVERS`
  advice, in the order given, never to a server the advice does not list (no
  operator override yet). A standby registers with `registration.NewAttach`:
  CAP (it needs hydra, `message-tags`, `echo-message` and `sasl`), SASL, `HYDRA ATTACH
  <session> <token>` before `CAP END`, done on `HYDRA STANDBY`. A refused or
  lost standby backs its server off exponentially (1 s doubling to 30 s, with
  jitter; 30 s straight for refusals that will not change, such as
  `ALREADY_ATTACHED` or `TLS_REQUIRED`). `STALE_TOKEN`/`INVALID_TOKEN` make the
  primary send one `HYDRA REKEY` per token. A standby that has not attached
  within 60 s is dropped.
- **Deduplication.** Of a standby's traffic, only lines carrying a `msgid` not
  seen on another connection are delivered; everything else (its attach burst,
  msgid-less state changes) is dropped, as the spec advises. The last 8192
  msgids are remembered per network; a resumed brain seeds them from the
  newest msgids in history, so a message the previous brain delivered does
  not come through again from another connection after a restart. Lines inside a batch are never
  deduplicated: a `chathistory` reply carries msgids that were delivered live.
- **Takeover.** When the primary's connection is lost (socket closed, keeper
  read timeout, brain keepalive timeout), is detached (`HYDRA DETACHED`, e.g.
  `ISOLATED`; nothing more that connection says, such as its closing `ERROR`,
  reaches clients) or hands off (`HYDRA STANDBY` on the primary) while a
  standby exists, the network is *not* reported disconnected. Outgoing lines are held (up to 100), and the first standby to
  announce `HYDRA PRIMARY <higher generation>` becomes the primary: held lines
  go out through it, keepalive and nick recovery restart on it, and clients get
  a notice. If no standby is promoted within 30 s, or the last standby is
  detached or lost before that, the session is treated as lost: standbys are
  closed and the network reconnects as it always did.
- **No lost messages across a takeover.** A primary cut off from the mesh
  holds what it is sent and discards it when it is isolated (the draft's "at
  most once"). GoBNC remembers every PRIVMSG/NOTICE sent through a hydra
  primary until its `echo-message` copy arrives on any connection of the
  session. Writes stay held after a promotion for one second (echoes of
  messages that did run may still be in flight); then, as the spec orders, it
  resends through the new primary whatever was sent before the promotion and
  is still unconfirmed, in its original order, and only then the commands
  queued meanwhile. Tags and labels of the old connection are not carried
  over. Tracked are PRIVMSG, NOTICE and TAGMSG (confirmed by their echo, the
  spec's MUST) and JOIN, PART, TOPIC and MODE changes, KICK, NICK and INVITE
  (confirmed by their effect from our nick on any connection, the spec's
  SHOULD). A command the old primary answered — an error numeric or
  `341` naming the same target — is confirmed and not resent; queries are
  never tracked. Hydra requires `echo-message` for this: GoBNC
  does not enable or attach without it. Without a server-side idempotency key, a message that executed but
  whose echo reached none of the session's connections would be sent twice.
- **Roster after a takeover.** A primary cut off from the mesh reports the far
  side's users as split away (`QUIT *.net *.split`) just before it is
  isolated, and state changes seen only by a standby during the takeover
  window are not delivered (they carry no msgid). After a promotion Session
  sends `NAMES` for every channel through the new primary
  (`Session.ResyncChannels`) and gives clients the difference as `JOIN` and
  `PART`; the `NAMES` replies themselves are not relayed.
- **Slot reuse.** A freed standby slot is redialed at once; lines still in
  flight from its previous connection (a different keeper epoch) are ignored.
- **Server override.** `--hydra-servers=host:port,…` makes standbys attach to
  those servers, in order, instead of the advice (the spec lets a client
  override it, e.g. to stay within one region); `none` clears it. A lost
  session's reconnect rotation uses them too. An entry may be a
  `wss://host[:port][/path]` URL for a server reached through a WebSocket
  endpoint (port 443 by default; only `wss`, since hydra requires TLS).
- **WebSocket networks.** Advised servers are client TLS ports, so a network
  whose primary uses WebSocket (`wss://` host) dials its standbys, and its
  reconnects through the advice, as plain TLS.
- **Handoff.** `network handoff [<name>] [<attach-id>]` (CLI and `BNC`) sends
  `HYDRA HANDOFF`: the network promotes that standby (or one it chooses) and
  the old primary stays attached as a standby.
- **Reconnecting a lost session.** If no standby takes over, the network
  reconnects as before, but the attempts rotate through the configured server
  and the servers of the last advice (or `--hydra-servers`), so a dead
  configured server does not keep the bouncer offline.
- **Leaving.** `network disconnect`, `die` and a forced `network reconnect`
  close standbys first, so closing the primary cannot make the network promote
  one; `QUIT` goes through the primary, which ends the session.

## With resume

Every hydra connection also negotiates IRCv3 resume and has its own token;
a promoted standby's token becomes the session's. When no standby takes
over, the reconnect resumes the session and becomes its primary
(`HYDRA SESSION`, `PRIMARY` and `TOKEN` right after the resume batch), and
standbys are attached again. Details in [resume.md](resume.md).

## How it fits the keeper

The keeper is not hydra-aware and did not change. Every hydra connection is an
ordinary keeper network, a **slot**, with an ID derived from the logical
network's store ID: slot 0 is the network's own ID, slot *k* ≥ 1 is
`-(id*16 + k)` (`brain.HydraSlotID` / `brain.LogicalNetwork`). The primary may
be any slot; after a takeover it usually is not slot 0.

`brain.Driver` maps slots onto the logical network the rest of the brain knows:

- every write, close, dial and blob push for a network goes to its current
  primary slot (`Driver.wire`);
- the primary slot's lines, results and events are relabelled with the logical
  ID; standby slots are handled inside Driver and their results never leave it;
- a line's `Seq` is namespaced with its slot (`slot<<56 | seq`) so history's
  `(network, target, keeper_seq)` key stays unique across slots, and
  `Driver.AckSeq` acknowledges it on the slot it came from;
- lines that must be acknowledged but not delivered (standby traffic,
  duplicates) are published with no `Raw`; the demux only acks those.

### Blob, persistence and resume

The keeper clears a network's blob when that network's socket dies, so the
logical network's derived state must live on its current primary slot. Driver
mirrors every `PushBlob` per network; on a takeover it publishes
`HydraPromoted` and the demux calls `RepublishBlob` (re-push the mirror to the
new primary slot) and `PersistHydra`. Hydra's own state — session id,
generation, token, primary slot, standby slots — is the `hydra` blob key, kept
current on `HydraStateChanged`.

Every blob push goes to the primary *and* to each standby (a standby that
attaches gets the whole blob re-pushed on `HydraStateChanged`), so the
session's state survives on any live connection. The `HYDRA PRIMARY` line
that promotes a standby reaches the demux in line order and is acknowledged
only after the re-push: a brain that dies in between gets it again from the
keeper.

A restarted brain picks the network's live primary among its own ID and its
slots: the connected slot whose own blob names itself primary with the highest
generation, else the network's ID (`brain.ResumedPrimary`, used by
`Server.noteKeeperRoster`). It resumes from that slot's blob, restores hydra
state and the still-connected standbys (`Driver.RestoreHydra`, before
`LiveReady`), then after `LiveReady` closes connected slots it did not adopt
and refills standbys (`Driver.HydraAfterLiveReady`) — the same
nothing-written-before-LiveReady rule as every other resume step. If no
connected slot holds the primary (it was lost while no brain was attached),
the brain resumes from the connected standby with the newest hydra state:
the session is restored as waiting for a takeover (its timeout starts after
LiveReady), and the standby's redelivered `HYDRA PRIMARY` completes it. A network
that does not resume closes its leftover slots before dialing.

The attach token is a bearer secret: it is kept in the keeper's in-memory blob
like the rest of the session state, masked in the raw-traffic log
(`gobnclog.RedactIRC` redacts `HYDRA ATTACH` and `HYDRA TOKEN`), and never
shown in `status`.

## Not covered

- **Eligibility.** GoBNC does not ask `HYDRA LIST` which standbys are
  `ELIGIBLE`: after losing its primary it waits for a takeover whenever a
  standby is attached. When none can be promoted the network ends the session
  and detaches the standbys, which ends the wait at once; a session that
  negotiated resume is held instead, with its standbys still attached, so
  the 30 s takeover timeout ends the wait and the reconnect resumes it.
- **Operator status** needs nothing from a bouncer: a promotion that drops it
  arrives as an ordinary `MODE -o`.

## Tested against ircu3

Besides the unit and integration tests, the client was run against ircu3's
hydra mesh (`just hydra-demo` in the ircu3 repository: 3 hubs, 3 leaves,
`undernet.org/hydra`) with an observer client on another server, under: a
killed primary leaf; a primary leaf cut off from the mesh (`ISOLATED`); 300 ms
latency with 5 % loss on the primary's server and 800 ms on a standby's; a
killed standby server; flapping links (3 s cuts: commands held, no takeover;
6 s cuts: takeover); primary and one of two standbys killed together; a
two-sided split with a standby on the far side (`DETACHED SPLIT`); and brain
reloads while the primary was a promoted slot. Takeovers took 0.3–7 s; across
every run no message was duplicated and the observer never saw the session
quit, except across the real split, as the spec says. The only messages lost
were the at-most-once ones sent through a primary in its takeover window; the
resend above (added afterwards) covers those.
