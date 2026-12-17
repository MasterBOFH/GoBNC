# WebSocket uplinks and session resume

GoBNC can reach an IRC network over IRCv3 WebSocket and keep its session on
the network across a dropped connection with IRCv3 resume. The two go
together: a network behind a reverse proxy or CDN (Cloudflare, for example)
is reached over WebSocket, and those edges cut long-lived connections far
more often than a direct TCP connection would be cut. With resume such a cut
is a brief interruption: the session on the network never leaves, other
users see nothing, and attached clients stay attached.

Specifications:

- WebSocket: `extensions/websocket.md` (ratified).
- Resume: `extensions/resume.md`, `draft/resume-0.6` (also offered as
  Undernet's `undernet.org/resume`; the draft name is preferred).
- Hydra's interaction with resume: `extensions/hydra.md`, "Interaction
  with `resume`" (see also [hydra.md](hydra.md)).

## WebSocket

Configure a network with a `wss://` (or `ws://`) host:

    gobnc network add net wss://irc.example.net/webirc --nick=me --sasl-user=me --sasl-pass

`wss://` means WebSocket over TLS (port 443 unless given), `ws://` WebSocket
without TLS (port 80); the URL path is the upgrade path (`--ws-path=`
overrides it, `--websocket=false` turns WebSocket off again).

- **Subprotocols.** `binary.ircv3.net` is preferred, `text.ircv3.net`
  accepted: binary carries any byte, so a Latin-1 network is not mangled.
  Over text, invalid UTF-8 is replaced with U+FFFD, as the spec allows (a
  text message must be UTF-8).
- **Framing.** One WebSocket message is one IRC line without CRLF; the
  adapter (`internal/wsconn`) turns it into an ordinary line stream, so the
  keeper's ring, seq and PING handling are unchanged.
- **Keeper.** The keeper performs the handshake when it dials. A keeper
  older than generation 3 cannot, and a WebSocket network is refused on one
  with a message to restart the keeper.
- **Keepalive.** The uplink is pinged after 60 s of silence: Cloudflare cuts
  a WebSocket idle for 100 s.
- **Clients.** The bouncer's own listener also accepts IRCv3 WebSocket
  clients, on the same TLS port: a connection that opens with an HTTP
  `GET` is upgraded.

## Resume

There is nothing to configure: GoBNC requests the resume capability
whenever a server offers it.

- **Tokens.** Every connection that negotiates resume is issued a token.
  The token of the connection that currently is the session is the
  session's; GoBNC stores it in SQLite (`networks.resume_token`) as soon as
  that connection registers, so it survives a brain restart and a keeper
  restart. It is never logged and never shown to clients.
- **Resuming.** Every redial after a lost connection presents the token
  with `RESUME`, after SASL when SASL is configured (the spec allows SASL
  first, and a server that matches the token against the account requires
  it; `SASL_FIRST` is handled either way). A nick collision during the
  attempt is expected (the held session still has the nick) and is not
  acted on unless the resume fails. On `RESUME SUCCESS` registration is
  complete and the server replays the session; nothing is auto-joined.
  `INVALID_TOKEN` tries a second candidate token when there is one (the
  token of a connection that died before its registration was confirmed);
  any failure falls back to a normal registration.
- **Clients.** When a session that can be resumed loses its connection,
  attached clients get a notice and stay attached; what they send meanwhile
  is queued. The server's replay (welcome burst, own user modes, per
  channel own `JOIN`, topic and `NAMES`, in a `draft/resume-0.6` batch)
  rebuilds GoBNC's state but is not relayed to them: once it ends they get
  only what changed during the gap — a nick change, user modes, channels
  left or joined, topics, members who left or joined, op/voice changes —
  and a "session resumed" notice. A replay sent without batch framing is
  recognised by its shape. If the redial registers a new session instead
  (the hold expired), held clients get `ERROR` and reconnect to it.
- **Caps.** Held clients are not told the resumed connection's caps are
  new (`CAP NEW` is per client, for caps it has not seen); caps the resumed
  connection lacks are withdrawn with `CAP DEL`.
- **Keeper shutdown.** `gobnc die` (or a keeper upgrade) ends the keeper's
  connections with `BRB` instead of `QUIT` on a network that negotiated
  resume, so the server holds the session (60 s on ircu3) and the next
  keeper resumes it. The brain marks such a network with the keeper's one
  presence-only blob key, `resumable` (see [keeper-design.md](keeper-design.md)).
- **Leaving on purpose.** `network disconnect` and `network reconnect`
  send `QUIT` (a bare close would leave the session held, and the
  reconnect would quietly resume it) and drop the token, so a reconnect
  starts a new session.

### With hydra

Each hydra connection, standbys included, negotiates resume and has its
own token. When a standby is promoted its token becomes the session's
(standby tokens are kept in the hydra blob, so this works after a brain
restart too). If the primary is lost and a standby takes over, nothing is
resumed: hydra's takeover comes first. If no standby takes over, the
session is held and the reconnect resumes it; the resumed connection is
the session's primary. The first line after the resume batch decides what
was resumed: `HYDRA SESSION` (followed by `PRIMARY` and `TOKEN`) for a
hydra session, whose standbys GoBNC then attaches again with the new
token; any other line for an ordinary session, which stays one until the
next fresh registration (a resume has no `CAP END`). Only the resume
token is stored (`networks.resume_token`): the server repeats the session
id. Standbys never send `RESUME`.

## Not covered

- **Messages sent during the gap.** The resume replay does not contain
  them; the spec leaves them to `chathistory`, which GoBNC does not fetch
  from the uplink yet (ircu3 does not offer it).
- **Resuming before closing.** The spec suggests resuming on a new
  connection before giving up on the old one; GoBNC closes the old one
  first (a network has one connection per keeper slot).
- **Text-only WebSocket peers that send non-UTF-8** are not GoBNC's
  concern: inbound bytes are passed on as they are.
