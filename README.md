# GoBNC

Single-user IRC bouncer in Go.

## 1. Installing GoBNC

```bash
make build
cp gobnc.json.example gobnc.json
make cert                        # prompts for hostname; or: make cert HOST=bnc.example.com
./bin/gobnc auth set-password    # bouncer login password (not NickServ)
./bin/gobnc network add libera irc.libera.chat --nick=yournick --sasl-user=you --sasl-pass
# CERTFP only: set tls_client_cert in gobnc.json, then reconnect (no --sasl)
# SASL EXTERNAL: --sasl=true (or --sasl-user=acct) with that cert and no --sasl-pass
./bin/gobnc serve -config gobnc.json
```

`make cert` writes under `certs/`:

| File | Role |
| --- | --- |
| `server.crt` / `server.key` | Presented to your IRC client (bouncer listener) |
| `client.crt` / `client.key` / `client.pem` | Presented by GoBNC when connecting to an IRC network (CERTFP / SASL EXTERNAL) |

It prints the **server** SHA-256 (pin in your IRC client) and **client** SHA-512 (NickServ CERTFP). Set `tls_client_cert` / `tls_client_key` in `gobnc.json` to use that network client cert globally, or override per network with `--tls-cert=` / `--tls-key=`. Set `bind_host` (or `--bind-host=`) to source uplink connections from a specific local address.

Further options: `gobnc.json` (commented in `gobnc.json.example`).

`serve` backgrounds by default (pid file under `$XDG_RUNTIME_DIR/gobnc` or `~/.gobnc`). Use `-foreground` / `-f` under systemd or `rc.d` (see `packaging/`).

## 2. Using GoBNC

Connect with TLS to `listen_addr` (default `127.0.0.1:6697`).

### Login (`PASS`)

`PASS` is `network/` plus either the bouncer password or nothing (cert login). The password is from `auth set-password`, not NickServ/SASL.

| `PASS` | Meaning |
| --- | --- |
| `libera/s3cret` | Network `libera`, password `s3cret` |
| `libera/a/b` | Network `libera`, password `a/b` (only the first `/` splits) |
| `libera/` or `libera` | Network `libera`, client-cert login |

**Password login:** set the IRC client’s server password to `network/your-bouncer-password`. For a self-signed listener, disable TLS certificate verification or pin the **server** SHA-256 from `make cert`.

**Cert login:** present any TLS client certificate from your IRC client and register its SHA-256:

```bash
./bin/gobnc auth add-fingerprint <sha256-hex> [label]
./bin/gobnc auth list-fingerprints
./bin/gobnc auth delete-fingerprint <#N|sha256-hex|prefix>
# e.g. openssl x509 -in your-client.crt -outform DER | openssl dgst -sha256 -hex
```

The fingerprint is the SHA-256 of the client certificate, pasted in either form tools print: `F1:F2:E3:…` or `f1f2e3…` (case and colons don't matter; it's stored as lowercase bare hex). `label` is an optional note stored with the fingerprint (re-run `add-fingerprint` with the same hash to change it). `list-fingerprints` prints a 1-based index used by `delete-fingerprint #2` (or `2`).

Then connect with `PASS libera/` (or `libera`) and that client cert enabled.

### CERTFP / SASL (to the IRC network)

`tls_client_cert` / `tls_client_key` (or per-network `--tls-cert=` / `--tls-key=`) make GoBNC present a client certificate when connecting. That alone is enough for NickServ **CERTFP** (`CERT ADD` with the SHA-512 from `make cert`). It does **not** start SASL.

Enable bouncer SASL with `--sasl=true`:

- `--sasl-user=` + `--sasl-pass` → SCRAM-SHA-256 or PLAIN (whichever the server offers)
  - with SCRAM-SHA-256 the server must prove it knows the password too: a success reply without a valid server signature counts as a SASL failure
- no password + client cert → **EXTERNAL** (optional `--sasl-user=` is the authorization identity)
- `network add` with `--sasl-user=` implies `--sasl=true` if you omit `--sasl=`

Empty network cert paths inherit the global JSON paths; `none` or `-` disables the cert for one network.

Channels you `JOIN` (including keys) are remembered and auto-rejoined on uplink reconnect; `PART` forgets them. If a remembered channel cannot be joined (for example invite-only), an `INVITE` to that channel retries the join; invites after an intentional `PART` do not.

### Administer

Administer the running bouncer with the CLI or the IRC `BNC` command (`/quote BNC …`, or a client alias such as `/bnc`):

```bash
./bin/gobnc status
./bin/gobnc can-upgrade
./bin/gobnc reload
./bin/gobnc die
./bin/gobnc network list
./bin/gobnc network add <name> <host|ws://host|wss://host> [port] \
  [--nick=] [--tls=true|false] [--tls-noverify=true|false] \
  [--tls-cert=] [--tls-key=] \
  [--user=] [--realname=] \
  [--sasl=true|false] [--sasl-user=] [--sasl-pass] \
  [--flood-burst=] [--flood-rate=] [--flood-lines=true|false] \
  [--alt-nick=] [--nick-recovery=true|false] [--hydra=0-3] [--hydra-servers=host:port,...] \
  [--websocket=true|false] [--ws-path=]
./bin/gobnc network mod <name> \
  [--host=] [--port=] [--nick=] [--tls=true|false] [--tls-noverify=true|false] \
  [--tls-cert=] [--tls-key=] \
  [--user=] [--realname=] \
  [--sasl=true|false] [--sasl-user=] [--sasl-pass] \
  [--flood-burst=] [--flood-rate=] [--flood-lines=true|false] \
  [--alt-nick=] [--nick-recovery=true|false] [--hydra=0-3] [--hydra-servers=host:port,...] \
  [--websocket=true|false] [--ws-path=]
./bin/gobnc network delete <name>
./bin/gobnc network reconnect <name>
./bin/gobnc network disconnect <name>
./bin/gobnc network handoff <name> [<attach-id>]
./bin/gobnc rehash
./bin/gobnc stop
```

```
BNC help
BNC status
BNC network list
BNC network add …
BNC network mod …
BNC reconnect
BNC disconnect
BNC network reconnect libera
BNC network disconnect libera
BNC rehash
BNC reload
BNC die
```

`BNC` covers the same management commands as the CLI except `serve`, `auth`, `stop`, and `can-upgrade`. From IRC, `reconnect` / `disconnect` (and `network reconnect` / `network disconnect` without a name) target the network of the current client connection. For SASL over `BNC`, use `--sasl-pass=secret` (CLI prompts on a TTY for bare `--sasl-pass`).

`status` (CLI and `BNC`) prints the release `version`, brain and keeper generations, and `keeper-upgrade none|should|must`. After installing a new `gobnc` binary, run `./bin/gobnc can-upgrade` *before* `reload`: it probes the still-running keeper over IPC without replacing the live attach. `none` means the keeper is current; `should` means it is older but compatible (`reload` is fine; `die` then start to spawn a new keeper, which drops uplinks); `must` means a breaking keeper change — `reload` / attach will refuse, so `die` then start this binary (the brain starts a new keeper). Exit status 2 on `must`.

`reload` (CLI and `BNC`) restarts the brain from the on-disk binary; the keeper holds every uplink. `stop` stops only the brain (keeper stays). `die` (CLI and `BNC`) stops the brain and the keeper (QUIT to every IRC server; BRB instead to one that supports resume, so the next start resumes the session there).

`[port]` defaults by transport when omitted: 6697 (TLS), 6667 (`--tls=false`), 443 (`wss://`), 80 (`ws://`). Nick / identity defaults for `network add` when omitted: `default_nick` / `default_username` / `default_realname` / `default_alt_nick` in `gobnc.json`. `--tls-cert=` / `--tls-key=` override the global network client cert (`none` / `-` disables). `--bind-host=` overrides global `bind_host` (`none` / `-` uses the OS default).

`network mod` updates config without dropping the connection to the IRC server (host/TLS/SASL/cert/bind_host apply on the next reconnect). `network reconnect` forces a reconnect now, as a new session (it sends QUIT first), or starts the network if it was disconnected. `network disconnect` stops the uplink (with QUIT) without deleting the network. `rehash` / `SIGHUP` reloads `gobnc.json` (including global `tls_client_cert`/`tls_client_key`/`bind_host`, `log_level`, `log_file`, `listen_addr`, `allowed_ips`, and `ctcp_ping`/`ctcp_version`/`ctcp_other`) and network rows without dropping existing clients. When `listen_addr` changes, new connections use the new address; already-connected clients stay on the old socket until they disconnect. Restart required for: `db_path`, `control_socket`.

Outbound flood pacing is per network. `network add` defaults to `--flood-lines=true`, which paces per line the way ircds meter clients — ircu charges each line 2s plus 1s per 120 bytes and stops reading a client that runs 10s ahead, so a stock ircu sustains about one short line every two seconds after a few lines of burst, whatever the byte count. `--flood-burst=` / `--flood-rate=` pace by bytes instead (a burst in bytes, then a sustained rate in bytes/sec); passing either without `--flood-lines` selects byte pacing, since per-line pacing ignores them. `--flood-lines=false` with no byte settings turns pacing off. Networks added before per-line pacing existed keep what they had; switch one with `network mod <name> --flood-lines=true`.

`--hydra=N` (0–3, default 0) keeps N IRCv3 [hydra](docs/hydra.md) standby connections for the network on servers that offer `draft/hydra` (or Undernet's `undernet.org/hydra`): if the IRC server GoBNC is connected to fails, the network moves the session to a standby on another server without anyone seeing a quit, and attached clients only get a `hydra:` notice. Hydra needs SASL (`--sasl=true`). `status` shows each hydra network's generation, primary and standby count; `network handoff` moves the session to a standby on purpose. `--hydra-servers=` puts standbys on the servers you list (`host:port`, or `wss://host[:port][/path]` for a server reached through a WebSocket endpoint) instead of the ones the network advises (`none` clears it). Advised servers are always dialled as plain TLS, also for a WebSocket network.

A `wss://host[/path]` (or `ws://`) host makes the network an IRCv3 WebSocket uplink, for networks behind a reverse proxy or CDN; `--websocket=` and `--ws-path=` set the same explicitly. GoBNC resumes its session on any network that offers IRCv3 resume (`draft/resume-0.6`, or Undernet's `undernet.org/resume`) after a dropped connection, a WebSocket cut by its CDN above all: the network sees no quit, and attached clients stay attached and get only what changed. See [docs/resume.md](docs/resume.md). The bouncer's own listener accepts IRCv3 WebSocket clients on the same TLS port.

`allowed_ips` restricts which source IPs may connect at all — a list of CIDRs or bare IPs, empty (default) means unrestricted. Checked before the TLS handshake, so a rejected IP never gets far enough to do any cryptographic or IRC protocol work; logged at info level with the source IP (`connection refused: ip not allowed`) for wiring into fail2ban or similar.

`ctcp_ping` / `ctcp_version` (`relay` / `edge` / `disable`, default `relay`) and `ctcp_other` (`relay` / `disable`, default `relay`) control how incoming CTCP requests (PING, VERSION, or anything else CTCP-framed, whether sent to the bouncer's own nick or to a channel it's in) are handled. `relay` forwards the request live to whichever downlinks are attached right now, unchanged; `edge` answers the request directly from the bouncer over the uplink instead of relaying it — "CTCP stops at the bouncer"; `disable` drops the request with no reply from anyone. `ctcp_other` has no `edge` option — the bouncer never answers on behalf of any CTCP type besides PING/VERSION. CTCP `ACTION` (`/me`) is never affected — it always relays like ordinary chat. CTCP requests are never stored for `CHATHISTORY`/legacy attach replay, regardless of mode. CTCP-framed `NOTICE` (i.e. a reply, not a request) is always relayed untouched.

## Modules

Modules are separate processes that use the bouncer through its module socket (`docs/module-api-design.md`). Each one is listed in `gobnc.json` with the features it may use; the brain starts the ones with an `exec` (once — a running module holds a lock) and they outlive `gobnc reload`: a module keeps its own clients connected while the brain restarts, then reconnects and catches up.

The first module, `gobnc-retecloud`, lets Rete on iOS use the bouncer: it serves the ReteCloud WebSocket protocol (lite mode) for every network over one WebSocket.

```json
"modules": {
  "list": [
    {
      "name": "retecloud",
      "exec": "/usr/local/bin/gobnc-retecloud",
      "features": ["networks", "events", "history", "read_markers", "clients", "send", "devices", "auth", "storage",
                   "member_meta", "silence", "channel_meta"],
      "config": {
        "listen_addr": "0.0.0.0:8443",
        "tls_cert": "/etc/gobnc/certs/server.crt",
        "tls_key": "/etc/gobnc/certs/server.key"
      }
    }
  ]
}
```

`gobnc-retecloud` needs the three state features as well: `member_meta` (member hosts, accounts and away/oper/bot flags: `userhost-in-names` and the bouncer's own WHOX polls), `silence` (the SILENCE list, queried after connecting) and `channel_meta` (channel modes and topics, asked again after `gobnc reload`). IRC clients ask for these themselves, so with no module granted them the bouncer keeps none of it and sends none of those queries.

`config` is the module's own: for `gobnc-retecloud`, `listen_addr` (default `127.0.0.1:8443`), `tls_cert` / `tls_key` (required; the bouncer's own `certs/server.*` work), `max_connections` (default 16), `allowed_ips`, and `compression_level` (deflate-stream; negative turns it off). `modules.socket` defaults to `gobnc-modules.sock` next to the control socket. Build it with `go build -o bin/gobnc-retecloud ./cmd/gobnc-retecloud`; `cmd/gobnc-modlog` is a small example module that prints every message.

Rete on iOS logs in with the bouncer password, or with a client certificate registered with `gobnc auth add-fingerprint <sha256>` — the same credentials as an IRC client. The app shows every network with a per-device switch for which ones it follows; networks themselves stay managed with `gobnc network add` / `mod`.

Module processes are managed from the running brain, without a brain reload: `gobnc module list`, `gobnc module start|stop|restart <name>`, and `gobnc module reload <name>` (also `BNC MODULE …`). To update `gobnc-retecloud`, install the new binary at its `exec` path and run `gobnc module reload retecloud`: it hands its port to the new process, phones get one close (1012) and reconnect, and a replacement that fails to start leaves the old one serving. `reload` also applies a module `config` changed with `gobnc rehash`. A module without hot reload support is restarted instead; REHASH does not start or stop modules.

A module can add its own commands: `BNC <name> …` from an IRC client and `gobnc <name> …` from the CLI reach it (it has 10 seconds to answer).

## Packaging

Release tags build `.deb` / macOS `.pkg` / FreeBSD `.tar.gz` — see `packaging/`.

## Security

- Network passwords, SASL credentials, and channel keys are stored **plaintext** in SQLite (mode `0600`). Keep `db_path`, `log_file`, and any explicit `control_socket` under a private directory.
- Control socket defaults under `$XDG_RUNTIME_DIR/gobnc` or `~/.gobnc` (dir `0700`, socket `0600`, same-UID only).
- Line limits: client 4608 bytes (`417` if longer); uplink 8703 (dropped). Default `max_clients` 32.
- Tunables in `gobnc.json.example`: `max_flood_queue`, `legacy_playback_max`, `chathistory_max`, `history_retention_days`, `ping_idle_seconds`, `ping_grace_seconds`. Legacy attach playback (for clients without `CHATHISTORY`) uses a **shared** per-network/per-target cursor and sends at most `legacy_playback_max` lines per channel or query (default 500): the newest ones, older lines are skipped.
- Server notices (and anything else a server sends us outside a channel) are stored under the **server's own name** — a notice from `irc.example.net` is history target `irc.example.net`. A server name contains a dot, so it can never be a nick: it is an ordinary `CHATHISTORY` target, listed by `CHATHISTORY TARGETS` and paged like a query, for every client, no capability needed. A line naming no server (no source, or a `$mask` global notice) goes to the server we registered to. `Server` is an ordinary nick: its query is `CHATHISTORY Server`. Rows stored by an older build under the shared `server` key move to their server's name when the database is opened.
- Downlink client keepalive: after `ping_idle_seconds` (default 300) of silence from a client, gobnc PINGs it; no reply within `ping_grace_seconds` (default 120) closes the connection. Raise these if a client's own periodic keepalive ping runs on a longer interval — otherwise it can get closed between two of its own pings even though every one was answered.

## Debug

`"log_level": "debug"` enables colored console IRC traces (`<<` / `>>`). `"log_file"` writes JSON. `PASS` / `AUTHENTICATE` secrets are redacted. `serve -debug` / `-d` stays in the foreground and forces a debug console; the log file still uses `log_level` from the config.

## Tests

```bash
make test
make test-race
make test-integration
make test-ircd          # parser interop vs major ircds (Docker)
```

## How GoBNC is made

GoBNC is designed by people: its architecture (the keeper/brain split), its protocol choices, and what it should and should not do are decided by its maintainers. Much of the code is written with the help of AI coding assistants, working from that design and under review. Every change is held to the same rules whoever writes it: its own test, confirmed to fail without the change, and the full suite (including the race detector) passing before it lands.
