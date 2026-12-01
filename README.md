# Battlefront Eternal server

Deployment scripts and Docker packaging (`get-bfeserver.sh`, `Dockerfile`,
`compose.yml` and systemd unit) for `bfeserver`, the headless Rust dedicated
server of [Battlefront Eternal](https://github.com/centrevilletech/battlefront-eternal)
(<https://battlefronteternal.com>). It serves both *Star Wars: Battlefront*
(2004) and *Star Wars: Battlefront II* (2005), including mixed playlists of
both games, up to 64 players (32 a side) with bots filling empty slots, on
Linux x64 and ARM64 with no GPU.

The server source itself (`rust/bfe-server`) lives in the main repository
([centrevilletech/battlefront-eternal](https://github.com/centrevilletech/battlefront-eternal),
[docs/native-server.md](https://github.com/centrevilletech/battlefront-eternal/blob/main/docs/native-server.md))
and is published with every release. Up to preview 331 this repository held the
earlier Node.js dedicated server, which is now retired. Clients of the current
release cannot join a Node.js server, and Electron clients of preview 331
cannot join `bfeserver`: the two simulations differ, and each side tells the
player which one is out of date.

`bfeserver` reads the same `config.json`, `identity.json`, `operator-token`,
`operator.sqlite` (bans and scores) and `master-ban-key` as the Node.js server
did, in the same state folder, with the same ports (game UDP and `/info` TCP
18451, LAN discovery UDP 18452, loopback `/healthz` and `/admin` 18450). A
server keeps its name, identity, listing and bans when it moves. Game data
already in the release's format is kept; older data is prepared again from the
owned game.

## Moving a server to bfeserver

**A server that updates itself** (set up as docs/server-updates.md of the main
repository describes: `/opt/bfeserver`, `bfeserver-update.timer`): nothing to
do. Its updater installs the new release, prepares its game data, and moves
each server to `bfeserver` once nobody plays on it. `journalctl -u
bfeserver-update` shows each step.

**Any other Linux host with systemd** (this repository's
`deploy/bfeserver.service`, a git checkout started by a unit of your own):
one command, as root:

```sh
curl -fsSL https://raw.githubusercontent.com/centrevilletech/battlefront-eternal-server/main/get-bfeserver.sh | sudo sh -s -- --game /path/to/game
```

`get-bfeserver.sh` (in this repository: read it first if you prefer, then run
it) downloads the newest server archive from
`https://get.battlefronteternal.com/downloads/latest/`, checks it against the
release's `SHA256SUMS`, unpacks it and runs its `install-server.sh`, which:

- finds every `bfeserver*.service` unit that runs the dedicated server and
  writes a drop-in that starts `/opt/bfeserver/rust/current/bfeserver` instead,
  keeping the unit's name, user, state folder and limits;
- keeps the server's prepared data when the release can use it. To prepare
  data, pass `--game` the installation folder for either game or a parent
  folder containing both owned installations;
- restarts each server that nobody plays on; a busy one moves at its next
  restart;
- without any server unit, sets up `bfeserver.service` from scratch.

Run it again with a newer release to update. To go back to the Node.js
server, remove `/etc/systemd/system/<unit>.service.d/50-bfeserver.conf` and
restart the unit.

**Docker or Compose**: the `Dockerfile` here now builds an image of
`bfeserver` from a release's server archive. Keep the state volume (`/data`)
and the game data mount; the engine mount is no longer used:

```sh
docker compose build --pull && docker compose up -d
```

## Game data and playlists

The server can host Battlefront (2004), Battlefront II (2005), or a playlist
that moves between them. In `config.json`, set `data` to the prepared library
folder. The 2004 game uses `maps/`, `sides/`, `common/` and `audio/` directly
inside it. To reuse the 2005 game from your launcher, copy its complete
`swbf2/.content/` folder to `<library>/swbf2/.content/`, including its hidden
preparation file. A 2005-only library needs just that part.

This rotation plays Naboo in the 2004 game, then Mos Eisley Hero Assault in
the 2005 game.

```json
{
  "data": "/srv/bfe/game-data",
  "rotation": ["swbf1/nab2:rep:conquest", "swbf2/tat2:gcw:eli"]
}
```

An existing 2004 server keeps its playlist when it updates. For Compose, mount
the library read-only at `/game-data` using the example in `compose.yml`.
Set the saved `data` path to `/game-data`, or run Compose with
`BFE_DATA_DIR=/game-data` in its environment. Keep the state volume at
`/data`. The server can check the saved playlist against those mounted files
before you start a battle.

```sh
docker compose run --rm server /opt/bfeserver/bfeserver --check-content
```

## Running bfeserver

`bfeserver` alone opens the setup and administration menu; `bfeserver
--serve` runs the service; `bfeserver --admin '{"action":"status"}'` sends an
operator command to the running server; `bfeserver --help` lists every option
and environment variable. docs/native-server.md and docs/server-updates.md in
the main repository describe the configuration, the online listing, global
bans and automatic updates.

The Node.js source stays in this repository's history (the last revision is
10ffbb5).

## Independent project and trademarks

Battlefront Eternal is an independent fan project. It is not affiliated with
or endorsed by Lucasfilm, Disney, Electronic Arts, Aspyr, Valve, GOG or the
developers and publishers of the original games. Star Wars, Battlefront, Steam
and GOG are trademarks of their respective owners.

No original game files are included or distributed with this server, its
image or its releases. Operators prepare game data from their own PC copies
of Star Wars: Battlefront (2004) or Star Wars: Battlefront II (2005).
Prepared data stays on the operator's machine.
