# amused-jmap-watcher

Send a Muse side chat one notification per email first seen in a watched JMAP mailbox. The first run records existing mail quietly. Later runs resume from SQLite. The watcher uses read-only mail access.

## Build

On Linux, install Rust 1.88 or newer, pkg-config, OpenSSL development headers and SQLite development headers (SQLite 3.35 or newer).

```sh
cargo build --release --locked
```

## Configure a watch

Use the six-key TOML example in [DESIGN.md](DESIGN.md#configuration). For an instance named `inbox`, use the following paths.

1. Install the release binary at `/usr/local/bin/amused-jmap-watcher`. Install [the systemd template](systemd/amused-jmap-watcher@.service) in `/etc/systemd/system/`.
2. Save the config in `/etc/amused-jmap-watcher/inbox.toml`. Store the read-only bearer token in `/etc/amused-jmap-watcher/credentials/inbox.token` (root-owned, mode `0600`).
3. Set `User=` in a `[Service]` drop-in for the unit to the login named in `/etc/amused/operator`. systemd delivers the runtime credential to that UID. Processes running as the same UID share its access boundary.
4. Reload the units and start the instance with `systemctl daemon-reload` and `systemctl enable --now amused-jmap-watcher@inbox.service`. Restart the instance after changing its config or token.

The template supplies the credential as `jmap-token`. If you choose an absolute `token_file` instead, clear the template mapping with an empty `LoadCredential=` in the instance drop-in. Give the service UID read access to that file within the unit's filesystem restrictions.

Set `jmap_session_url` to the provider's HTTPS Session endpoint. Same-origin redirects work. If discovery redirects to another host or port, configure the provider's published destination URL directly. For an existing side chat, copy the UUID with its original spelling.

On systemd 254 and later, repeated process failures increase the restart delay from five seconds to five minutes. The watcher exits with status 78 for invalid configuration or an HTTP 401 or 403 during initial account and folder discovery. Correct the config or credential, then restart the instance. If the server returns HTTP 200 with a JMAP `Mailbox/get` error such as `forbidden`, the watcher retries discovery with backoff. After discovery succeeds, mailbox polling also retries HTTP 401 and 403.

For a foreground run, pass the TOML path as the only argument. Set `STATE_DIRECTORY` to an existing private directory. Use an absolute `token_file` or set `CREDENTIALS_DIRECTORY` to the directory containing the named credential. `AMUSED_SOCKET` defaults to `/run/amused/control.sock`.

## Inspect delivery

Use `journalctl -u amused-jmap-watcher@inbox.service` to inspect errors. For a send whose acknowledgement was lost, check the destination chat before taking further action. The watcher holds pending sends from other mailboxes until their original watch is selected again. This read-only query lists outstanding items by watch, resolved account ID and mailbox ID.

```sh
sqlite3 -readonly /var/lib/amused-jmap-watcher/inbox/state.sqlite3 \
  "SELECT w.id, w.server, w.account, w.mailbox, e.email, e.destination, e.status
   FROM emails AS e JOIN watches AS w ON w.id = e.watch
   WHERE e.status IN ('pending', 'sending', 'uncertain') ORDER BY w.id, e.rowid;"
```

Snapshots require a stable query state across pages. If a provider omits the requested result total, the watcher accepts up to one million IDs per snapshot. A larger response without a total leaves the cursor in place and logs an error.

## Test

Build the release binary and run the HTTPS fixture with a Python environment that has AMuseD installed. This example uses a sibling AMuseD checkout.

```sh
cargo build --release --locked
../amused/.venv/bin/python tests/acceptance.py -v
```

The tests use a temporary database, a private broker socket and a simulated Muse session. Two tests wait through the normal 60-second mail poll.
