# amused-jmap-watcher

## Configuration

Use one flat TOML file per watched mailbox. Store it at `/etc/amused-jmap-watcher/<watch>.toml`, owned by root and readable by the service. The systemd instance name selects the file. For example, `amused-jmap-watcher@inbox.service` runs `amused-jmap-watcher /etc/amused-jmap-watcher/inbox.toml` with this configuration.

```toml
jmap_session_url = "https://api.fastmail.com/jmap/session"
token_file = "jmap-token"
account = "me@example.com"
folder = "Inbox"
side_chat = "790c3c5a-7810-4c8c-bafb-c9bddcce0748"
skill_name = "inbox-triage"  # optional
```

| Key | Required | Value (string) |
| --- | --- | --- |
| `jmap_session_url` | Yes | Provider's HTTPS JMAP Session URL. The example uses Fastmail. |
| `token_file` | Yes | File containing a bearer token with mail read access. An absolute path is used directly. A filename such as `jmap-token` resolves under systemd's `$CREDENTIALS_DIRECTORY`. |
| `account` | Yes | JMAP mail account name, also used as `{account}` in the notification. |
| `folder` | Yes | Mailbox path, such as `Inbox` or `Work/Alerts`. |
| `side_chat` | Yes | Destination Muse side-chat session UUID. |
| `skill_name` | No | Muse skill to request. Omit the key to send only the new-email notice. |

Read the config and token at startup. On a missing required key, unknown key, invalid value or unreadable token, report the key or path and exit. Keep token values out of diagnostics.

Use the session URL published by the provider. A self-hosted server can advertise it at `/.well-known/jmap`. The session supplies the API endpoint and available accounts. V1 accepts a provider-issued bearer token or an externally obtained OAuth bearer access token. Token renewal is external. [JMAP session discovery](https://www.rfc-editor.org/rfc/rfc8620.html#section-2.2) · [Fastmail connection details](https://www.fastmail.com/dev/)

**Token storage.** Store the token in `/etc/amused-jmap-watcher/credentials/<watch>.token` (root-owned, mode `0600`). The system unit uses `LoadCredential=jmap-token:/etc/amused-jmap-watcher/credentials/%i.token` to supply a read-only copy at runtime. This grants access to the service UID. A Muse shell under that same UID shares the trust boundary. Replace the source file and restart the instance to rotate the token. Restart after TOML edits as well. [systemd credentials](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#LoadCredential=)

**Runtime state.** Set `StateDirectory=amused-jmap-watcher/%i` and `StateDirectoryMode=0700`. The watcher writes its cursor, seen IDs and pending sends to `$STATE_DIRECTORY/state.sqlite3`. For the `inbox` instance this is `/var/lib/amused-jmap-watcher/inbox/state.sqlite3`. Queued messages retain the destination and text recorded when they were queued.

### Choosing a side chat

AMuseD cannot resolve a Muse chat title. [Upstream chat discovery request](https://github.com/facebookincubator/muse-gadget-sdk/issues/336)

- **New triage chat.** Run `uuidgen -r` once and save the result in `side_chat`. Muse creates the chat on the first notification. Later notifications reuse it. [Muse SDK chat setup](https://github.com/facebookincubator/muse-gadget-sdk/blob/main/linux/README.md#hack-and-extend-it)
- **Existing chat.** Reuse its `session_id` from the client that created it or from a prior send acknowledgement for that chat. On the paired host, `amused sdk chat lookup --session <uuid>` checks that it exists without sending a message. [AMuseD chat lookup](../amused/src/amused/chat.py)

## Behavior

When a new email arrives in the configured mailbox, send one message to the configured Muse side chat using the email's JMAP ID.

```text
new email {id} in {account}/{folder}.
```

If a skill name is configured, append `Triage using {skill_name}` after a space. A skill that fetches the email needs access to the same mail account.

## Finding new mail

1. **Resolve the mailbox.** GET `jmap_session_url` with the bearer token. Select the account whose name matches `account` and whose `accountCapabilities` includes `urn:ietf:params:jmap:mail`. Send JMAP method calls to the returned HTTPS `apiUrl`. Use `Mailbox/get` to resolve `Inbox` by its `inbox` role, or another path such as `Work/Alerts` by name and parent ID. Report missing mail support or a missing or ambiguous match at startup. [JMAP session](https://www.rfc-editor.org/rfc/rfc8620.html#section-2) · [JMAP mailboxes](https://www.rfc-editor.org/rfc/rfc8621.html#section-2)
2. **Start quietly.** On first run, use `Email/query` with `inMailbox` and `collapseThreads: false`. Save all existing IDs as seen and save the `queryState`. If pages return different query states, restart the snapshot. Existing mail generates zero messages.
3. **Poll every 60 seconds.** Call `Email/queryChanges` with the same query and `sinceQueryState`. Queue each previously unseen `added[].id`. “New” means first observed in this folder. Moving an unseen email into it counts. Flag changes and moving a seen email back do not. If deltas are unavailable or the cursor expires, repeat the full query and queue unseen IDs. Mail that enters and leaves between observations can be missed. [Email/queryChanges](https://www.rfc-editor.org/rfc/rfc8621.html#section-4.5) · [Query recovery](https://www.rfc-editor.org/rfc/rfc8620.html#section-5.6)

## Sending and restarting

Run the watcher as a supervised Rust process under the AMuseD operator UID. Use the configured `AMUSED_SOCKET` or `/run/amused/control.sock`. Connect with `Connection::connect(socket, Role::Client)` and call `client.send_chat_text(side_chat, text)`. A `ChatAck` with the Muse message ID completes delivery. [AMuseD operator access](../amused/PROVIDER_DEV.md) · [Rust chat client](../amused-sdk-rs/src/client.rs)

Scope the cursor, seen email IDs and pending sends to the configured session URL, resolved account ID and mailbox ID. Different servers can assign identical IDs. Commit the seen IDs, pending messages (destination and rendered text) and the mailbox's new cursor together. On restart, resume from the matching cursor and drain that mailbox's pending sends. Back off on transient failures.

Mark a pending message in flight before sending and record the acknowledgement afterward. Retry a confirmed unsent message when the fault clears. If the SDK returns `OutcomeUnknown`, or a restart finds an in-flight message, log its email ID and leave it for manual review. Muse may already have received it. Continue delivering the other messages. [SDK send outcomes](../amused-sdk-rs/src/chat.rs)

## Acceptance check

Use a JMAP fixture and a private AMuseD broker. Seed an Inbox, start the watcher, then add two emails in one thread and one in another folder. Expect exactly two messages in the configured side chat, each with the correct JMAP ID. Repeat with the skill omitted and check the exact text. Restart from a saved cursor, force an expired cursor, and drop an acknowledgement after acceptance. Verify recovery delivers pending mail and leaves the uncertain send visible without sending it again.

Point the same watcher at a second fixture with overlapping IDs and a different API path advertised in its session document. Verify it starts a fresh baseline, uses that API path and delivers the next new email.
