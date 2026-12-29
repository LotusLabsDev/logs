# Configuration

Configuration is stored in a `config.json` file.

Available options:
- `clickhouseUrl` (string): Connection URL for Clickhouse. Note that it should start with the protocol (`http://`)
- `clickhouseDb` (string): Clickhouse database name.
- `clickhouseUsername` (string): Clickhouse username.
- `clickhousePassword` (string): Clickhouse password.
- `clickhouseFlushInterval` (number): Interval (in seconds) of how often messages should be flushed to the database. A lower value means that logs are available sooner at the expensive of higher database load. Defaults to 10.
- `listenAddress` (string): Listening address for the web server. Defaults to `0.0.0.0:8025`.
- `channels` (array of strings): List of channel ids to be logged.
- `clientId` (string): Twitch client id.
- `clientSecret` (string): Twitch client secret.
- `admins` (array of strings): List of usernames who are allowed to use administration commands.
- `optOut` maps Twitch user IDs to `true`. Each listed ID hides that account's channel, messages and stats from public access. The bot continues logging and retains existing data. A value of `false` still counts as listed.
- `adminAPIKey` (string): API key for admin requests

Example config:
```json
{
  "clickhouseUrl": "http://clickhouse:8123",
  "clickhouseDb": "rustlog",
  "clickhouseUsername": "user",
  "clickhousePassword": "SuperSecretPassword",
  "listenAddress": "0.0.0.0:8025",
  "channels": ["12345"],
  "clientID": "id",
  "clientSecret": "secret",
  "admins": [],
  "optOut": {},
  "adminAPIKey": "verysecurekey"
}
```

## Twitch verification

The bot automatically joins [LotusLabsDev chat](https://www.twitch.tv/popout/lotuslabsdev/chat?popout=). Joining for verification only leaves the channel out of the archive unless its ID is in `channels`.

1. Open **Opt out** and select **Generate code**.
2. Copy the command and send it in LotusLabsDev chat from the account you want to hide. The format is `!lotuslogs optout CODE`.
3. Return to the site to see the confirmed Twitch login.

Codes work once and expire after five minutes. The bot ignores commands relayed from another room. The existing `!rustlog optout username` command remains available to configured admins.

`POST /optout` returns a JSON object with `code`, `token` and `expiresIn` in seconds. Only the code belongs in chat. The browser sends `code` and `token` as JSON to `POST /optout/status`. The response includes a `status` of `pending`, `completed`, `expired` or `failed`. A completed response includes `username`. Verification sessions are held in memory and expire on restart.

## Admin opt-out API

Set a nonempty `adminAPIKey` and send it as the `X-Api-Key` header. Keep the key on the server. The config file must be writable. Successful changes take effect immediately and persist across restarts.

| Method | Path | Action |
| --- | --- | --- |
| GET | `/admin/optout` | List hidden accounts |
| GET | `/admin/optout/{username}` | Look up a login or `id:12345` |
| POST | `/admin/optout` | Hide accounts and their channels |
| DELETE | `/admin/optout` | Restore public access to the full archive, including messages collected during the opt-out |

POST and DELETE accept `application/json` with one or more logins or IDs. Prefix IDs with `id:` to distinguish them from numeric logins.

```json
{"users":["example","id:12345"]}
```

The server resolves logins before saving the batch and removes duplicates. An unknown login returns HTTP 404 without changing the batch. ID entries can be used for unavailable accounts. Each result includes `userId`, `username` (null when unavailable) and `optedOut`. The single-account lookup returns one object. Other endpoints return arrays.
