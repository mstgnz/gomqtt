# GoMQTT CLI

```bash
go build -o gomqtt-cli ./cmd/cli
```

The commands use the REST API of a running broker, `http://localhost:8080` by default. Set another
address with `--url` or `GOMQTT_URL`. Use `https` for a broker on another host.

Log in first. The command asks for the password and prints a token, which the other commands read
from `GOMQTT_TOKEN`:

```bash
export GOMQTT_TOKEN=$(gomqtt-cli login NAME)
```

| Command | Needs |
|---|---|
| `gomqtt-cli topic publish TOPIC MESSAGE [--qos 1] [--retain]` | write access to the topic |
| `gomqtt-cli client list` | an admin |
| `gomqtt-cli client disconnect ID` | an admin |
| `gomqtt-cli user list` | an admin |
| `gomqtt-cli user create NAME [--admin]` | an admin |

- A message is UTF-8 text.
- A disconnected client may connect again. Delete its user to keep it out.
- `login` and `user create` also read the password from a pipe.
- The first admin does not come from here: run `gomqtt user create -admin NAME` on the host of the
  broker.

`config show` needs no broker. It prints the settings that a broker would use, without the secrets:

```bash
gomqtt-cli config show -c config/default.json
gomqtt-cli config show -f json
```
