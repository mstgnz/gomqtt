# GoMQTT CLI

```bash
go build -o gomqtt-cli ./cmd/cli
```

Only one command works today. It shows the settings that the broker would use, without the secrets:

```bash
gomqtt-cli config show -c config/default.json
gomqtt-cli config show -f json
```

`client list`, `client disconnect`, `topic publish`, `user create` and `user list` are planned. They
return an error and change nothing.

Until then:

- Create a user on the host of the broker with `gomqtt user create [-admin] NAME`.
- Publish, list clients and manage users with the REST API.
