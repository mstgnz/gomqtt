# GoMQTT REST API

The running broker shows the full reference at `/` and serves it as OpenAPI at `/scalar.yaml`. The
API needs `storage.enabled`.

## Log in

```bash
curl -X POST http://localhost:8080/api/login -d '{"username":"NAME","password":"PASSWORD"}'
```

The answer has a `token` and its lifetime in seconds, `expires_in`. Send the token with every other
request as `Authorization: Bearer TOKEN`. The broker checks the user again on each request, so a
deleted user is locked out at once. An address may try five logins in a row and then one every ten
seconds.

## Who may do what

- Everyone: `/`, `/scalar.yaml`, `/health`, `/api/login`.
- Every user: publish to the topics they may write to, read their own user, permissions and roles.
- Admins: everything else.

## Access levels

A permission has a `topic_pattern` and one of these levels:

- `read`: subscribe
- `write`: publish
- `readwrite`: both

The old numbers and the names `read_only`, `read_write` and `admin` are refused.
