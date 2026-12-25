# GoMQTT Installation Guide

GoMQTT is experimental. Do not use it in production yet.

You need PostgreSQL or MySQL, and Go 1.27.5 or Docker.

## With Docker Compose

1. Create a file `.env` next to `docker-compose.yml`:

   ```bash
   echo "GOMQTT_AUTH_JWT_SECRET=$(openssl rand -hex 32)" > .env
   echo "GOMQTT_DATABASE_PASSWORD=$(openssl rand -hex 32)" >> .env
   ```

2. Start the broker and PostgreSQL:

   ```bash
   docker compose up -d --build
   ```

3. Create the first admin. The command asks for the password:

   ```bash
   docker compose exec gomqtt /app/gomqtt user create -admin NAME
   ```

4. Open the admin panel at <http://localhost:8081> and the API documentation at
   <http://localhost:8080>. Both ports are open on your own machine only.

`docker-compose-mysql.yml` does the same with MySQL.

## From source

```bash
git clone https://github.com/mstgnz/gomqtt.git
cd gomqtt
go build -o gomqtt ./cmd
```

Create a database and a user named `gomqtt` in PostgreSQL, then:

```bash
export GOMQTT_AUTH_JWT_SECRET="$(openssl rand -base64 32)"
export GOMQTT_DATABASE_PASSWORD=...
./gomqtt user create -admin NAME
./gomqtt
```

All settings are in the [configuration guide](configuration.md).

## Without a database

For a quick test without users, API and admin panel, save this as `local.json`:

```json
{
  "mqtt": { "host": "127.0.0.1", "allow_anonymous": true },
  "storage": { "enabled": false }
}
```

```bash
GOMQTT_AUTH_JWT_SECRET="$(openssl rand -base64 32)" ./gomqtt -config local.json
```

## Check it

```bash
mosquitto_sub -h localhost -u NAME -P PASSWORD -t 'test/#' &
mosquitto_pub -h localhost -u NAME -P PASSWORD -t test/topic -m hello
curl http://localhost:8080/health
```

## TLS certificates for a test

```bash
./scripts/generate-certs.sh
```

Then set `mqtt.tls.enabled` to `true`. Do not use a self-signed certificate for a public broker.

## Run the tests

`make test` runs the tests that need no database. The full check, which also runs on GitHub, needs
Docker:

```bash
make tools        # golangci-lint and govulncheck, into bin/
make test-db      # PostgreSQL and MySQL in containers, on ports 55981 and 55982
make check        # lint, all tests, coverage, and the compiled broker with the Paho client
make vuln
make test-db-down
```

`make fuzz` feeds the packet parser with random data for one minute.

## When it does not work

| What you see | Reason |
| --- | --- |
| `auth.jwt_secret: set GOMQTT_AUTH_JWT_SECRET ...` at start | the secret is missing or shorter than 32 characters |
| the broker stops with a database error | storage is on and the database does not answer |
| the client is refused with code 4, or `0x86` with MQTT 5 | wrong username or password |
| the client is refused with code 5, or `0x87` with MQTT 5 | no username while `mqtt.allow_anonymous` is `false`, or a plugin such as `dos_protection` refused it |
| a subscribe gets the code `0x80`, or `0x87` with MQTT 5 | the user has no right to that topic |
| the admin panel shows the login again and again | the page is open over HTTP on another host than localhost |
| an MQTT 5 client is refused with code `0x8C` | it asks for enhanced authentication, use a username and password |
