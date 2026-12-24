# OAuth2 Authentication

MQTT clients and API users can log in with an access token of an identity provider.

## How it works

1. Your application gets an access token from the provider. The broker is not part of this step and
   has no callback page.
2. The MQTT client sends the token in the CONNECT packet.
3. The broker asks `user_info_url` who owns the token.
4. The name in `username_field` must be the same as the MQTT username. Otherwise the client is
   refused.
5. The first login creates the user, without a password and without admin rights.

A local user with a password cannot log in with a token. This stops someone who picks the name of
your admin at the provider. The local password keeps working next to OAuth2, with both values of
`token_field`.

**Limit:** the broker accepts every token that `user_info_url` accepts, also one that was issued to
another application of the same provider. Use a provider or tenant that only your own applications
use. A public provider such as Google or GitHub lets every account holder in, with the rights of the
default role.

## Configuration

```json
{
  "auth": {
    "oauth2": {
      "enabled": true,
      "user_info_url": "https://your-tenant.example.com/userinfo",
      "token_field": "password",
      "username_field": "sub"
    }
  }
}
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | needs `storage.enabled` |
| `user_info_url` | none | must answer with JSON for a bearer token, use HTTPS |
| `token_field` | `password` | CONNECT field with the token: `password` or `username` |
| `username_field` | `preferred_username` | JSON field with the username |
| `client_id`, `client_secret`, `auth_url`, `token_url`, `redirect_url`, `scopes` | none | used only by Go code that calls `AuthorizationURL` and `ExchangeCode` |

Take a `username_field` that the user cannot change and that belongs to one user only, such as `sub`.
An email address or a display name can often be changed, and then one user could become another.

Usual values of `user_info_url`:

| Provider | `user_info_url` |
| --- | --- |
| Auth0 | `https://TENANT.auth0.com/userinfo` |
| Okta | `https://ORG.okta.com/oauth2/default/v1/userinfo` |
| Microsoft Entra ID | `https://graph.microsoft.com/oidc/userinfo` |

## Client example

```python
import paho.mqtt.client as mqtt

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.username_pw_set(user_id, password=access_token)
client.tls_set()
client.connect("broker.example.com", 8883)
```

The token is checked at connect only. An open connection stays open after the token expires.
