/*
Package admin provides the web panel of the broker.

The panel is read-only. It shows statistics, connected clients, the message history, the audit
log and the configuration without its secrets. Users, roles and permissions are managed through
the REST API.

Only users with admin rights can log in. The pages are rendered on the server, use no JavaScript
and load nothing from other hosts. The session cookie is marked Secure, so a browser keeps it only
over HTTPS or on localhost.
*/
package admin
