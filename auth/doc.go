// Package auth decides who a client is and what it may do.
//
// A user logs in with a password (bcrypt), or with an OAuth2 access token when a provider is
// set. API calls carry a signed token or an API key; both are checked against the current user.
// Permissions name a topic pattern and one of the levels read, write and readwrite. They belong
// to a user directly or come from a role.
//
// The service answers from memory and writes every change to its Store first.
package auth
