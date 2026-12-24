// Package storage keeps the state of the broker in PostgreSQL or MySQL.
//
// OpenPostgres and OpenMySQL connect, apply the missing migrations under a database lock and
// return the same Store type. Every method runs the same tests on both databases. The schema is
// in the migrations directory; all table names start with gomqtt_.
package storage
