// Package cluster is an experimental cluster of brokers. Nodes find each other with gossip and copy
// retained messages. A message does not reach subscribers on another node, and sessions belong to
// one node. The traffic between nodes is neither encrypted nor authenticated.
//
// cluster-setup.md has the settings.
package cluster
