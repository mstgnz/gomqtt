# Cluster

The cluster is experimental and off by default. **Run a single broker.** A message that is published
on one node does not reach subscribers on another node.

What works: nodes find each other with gossip, and retained messages are copied to the other nodes. A
copy has no properties and no expiry of MQTT 5, so it stays on the other nodes until it is replaced.

```json
{
  "cluster": {
    "enabled": true,
    "node_id": "node1",
    "node_host": "10.0.0.1",
    "node_port": 7946,
    "seed_nodes": ["10.0.0.2:7946"],
    "sync_interval": 30
  }
}
```

The traffic between nodes is neither encrypted nor authenticated. Keep `node_port` (TCP and UDP) on a
private network. `gossip_port` has no effect. `docker-compose-cluster.yml` starts three nodes for experiments.
