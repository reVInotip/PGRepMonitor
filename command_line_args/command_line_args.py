import argparse

description = "Stand for create PostgreSQL replication cluster"

epilog = \
"""
Cluster will be created by config file:
Config file example:
{
    "path_to_source": "/home/novikov/PPGProjects/PostgreSQL",
    "cluster": {
        "nodes": [
            {
                "name": "master",
                "role": "master",
                "sync_type": "quorum",
                "count_sync": 1,
                "sync_standby_names": ["s1", "s2"],
                "logging": true,
                "wait_for": "flush"
            },
            {
                "name": "s1",
                "role": "replica",
                "sync_type": "base",
                "count_sync": 1,
                "sync_standby_names": ["s3"],
                "connect_to": "master",
                "wait_for": "flush",
                "logging": true
            },
            {
                "name": "s2",
                "role": "last_replica",
                "connect_to": "master",
                "logging": true
            },
            {
                "name": "s3",
                "role": "last_replica",
                "connect_to": "s1",
                "logging": true
            }
        ]
    }
}

Node configuration parameters:

required:
    `name` - random user defined string
    `role` - define node role in replication cluster. It can take on three values:
        - "master" - node with read and write permissions. It can not connect to other nodes. Cluster can contains only one "master"
        - "replica" - read-only node. It can connect to other nodes and can accept connections from them
        - "last_replica" - read-only node. It can connect to other nodes and can not accept connections from other nodes

optional:
    `connect_to` - determines which node to configure replication from (by node `name`)
    `logging` - enables extended debug logging in PostgreSQL nodes

required for synchronous replication:
    `sync_standby_names` - determines which replicas will be synchronous (by node `name`)
    `count_sync` - determines which of replicas from `sync_standby_names` replication source will wait
    `sync_type` - determines that replication source will be waiting for. It can take on three values:
        - "write" - wait while nodes write WAL
        - "flush" - wait while nodes flush WAL
        - "apply" - wait while nodes apply WAL
    On replicas parameter `sync_type` just enable synchronous replication. The wait makes sense only on "master" node
"""

def get_parser():
    return argparse.ArgumentParser(description=description, epilog=epilog, formatter_class=argparse.RawTextHelpFormatter)