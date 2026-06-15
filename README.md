# Raft Consensus Implementation
A distributed systems project implementing the RAFT consensus algorithm for fault-tolerant state replication across a cluster of nodes.

## Overview

This project implements core components of the RAFT consensus protocol, enabling distributed nodes to maintain a consistent replicated log while tolerating node failures and network disruptions. The implementation supports leader election, log replication, heartbeat management, and state transitions between follower, candidate, and leader roles.

## Features
- Leader elections with randomized timeouts
- Heartbeat mechanism
- Log Replication
- Fault tolerance during node failures
- Distributed consensus among multiple nodes

  ## Attribution

This project was completed as part of a university distributed systems course for BUCS351.

The course staff provided the project specification, scaffolding code, APIs, and testing infrastructure. The implementation of the RAFT protocol—including leader election, log replication, heartbeat handling, state transitions, and consensus logic—was developed by me within the provided framework.
