Distributed Key-Value Store

A distributed key-value storage system built using Python, TCP sockets,
and multithreading.

1. Project Overview

The Distributed Key-Value Store is a distributed system that allows
clients to store, retrieve, and delete key-value pairs through a central
coordinator.

The system uses three storage nodes to maintain replicated data. If one
node fails, the remaining available nodes continue processing requests.
When the failed node comes back online, the coordinator automatically
detects its recovery and synchronizes its data using a snapshot from a
healthy node.

2. System Architecture

The system consists of the following components:

-   Client: Accepts user commands and communicates with the coordinator.
-   Coordinator: Handles client requests, manages replication, monitors
    node health, and coordinates recovery.
-   Storage Nodes: Store replicated key-value data.
-   Replication Manager: Manages data replication, version tracking,
    reads, and replica repair.
-   Failure Handler: Tracks node availability and failures.
-   Common Module: Contains shared configuration and TCP communication
    protocol.

Node Configuration

-   Coordinator: Port 8000
-   Node 1: Port 8001
-   Node 2: Port 8002
-   Node 3: Port 8003

3. Features

-   Distributed key-value storage
-   TCP socket-based communication
-   Multithreaded request handling
-   Replication across three storage nodes
-   Automatic node health monitoring
-   Node failure detection
-   Continued request processing through available nodes
-   Partial failure reporting
-   Automatic recovery of restarted nodes
-   Snapshot-based data synchronization
-   Version-based conflict detection and read repair
-   Persistent JSON-based storage

4. Technologies Used

-   Python
-   TCP Sockets
-   Multithreading
-   JSON
-   Git and GitHub

5. Project Structure

distributed-key-value-store/ | |– client/ | |– client.py | |– common/ |
|– config.py | |– protocol.py | |– coordinator/ | |– coordinator.py | |–
nodes/ | |– storage.py | |– storage_node.py | |– replication/ | |–
replication.py | |– failure_handler.py | |– data/ |– tests/ |–
benchmarks/ |– docs/ |– requirements.txt |– README.md

6. Installation and Setup

Prerequisites: - Python 3 - Git - VS Code or another Python IDE

Clone the repository:

git clone
https://github.com/fizzatulaisha/distributed-key-value-store.git cd
distributed-key-value-store

Install dependencies:

pip install -r requirements.txt

7. Running the System

Run each component in a separate terminal from the project root
directory.

Terminal 1 - Node 1:

python -m nodes.storage_node node1 8001

Terminal 2 - Node 2:

python -m nodes.storage_node node2 8002

Terminal 3 - Node 3:

python -m nodes.storage_node node3 8003

Terminal 4 - Coordinator:

python -m coordinator.coordinator

Terminal 5 - Client:

python -m client.client

8. Client Commands

The client supports the following operations:

-   SET key value: Store or update a value
-   GET key: Retrieve a value
-   DELETE key: Delete a key
-   STATUS: Display storage node availability
-   HELP: Display available commands
-   EXIT: Exit the client

Example:

SET city Lahore GET city STATUS DELETE city EXIT

9. Failure Handling and Recovery

The system continuously monitors the health of its storage nodes.

Node Failure:

1.  The coordinator detects the connection failure.
2.  The failed node is marked as unavailable.
3.  Requests continue to be processed by the remaining available nodes.
4.  The client receives a PARTIAL_FAILURE response when replication
    cannot reach every node.

Node Recovery:

1.  The coordinator detects that the node has restarted.
2.  It identifies a healthy source node.
3.  It retrieves a snapshot of the source node’s data.
4.  The snapshot is restored on the recovered node.
5.  The recovered node becomes synchronized with the source data.

This allows the system to synchronize updates written to healthy
replicas while a node was unavailable.

10. Data Persistence

Each storage node maintains its data in a separate JSON file inside the
data directory:

-   data/node1.json
-   data/node2.json
-   data/node3.json
-   data/coordinator_version.json

Stored data and version information persist across process restarts.

11. Limitations

-   The system uses three statically configured storage nodes.
-   A single coordinator manages the cluster.
-   Consensus and quorum-based replication are not implemented.
-   Requests cannot be processed if all storage nodes become
    unavailable.
-   Snapshot recovery assumes a healthy source node contains the latest
    required data.

12. Conclusion

This project demonstrates the fundamental concepts of distributed
storage, data replication, fault detection, partial failure handling,
persistent storage, and automatic node recovery using Python and TCP
socket communication.