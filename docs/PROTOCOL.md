# Distributed Key-Value Store
## Communication Protocol Specification

**Project:** Distributed Key-Value Store  
**Language:** Python 3  
**Communication:** TCP Sockets  
**Message Format:** JSON  
**Message Framing:** Newline-Delimited JSON (NDJSON)

---

# 1. Introduction

This document defines the communication protocol used by all components of our Distributed Key-Value Store.

The purpose of this protocol is to ensure that all team members develop their modules using the same request and response formats.

The system consists of four major components:

1. Client
2. Coordinator
3. Storage Nodes
4. Replication and Failure Handling

All components must follow this specification to ensure smooth integration.

# 2. System Architecture

The system follows a Coordinator-based architecture.

Client communicates with the Coordinator, and the Coordinator communicates with the Storage Nodes.

```text
                 CLIENT
                    |
                    | TCP / JSON
                    |
               COORDINATOR
                    |
          ---------------------
          |         |         |
        NODE 1    NODE 2    NODE 3
          |         |         |
        Data      Data      Data
```

The Coordinator acts as the central communication point between clients and storage nodes.

# 3. Network Configuration

All components initially run on the same computer using localhost.

| Component | Host | Port |
|---|---|---|
| Coordinator | 127.0.0.1 | 8000 |
| Storage Node 1 | 127.0.0.1 | 8001 |
| Storage Node 2 | 127.0.0.1 | 8002 |
| Storage Node 3 | 127.0.0.1 | 8003 |

These values are defined in `common/config.py`.

# 4. Communication Protocol

All communication takes place through TCP sockets.

Messages are exchanged in JSON format.

Each JSON message must end with a newline character (`\n`).

This newline acts as a message delimiter because TCP provides a continuous byte stream rather than separate messages.

Each connection will initially handle one request and one response.

## 4.1 Message Encoding

Messages must follow these steps:

1. Convert the Python dictionary into JSON.
2. Encode JSON into UTF-8 bytes.
3. Append a newline character.
4. Send the encoded message using the TCP socket.

The receiver reads data until it encounters the newline delimiter.

## 4.2 Maximum Message Size

The maximum permitted message size is 1 MB (1,048,576 bytes).

Messages exceeding this limit must be rejected.

# 5. Client-to-Coordinator Request Format

Every client request must contain the following fields:

| Field | Type | Required | Description |
|---|---|---|---|
| request_id | String | Yes | Unique identifier for the request |
| operation | String | Yes | SET, GET, or DELETE |
| key | String | Yes | Key to access in the store |
| value | Any JSON value | SET only | Value to store |

## 5.1 SET Operation

SET inserts a new key-value pair or updates an existing key.

Example:

```json
{
    "request_id": "req001",
    "operation": "SET",
    "key": "name",
    "value": "Fizza"
}
```

Expected behavior:

- Store the key-value pair.
- If the key already exists, update its value.
- Return a success or failure response.

## 5.2 GET Operation

GET retrieves the value associated with a key.

Example:

```json
{
    "request_id": "req002",
    "operation": "GET",
    "key": "name"
}
```

Expected behavior:

- Search for the requested key.
- Return the associated value if found.
- Return an appropriate error if the key does not exist.

## 5.3 DELETE Operation

DELETE removes a key-value pair.

Example:

```json
{
    "request_id": "req003",
    "operation": "DELETE",
    "key": "name"
}
```

Expected behavior:

- Remove the specified key.
- Return a success or failure response.

# 6. Request Validation

Before processing a request, the receiving component must validate it.

The following rules apply:

1. The request must be a valid JSON object.
2. `request_id` must be present and non-empty.
3. `operation` must be one of SET, GET, or DELETE.
4. `key` must be a non-empty string.
5. SET requests must contain a `value` field.
6. GET and DELETE requests do not require a `value` field.
7. Invalid requests must not be processed.

The common validation function is defined in:

`common/protocol.py`

# 7. Coordinator Responsibilities

The Coordinator is responsible for:

1. Listening for client connections on port 8000.
2. Receiving client requests.
3. Validating incoming requests.
4. Forwarding valid requests to the appropriate storage node or nodes.
5. Receiving responses from storage nodes.
6. Coordinating replicated operations with the replication module.
7. Returning the final response to the client.
8. Handling connection errors and unavailable nodes.
9. Maintaining the agreed write ordering policy.

The Coordinator must not directly manipulate the internal dictionaries of storage nodes.

# 8. Coordinator-to-Storage Node Communication

The Coordinator communicates with storage nodes through TCP sockets.

The initial request format remains the same as the client request format.

Example:

```json
{
    "request_id": "req001",
    "operation": "SET",
    "key": "name",
    "value": "Fizza"
}
```

The Coordinator sends requests to the node or nodes selected by the agreed replication policy.

Storage nodes must process the operation and return a response.

# 9. Storage Node Response Format

Every storage node response must contain:

| Field | Type | Description |
|---|---|---|
| request_id | String | Identifier of the original request |
| status | String | success or error |
| message | String | Description of the operation result |
| node_id | String | Identifier of the responding node |

For GET operations, a successful response must also contain a `value` field.

## 9.1 Successful SET Response

```json
{
    "request_id": "req001",
    "status": "success",
    "message": "Key stored successfully",
    "node_id": "node1"
}
```

## 9.2 Successful GET Response

```json
{
    "request_id": "req002",
    "status": "success",
    "message": "Key retrieved successfully",
    "node_id": "node1",
    "value": "Fizza"
}
```

## 9.3 Successful DELETE Response

```json
{
    "request_id": "req003",
    "status": "success",
    "message": "Key deleted successfully",
    "node_id": "node1"
}
```

## 9.4 Error Response

```json
{
    "request_id": "req004",
    "status": "error",
    "message": "Key not found",
    "node_id": "node1"
}
```

# 10. Coordinator-to-Client Response Format

The Coordinator returns a response to the client.

The response must contain:

| Field | Type | Description |
|---|---|---|
| request_id | String | Original request identifier |
| status | String | success or error |
| message | String | Result description |

For successful GET operations, the response must also contain `value`.

Example:

```json
{
    "request_id": "req002",
    "status": "success",
    "message": "Key retrieved successfully",
    "value": "Fizza"
}
```

If the operation fails, the Coordinator returns an appropriate error response.

# 11. Replication Policy

The system uses multiple storage nodes to maintain replicated copies of data.

The replication module is responsible for coordinating data replication.

Initial intended behavior:

1. A write request is received by the Coordinator.
2. The Coordinator forwards the write according to the replication policy.
3. The replication module coordinates the participating nodes.
4. Successful write acknowledgment is returned only after all configured replicas acknowledge the write.
5. If a required replica fails, the operation must not be reported as fully successful.

The exact replication factor, node selection strategy, retry behavior, and handling of partial writes must be agreed upon by the team and documented in the replication implementation.

A timeout does not prove that a node has permanently failed.

Replication alone does not guarantee strong consistency. The system must follow the agreed ordering and acknowledgment policy.

# 12. Concurrency and Write Ordering

The system must support multiple client requests.

The Coordinator will initially serialize write operations to maintain a consistent order of writes.

Storage nodes must use thread synchronization, such as `threading.Lock`, to protect shared in-memory data.

The implementation must avoid race conditions when multiple requests access or modify the same data.

# 13. Error Handling

The system must handle the following situations:

| Error | Expected Behavior |
|---|---|
| Invalid JSON | Reject the message |
| Missing required field | Reject the request |
| Invalid operation | Return an error |
| Empty key | Return an error |
| Key not found | Return an error |
| Node unavailable | Report node communication failure |
| Connection timeout | Handle timeout without assuming permanent failure |
| Message too large | Reject the message |
| Unexpected server error | Return a controlled error response |

Errors should not crash the entire system.

# 14. Common Module

The following shared files are used by all components.

## common/protocol.py

Contains:

- `send_message(sock, message)`
- `receive_message(sock)`
- `validate_request(message)`

These functions handle JSON encoding, decoding, message framing, and request validation.

## common/config.py

Contains:

- HOST
- COORDINATOR_PORT
- NODE_PORTS
- SOCKET_TIMEOUT
- MAX_MESSAGE_SIZE

All team members should import shared configuration values rather than hardcoding network settings.

# 15. Team Module Responsibilities

| Team Member | Responsibility | Files |
|---|---|---|
| Fizza | Client and Coordinator | `client/client.py`, `coordinator/coordinator.py` |
| Haiqa | Storage Nodes and Data Management | `nodes/storage.py`, `nodes/storage_node.py` |
| Bisma | Replication and Failure Handling | `replication/replication.py`, `replication/failure_handler.py` |
| Farwa | Testing and Benchmarking | `tests/`, `benchmarks/`, `results/` |

All members must follow this protocol when implementing their respective modules.

# 16. Integration Rules

To avoid integration problems:

1. All team members must follow the same request and response formats.
2. Shared protocol changes must be discussed before implementation.
3. No member should independently change common message fields without team agreement.
4. Modules should be developed on their assigned Git branches.
5. Completed modules must be submitted through Pull Requests.
6. Pull Requests must be reviewed and tested before merging.
7. Approved feature branches will be merged into the integration branch.
8. The complete system must be tested on the integration branch.
9. Only a tested and stable version should be merged into main.

# 17. Important Design Decisions

The following decisions are part of the initial implementation:

- Python 3 is used for implementation.
- TCP sockets are used for communication.
- JSON is used for message serialization.
- Newline-delimited JSON is used for message framing.
- Each initial connection handles one request and one response.
- Data is initially stored in memory using Python dictionaries.
- Storage nodes use locks to protect shared data.
- The Coordinator manages communication between clients and storage nodes.
- Replication is coordinated through a separate module.

Any future changes to these decisions must be discussed and approved by the team before implementation.

---

**End of Protocol Specification**