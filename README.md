# Asynchronous In-Memory Key-Value Database

An asynchronous TCP-based key-value database implemented in Rust.

## Overview

This project is an in-memory key-value database with snapshot-based persistence and a TCP client-server interface. It provides basic key-value operations while exploring systems programming concepts such as asynchronous concurrency, service coordination, data persistence, recovery mechanisms, and network communication.

The application uses Tokio to coordinate independent services responsible for database operations, file I/O, networking, and application lifecycle management.

Its primary functional components are:

- **Database Service** – Handles in-memory key-value operations and coordinates persistence requests.
- **Persistence Service** – Manages snapshot storage, periodic persistence, and startup recovery.
- **TCP Server** – Accepts client connections and forwards database commands for execution.
- **TCP Client** – Provides a terminal-based interface for interacting with the database.

These services are initialized and coordinated through a separate application management layer.

> Developed as an individual systems programming project.

## Demo

A brief demo of the core functionalities of the Asynchronous In-Memory Key-Value Database: key-value operations, concurrent client connections, snapshot-based persistence and database recovery.

[![Watch the demo](assets/demo_thumbnail.png)](https://youtu.be/dqj1yyD7lcg)

## Features

- In-memory key-value storage with GET, SET, and DEL operations.
- Snapshot-based persistence with configurable circular snapshot slots.
- Automatic periodic snapshot persistence.
- Startup recovery using snapshot and application lifecycle metadata.
- Explicit snapshot saving and loading.
- TCP client-server communication.
- Newline-delimited command framing and sequential request-response handling.
- Concurrent handling of independent TCP client connections.
- Dedicated terminal-based client.

## Table of Contents

- [System Architecture](#system-architecture)
- [Design Decisions](#design-decisions)
- [Persistence Workflow](#persistence-workflow)
- [Networking and Communication](#networking-and-communication)
- [Limitations and Future Improvements](#limitations-and-future-improvements)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)

## System Architecture

The application follows a service-oriented architecture built around Tokio's asynchronous runtime. Its functionality is divided into independent services responsible for database operations, persistence, networking, and application lifecycle management. These services communicate through asynchronous channels, allowing responsibilities to remain separated while coordinating operations across the application.

The application consists of the following primary components:

1. **Database Service (Mem)** – Maintains the in-memory key-value store, executes database commands, and coordinates read and write requests with the persistence service.
2. **Persistence Service (ArchiveIO)** – Handles snapshot serialization, file operations, and metadata management for persistence and recovery.
3. **Networking Service (Server)** – Manages TCP connections, receives client commands, handles request framing, and forwards commands to the database service.
4. **Application Coordination (TaskManager and Protocol)** – Initializes services, manages communication channels, coordinates multi-service operations, and handles application startup and shutdown.
5. **User Input Service (UserInput)** – Handles Ctrl+C signals and initiates the application shutdown process.

```mermaid
flowchart TD
    subgraph Application["Key-Value Database Application"]
        TM["TaskManager"]
        P["Protocol"]
        UI["UserInput"]
        DB["Mem - Database Service"]
        AIO["ArchiveIO - Persistence Service"]
        NET["Server - Networking Service"]

        TM -.->|Initializes and starts services| P
        TM -.-> UI
        TM -.-> DB
        TM -.-> AIO
        TM -.-> NET

        UI -->|Shutdown signal| P
        P -->|Shutdown event| NET
        P -->|Persistence coordination| DB

        NET <-->|Database requests and results| DB
        DB <-->|Persistence requests and results| AIO
    end
    Client["TCP Client"] <-->|TCP connection| NET
```
### Database Service (Mem)

The database service is responsible for maintaining the in-memory key-value store and executing database commands. It handles operations such as retrieving, inserting, and deleting entries, as well as requests to save and load database snapshots.

Mem acts as the central point for database operations. It processes commands received from the TCP server and coordinates with ArchiveIO when persistence operations are requested.

The service maintains the database state in memory and delegates file-related operations to the persistence service, keeping storage logic separate from database command execution.

### Persistence Service (ArchiveIO)

The persistence service handles file operations associated with database storage. It is responsible for serializing and writing database snapshots, reading stored snapshots during startup or explicit load requests, and maintaining the metadata required for snapshot management and recovery.

ArchiveIO operates independently of the database service and communicates with Mem through asynchronous channels. When a persistence operation is requested, Mem delegates the necessary data or read request to ArchiveIO, which performs the corresponding file operations and returns the result.

Separating persistence from database operations keeps file I/O concerns isolated from the in-memory storage and command execution logic.

### Networking Service (Server)

The networking service provides the TCP interface through which clients interact with the database. It listens for incoming connections, manages individual client sessions, and handles the framing and parsing of incoming commands.

Each client connection is handled independently, allowing multiple clients to connect to the server concurrently. Received commands are forwarded to the database service for execution, and the corresponding results are returned to the client through the same connection.

The server handles networking and communication concerns, leaving database command execution to Mem.

### Application Coordination (TaskManager and Protocol)

TaskManager is responsible for initializing the application components, establishing the communication channels between services, and managing their execution. It owns the primary channel senders and starts the individual services as asynchronous tasks.

Protocol coordinates operations that involve multiple services. It handles application lifecycle events, including startup coordination, periodic persistence requests, and shutdown. Rather than having individual services directly manage the application's lifecycle, Protocol coordinates these operations through the established communication channels.

This separation allows services to focus on their respective responsibilities while keeping application-wide coordination centralized.

### User Input Service (UserInput)

The user input service handles operating-system interrupt signals for application shutdown. It registers a Ctrl+C handler and forwards the resulting event to the application coordination layer.

When a shutdown signal is received, UserInput notifies Protocol, which coordinates the shutdown process across the running services, including the database, persistence, and networking services.

This keeps signal handling separate from application lifecycle management, allowing Protocol to handle the shutdown sequence.

## Design Decisions

Several architectural and implementation decisions shaped the development of this project. The following sections outline the reasoning behind some of the key choices.

### Asynchronous Service Coordination

The application uses Tokio to run its logical services asynchronously within a single application. Rather than coupling components through direct method calls, communication is coordinated through asynchronous channels.

This allows components to maintain separate responsibilities while interacting through defined events and requests. TaskManager handles initialization and channel ownership, while Protocol coordinates operations that involve multiple services.

### Separation of Database Operations and File I/O

The in-memory database and persistence logic are handled by separate services. Mem is responsible for maintaining database state and executing commands, while ArchiveIO handles snapshot serialization, file operations, and metadata management.

This separation keeps database operations independent of the underlying storage implementation and prevents file I/O concerns from becoming part of the database service's responsibilities.

### Snapshot-Based Persistence

The project uses periodic snapshots rather than append-only logging to preserve database state.

Snapshots provide a straightforward way to serialize and restore the entire in-memory dataset without having to replay a sequence of operations during recovery. To keep storage bounded, snapshots are maintained using a configurable set of circular slots, allowing older snapshots to be overwritten as new ones are created.

Append-only logging was left outside the initial implementation to keep the persistence mechanism focused on snapshot creation and recovery.

### TCP and Newline-Delimited Protocol

The networking layer uses TCP with a simple newline-delimited text protocol. TCP provides a persistent, ordered byte stream, while newline delimiters allow the application to identify individual commands without introducing a more complex message format.

The client follows a sequential request-response model, waiting for each command's response before sending the next one. This keeps communication straightforward while allowing independent client connections to be handled concurrently.

### Coordinated Application Shutdown

Application shutdown is coordinated centrally through Protocol rather than being managed independently by each service.

This allows the application to control the shutdown sequence, including stopping the networking service and requesting a final snapshot before terminating the remaining services. It also keeps lifecycle management separate from the individual responsibilities of the database, persistence, and networking components.

## Persistence Workflow

The database uses snapshot-based persistence to preserve its in-memory state across application restarts. Snapshots are stored as serialized files, with separate metadata maintained to track the current snapshot index and application lifecycle information.

The persistence workflow covers the creation of periodic snapshots, recovery of database state during startup, and the final persistence and reorganization of snapshots during shutdown.

### Snapshot Storage

Snapshots contain the current database state, represented as a key-value map, along with a timestamp indicating when the snapshot was created.

Rather than retaining an unlimited number of snapshots, the application uses a configurable set of circular snapshot slots. Each new snapshot is written to the next available slot, wrapping around to the first slot when the end is reached. This allows older snapshots to be overwritten while keeping storage bounded.

Snapshot metadata is maintained separately and includes the current snapshot index and application lifecycle information. This metadata helps the application identify the latest available snapshot and determine whether the previous shutdown completed its reindexing process successfully.

### Periodic Persistence

Automatic persistence is managed by a dedicated background task that periodically triggers snapshot operations. It is started after the initial database state has been loaded during application startup.

At each configured interval, the service notifies the application coordination layer, which forwards a persistence request to the database service. Mem then coordinates with ArchiveIO to write the current database state to the next circular snapshot slot.

This keeps periodic persistence separate from database command execution and file I/O, while allowing the snapshot interval to be configured independently.

### Startup Recovery

During startup, the persistence service determines which snapshot should be used to restore the database state.

The recovery process first examines the application lifecycle metadata to determine whether the previous shutdown completed its snapshot reindexing successfully. If the previous shutdown and snapshot reindexing were completed, the latest snapshot is expected to reside in the final circular slot. Otherwise, the recorded snapshot index is used as a fallback.

The service then examines snapshot timestamps to identify the most recent available snapshot and loads its contents into the database. Once the initial load is complete, the application coordination layer starts the periodic persistence service.

#### Recovery Process

```mermaid
flowchart TD
    A([Application startup]) --> B["Read application lifecycle metadata"]
    B --> C{"Was the previous shutdown<br/>and reindexing clean?"}

    C -->|Yes| D["Use the final snapshot slot<br/>as the expected latest slot"]
    C -->|No| E["Use the recorded snapshot index<br/>as the fallback"]

    D --> F["Examine snapshot timestamps"]
    E --> F

    F --> G["Determine the latest available snapshot"]
    G --> H["Load snapshot into Mem"]
    H --> I["Signal initial load completion"]
    I --> J["Start periodic persistence"]
    J --> K([Database ready])
```

This illustrates the high-level recovery sequence:
- Lifecycle metadata determines the initial snapshot index to use.
- Snapshot timestamps are then examined to identify the latest available snapshot.
- The selected snapshot is loaded before periodic persistence begins.

### Shutdown and Reindexing

When the application receives a shutdown request, Protocol coordinates the shutdown process across the running services. It notifies the Server to shut down and requests a final snapshot through the database service. Mem then coordinates with ArchiveIO to persist the latest in-memory state.

After the snapshot is written, the persistence service reorganizes the circular snapshot slots so that the latest snapshot occupies the final slot. This is performed in two phases: existing snapshot files are first renamed to temporary filenames using an offset based on the current snapshot index, then renamed again to their final slot names.

Once reindexing completes, the application lifecycle metadata is updated to indicate a clean shutdown. This allows the next startup to use the final slot as the expected location of the latest snapshot.
#### Snapshot Reindexing

The reindexing process uses a two-phase rename operation to move the latest snapshot to the final slot while preserving the relative order of the other snapshots.

```mermaid
flowchart TD
    A([Begin reindexing]) --> B["Calculate offset:<br/> (max_slots - 1) - current_index"]
    B --> C["Phase 1: Rename each snapshot<br/>to a temporary filename using the offset"]
    C --> D["Phase 2: Rename temporary files<br/>to their final slot filenames"]
    D --> E["Update metadata and mark<br/>reindexing as clean"]
    E --> F([Reindexing complete])
```

The two-phase approach avoids filename collisions when snapshot files need to be shifted into slots that are already occupied.

## Networking and Communication

The database exposes a TCP interface that allows external clients to connect and execute database commands. Communication uses a lightweight, newline-delimited text protocol over persistent TCP connections.

The networking layer is responsible for accepting client connections, framing incoming messages, forwarding commands to the database service, and returning execution results to clients.

### TCP Connection Handling

The server listens for incoming TCP connections on a configurable port. When a client connects, the server accepts the connection and spawns an independent asynchronous task to handle that client's session.

Each connection is managed independently, allowing multiple clients to communicate with the database concurrently. The server maintains these connection tasks and monitors their completion, while database operations are delegated to the Mem service.

A client connection can remain open across multiple request-response cycles, allowing clients to execute successive commands without establishing a new TCP connection for each operation.

### Message Framing and Parsing

TCP provides a continuous byte stream rather than preserving the boundaries of individual messages. A single read operation may therefore return only part of a command, multiple commands together, or a complete command.

To identify individual commands, the application uses newline-delimited message framing. Clients terminate each command with a newline character (`\n`), which the server uses as the message delimiter.

The server maintains an accumulation buffer for incoming data. As bytes are received, they are appended to the buffer, and complete newline-terminated messages are extracted for processing. Any incomplete message remains in the buffer until additional data arrives.

Once a complete message is extracted, it is decoded as UTF-8 and passed to the command parser, which converts the input into a database command. This allows command boundaries to be handled independently of how TCP divides the underlying byte stream.

### Request-Response Cycle

After a command is parsed, the server forwards it to the Mem service for execution. Each request includes a one-shot response channel, allowing the database service to return the result directly to the connection handler that submitted the command.

Mem processes the command and sends the corresponding result through the response channel. The server then writes the response to the client's TCP connection, terminating it with a newline character.

Communication follows a sequential request-response pattern: the client sends a command and waits for its response before sending the next command. This keeps command execution and response handling ordered within each client connection, while separate connections can continue operating concurrently.

### Connection and Shutdown Handling

A client can terminate its session by sending the `EXIT` command. The server handles this as a connection-level event, closing the client's session without affecting the database application or other connected clients.

The server also handles unexpected client disconnections. When a connection is closed by the client, the server detects the end of the TCP stream and terminates the corresponding connection task.

Application-level shutdown is handled separately. When the server process receives a Ctrl+C signal, UserInput notifies Protocol, which coordinates the shutdown sequence across the running services. This includes notifying the networking service to stop accepting connections and terminate active connection tasks, as well as requesting a final database snapshot before completing the shutdown process.

## Limitations and Future Improvements

The project focuses on exploring asynchronous systems programming, service coordination, persistence, and TCP communication. As a result, several aspects have been intentionally kept simple and remain outside its current scope.

### Limitations

- **Persistence reliability:** Snapshot data and metadata updates are not performed as a single atomic operation. Unexpected failures during writes or reindexing may therefore leave persistence state inconsistent.
- **Networking protocol:** The application uses a basic newline-delimited text protocol without authentication, encryption, or compatibility with established database protocols.
- **Message handling:** The server does not currently enforce a maximum command size, and malformed input handling is limited.
- **Connection management:** Active client tasks are aborted during application shutdown rather than being gracefully drained. The client also has limited handling for unexpected server disconnections.
- **Persistence strategy:** The application relies exclusively on snapshots. Append-only logging and other recovery mechanisms are not implemented.

### Future Improvements

Potential areas for further development include:

- Improving persistence reliability through atomic file operations and more robust recovery handling.
- Introducing bounded message sizes and stronger input validation.
- Adding authentication and encrypted client-server communication.
- Improving client-side connection monitoring and error handling.
- Exploring append-only logging to complement snapshot-based persistence.

## Project Structure

```text
.
├── devlog/                    # Development logs documenting the project's progress
│
├── src/
│   ├── bin/
│   │   └── client.rs          # TCP client binary
│   │
│   ├── archive_io.rs           # Snapshot persistence and recovery
│   ├── automatic_persistence.rs # Periodic snapshot scheduling
│   ├── command.rs              # Command representation and parsing
│   ├── file_handler.rs         # File handling abstractions
│   ├── file_op.rs              # File operation utilities
│   ├── main.rs                 # Application entry point
│   ├── mem.rs                  # In-memory database service
│   ├── server.rs               # TCP server and connection handling
│   ├── task_manager.rs         # Service initialization and coordination
│   └── user_input.rs           # Ctrl+C signal handling
│
├── .gitignore
├── Cargo.lock
└── Cargo.toml
```

The `src` directory contains the application implementation, with each module responsible for a distinct part of the system. The TCP client is maintained as a separate binary under `src/bin`.

The `devlog` directory contains chronological development notes documenting the project's implementation decisions and progress.

## Getting Started

### Prerequisites

The project requires the Rust toolchain and Cargo to build and run.

- [Rust](https://www.rust-lang.org/tools/install) (includes Cargo)

You can verify the installation with:

```bash
rustc --version
cargo --version
```

### Configuration

The application uses environment variables for configuration and loads values from a `.env` file in the project directory when available. Configuration variables are optional; the application falls back to the following defaults when they are not provided.

| Variable | Default | Description |
|---|---|---|
| `port` | `6739` | TCP port used by the server. |
| `max_archive_slots` | `3` | Number of circular snapshot slots. Values are constrained to the range of 3–253. |
| `snapshots_dir` | `archive/snapshots/` | Directory used to store snapshot files. |
| `metadata_path` | `archive/metadata/metadata.json` | Path to snapshot metadata. |
| `runtime_info_path` | `archive/metadata/runtime_info.json` | Path to application lifecycle metadata. |

The default snapshot persistence interval is 10 seconds.

A `.env` file can be used to override the defaults:

```env
port=6739
max_archive_slots=3
snapshots_dir=archive/snapshots/
metadata_path=archive/metadata/metadata.json
runtime_info_path=archive/metadata/runtime_info.json
```

The application creates the required persistence directories and files during initialization.

### Running the Server

Clone the repository and navigate to the project directory:

```bash
git clone https://github.com/swstk-p/mem_db.git
cd mem_db/
```

Build and start the database server:

```bash
cargo run --bin mem_db
```

By default, the server listens on `127.0.0.1:6739`. The port can be changed through the `port` environment variable.

The server remains running and accepts incoming client connections. Press `Ctrl+C` in the server terminal to initiate a coordinated application shutdown.

### Running the Client

Open a separate terminal in the project directory and start the client:

```bash
cargo run --bin client
```

The client connects to the server using the configured port and provides a terminal interface for executing database commands.

Once connected, you can enter commands and receive their responses directly in the terminal.

### Available Commands

The client supports the following database commands:

| Command | Syntax | Description |
|---|---|---|
| `SET` | `SET <key> <value>` | Inserts a new key-value pair or updates an existing entry. |
| `GET` | `GET <key>` | Retrieves the value associated with a key. |
| `DEL` | `DEL <key>` | Deletes the entry associated with a key. |
| `SAVE` | `SAVE` | Requests an explicit snapshot persistence operation. |
| `LOAD` | `LOAD` | Requests a snapshot load operation. |
| `EXIT` | `EXIT` | Closes the current client connection. |

#### Usage Examples

```text
SET username alice
OK: Set key successfully

GET username
OK: alice

SET username alice smith
OK: Set key successfully

GET username
OK: alice smith

DEL username
OK: Deleted key successfully

GET username
ERR: Key doesn't exist

SAVE
OK: Requested snapshot write

LOAD
OK: Requested snapshot read

EXIT
Closing connection...
```

The `SET` command treats the remaining input after the key as the value, allowing values to contain spaces.

`SAVE` and `LOAD` submit persistence requests to the database service. Their current responses indicate that the requests have been submitted; they do not necessarily indicate that the underlying file operation has completed.

`EXIT` terminates only the current client session. To shut down the database application, use `Ctrl+C` in the server terminal.
