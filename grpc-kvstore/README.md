# Distributed Key-Value Store with gRPC - Complete Tutorial

A beginner-friendly guide to understanding and implementing a distributed key-value store using gRPC in Go.

## 📚 Table of Contents

1. [What You'll Learn](#what-youll-learn)
2. [Core Concepts](#core-concepts)
3. [Prerequisites](#prerequisites)
4. [Project Structure](#project-structure)
5. [Installation & Setup](#installation--setup)
6. [Understanding the Code](#understanding-the-code)
7. [Running the System](#running-the-system)
8. [Testing Scenarios](#testing-scenarios)
9. [How It All Works Together](#how-it-all-works-together)
10. [Common Issues & Solutions](#common-issues--solutions)
11. [Further Learning](#further-learning)

---

## 🎓 What You'll Learn

By the end of this tutorial, you'll understand:

- What a **distributed system** is and why we need it
- What **gRPC** is and how it enables communication between services
- How to implement **data replication** across multiple servers
- How to handle **concurrent access** safely using mutexes
- How to build a **client-server architecture**
- Protocol Buffers (protobuf) for defining services

---

## 🧠 Core Concepts

### What is a Key-Value Store?

A key-value store is like a dictionary or map where you store data using a unique key:

```
Key        →    Value
"name"     →    "Adnan"
"age"      →    "25"
"city"     →    "Istanbul"
```

Think of it like a locker system: each locker (key) has a number, and inside is your stuff (value).

**Popular examples:** Redis, DynamoDB, etcd

### What is a Distributed System?

Instead of having ONE server that stores all data, we have MULTIPLE servers working together:

```
        Client
          |
    ---------------
    |      |      |
  Server Server Server
  (5001) (5002) (5003)
```

**Benefits:**
- **Availability:** If one server crashes, others keep working
- **Scalability:** Can handle more requests by adding servers
- **Reliability:** Data is backed up on multiple machines

### What is gRPC?

gRPC (Google Remote Procedure Call) is a way for programs to talk to each other over a network, like making a phone call between computers.

**Traditional way (HTTP/REST):**
```
Client: "Hey server, can you PUT /api/users with this JSON?"
Server: "Sure! Here's a JSON response"
```

**gRPC way:**
```
Client: server.Put(key, value)  // Looks like a normal function call!
Server: Returns Ack(success: true)
```

**Why gRPC?**
- **Fast:** Uses binary format (Protocol Buffers) instead of JSON
- **Type-safe:** Compiler checks if you're using correct data types
- **Streaming:** Can send continuous data streams
- **Multi-language:** Works with Go, Python, Java, C++, etc.

### What is Data Replication?

Replication means copying data to multiple servers:

```
Client sends: PUT "name" = "Adnan"
                    |
           Server 1 (receives)
                    |
        -------------------------
        |                       |
    Replicate to          Replicate to
    Server 2              Server 3
```

**Why replicate?**
- If Server 1 dies, Server 2 and 3 still have the data
- Ensures consistency across all nodes

### What is Concurrent Access & Mutex?

**Problem:** Multiple clients trying to read/write at the same time can cause data corruption:

```
Client A: Read "counter" = 5
Client B: Read "counter" = 5
Client A: Write "counter" = 6
Client B: Write "counter" = 6
Result: Should be 7, but it's 6! ❌
```

**Solution: Mutex (Mutual Exclusion Lock)**

A mutex is like a bathroom lock - only one person can use it at a time:

```go
mutex.Lock()        // Lock the door
store[key] = value  // Do your work
mutex.Unlock()      // Unlock the door
```

---

## 🛠 Prerequisites

### Required Software

1. **Go (Golang)** - Version 1.22 or higher
   ```bash
   # Check if installed
   go version
   
   # If not installed, download from: https://golang.org/dl/
   ```

2. **Protocol Buffers Compiler (protoc)**
   ```bash
   # macOS
   brew install protobuf
   
   # Linux
   sudo apt-get install protobuf-compiler
   
   # Windows
   # Download from: https://github.com/protocolbuffers/protobuf/releases
   
   # Verify installation
   protoc --version
   ```

3. **Go Plugins for Protoc**
   ```bash
   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
   
   # Add Go bin to PATH (if not already)
   export PATH="$PATH:$(go env GOPATH)/bin"
   ```

### Basic Knowledge Needed

- Basic programming concepts (variables, functions, loops)
- Understanding of maps/dictionaries
- Basic command line usage
- (Optional) Basic Go syntax - you'll learn as you go!

---

## 📁 Project Structure

```
assign2/
│
├── proto/
│   ├── kvstore.proto          # Service definition (the contract)
│   ├── kvstore.pb.go          # Auto-generated Go code for messages
│   └── kvstore_grpc.pb.go     # Auto-generated Go code for gRPC
│
├── server/
│   └── main.go                # Server implementation
│
├── client/
│   └── main.go                # Client CLI application
│
├── go.mod                     # Go module file (lists dependencies)
├── go.sum                     # Checksums for dependencies
└── README.md                  # This file!
```

**Key Files:**

- **`proto/kvstore.proto`**: The "contract" - defines what services exist and what data they exchange
- **`server/main.go`**: The brain of each server - handles requests, stores data, replicates to peers
- **`client/main.go`**: The interface for users to interact with the system

---

## 🚀 Installation & Setup

### Step 1: Clone/Navigate to Project

```bash
cd /path/to/assign2
```

### Step 2: Download Dependencies

```bash
go mod download
```

This downloads all required libraries (gRPC, protobuf, etc.)

### Step 3: Generate gRPC Code

```bash
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/kvstore.proto
```

**What does this do?**
- Reads `kvstore.proto` (human-readable service definition)
- Generates `kvstore.pb.go` (data structures in Go)
- Generates `kvstore_grpc.pb.go` (server/client interfaces in Go)

**You'll see:**
```
proto/
├── kvstore.proto          ← You wrote this
├── kvstore.pb.go          ← Generated
└── kvstore_grpc.pb.go     ← Generated
```

### Step 4: Verify Build

```bash
go build server/main.go
go build client/main.go
```

If no errors appear, you're ready! 🎉

---

## 🔍 Understanding the Code

### 1. Protocol Buffer Definition (`proto/kvstore.proto`)

```protobuf
syntax = "proto3";
package kvstore;
option go_package = "assign2/proto";

// Message definitions (data structures)
message KeyValue {
  string key = 1;      // Field number 1
  string value = 2;    // Field number 2
}

message Key {
  string key = 1;
}

message Value {
  string value = 1;
}

message Ack {
  bool success = 1;
}

message Empty {}

// Service definition (the API)
service KVStore {
  rpc Put(KeyValue) returns (Ack);           // Store a key-value
  rpc Get(Key) returns (Value);              // Get a value
  rpc List(Empty) returns (stream KeyValue); // Stream all pairs
  rpc Replicate(KeyValue) returns (Ack);     // Internal replication
}
```

**Breakdown:**

- **`syntax = "proto3"`**: We're using Protocol Buffers version 3
- **`message KeyValue`**: Like a struct in Go or class in Java
- **`string key = 1`**: The `1` is the field number (not the value!)
- **`service KVStore`**: Defines the API - what functions clients can call
- **`rpc Put(KeyValue) returns (Ack)`**: Remote Procedure Call - takes KeyValue, returns Ack
- **`stream KeyValue`**: Returns multiple KeyValue messages one by one

### 2. Server Implementation (`server/main.go`)

#### The Server Structure

```go
type KVStoreServer struct {
    pb.UnimplementedKVStoreServer  // Embedded for forward compatibility
    mu       sync.RWMutex           // Read-Write lock
    store    map[string]string      // The actual data storage
    port     string                 // This server's port (e.g., "5001")
    peers    []string               // Other servers' ports (e.g., ["5002", "5003"])
    peerConns []*grpc.ClientConn    // Connections to other servers
}
```

**Explanation:**

- **`sync.RWMutex`**: Allows multiple readers OR one writer at a time
  - Multiple clients can `Get` simultaneously
  - Only one client can `Put` at a time
  
- **`map[string]string`**: Simple in-memory storage
  - Real systems use databases, but this is great for learning!

- **`peerConns`**: Connections to other servers for replication

#### The Put Method (Write Operation)

```go
func (s *KVStoreServer) Put(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
    // Step 1: Store locally
    s.mu.Lock()                      // Acquire exclusive lock
    s.store[kv.Key] = kv.Value       // Write to local map
    s.mu.Unlock()                    // Release lock
    
    log.Printf("Stored locally: %s = %s", kv.Key, kv.Value)
    
    // Step 2: Replicate to all peers
    for i, conn := range s.peerConns {
        client := pb.NewKVStoreClient(conn)
        _, err := client.Replicate(context.Background(), kv)
        if err != nil {
            log.Printf("Warning: Failed to replicate to peer %s: %v", s.peers[i], err)
        } else {
            log.Printf("Replicated to peer at port %s", s.peers[i])
        }
    }
    
    return &pb.Ack{Success: true}, nil
}
```

**Flow:**
1. **Lock** → Write → **Unlock** (thread-safe)
2. Send `Replicate` RPC to each peer
3. Return success to client

**Important:** Even if replication fails, we acknowledge the client (this is a design choice - could be changed for stronger consistency)

#### The Get Method (Read Operation)

```go
func (s *KVStoreServer) Get(ctx context.Context, key *pb.Key) (*pb.Value, error) {
    s.mu.RLock()                     // Read lock (allows multiple readers)
    value, exists := s.store[key.Key]
    s.mu.RUnlock()                   // Release read lock
    
    if !exists {
        return &pb.Value{Value: ""}, nil  // Return empty string if not found
    }
    
    return &pb.Value{Value: value}, nil
}
```

**Why RLock?**
- Multiple clients can read at the same time
- Reads don't block other reads
- Reads block writes (and vice versa)

#### The List Method (Streaming)

```go
func (s *KVStoreServer) List(empty *pb.Empty, stream pb.KVStore_ListServer) error {
    s.mu.RLock()
    defer s.mu.RUnlock()  // Automatically unlock when function returns
    
    for key, value := range s.store {
        kv := &pb.KeyValue{
            Key:   key,
            Value: value,
        }
        if err := stream.Send(kv); err != nil {
            return err
        }
    }
    
    return nil
}
```

**Streaming:** Sends each key-value pair one at a time instead of building a huge list in memory.

#### The Replicate Method (Internal)

```go
func (s *KVStoreServer) Replicate(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
    s.mu.Lock()
    s.store[kv.Key] = kv.Value
    s.mu.Unlock()
    
    log.Printf("Replicated from peer: %s = %s", kv.Key, kv.Value)
    return &pb.Ack{Success: true}, nil
}
```

**Note:** This is called by OTHER servers, not by clients.

#### Starting the Server

```go
func main() {
    // Parse command-line arguments
    port := os.Args[1]              // "5001"
    peerPorts := strings.Split(os.Args[2], ",")  // ["5002", "5003"]
    
    // Create server instance
    server := NewKVStoreServer(port, peerPorts)
    
    // Start listening for connections
    lis, err := net.Listen("tcp", ":"+port)
    if err != nil {
        log.Fatalf("Failed to listen on port %s: %v", port, err)
    }
    
    // Create gRPC server
    grpcServer := grpc.NewServer()
    pb.RegisterKVStoreServer(grpcServer, server)
    
    // Connect to peers in background
    go func() {
        server.connectToPeers()
    }()
    
    log.Printf("Server listening on port %s", port)
    
    // Start serving (blocks forever)
    if err := grpcServer.Serve(lis); err != nil {
        log.Fatalf("Failed to serve: %v", err)
    }
}
```

### 3. Client Implementation (`client/main.go`)

#### Connecting to Server

```go
func main() {
    port := os.Args[1]  // Which server to connect to
    serverAddr := "localhost:" + port
    
    // Establish connection
    conn, err := grpc.Dial(
        serverAddr,
        grpc.WithTransportCredentials(insecure.NewCredentials()),  // No TLS (for simplicity)
    )
    if err != nil {
        log.Fatalf("Failed to connect to server at %s: %v", serverAddr, err)
    }
    defer conn.Close()  // Close when program exits
    
    client := pb.NewKVStoreClient(conn)
    
    // Start interactive loop...
}
```

#### The Interactive Loop

```go
reader := bufio.NewReader(os.Stdin)
for {
    fmt.Print("> ")
    input, err := reader.ReadString('\n')
    // Parse input...
    
    switch command {
    case "put":
        handlePut(client, key, value)
    case "get":
        handleGet(client, key)
    case "list":
        handleList(client)
    case "exit":
        return
    default:
        fmt.Println("Commands: put/get/list/exit")
    }
}
```

#### Put Handler

```go
func handlePut(client pb.KVStoreClient, key, value string) {
    kv := &pb.KeyValue{
        Key:   key,
        Value: value,
    }
    
    ack, err := client.Put(context.Background(), kv)
    if err != nil {
        fmt.Printf("Error: %v\n", err)
        return
    }
    
    if ack.Success {
        fmt.Println("Stored and replicated")
    }
}
```

#### Get Handler

```go
func handleGet(client pb.KVStoreClient, key string) {
    keyMsg := &pb.Key{Key: key}
    
    value, err := client.Get(context.Background(), keyMsg)
    if err != nil {
        fmt.Printf("Error: %v\n", err)
        return
    }
    
    fmt.Printf("%s = %s\n", key, value.Value)
}
```

#### List Handler (Receiving Stream)

```go
func handleList(client pb.KVStoreClient) {
    stream, err := client.List(context.Background(), &pb.Empty{})
    if err != nil {
        fmt.Printf("Error: %v\n", err)
        return
    }
    
    // Receive messages until stream ends
    for {
        kv, err := stream.Recv()
        if err == io.EOF {
            break  // Stream ended
        }
        if err != nil {
            fmt.Printf("Error receiving: %v\n", err)
            return
        }
        fmt.Printf("%s = %s\n", kv.Key, kv.Value)
    }
}
```

---

## 🏃 Running the System

### Step 1: Open 4 Terminal Windows

You'll need:
- 3 terminals for servers
- 1 terminal for client

### Step 2: Start Server 1

**Terminal 1:**
```bash
cd /path/to/assign2
go run server/main.go 5001 5002,5003
```

**Command breakdown:**
- `go run server/main.go`: Run the server program
- `5001`: This server's port
- `5002,5003`: Peer servers' ports (comma-separated, no spaces!)

**You should see:**
```
2024/10/27 10:00:00 Server listening on port 5001
2024/10/27 10:00:00 Peers: [5002 5003]
2024/10/27 10:00:00 Warning: Could not connect to peer 5002: ...
2024/10/27 10:00:00 Warning: Could not connect to peer 5003: ...
```

**Don't worry about the warnings!** The other servers aren't running yet.

### Step 3: Start Server 2

**Terminal 2:**
```bash
cd /path/to/assign2
go run server/main.go 5002 5001,5003
```

**You should see:**
```
2024/10/27 10:00:05 Server listening on port 5002
2024/10/27 10:00:05 Peers: [5001 5003]
2024/10/27 10:00:05 Connected to peer at port 5001
2024/10/27 10:00:05 Warning: Could not connect to peer 5003: ...
```

Notice: Server 2 successfully connected to Server 1! ✅

### Step 4: Start Server 3

**Terminal 3:**
```bash
cd /path/to/assign2
go run server/main.go 5003 5001,5002
```

**You should see:**
```
2024/10/27 10:00:10 Server listening on port 5003
2024/10/27 10:00:10 Peers: [5001 5002]
2024/10/27 10:00:10 Connected to peer at port 5001
2024/10/27 10:00:10 Connected to peer at port 5002
```

All servers are now connected! 🎉

### Step 5: Start the Client

**Terminal 4:**
```bash
cd /path/to/assign2
go run client/main.go 5001
```

**Command breakdown:**
- `5001`: Connect to server on port 5001 (you can use 5002 or 5003 too!)

**You should see:**
```
> 
```

You're now in the interactive client! Type commands here.

---

## 🧪 Testing Scenarios

### Scenario 1: Basic Operations

**In Client Terminal:**

```
> put name Adnan
Stored and replicated

> put age 25
Stored and replicated

> get name
name = Adnan

> get age
age = 25

> get city
city = 

> list
name = Adnan
age = 25
```

**What's happening in server terminals?**

**Server 1 (5001) logs:**
```
Stored locally: name = Adnan
Replicated to peer at port 5002
Replicated to peer at port 5003
Stored locally: age = 25
Replicated to peer at port 5002
Replicated to peer at port 5003
```

**Server 2 (5002) logs:**
```
Replicated from peer: name = Adnan
Replicated from peer: age = 25
```

**Server 3 (5003) logs:**
```
Replicated from peer: name = Adnan
Replicated from peer: age = 25
```

### Scenario 2: Testing Replication

Let's verify that all servers have the same data!

**Client 1 (connected to server 5001):**
```
> put color blue
Stored and replicated
```

**Now start a second client connected to a DIFFERENT server:**

**Terminal 5:**
```bash
go run client/main.go 5002  # Different server!
```

**Client 2 (connected to server 5002):**
```
> get color
color = blue
```

**Success!** 🎉 Data written to server 5001 is available on server 5002!

**Try on server 5003:**

**Terminal 6:**
```bash
go run client/main.go 5003
```

```
> list
name = Adnan
age = 25
color = blue
```

All three servers have identical data!

### Scenario 3: Testing Invalid Commands

```
> hello
Commands: put/get/list/exit

> get
Usage: get <key>

> put name
Usage: put <key> <value>

> put city Istanbul Ankara
Stored and replicated

> get city
city = Istanbul Ankara
```

Note: Values can have spaces - everything after the key is treated as the value!

### Scenario 4: Simulating Server Failure

**What happens if a server crashes?**

1. **Kill Server 3** (Press Ctrl+C in Terminal 3)

2. **In Client:**
```
> put status online
Stored and replicated
```

**Server 1 logs:**
```
Stored locally: status = online
Replicated to peer at port 5002
Warning: Failed to replicate to peer 5003: connection refused
```

**The client still gets "Stored and replicated"** because:
- Server 1 stored it locally ✅
- Server 2 received it ✅
- Server 3 failed ❌ (but we log a warning)

3. **Restart Server 3:**
```bash
go run server/main.go 5003 5001,5002
```

4. **Check Server 3:**
```bash
go run client/main.go 5003
> list
name = Adnan
age = 25
color = blue
# "status" is MISSING!
```

**Why?** Server 3 was down when "status" was written. Our system doesn't backfill missing data (this is a learning project - real systems handle this with sync mechanisms).

---

## 🔄 How It All Works Together

### Complete Flow Diagram

```
┌─────────────────────────────────────────────────────────────┐
│ Client writes: PUT "name" = "Adnan"                         │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
        ┌────────────────────────┐
        │   Server 1 (Port 5001) │ ◄── Client connects here
        │                        │
        │ 1. Lock mutex          │
        │ 2. store["name"]="Adnan"
        │ 3. Unlock mutex        │
        └───────┬────────────────┘
                │
                │ Send Replicate() RPC
                │
        ┌───────┴─────────────────────┐
        │                             │
        ▼                             ▼
┌──────────────────┐        ┌──────────────────┐
│ Server 2 (5002)  │        │ Server 3 (5003)  │
│                  │        │                  │
│ Replicate()      │        │ Replicate()      │
│ called           │        │ called           │
│                  │        │                  │
│ 1. Lock mutex    │        │ 1. Lock mutex    │
│ 2. store["name"] │        │ 2. store["name"] │
│    = "Adnan"     │        │    = "Adnan"     │
│ 3. Unlock mutex  │        │ 3. Unlock mutex  │
│ 4. Return Ack    │        │ 4. Return Ack    │
└──────────────────┘        └──────────────────┘
        │                             │
        └─────────────┬───────────────┘
                      │
                      ▼
        ┌────────────────────────┐
        │   Server 1 (Port 5001) │
        │                        │
        │ All replications done  │
        │ Return Ack to client   │
        └────────┬───────────────┘
                 │
                 ▼
┌────────────────────────────────────┐
│ Client receives:                   │
│ "Stored and replicated"            │
└────────────────────────────────────┘
```

### Reading Data

```
┌─────────────────────────────────────┐
│ Client reads: GET "name"            │
└────────────┬────────────────────────┘
             │
             ▼
   ┌──────────────────┐
   │ Server 2 (5002)  │ ◄── Client connects here
   │                  │
   │ 1. RLock mutex   │ (Allows multiple readers)
   │ 2. value =       │
   │    store["name"] │
   │ 3. RUnlock mutex │
   └─────────┬────────┘
             │
             ▼
   ┌────────────────────┐
   │ Return "Adnan"     │
   └─────────┬──────────┘
             │
             ▼
┌────────────────────────┐
│ Client displays:       │
│ name = Adnan           │
└────────────────────────┘
```

**Key Point:** GET only reads from the local server - no communication with peers needed!

---

## 🚨 Common Issues & Solutions

### Issue 1: "protoc: command not found"

**Problem:** Protocol Buffers compiler not installed.

**Solution:**
```bash
# macOS
brew install protobuf

# Linux (Ubuntu/Debian)
sudo apt-get install protobuf-compiler

# Verify
protoc --version
```

### Issue 2: "protoc-gen-go: program not found"

**Problem:** Go plugins for protoc not installed or not in PATH.

**Solution:**
```bash
# Install plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Add to PATH (add to ~/.bashrc or ~/.zshrc for permanent)
export PATH="$PATH:$(go env GOPATH)/bin"

# Verify
which protoc-gen-go
which protoc-gen-go-grpc
```

### Issue 3: "could not import assign2/proto"

**Problem:** Proto files not generated.

**Solution:**
```bash
cd /path/to/assign2
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/kvstore.proto

# Verify files exist
ls proto/
# Should see: kvstore.proto, kvstore.pb.go, kvstore_grpc.pb.go
```

### Issue 4: "bind: address already in use"

**Problem:** Port is already being used (maybe you started a server twice).

**Solution:**
```bash
# Find process using the port
lsof -i :5001

# Kill the process
kill -9 <PID>

# Or use a different port
go run server/main.go 5004 5005,5006
```

### Issue 5: "connection refused" warnings

**Problem:** Trying to connect to servers that aren't running yet.

**Solution:** This is normal! Just make sure you start all three servers. The warnings will stop once all servers are running.

### Issue 6: Client hangs or doesn't respond

**Problem:** Server isn't running or firewall blocking connections.

**Solution:**
```bash
# Test if server is listening
telnet localhost 5001

# Or use netcat
nc -zv localhost 5001

# Check firewall settings (macOS)
sudo /usr/libexec/ApplicationFirewall/socketfilterfw --getglobalstate
```

---

## 📚 Further Learning

### Concepts to Explore Next

1. **Consistency Models**
   - Strong consistency (all nodes see the same data immediately)
   - Eventual consistency (nodes sync over time)
   - CAP theorem (Consistency, Availability, Partition tolerance)

2. **Fault Tolerance**
   - Leader election (Raft, Paxos algorithms)
   - Quorum-based replication
   - Data sync after failures

3. **Performance Optimization**
   - Connection pooling
   - Async replication
   - Caching strategies
   - Load balancing

4. **Production Concerns**
   - TLS/SSL for secure communication
   - Authentication & authorization
   - Monitoring & observability
   - Persistent storage (databases)

### Recommended Resources

**gRPC:**
- [Official gRPC Documentation](https://grpc.io/docs/)
- [gRPC Go Tutorial](https://grpc.io/docs/languages/go/quickstart/)

**Distributed Systems:**
- [Designing Data-Intensive Applications](https://dataintensive.net/) by Martin Kleppmann
- [MIT 6.824: Distributed Systems](https://pdos.csail.mit.edu/6.824/)

**Go Concurrency:**
- [Go Tour - Concurrency](https://go.dev/tour/concurrency/1)
- [Go by Example - Mutexes](https://gobyexample.com/mutexes)

**Protocol Buffers:**
- [Protocol Buffers Guide](https://protobuf.dev/getting-started/gotutorial/)

### Exercises to Try

1. **Add Delete Operation**
   - Add a `Delete(Key)` RPC to the proto file
   - Implement it in server (with replication)
   - Add "delete" command to client

2. **Add Timestamps**
   - Track when each key was last updated
   - Show timestamps in "list" command

3. **Better Error Handling**
   - Require all replications to succeed before acknowledging
   - Return proper errors to client if replication fails

4. **Persistent Storage**
   - Save data to a file on each server
   - Load data when server restarts

5. **Health Checks**
   - Add a `Health()` RPC
   - Client can check if server is alive

6. **Metrics**
   - Count number of Put/Get/List operations
   - Add "stats" command to show metrics

---

## 🎯 Key Takeaways

After completing this project, you now understand:

✅ **Distributed Systems:** Multiple servers working together for reliability

✅ **gRPC:** Fast, type-safe communication between services using Protocol Buffers

✅ **Data Replication:** Copying data across servers for fault tolerance

✅ **Concurrency Control:** Using mutexes to prevent data corruption

✅ **Client-Server Architecture:** Separation of concerns between UI and backend

✅ **Streaming:** Sending continuous data streams efficiently

---

## 🤝 Contributing & Questions

This is a learning project! Feel free to:
- Experiment with the code
- Break things and fix them
- Add new features
- Ask questions

**Good luck on your distributed systems journey!** 🚀

---

## 📄 License

This is a teaching project. Feel free to use it for learning purposes.

---

## 🎓 Appendix: Quick Command Reference

### Generate Proto Files
```bash
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/kvstore.proto
```

### Start Servers
```bash
# Terminal 1
go run server/main.go 5001 5002,5003

# Terminal 2
go run server/main.go 5002 5001,5003

# Terminal 3
go run server/main.go 5003 5001,5002
```

### Start Client
```bash
go run client/main.go 5001  # or 5002, or 5003
```

### Client Commands
```
put <key> <value>    # Store data
get <key>            # Retrieve data
list                 # Show all data
exit                 # Quit client
```

### Useful Go Commands
```bash
go mod download      # Download dependencies
go mod tidy          # Clean up dependencies
go build             # Compile
go run               # Compile and run
go fmt               # Format code
```

---

**Happy Learning!** 🎉
