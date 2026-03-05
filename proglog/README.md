# ProgLog - A Simple Commit Log Service

A distributed commit log implementation in Go that provides a HTTP REST API for storing and retrieving records. This project implements a basic append-only log with offset-based access, similar to systems like Apache Kafka.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Execution Pipeline](#execution-pipeline)
- [Installation](#installation)
- [Usage](#usage)
- [API Endpoints](#api-endpoints)
- [Code Examples](#code-examples)

## Overview

ProgLog is a simple commit log service that allows you to:
- **Append records** to an in-memory log (produce)
- **Read records** by their offset (consume)
- **List all records** in the log
- **Clear all records** from the log

Each record is assigned a sequential offset starting from 0, ensuring ordered and deterministic access to stored data.

## Features

- ✅ Thread-safe operations using mutex locks
- ✅ RESTful HTTP API
- ✅ JSON-based request/response format
- ✅ Offset-based record retrieval
- ✅ In-memory storage
- ✅ Simple and lightweight

## Architecture

The project is structured as follows:

```
proglog/
├── cmd/
│   └── server/
│       └── main.go          # Entry point for the server
├── internal/
│   └── server/
│       ├── http.go          # HTTP server and handlers
│       └── log.go           # Core log implementation
├── go.mod                   # Go module dependencies
└── go.sum                   # Dependency checksums
```

### Core Components

#### 1. Log Structure (`internal/server/log.go`)

```go
type Log struct {
    mu      sync.Mutex
    records []Record
}

type Record struct {
    Value  []byte `json:"value"`
    Offset uint64 `json:"offset"`
}
```

The `Log` struct provides thread-safe append and read operations:

```go
func (c *Log) Append(record Record) (uint64, error) {
    c.mu.Lock()
    defer c.mu.Unlock()
    
    record.Offset = uint64(len(c.records))
    c.records = append(c.records, record)
    return record.Offset, nil
}

func (c *Log) Read(offset uint64) (Record, error) {
    c.mu.Lock()
    defer c.mu.Unlock()
    
    if offset >= uint64(len(c.records)) {
        return Record{}, ErrOffsetNotFound
    }
    return c.records[offset], nil
}
```

#### 2. HTTP Server (`internal/server/http.go`)

The HTTP server uses the Gorilla Mux router and provides REST endpoints:

```go
func NewHTTPServer(addr string) *http.Server {
    httpsrv := newHTTPServer()
    r := mux.NewRouter()
    r.HandleFunc("/", httpsrv.handleProduce).Methods("POST")
    r.HandleFunc("/", httpsrv.handleConsume).Methods("GET")
    r.HandleFunc("/records", httpsrv.handleListRecords).Methods("GET")
    r.HandleFunc("/records", httpsrv.handleClearRecords).Methods("DELETE")
    
    return &http.Server{
        Addr:    addr,
        Handler: r,
    }
}
```

## Execution Pipeline

This section explains the step-by-step execution flow when you run the code, showing which code segments execute in which order.

### 1. Server Startup Pipeline

When you run `go run cmd/server/main.go`, here's the execution flow:

**Step 1: Entry Point (`cmd/server/main.go`)**
```go
func main() {
    srv := server.NewHTTPServer(":8080")  // ← Execution starts here
    log.Fatal(srv.ListenAndServe())        // ← Server starts listening
}
```

**Step 2: HTTP Server Initialization (`internal/server/http.go`)**
```go
func NewHTTPServer(addr string) *http.Server {
    httpsrv := newHTTPServer()  // ← Step 2a: Create httpServer instance
    r := mux.NewRouter()        // ← Step 2b: Create router
    
    // Step 2c: Register route handlers
    r.HandleFunc("/", httpsrv.handleProduce).Methods("POST")
    r.HandleFunc("/", httpsrv.handleConsume).Methods("GET")
    r.HandleFunc("/records", httpsrv.handleListRecords).Methods("GET")
    r.HandleFunc("/records", httpsrv.handleClearRecords).Methods("DELETE")
    
    return &http.Server{       // ← Step 2d: Return configured server
        Addr:    addr,
        Handler: r,
    }
}
```

**Step 3: HTTP Server Instance Creation (`internal/server/http.go`)**
```go
func newHTTPServer() *httpServer {
    return &httpServer{
        Log: NewLog(),  // ← Step 3a: Create new Log instance
    }
}
```

**Step 4: Log Initialization (`internal/server/log.go`)**
```go
func NewLog() *Log {
    return &Log{}  // ← Step 4: Returns empty log with initialized mutex
}
```

**Step 5: Server Listens (`cmd/server/main.go`)**
```go
log.Fatal(srv.ListenAndServe())  // ← Step 5: Blocks here, waiting for requests
```

**Visual Flow:**
```
main() 
  → NewHTTPServer(":8080")
    → newHTTPServer()
      → NewLog()  [creates empty Log with mutex]
    → mux.NewRouter()  [creates router]
    → Register 4 route handlers
    → Return http.Server{Addr: ":8080", Handler: router}
  → ListenAndServe()  [blocks, waiting for HTTP requests]
```

---

### 2. Produce Request Pipeline (POST /)

When a client sends `POST /` with a record, here's the execution flow:

**Step 1: HTTP Request Arrives**
```
Client sends: POST http://localhost:8080/
Body: {"record": {"value": "SGVsbG8gV29ybGQ="}}
```

**Step 2: Router Matches Request (`internal/server/http.go`)**
```go
// Gorilla Mux router matches:
r.HandleFunc("/", httpsrv.handleProduce).Methods("POST")
// → Calls httpsrv.handleProduce(w, r)
```

**Step 3: Handler Execution (`internal/server/http.go:48-65`)**
```go
func (s *httpServer) handleProduce(w http.ResponseWriter, r *http.Request) {
    // Step 3a: Decode JSON request body
    var req ProduceRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest)
        return  // ← Exit if JSON invalid
    }
    
    // Step 3b: Append record to log
    off, err := s.Log.Append(req.Record)  // ← Calls Log.Append()
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return  // ← Exit if append fails
    }
    
    // Step 3c: Create response
    res := ProduceResponse{Offset: off}
    
    // Step 3d: Encode and send JSON response
    if err := json.NewEncoder(w).Encode(res); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
    }
}
```

**Step 4: Log Append Operation (`internal/server/log.go:17-24`)**
```go
func (c *Log) Append(record Record) (uint64, error) {
    c.mu.Lock()              // ← Step 4a: Acquire mutex lock
    defer c.mu.Unlock()      // ← Step 4b: Schedule unlock on return
    
    // Step 4c: Calculate offset (current length = next offset)
    record.Offset = uint64(len(c.records))
    
    // Step 4d: Append record to slice
    c.records = append(c.records, record)
    
    // Step 4e: Return offset
    return record.Offset, nil
    // ← Mutex automatically unlocked here via defer
}
```

**Visual Flow:**
```
HTTP Request (POST /)
  → Router matches route
    → handleProduce(w, r)
      → json.NewDecoder().Decode()  [parse JSON]
      → s.Log.Append(req.Record)
        → c.mu.Lock()  [acquire lock]
        → record.Offset = len(records)  [calculate offset]
        → records.append(record)  [store record]
        → return offset
        → c.mu.Unlock()  [release lock]
      → Create ProduceResponse{Offset: offset}
      → json.NewEncoder().Encode()  [send JSON response]
  → HTTP Response: {"offset": 0}
```

---

### 3. Consume Request Pipeline (GET /)

When a client sends `GET /` with an offset, here's the execution flow:

**Step 1: HTTP Request Arrives**
```
Client sends: GET http://localhost:8080/
Body: {"offset": 0}
```

**Step 2: Router Matches Request (`internal/server/http.go`)**
```go
// Gorilla Mux router matches:
r.HandleFunc("/", httpsrv.handleConsume).Methods("GET")
// → Calls httpsrv.handleConsume(w, r)
```

**Step 3: Handler Execution (`internal/server/http.go:67-88`)**
```go
func (s *httpServer) handleConsume(w http.ResponseWriter, r *http.Request) {
    // Step 3a: Decode JSON request body
    var req ConsumeRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        http.Error(w, err.Error(), http.StatusBadRequest)
        return  // ← Exit if JSON invalid
    }
    
    // Step 3b: Read record from log
    record, err := s.Log.Read(req.Offset)  // ← Calls Log.Read()
    
    // Step 3c: Handle errors
    if err == ErrOffsetNotFound {
        http.Error(w, err.Error(), http.StatusNotFound)
        return  // ← Exit if offset not found
    }
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return  // ← Exit on other errors
    }
    
    // Step 3d: Create response
    res := ConsumeResponse{Record: record}
    
    // Step 3e: Encode and send JSON response
    if err := json.NewEncoder(w).Encode(res); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
    }
}
```

**Step 4: Log Read Operation (`internal/server/log.go:26-34`)**
```go
func (c *Log) Read(offset uint64) (Record, error) {
    c.mu.Lock()              // ← Step 4a: Acquire mutex lock
    defer c.mu.Unlock()      // ← Step 4b: Schedule unlock on return
    
    // Step 4c: Validate offset
    if offset >= uint64(len(c.records)) {
        return Record{}, ErrOffsetNotFound  // ← Return error if invalid
    }
    
    // Step 4d: Return record at offset
    return c.records[offset], nil
    // ← Mutex automatically unlocked here via defer
}
```

**Visual Flow:**
```
HTTP Request (GET /)
  → Router matches route
    → handleConsume(w, r)
      → json.NewDecoder().Decode()  [parse JSON]
      → s.Log.Read(req.Offset)
        → c.mu.Lock()  [acquire lock]
        → Check if offset >= len(records)
          → If yes: return ErrOffsetNotFound
          → If no: return records[offset]
        → c.mu.Unlock()  [release lock]
      → Check error type
        → If ErrOffsetNotFound: HTTP 404
        → If other error: HTTP 500
        → If no error: Create ConsumeResponse
      → json.NewEncoder().Encode()  [send JSON response]
  → HTTP Response: {"record": {"value": "...", "offset": 0}}
```

---

### 4. List Records Pipeline (GET /records)

When a client sends `GET /records`, here's the execution flow:

**Step 1: HTTP Request Arrives**
```
Client sends: GET http://localhost:8080/records
```

**Step 2: Router Matches Request (`internal/server/http.go`)**
```go
// Gorilla Mux router matches:
r.HandleFunc("/records", httpsrv.handleListRecords).Methods("GET")
// → Calls httpsrv.handleListRecords(w, r)
```

**Step 3: Handler Execution (`internal/server/http.go:90-107`)**
```go
func (s *httpServer) handleListRecords(w http.ResponseWriter, r *http.Request) {
    // Step 3a: Acquire lock directly (not through Log method)
    s.Log.mu.Lock()
    defer s.Log.mu.Unlock()
    
    // Step 3b: Create a copy of records slice
    records := make([]Record, len(s.Log.records))
    copy(records, s.Log.records)  // ← Prevents race conditions
    
    // Step 3c: Create response struct
    res := struct {
        Records []Record `json:"records"`
    }{
        Records: records,
    }
    
    // Step 3d: Encode and send JSON response
    if err := json.NewEncoder(w).Encode(res); err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
    }
    // ← Mutex automatically unlocked here via defer
}
```

**Visual Flow:**
```
HTTP Request (GET /records)
  → Router matches route
    → handleListRecords(w, r)
      → s.Log.mu.Lock()  [acquire lock]
      → make([]Record, len(records))  [allocate slice]
      → copy(records, s.Log.records)  [copy data]
      → Create response struct
      → json.NewEncoder().Encode()  [send JSON response]
      → s.Log.mu.Unlock()  [release lock]
  → HTTP Response: {"records": [...]}
```

---

### 5. Clear Records Pipeline (DELETE /records)

When a client sends `DELETE /records`, here's the execution flow:

**Step 1: HTTP Request Arrives**
```
Client sends: DELETE http://localhost:8080/records
```

**Step 2: Router Matches Request (`internal/server/http.go`)**
```go
// Gorilla Mux router matches:
r.HandleFunc("/records", httpsrv.handleClearRecords).Methods("DELETE")
// → Calls httpsrv.handleClearRecords(w, r)
```

**Step 3: Handler Execution (`internal/server/http.go:109-118`)**
```go
func (s *httpServer) handleClearRecords(w http.ResponseWriter, r *http.Request) {
    // Step 3a: Acquire lock directly
    s.Log.mu.Lock()
    defer s.Log.mu.Unlock()
    
    // Step 3b: Reset records to empty slice
    s.Log.records = []Record{}  // ← Clear all records
    
    // Step 3c: Send 200 OK response (no body)
    w.WriteHeader(http.StatusOK)
    // ← Mutex automatically unlocked here via defer
}
```

**Visual Flow:**
```
HTTP Request (DELETE /records)
  → Router matches route
    → handleClearRecords(w, r)
      → s.Log.mu.Lock()  [acquire lock]
      → s.Log.records = []Record{}  [clear slice]
      → w.WriteHeader(200)  [send status]
      → s.Log.mu.Unlock()  [release lock]
  → HTTP Response: 200 OK (no body)
```

---

### Complete Request-Response Cycle Example

Here's a complete example showing the full pipeline for a produce-then-consume operation:

```
┌─────────────────────────────────────────────────────────────┐
│ 1. SERVER STARTUP                                            │
├─────────────────────────────────────────────────────────────┤
│ main()                                                       │
│   → NewHTTPServer(":8080")                                  │
│     → newHTTPServer() → NewLog() → returns &Log{}           │
│     → mux.NewRouter()                                        │
│     → Register 4 handlers                                    │
│   → ListenAndServe() [BLOCKS, waiting for requests]         │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│ 2. CLIENT SENDS: POST / {"record": {"value": "SGVsbG8="}}   │
├─────────────────────────────────────────────────────────────┤
│ Router → handleProduce()                                    │
│   → json.Decoder.Decode() → ProduceRequest{Record: {...}}   │
│   → s.Log.Append(record)                                    │
│     → mu.Lock()                                             │
│     → offset = len(records) = 0                             │
│     → records.append(record)                                │
│     → return offset = 0                                     │
│     → mu.Unlock()                                           │
│   → ProduceResponse{Offset: 0}                              │
│   → json.Encoder.Encode() → {"offset": 0}                  │
│ Response: {"offset": 0}                                     │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│ 3. CLIENT SENDS: GET / {"offset": 0}                        │
├─────────────────────────────────────────────────────────────┤
│ Router → handleConsume()                                    │
│   → json.Decoder.Decode() → ConsumeRequest{Offset: 0}      │
│   → s.Log.Read(0)                                           │
│     → mu.Lock()                                             │
│     → Check: 0 < len(records)? Yes                          │
│     → return records[0]                                       │
│     → mu.Unlock()                                           │
│   → ConsumeResponse{Record: {...}}                          │
│   → json.Encoder.Encode() → {"record": {...}}               │
│ Response: {"record": {"value": "SGVsbG8=", "offset": 0}}   │
└─────────────────────────────────────────────────────────────┘
```

### Key Execution Points

1. **Mutex Locking**: Every operation that accesses `c.records` acquires a lock first to ensure thread safety
2. **Defer Unlock**: All mutex locks use `defer c.mu.Unlock()` to ensure locks are always released, even if an error occurs
3. **Offset Calculation**: Offsets are calculated as `len(records)` before appending, ensuring sequential numbering starting from 0
4. **Error Handling**: Each handler checks for errors at multiple points and returns appropriate HTTP status codes
5. **JSON Encoding/Decoding**: All request/response data is serialized/deserialized using Go's `encoding/json` package

## Installation

### Prerequisites

- Go 1.25.2 or higher
- Git

### Steps

1. Clone the repository:
```bash
git clone https://github.com/omerGuler1/proglog.git
cd proglog
```

2. Install dependencies:
```bash
go mod download
```

3. Build the server:
```bash
go build -o server ./cmd/server
```

4. Run the server:
```bash
./server
```

Or run directly:
```bash
go run cmd/server/main.go
```

The server will start on `http://localhost:8080`

## Usage

### Starting the Server

```go
package main

import (
    "log"
    "github.com/omerGuler1/proglog/internal/server"
)

func main() {
    srv := server.NewHTTPServer(":8080")
    log.Fatal(srv.ListenAndServe())
}
```

## API Endpoints

### 1. Produce (Append a Record)

**Endpoint:** `POST /`

**Request Body:**
```json
{
  "record": {
    "value": "SGVsbG8gV29ybGQ="
  }
}
```

**Response:**
```json
{
  "offset": 0
}
```

### 2. Consume (Read a Record)

**Endpoint:** `GET /`

**Request Body:**
```json
{
  "offset": 0
}
```

**Response:**
```json
{
  "record": {
    "value": "SGVsbG8gV29ybGQ=",
    "offset": 0
  }
}
```

### 3. List All Records

**Endpoint:** `GET /records`

**Response:**
```json
{
  "records": [
    {
      "value": "SGVsbG8gV29ybGQ=",
      "offset": 0
    },
    {
      "value": "Rm9vIEJhcg==",
      "offset": 1
    }
  ]
}
```

### 4. Clear All Records

**Endpoint:** `DELETE /records`

**Response:** `200 OK` (no body)

## Code Examples

### Example 1: Producing Records Using cURL

```bash
# Produce a record (value is base64 encoded "Hello World")
curl -X POST http://localhost:8080/ \
  -H "Content-Type: application/json" \
  -d '{"record": {"value": "SGVsbG8gV29ybGQ="}}'

# Response: {"offset":0}
```

### Example 2: Consuming Records Using cURL

```bash
# Consume the record at offset 0
curl -X GET http://localhost:8080/ \
  -H "Content-Type: application/json" \
  -d '{"offset": 0}'

# Response: {"record":{"value":"SGVsbG8gV29ybGQ=","offset":0}}
```

### Example 3: List All Records Using cURL

```bash
# List all records
curl -X GET http://localhost:8080/records

# Response: {"records":[{"value":"SGVsbG8gV29ybGQ=","offset":0}]}
```

### Example 4: Clear All Records Using cURL

```bash
# Clear all records
curl -X DELETE http://localhost:8080/records

# Response: 200 OK
```

### Example 5: Using the Log Programmatically in Go

```go
package main

import (
    "encoding/json"
    "fmt"
    "github.com/omerGuler1/proglog/internal/server"
)

func main() {
    // Create a new log
    log := server.NewLog()
    
    // Append records
    record1 := server.Record{Value: []byte("Hello World")}
    offset1, err := log.Append(record1)
    if err != nil {
        panic(err)
    }
    fmt.Printf("Record appended at offset: %d\n", offset1)
    
    record2 := server.Record{Value: []byte("Foo Bar")}
    offset2, err := log.Append(record2)
    if err != nil {
        panic(err)
    }
    fmt.Printf("Record appended at offset: %d\n", offset2)
    
    // Read records
    retrieved, err := log.Read(0)
    if err != nil {
        panic(err)
    }
    fmt.Printf("Retrieved record: %s\n", string(retrieved.Value))
    
    // Output:
    // Record appended at offset: 0
    // Record appended at offset: 1
    // Retrieved record: Hello World
}
```

### Example 6: Complete HTTP Client in Go

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
)

type ProduceRequest struct {
    Record struct {
        Value []byte `json:"value"`
    } `json:"record"`
}

type ProduceResponse struct {
    Offset uint64 `json:"offset"`
}

type ConsumeRequest struct {
    Offset uint64 `json:"offset"`
}

type ConsumeResponse struct {
    Record struct {
        Value  []byte `json:"value"`
        Offset uint64 `json:"offset"`
    } `json:"record"`
}

func main() {
    baseURL := "http://localhost:8080"
    
    // Produce a record
    produceReq := ProduceRequest{}
    produceReq.Record.Value = []byte("Hello from Go client")
    
    jsonData, _ := json.Marshal(produceReq)
    resp, err := http.Post(baseURL+"/", "application/json", bytes.NewBuffer(jsonData))
    if err != nil {
        panic(err)
    }
    defer resp.Body.Close()
    
    var produceResp ProduceResponse
    json.NewDecoder(resp.Body).Decode(&produceResp)
    fmt.Printf("Produced record at offset: %d\n", produceResp.Offset)
    
    // Consume the record
    consumeReq := ConsumeRequest{Offset: produceResp.Offset}
    jsonData, _ = json.Marshal(consumeReq)
    
    client := &http.Client{}
    req, _ := http.NewRequest("GET", baseURL+"/", bytes.NewBuffer(jsonData))
    req.Header.Set("Content-Type", "application/json")
    
    resp, err = client.Do(req)
    if err != nil {
        panic(err)
    }
    defer resp.Body.Close()
    
    var consumeResp ConsumeResponse
    json.NewDecoder(resp.Body).Decode(&consumeResp)
    fmt.Printf("Consumed record: %s (offset: %d)\n", 
        string(consumeResp.Record.Value), 
        consumeResp.Record.Offset)
}
```

### Example 7: Python Client

```python
import requests
import json
import base64

BASE_URL = "http://localhost:8080"

# Produce a record
data = "Hello from Python"
encoded_data = base64.b64encode(data.encode()).decode()

produce_payload = {
    "record": {
        "value": encoded_data
    }
}

response = requests.post(f"{BASE_URL}/", json=produce_payload)
offset = response.json()["offset"]
print(f"Produced record at offset: {offset}")

# Consume the record
consume_payload = {
    "offset": offset
}

response = requests.get(f"{BASE_URL}/", json=consume_payload)
record = response.json()["record"]
decoded_value = base64.b64decode(record["value"]).decode()
print(f"Consumed record: {decoded_value} (offset: {record['offset']})")

# List all records
response = requests.get(f"{BASE_URL}/records")
records = response.json()["records"]
print(f"Total records: {len(records)}")

# Clear all records
response = requests.delete(f"{BASE_URL}/records")
print(f"Cleared all records: {response.status_code == 200}")
```

### Example 8: JavaScript/Node.js Client

```javascript
const axios = require('axios');

const BASE_URL = 'http://localhost:8080';

async function main() {
    try {
        // Produce a record
        const produceResponse = await axios.post(`${BASE_URL}/`, {
            record: {
                value: Buffer.from('Hello from Node.js').toString('base64')
            }
        });
        
        const offset = produceResponse.data.offset;
        console.log(`Produced record at offset: ${offset}`);
        
        // Consume the record
        const consumeResponse = await axios.get(`${BASE_URL}/`, {
            data: {
                offset: offset
            }
        });
        
        const record = consumeResponse.data.record;
        const decodedValue = Buffer.from(record.value, 'base64').toString();
        console.log(`Consumed record: ${decodedValue} (offset: ${record.offset})`);
        
        // List all records
        const listResponse = await axios.get(`${BASE_URL}/records`);
        const records = listResponse.data.records;
        console.log(`Total records: ${records.length}`);
        
        // Clear all records
        await axios.delete(`${BASE_URL}/records`);
        console.log('Cleared all records');
        
    } catch (error) {
        console.error('Error:', error.message);
    }
}

main();
```

## Key Implementation Details

### Thread Safety

The log implementation uses mutex locks to ensure thread-safe concurrent access:

```go
func (c *Log) Append(record Record) (uint64, error) {
    c.mu.Lock()
    defer c.mu.Unlock()
    // ... safe operations
}
```

### Error Handling

The server provides appropriate HTTP status codes:
- `400 Bad Request` - Invalid JSON or malformed request
- `404 Not Found` - Offset not found in the log
- `500 Internal Server Error` - Server-side errors
- `200 OK` - Successful operations

### Data Format

Records use byte arrays for values, allowing you to store any type of data (text, JSON, binary, etc.). When using the HTTP API, values should be base64 encoded.

## Future Enhancements

Potential improvements for this project:
- [ ] Persistent storage (file-based or database)
- [ ] Support for multiple topics/partitions
- [ ] Replication and fault tolerance
- [ ] Offset management and consumer groups
- [ ] Compression support
- [ ] Authentication and authorization
- [ ] Metrics and monitoring
- [ ] Configurable retention policies

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## License

This project is available as open source.

## Contact

For questions or feedback, please open an issue on the GitHub repository.

