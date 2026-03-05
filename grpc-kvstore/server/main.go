package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"

	pb "grpc-kvstore/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// KVStoreServer implements the KVStore service
type KVStoreServer struct {
	pb.UnimplementedKVStoreServer
	mu        sync.RWMutex
	store     map[string]string
	port      string
	peers     []string
	peerConns []*grpc.ClientConn
}

// NewKVStoreServer creates a new KVStore server
func NewKVStoreServer(port string, peers []string) *KVStoreServer {
	return &KVStoreServer{
		store: make(map[string]string),
		port:  port,
		peers: peers,
	}
}

// connectToPeers establishes connections to peer servers
func (s *KVStoreServer) connectToPeers() {
	for _, peer := range s.peers {
		conn, err := grpc.Dial("localhost:"+peer, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Warning: Could not connect to peer %s: %v", peer, err)
			continue
		}
		s.peerConns = append(s.peerConns, conn)
		log.Printf("Connected to peer at port %s", peer)
	}
}

// closePeerConnections closes all peer connections
func (s *KVStoreServer) closePeerConnections() {
	for _, conn := range s.peerConns {
		conn.Close()
	}
}

// Put stores a key-value pair and replicates to peers
func (s *KVStoreServer) Put(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
	// Store locally
	s.mu.Lock()
	s.store[kv.Key] = kv.Value
	s.mu.Unlock()

	log.Printf("Stored locally: %s = %s", kv.Key, kv.Value)

	// Replicate to peers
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

// Get retrieves a value by key
func (s *KVStoreServer) Get(ctx context.Context, key *pb.Key) (*pb.Value, error) {
	s.mu.RLock()
	value, exists := s.store[key.Key]
	s.mu.RUnlock()

	if !exists {
		return &pb.Value{Value: ""}, nil
	}

	return &pb.Value{Value: value}, nil
}

// List streams all key-value pairs
func (s *KVStoreServer) List(empty *pb.Empty, stream pb.KVStore_ListServer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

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

// Replicate handles replication requests from other nodes
func (s *KVStoreServer) Replicate(ctx context.Context, kv *pb.KeyValue) (*pb.Ack, error) {
	s.mu.Lock()
	s.store[kv.Key] = kv.Value
	s.mu.Unlock()

	log.Printf("Replicated from peer: %s = %s", kv.Key, kv.Value)
	return &pb.Ack{Success: true}, nil
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run server/main.go <port> <peer_ports>")
		fmt.Println("Example: go run server/main.go 5001 5002,5003")
		os.Exit(1)
	}

	port := os.Args[1]
	peerPorts := strings.Split(os.Args[2], ",")

	// Create server
	server := NewKVStoreServer(port, peerPorts)

	// Start gRPC server
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", port, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterKVStoreServer(grpcServer, server)

	// Connect to peers after a short delay (to allow other servers to start)
	go func() {
		// Give other servers time to start
		// In production, you'd want retry logic here
		server.connectToPeers()
	}()

	log.Printf("Server listening on port %s", port)
	log.Printf("Peers: %v", peerPorts)

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}

	// Cleanup
	defer server.closePeerConnections()
}
