package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	pb "grpc-kvstore/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run client/main.go <server_port>")
		fmt.Println("Example: go run client/main.go 5001")
		os.Exit(1)
	}

	port := os.Args[1]
	serverAddr := "localhost:" + port

	// Connect to the server
	conn, err := grpc.Dial(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to server at %s: %v", serverAddr, err)
	}
	defer conn.Close()

	client := pb.NewKVStoreClient(conn)

	// Start interactive CLI
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				break
			}
			log.Printf("Error reading input: %v", err)
			continue
		}

		input = strings.TrimSpace(input)
		if input == "" {
			continue
		}

		parts := strings.Fields(input)
		command := parts[0]

		switch command {
		case "put":
			if len(parts) < 3 {
				fmt.Println("Usage: put <key> <value>")
				continue
			}
			key := parts[1]
			value := strings.Join(parts[2:], " ")
			handlePut(client, key, value)

		case "get":
			if len(parts) < 2 {
				fmt.Println("Usage: get <key>")
				continue
			}
			key := parts[1]
			handleGet(client, key)

		case "list":
			handleList(client)

		case "exit":
			fmt.Println("Exiting...")
			return

		default:
			fmt.Println("Commands: put/get/list/exit")
		}
	}
}

func handlePut(client pb.KVStoreClient, key, value string) {
	ctx := context.Background()
	kv := &pb.KeyValue{
		Key:   key,
		Value: value,
	}

	ack, err := client.Put(ctx, kv)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	if ack.Success {
		fmt.Println("Stored and replicated")
	} else {
		fmt.Println("Failed to store")
	}
}

func handleGet(client pb.KVStoreClient, key string) {
	ctx := context.Background()
	keyMsg := &pb.Key{Key: key}

	value, err := client.Get(ctx, keyMsg)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("%s = %s\n", key, value.Value)
}

func handleList(client pb.KVStoreClient) {
	ctx := context.Background()
	stream, err := client.List(ctx, &pb.Empty{})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	for {
		kv, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Printf("Error receiving: %v\n", err)
			return
		}
		fmt.Printf("%s = %s\n", kv.Key, kv.Value)
	}
}
