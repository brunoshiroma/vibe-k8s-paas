package main

import (
	"log"
	"os"
	"time"
)

func main() {
	queue := env("QUEUE_URL", "redis://redis:6379")
	log.Printf("worker starting; queue=%s", queue)
	for {
		log.Print("worker ready; waiting for versioned jobs")
		time.Sleep(30 * time.Second)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" { return value }
	return fallback
}
