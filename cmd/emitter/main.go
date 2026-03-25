package main

import (
	"fmt"
	"kafka-module-3/internal"
	"log"
	"math/rand"
	"time"

	"github.com/lovoo/goka"
)

var (
	brokers                   = []string{"localhost:9092"}
	topicMessages goka.Stream = "messages"
)

func main() {
	e, err := goka.NewEmitter(brokers, topicMessages, new(internal.JsonCodec[internal.Message]))
	if err != nil {
		log.Fatal(err)
	}
	defer e.Finish()

	for {
		time.Sleep(2 * time.Second)

		messages := []string{
			"Hello world",
			"This is a spam message",
			"Nice weather today",
			"SCAM alert!",
			"Good morning",
			"BANNED content",
		}

		msg := internal.Message{
			UserID:  rand.Int63n(10),
			Content: messages[rand.Intn(len(messages))],
		}

		key := fmt.Sprintf("%d", msg.UserID)
		if err := e.EmitSync(key, msg); err != nil {
			log.Fatal(err)
		}
		log.Printf("emitted: user=%d content=%s", msg.UserID, msg.Content)
	}
}
