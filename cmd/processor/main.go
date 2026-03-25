package main

import (
	"context"
	"fmt"
	"kafka-module-3/internal"
	"log"
	"strings"
	"time"

	"github.com/lovoo/goka"
)

var (
	brokers                           = []string{"localhost:9092"}
	topicMessages         goka.Stream = "messages"
	topicFilteredMessages goka.Stream = "filtered_messages"
	topicBlockedUsers     goka.Stream = "blocked_users"
	groupProcessor        goka.Group  = "message-processor-group"
)

var blockedWords = []string{"spam", "scam", "banned"}

func containsBlockedWords(content string) bool {
	lower := strings.ToLower(content)
	for _, word := range blockedWords {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

func main() {
	processFunc := func(ctx goka.Context, msg interface{}) {
		message, ok := msg.(internal.Message)
		if !ok {
			log.Printf("invalid message type: %T", msg)
			return
		}

		key := fmt.Sprintf("%d", message.UserID)

		var blocked internal.BlockedUser
		if val := ctx.Value(); val != nil {
			blocked = val.(internal.BlockedUser)
			log.Printf("user %d is blocked (reason: %s), skipping", message.UserID, blocked.Reason)
			return
		}

		if containsBlockedWords(message.Content) {
			blocked = internal.BlockedUser{
				UserID:    message.UserID,
				Reason:    "contains blocked words",
				BlockedAt: time.Now().Unix(),
			}
			ctx.SetValue(blocked)
			ctx.Emit(topicBlockedUsers, key, blocked)
			log.Printf("user %d blocked for: %s", message.UserID, blocked.Reason)
			return
		}

		ctx.Emit(topicFilteredMessages, key, message)
		log.Printf("message from user %d passed filter", message.UserID)
	}

	g := goka.DefineGroup(groupProcessor,
		goka.Input(topicMessages, new(internal.JsonCodec[internal.Message]), processFunc),
		goka.Persist(new(internal.JsonCodec[internal.BlockedUser])),
		goka.Output(topicFilteredMessages, new(internal.JsonCodec[internal.Message])),
		goka.Output(topicBlockedUsers, new(internal.JsonCodec[internal.BlockedUser])),
	)

	proc, err := goka.NewProcessor(brokers, g)
	if err != nil {
		log.Fatal(err)
	}

	if err := proc.Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
