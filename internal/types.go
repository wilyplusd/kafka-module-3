package internal

import (
	"encoding/json"
	"fmt"
)

type JsonCodec[T any] struct{}

func (jc JsonCodec[T]) Encode(value interface{}) ([]byte, error) {
	if v, ok := value.(T); ok {
		return json.Marshal(v)
	}
	return nil, fmt.Errorf("invalid type: %T", value)
}

func (jc JsonCodec[T]) Decode(data []byte) (interface{}, error) {
	var t T
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, err
	}
	return t, nil
}

type Message struct {
	UserID  int64  `json:"user_id"`
	Content string `json:"content"`
}

type BlockedUser struct {
	UserID    int64  `json:"user_id"`
	Reason    string `json:"reason"`
	BlockedAt int64  `json:"blocked_at"`
}
