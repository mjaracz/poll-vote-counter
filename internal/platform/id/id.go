package id

import (
	"crypto/rand"
	"encoding/hex"
)

func New() string {
	buffer := make([]byte, 16)
	if _, err := rand.Read(buffer); err != nil {
		panic(err)
	}
	return hex.EncodeToString(buffer)
}
