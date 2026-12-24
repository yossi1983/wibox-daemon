package main

import (
	"strings"
	"testing"
	"time"
)

// Renovar el token puede tardar; mientras tanto el cerrojo que usa la apertura
// tiene que seguir libre.
func TestStandbyRenewDoesNotBlockOpenings(t *testing.T) {
	asked, reply := make(chan struct{}), make(chan struct{})
	l := &standbyLink{
		services: func(config) (*ustServices, error) { return &ustServices{}, nil },
		creds: func() (*DeviceToken, string, error) {
			close(asked)
			<-reply
			return &DeviceToken{DataEncodeKey: strings.Repeat("k", 32)}, "s", nil
		},
	}
	done := make(chan error, 1)
	go func() { done <- l.renew() }()
	<-asked
	locked := make(chan struct{})
	go func() { l.mu.Lock(); l.mu.Unlock(); close(locked) }()
	select {
	case <-locked:
	case <-time.After(time.Second):
		t.Fatal("renew retiene el cerrojo")
	}
	close(reply)
	if err := <-done; err != nil || l.token == nil || l.session != "s" {
		t.Fatalf("err=%v token=%v", err, l.token)
	}
}
