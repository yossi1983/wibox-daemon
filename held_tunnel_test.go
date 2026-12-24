package main

import (
	"testing"
	"time"
)

func newHeld(t *testing.T) (*standbyLink, *heldTunnel) {
	tr, _ := newTestTunnel(t)
	tr.quiiDestID = 7
	tr.lastRx, tr.rxStatus = time.Now(), map[uint32]int{}
	h := &heldTunnel{s: &remoteSession{conn: tr.conn}, tun: tr, since: time.Now()}
	l := &standbyLink{cfg: config{pin: "1", keepUDP: true}}
	l.setHeld(h)
	return l, h
}

// Un tunel montado que no contesta no puede dejar a nadie en la calle: se
// descarta enseguida y se sigue por el normal.
func TestDeadHeldTunnelFallsBackQuickly(t *testing.T) {
	l, _ := newHeld(t)
	l.mu.Lock()
	t0 := time.Now()
	_, ok, err := l.openHeld(make([]byte, 32), time.Now().Add(30*time.Second), false)
	if ok || err == nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if d := time.Since(t0); d > 2*heldTry {
		t.Fatalf("tardo %s en rendirse", d)
	}
	if l.held != nil || l.heldFor() != 0 {
		t.Fatal("sigue anotado como montado")
	}
	l.mu.Unlock()
}

// Los que duran poco se espacian; uno que ha durado reinicia la cuenta.
func TestHeldTunnelBacksOff(t *testing.T) {
	l := &standbyLink{}
	l.delayHeld(false)
	first := l.backoff
	l.delayHeld(false)
	if first < 15*time.Second || l.backoff <= first {
		t.Fatalf("espera %s y luego %s", first, l.backoff)
	}
	for i := 0; i < 20; i++ {
		l.delayHeld(false)
	}
	if l.backoff != heldBackoffMax {
		t.Fatalf("tope %s", l.backoff)
	}
	l.delayHeld(true)
	if l.backoff != 0 || time.Now().Before(l.retryAt) {
		t.Fatal("uno bueno deberia reiniciar la espera")
	}
}

// Lo que llega entre latidos no puede llenar el canal: bloquearia al receptor.
func TestHeldTunnelDrainsBetweenBeats(t *testing.T) {
	_, h := newHeld(t)
	for i := 0; i < cap(h.tun.quiiIncoming); i++ {
		h.tun.quiiIncoming <- []byte{0}
	}
	h.beat()
	if n := len(h.tun.quiiIncoming); n != 0 {
		t.Fatalf("quedan %d", n)
	}
}
