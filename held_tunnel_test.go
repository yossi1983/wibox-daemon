package main

import (
	"testing"
	"time"
)

func newHeld(t *testing.T) (*standbyLink, *heldTunnel) {
	tr, _ := newTestTunnel(t)
	tr.holdSetup, tr.quiiDestID = true, 7
	tr.lastRx, tr.rxStatus = time.Now(), map[uint32]int{}
	h := &heldTunnel{s: &remoteSession{conn: tr.conn}, tun: tr, since: time.Now()}
	l := &standbyLink{cfg: config{pin: "1", keepUDP: true}}
	l.setHeld(h)
	return l, h
}

// Un tunel montado que no contesta no puede dejar a nadie en la calle: se
// descarta enseguida, sin haber mandado la orden, y se sigue por el normal.
func TestDeadHeldTunnelFallsBackQuickly(t *testing.T) {
	l, _ := newHeld(t)
	l.mu.Lock()
	t0 := time.Now()
	_, ok, err := l.openHeld(make([]byte, 32), time.Now().Add(30*time.Second), false)
	if ok || !wasNotSent(err) {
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

// Mientras esta retenido, la respuesta del connect no arranca la sesion QUII.
func TestHeldTunnelKeepsSetupBack(t *testing.T) {
	_, h := newHeld(t)
	h.tun.quiiDestID = 0
	f := buildKcpConnect(rbSrcIDBase, 0, 0)
	f[0x12] = 1
	putU32(f, 0x48, 9)
	h.tun.mu.Lock()
	defer h.tun.mu.Unlock()
	h.tun.handleConnectFrame(f)
	if h.tun.quiiDestID != 9 || h.tun.quiiSetupSent {
		t.Fatalf("dest=%d setup=%v", h.tun.quiiDestID, h.tun.quiiSetupSent)
	}
}
