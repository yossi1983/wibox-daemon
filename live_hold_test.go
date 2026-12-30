package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Colgar al instante deja la puerta sin abrir aunque el timbre conteste bien.
func TestHoldKeepsCallAndRepeatsOnce(t *testing.T) {
	var n atomic.Int32
	v := newLiveHold(400*time.Millisecond, func() (int, error) { n.Add(1); return 0, nil })
	t0 := time.Now()
	v.wait(100 * time.Millisecond)
	if d := time.Since(t0); d < 400*time.Millisecond {
		t.Fatalf("colgo a los %s", d)
	}
	if n.Load() != 1 {
		t.Fatalf("%d repeticiones", n.Load())
	}
	if _, ok, _ := v.tap(); ok {
		t.Fatal("acepta pulsaciones tras colgar")
	}
}

// Una pulsacion durante la llamada entra por ella y la alarga.
func TestTapUsesAndExtendsOpenCall(t *testing.T) {
	var n atomic.Int32
	l := &standbyLink{cfg: config{openHold: 400 * time.Millisecond}}
	order := func() (int, error) { n.Add(1); return 0, nil }
	done := make(chan time.Duration, 1)
	t0 := time.Now()
	go func() {
		publish := l.publishLive("x")
		v := newLiveHold(l.cfg.openHold, order)
		publish(v)
		v.wait(liveRepeat)
		publish(nil)
		done <- time.Since(t0)
	}()
	time.Sleep(250 * time.Millisecond)
	rc, exp, err := l.open(time.Now().Add(time.Second), false)
	if rc != 0 || exp != "x" || err != nil || n.Load() != 1 {
		t.Fatalf("rc=%d exp=%q err=%v n=%d", rc, exp, err, n.Load())
	}
	if d := <-done; d < 600*time.Millisecond {
		t.Fatalf("no se alargo: %s", d)
	}
	if _, _, ok := l.openLive(); ok {
		t.Fatal("sigue ofrecida tras colgar")
	}
}

// Si la sesion muere se suelta el timbre enseguida.
func TestHoldEndsWhenCallDies(t *testing.T) {
	v := newLiveHold(5*time.Second, func() (int, error) { return -1, errors.New("muerta") })
	t0 := time.Now()
	v.wait(100 * time.Millisecond)
	if time.Since(t0) > time.Second {
		t.Fatal("retiene una sesion muerta")
	}
}

// Si la orden salio con el sonido, la primera imagen la repite.
func TestHoldRepeatsOnFirstPicture(t *testing.T) {
	var n atomic.Int32
	v := newLiveHold(300*time.Millisecond, func() (int, error) { n.Add(1); return 0, nil })
	pic := make(chan struct{})
	v.picture = pic
	time.AfterFunc(100*time.Millisecond, func() { close(pic) })
	v.wait(150 * time.Millisecond)
	if n.Load() != 2 {
		t.Fatalf("%d ordenes, se esperaban imagen y repeticion", n.Load())
	}
}
