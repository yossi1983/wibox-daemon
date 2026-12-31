package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// No se sabe a que segundo reacciona el portal: la orden se repite hasta colgar.
func TestHoldRepeatsUntilHangUp(t *testing.T) {
	var n atomic.Int32
	v := newLiveHold(700*time.Millisecond, func() (int, error) { n.Add(1); return 0, nil })
	t0 := time.Now()
	v.wait(200 * time.Millisecond)
	if d := time.Since(t0); d < 700*time.Millisecond {
		t.Fatalf("colgo a los %s", d)
	}
	if n.Load() < 2 {
		t.Fatalf("%d repeticiones", n.Load())
	}
	if _, ok, _ := v.tap(); ok {
		t.Fatal("acepta pulsaciones tras colgar")
	}
}

// Una pulsacion durante la llamada entra por ella, sin montar otra.
func TestTapUsesOpenCall(t *testing.T) {
	var n atomic.Int32
	l := &standbyLink{}
	v := newLiveHold(time.Second, func() (int, error) { n.Add(1); return 0, nil })
	l.publishLive("x")(v)
	l.mu.Lock() // la apertura en curso tiene el cerrojo
	defer l.mu.Unlock()
	rc, exp, err := l.open(time.Now().Add(time.Second), false)
	if rc != 0 || exp != "x" || err != nil || n.Load() != 1 {
		t.Fatalf("rc=%d exp=%q err=%v n=%d", rc, exp, err, n.Load())
	}
	if time.Until(v.until) < liveTapHold-time.Second {
		t.Fatal("la pulsacion no alargo la llamada")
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

// Una llamada pegada a la anterior sale muda: hay que dejar descansar al timbre,
// pero nunca mas alla del plazo.
func TestBellRestsBetweenCalls(t *testing.T) {
	l := &standbyLink{restUntil: time.Now().Add(300 * time.Millisecond)}
	t0 := time.Now()
	l.restBell(t0.Add(time.Minute))
	if d := time.Since(t0); d < 250*time.Millisecond {
		t.Fatalf("solo espero %s", d)
	}
	l.restUntil = time.Now().Add(time.Hour)
	t0 = time.Now()
	l.restBell(t0.Add(100 * time.Millisecond))
	if time.Since(t0) > time.Second {
		t.Fatal("se paso del plazo")
	}
}
