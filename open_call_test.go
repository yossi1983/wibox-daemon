package main

import (
	"errors"
	"testing"
	"time"
)

func callPacket(t *testing.T, key []byte, kind byte, body []byte, b13 byte) []byte {
	t.Helper()
	pkt, err := encryptPacket(key, kind, body, b13, 0, 0, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return pkt
}

func newCallTunnel(t *testing.T) (*rbTunnel, []byte) {
	tr, _ := newTestTunnel(t)
	tr.quiiDestID = 7
	return tr, tr.key
}

// Sin sonido ni imagen el timbre contesta que si y no abre: no hay que mandar
// la orden, y el fallo tiene que permitir otro intento.
func TestOpenWaitsForMedia(t *testing.T) {
	tr, key := newCallTunnel(t)
	seq := tr.quiiNextSeq
	c, _, err := openOnCall(config{pin: "1"}, tr, key, time.Now().Add(5*time.Second), 200*time.Millisecond)
	if !errors.Is(err, errSilentCall) || !wasNotSent(err) {
		t.Fatalf("err=%v", err)
	}
	c.stop()
	if tr.quiiNextSeq != seq {
		t.Fatal("mando la orden sin que la llamada estuviera viva")
	}
}

// Con el primer sonido basta para mandar la orden; la imagen queda pendiente.
func TestOpenOnFirstSound(t *testing.T) {
	tr, key := newCallTunnel(t)
	sound := buildCPacket(0xE3, audioCodecG711A, 0, 8000, 0, make([]byte, 320))
	video := buildCPacket(0xE0, 1, 100, 640, 480, []byte{0, 0, 0, 1, 0x65, 0x88, 0x84, 0})
	soundPkt := quiiMediaPacket(t, key, sound)
	okPkt := callPacket(t, key, 0xFE, []byte{0, 0}, 4)
	videoPkt := quiiMediaPacket(t, key, video)
	go func() {
		time.Sleep(150 * time.Millisecond)
		tr.quiiIncoming <- soundPkt
		time.Sleep(150 * time.Millisecond)
		tr.quiiIncoming <- okPkt
	}()
	t0 := time.Now()
	c, rc, err := openOnCall(config{pin: "1"}, tr, key, t0.Add(5*time.Second), 2*time.Second)
	if err != nil || rc != 0 {
		t.Fatalf("rc=%d err=%v", rc, err)
	}
	if d := time.Since(t0); d < 250*time.Millisecond {
		t.Fatalf("contesto a los %s, antes que el timbre", d)
	}
	pic := c.pendingPicture()
	if pic == nil {
		t.Fatal("la imagen aun no ha llegado")
	}
	tr.quiiIncoming <- videoPkt
	select {
	case <-pic:
	case <-time.After(time.Second):
		t.Fatal("no aviso de la primera imagen")
	}
	c.stop()
}
