package main

import (
	"bytes"
	"math/rand"
	"net"
	"testing"
	"time"
)

// newTestTunnel monta un tunel contra un socket local que hace de timbre y
// devuelve ambos extremos para poder inyectar datagramas a mano.
func newTestTunnel(t *testing.T) (*rbTunnel, *net.UDPConn) {
	t.Helper()
	bell, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("socket del timbre: %v", err)
	}
	t.Cleanup(func() { bell.Close() })
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("socket local: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	tr := newRbTunnel(conn, bell.LocalAddr().(*net.UDPAddr), "sesion", key, "clave", 1, 2)
	// Sin cerrar el tunel, las gorutinas que arrancan algunos tests (el play
	// sync) siguen escribiendo campos mientras corre el resto de la suite, y
	// el detector de carreras lo canta.
	t.Cleanup(func() { tr.close() })
	return tr, bell
}

func feedDatagram(tr *rbTunnel, raw []byte) {
	tr.mu.Lock()
	tr.handleDatagram(raw)
	tr.mu.Unlock()
}

func expectPayload(t *testing.T, tr *rbTunnel, want []byte) {
	t.Helper()
	select {
	case got := <-tr.incoming():
		if len(got) != len(want) {
			t.Fatalf("payload de %d bytes, se esperaban %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("payload byte %d = %02x, se esperaba %02x", i, got[i], want[i])
			}
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("el tunel no emitio el payload")
	}
}

// Un datagrama de stream entrega el payload tal cual cuando ya se envio el play.
func TestTunnelEmitsStreamPayloadAfterPlay(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true

	payload := []byte{0x00, 0x00, 0x01, 0xE0, 0x11, 0x22}
	raw := make([]byte, 0x1C+len(payload))
	putU32(raw, 0x00, rbMarker)
	putU32(raw, 0x14, 0x00000500)
	copy(raw[0x1C:], payload)

	feedDatagram(tr, raw)
	expectPayload(t, tr, payload)
}

// Antes del play el stream no se debe adelantar: el timbre todavia no ha
// aceptado la sesion y lo que llega no es imagen util.
func TestTunnelDropsStreamBeforePlay(t *testing.T) {
	tr, _ := newTestTunnel(t)

	raw := make([]byte, 0x1C+4)
	putU32(raw, 0x00, rbMarker)
	putU32(raw, 0x14, 0x00000500)
	copy(raw[0x1C:], []byte{0x00, 0x00, 0x01, 0xE0})

	feedDatagram(tr, raw)
	select {
	case got := <-tr.incoming():
		t.Fatalf("no deberia emitir antes del play: % x", got)
	case <-time.After(100 * time.Millisecond):
	}
}

// Un datagrama con un frame KCP de datos dentro se enmarca y se emite.
func TestTunnelFramesDataPayload(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true

	payload := []byte{0x00, 0x00, 0x01, 0xE1, 0x33}
	frame := buildRbData(payload, rbSrcIDBase, 0x04000006, 5)

	raw := make([]byte, 0x1C+len(frame))
	putU32(raw, 0x00, rbMarker)
	putU32(raw, 0x0C, 100)
	putU32(raw, 0x14, 0x00001900)
	copy(raw[0x1C:], frame)

	feedDatagram(tr, raw)
	expectPayload(t, tr, payload)
}

// Un hueco en los identificadores resincroniza en vez de quedarse mudo.
func TestTunnelResyncsOnGap(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true

	makeDatagram := func(localID uint32, payload []byte) []byte {
		frame := buildRbData(payload, rbSrcIDBase, 0x04000006, 7)
		raw := make([]byte, 0x1C+len(frame))
		putU32(raw, 0x00, rbMarker)
		putU32(raw, 0x0C, localID)
		putU32(raw, 0x14, 0x00001900)
		copy(raw[0x1C:], frame)
		return raw
	}

	first := []byte{0x00, 0x00, 0x01, 0xE0, 0x01}
	feedDatagram(tr, makeDatagram(100, first))
	expectPayload(t, tr, first)

	// El segundo salta de identificador: el tunel tiene que limpiar el buffer
	// y aceptar el que llega.
	second := []byte{0x00, 0x00, 0x01, 0xE0, 0x02}
	feedDatagram(tr, makeDatagram(900, second))
	select {
	case got := <-tr.incoming():
		t.Fatalf("no deberia emitir antes de esperar al que falta: % x", got)
	case <-time.After(20 * time.Millisecond):
	}
	tr.mu.Lock()
	tr.skipLostGap(time.Now().Add(rxGapWait))
	tr.mu.Unlock()
	expectPayload(t, tr, second)

	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.rxStreamNextRemoteID != 900+uint32(len(buildRbData(second, rbSrcIDBase, 0x04000006, 7))) {
		t.Fatalf("identificador siguiente = %d, se esperaba el del ultimo datagrama", tr.rxStreamNextRemoteID)
	}
}

// Un control de POST_CONNECT fija el identificador logico del timbre.
func TestTunnelDispatchControlPostConnect(t *testing.T) {
	tr, _ := newTestTunnel(t)

	raw := buildRbControl(0, 0, 0, 0, ctrlPostConnect)
	putU32(raw, 0x04, 0x1234)

	feedDatagram(tr, raw)

	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.peerLogicID != 0x1234 {
		t.Fatalf("peerLogicID = %#x, se esperaba 0x1234", tr.peerLogicID)
	}
}

// Un frame de sonda (164 bytes) que llega como wrapped se descarta.
func TestTunnelIgnoresProbeFrames(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true

	raw := make([]byte, p2pFrameSize)
	putU32(raw, 0x00, rbMarker)
	putU32(raw, 0x14, 0x00001900)

	feedDatagram(tr, raw)
	select {
	case got := <-tr.incoming():
		t.Fatalf("no deberia emitir un frame de sonda: %d bytes", len(got))
	case <-time.After(100 * time.Millisecond):
	}
}

// El rele desordena los datagramas: el flujo sale en orden, entero y sin
// repetidos.
func TestTunnelReordersDatagrams(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true

	var stream []byte
	var want [][]byte
	for i := 0; i < 40; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 300+i*7)
		want = append(want, p)
		stream = append(stream, buildRbData(p, rbSrcIDBase, 0x04000006, uint32(i+2))...)
	}
	const start, mtu = uint32(0xFFFFF000), 520 // da la vuelta al contador
	var grams [][]byte
	for off := 0; off < len(stream); off += mtu {
		end := min(off+mtu, len(stream))
		raw := make([]byte, 0x1C+end-off)
		putU32(raw, 0x00, rbMarker)
		putU32(raw, 0x0C, start+uint32(off))
		putU32(raw, 0x14, 0x00001900)
		copy(raw[0x1C:], stream[off:end])
		grams = append(grams, raw)
	}
	// El primero fija el origen; el resto se baraja en ventanas y se repite.
	r := rand.New(rand.NewSource(1))
	for i := 1; i+5 <= len(grams); i += 5 {
		w := grams[i : i+5]
		r.Shuffle(5, func(a, b int) { w[a], w[b] = w[b], w[a] })
	}
	for _, g := range grams {
		feedDatagram(tr, g)
		feedDatagram(tr, g)
	}
	for _, p := range want {
		expectPayload(t, tr, p)
	}
}

// Lo que el rele adelanta al arrancar no puede hacer pasar por repetido lo que
// iba antes: suele ser la respuesta del connect.
func TestTunnelAcceptsDataBeforeFirstArrival(t *testing.T) {
	tr, _ := newTestTunnel(t)
	tr.quiiPlaySent = true
	gram := func(id uint32, p []byte) []byte {
		f := buildRbData(p, rbSrcIDBase, 0x04000006, 7)
		raw := make([]byte, 0x1C+len(f))
		putU32(raw, 0x00, rbMarker)
		putU32(raw, 0x0C, id)
		putU32(raw, 0x14, 0x00001900)
		copy(raw[0x1C:], f)
		return raw
	}
	a, b, c := []byte("primero"), []byte("segundo"), []byte("tercero")
	n := uint32(0x38 + 7)
	feedDatagram(tr, gram(1000+n, b))
	feedDatagram(tr, gram(1000, a))
	feedDatagram(tr, gram(1000, a))
	feedDatagram(tr, gram(1000+2*n, c))
	expectPayload(t, tr, b)
	expectPayload(t, tr, a)
	expectPayload(t, tr, c)
}

// Un datagrama se repite identico hasta que el timbre lo confirma, y solo hasta
// entonces.
func TestTunnelResendsUntilAcked(t *testing.T) {
	tr, bell := newTestTunnel(t)
	buf := make([]byte, 2048)
	read := func() []byte {
		bell.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, _, err := bell.ReadFromUDP(buf)
		if err != nil {
			return nil
		}
		return append([]byte(nil), buf[:n]...)
	}
	now := time.Now()
	tr.mu.Lock()
	tr.laneLocalID = 1000
	tr.sendWrappedConnect()
	half := tr.laneLocalID
	tr.sendWrappedData([]byte("orden"), 2, rbDataTag)
	end := tr.laneLocalID
	tr.resendDue(now.Add(resendEvery / 2))
	tr.mu.Unlock()
	first, second := read(), read()
	if first == nil || second == nil || read() != nil {
		t.Fatal("deberian salir dos y ninguno repetido")
	}
	ack := func(id uint32) []byte { return buildRbControl(0, 0, 5, id, ctrlEstablished) }

	feedDatagram(tr, ack(half))
	tr.mu.Lock()
	tr.resendDue(now.Add(2 * resendEvery))
	tr.mu.Unlock()
	if got := read(); !bytes.Equal(got, second) || read() != nil {
		t.Fatal("solo se repite lo no confirmado, y tal cual")
	}
	// Un ACK de algo que no se ha mandado no es de este flujo.
	feedDatagram(tr, ack(end+500))
	if len(tr.txQueue) != 1 {
		t.Fatalf("quedan %d", len(tr.txQueue))
	}
	feedDatagram(tr, ack(end))
	if len(tr.txQueue) != 0 {
		t.Fatalf("quedan %d tras confirmarlo", len(tr.txQueue))
	}
}
