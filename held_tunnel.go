package main

import (
	"fmt"
	"log"
	"time"
)

// Con WIBOX_KEEP_ALIVE_UDP el enlace en espera va un paso mas alla: deja montado
// el tunel RB-UDP y su canal KCP, pero sin el setup QUII. La sesion QUII es la
// unica que admite el timbre; el tunel solo es el camino hasta el.

const (
	// heldBeat es cada cuanto se late y se mira si sigue vivo.
	heldBeat = 5 * time.Second
	// heldSilence es el silencio que da el tunel por muerto.
	heldSilence = 20 * time.Second
	// heldTry es lo que se le da para contestar a una apertura antes de montar
	// uno nuevo.
	heldTry = 1200 * time.Millisecond
	// heldShort es lo que tiene que durar para no contar como fallido.
	heldShort      = time.Minute
	heldBackoffMax = 10 * time.Minute
)

type heldTunnel struct {
	s     *remoteSession
	tun   *rbTunnel
	since time.Time
}

func (h *heldTunnel) close() {
	h.tun.close()
	h.s.close()
}

func (h *heldTunnel) silence() time.Duration {
	h.tun.mu.Lock()
	defer h.tun.mu.Unlock()
	return time.Since(h.tun.lastRx)
}

// beat late por el tunel. 0x0D00 es la peticion de latido del propio timbre.
func (h *heldTunnel) beat() {
	t := h.tun
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sendControl(ctrlFlow, t.laneWord4, t.laneWord8, t.laneLocalID, t.rxStreamNextRemoteID)
}

func (h *heldTunnel) census() string {
	h.tun.mu.Lock()
	defer h.tun.mu.Unlock()
	return fmt.Sprintf("%x", h.tun.rxStatus)
}

// startSetup suelta el setup QUII que el tunel tenia retenido.
func (h *heldTunnel) startSetup() error {
	h.tun.mu.Lock()
	h.tun.holdSetup = false
	h.tun.setupProbeSent = true
	h.tun.keepUnanswered = true
	h.tun.mu.Unlock()
	return h.tun.sendQuiiSetup()
}

func (l *standbyLink) heldFor() int {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.heldSince.IsZero() {
		return 0
	}
	return int(time.Since(l.heldSince).Seconds())
}

func (l *standbyLink) setHeld(h *heldTunnel) {
	l.held = h
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	l.heldSince = time.Time{}
	if h != nil {
		l.heldSince = h.since
	}
}

// hold es la ronda con keepUDP: late, y si no hay tunel vivo monta otro. Si duran
// poco se espacian los intentos y mientras tanto se sigue con el ping normal.
func (l *standbyLink) hold(every time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if h := l.held; h != nil {
		quiet := h.silence()
		if quiet < heldSilence {
			h.beat()
			return nil
		}
		lived := time.Since(h.since) - quiet
		log.Printf("tunel montado: perdido tras %s, recibido %s", lived.Round(time.Second), h.census())
		h.close()
		l.setHeld(nil)
		l.delayHeld(lived >= heldShort)
	}
	if time.Now().Before(l.retryAt) {
		if time.Since(l.pingAt) < every {
			return nil
		}
		l.pingAt = time.Now()
		l.mu.Unlock()
		err := l.ping()
		l.mu.Lock()
		return err
	}
	h, err := l.dialHeld()
	l.setAwake(err == nil)
	if err != nil {
		l.delayHeld(false)
		return fmt.Errorf("tunel montado: %w", err)
	}
	l.setHeld(h)
	log.Printf("tunel montado con %s, sin sesion", h.s.probe.peer)
	return nil
}

// delayHeld decide cuando se monta el siguiente tunel. Cada uno ocupa durante un
// rato uno de los pocos huecos del timbre, asi que no se insiste a lo loco.
func (l *standbyLink) delayHeld(good bool) {
	if good {
		l.backoff, l.retryAt = 0, time.Time{}
		return
	}
	l.backoff *= 2
	if l.backoff < 15*time.Second {
		l.backoff = 15 * time.Second
	} else if l.backoff > heldBackoffMax {
		l.backoff = heldBackoffMax
	}
	l.retryAt = time.Now().Add(l.backoff)
}

func (l *standbyLink) dialHeld() (*heldTunnel, error) {
	if l.mqtt == nil {
		if err := l.dial(); err != nil {
			return nil, err
		}
	}
	s, err := establishWith(l.cfg, l.mqtt, false, time.Now().Add(8*time.Second))
	if err != nil {
		l.dropLocked()
		return nil, err
	}
	if s.probe == nil || s.probe.peer == nil {
		s.close()
		return nil, fmt.Errorf("sin peer para el tunel")
	}
	tun := newRbTunnel(s.conn, s.probe.peer, s.sessionFlag, []byte(l.token.DataEncodeKey),
		encodeDevicePassword(l.token.AuthCode), l.cfg.channel, l.cfg.stream)
	tun.keepUnanswered, tun.holdSetup = true, true
	tun.lastRx, tun.rxStatus = time.Now(), map[uint32]int{}
	tun.start()
	h := &heldTunnel{s: s, tun: tun, since: time.Now()}
	if err := tun.awaitConnected(4 * time.Second); err != nil {
		h.close()
		return nil, err
	}
	err = tun.whileResending(func() error {
		_, err := tun.awaitQuiiDestID(3 * time.Second)
		return err
	})
	if err != nil {
		h.close()
		return nil, err
	}
	tun.mu.Lock()
	tun.keepUnanswered = false
	tun.mu.Unlock()
	return h, nil
}

// openHeld intenta la apertura por el tunel montado. ok es false si no lo hay o
// no contesta antes de mandar la orden; entonces el cerrojo sigue tomado y se
// abre por un tunel nuevo.
func (l *standbyLink) openHeld(key []byte, deadline time.Time, dry bool) (rc int, ok bool, err error) {
	h := l.held
	if h == nil {
		return -1, false, nil
	}
	l.setHeld(nil)
	cfg := l.cfg
	cfg.dryOpen = dry
	if err = h.startSetup(); err == nil {
		rc, err = unlockOver(cfg, h.tun, key, deadline, heldTry)
	} else {
		err = notSent(err)
	}
	if err != nil && wasNotSent(err) {
		log.Printf("tunel montado: no sirve (%v), callado %s, se monta otro", err, h.silence().Round(time.Millisecond))
		h.close()
		return -1, false, err
	}
	go func() {
		h.tun.hangUp()
		h.close()
		// Un respiro para que el timbre suelte el hueco antes de montar otro.
		l.retryAt = time.Now().Add(heldBeat)
		l.mu.Unlock()
	}()
	return rc, true, err
}

// releaseHeld suelta el tunel dejando limpio el timbre: abre la sesion solo para
// poder colgarla, que es el unico cierre que confirma.
func (l *standbyLink) releaseHeld() {
	h := l.held
	if h == nil {
		return
	}
	l.setHeld(nil)
	if h.startSetup() == nil {
		if _, err := waitQuiiSetup(h.tun.incoming(), 700*time.Millisecond); err == nil {
			h.tun.hangUp()
		}
	}
	h.close()
}
