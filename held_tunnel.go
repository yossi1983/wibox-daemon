package main

import (
	"fmt"
	"log"
	"time"
)

// Con WIBOX_KEEP_ALIVE_UDP el enlace en espera va un paso mas alla: deja montado
// el tunel y hecho el saludo QUII, sin play, y lo mantiene con el mismo latido
// que la app. Sin el saludo no vale: medido, el timbre tira a los 49 s un tunel
// vacio aunque conteste a los latidos de RB-UDP.

const (
	// heldBeat es cada cuanto se late y se mira si sigue vivo.
	heldBeat = 5 * time.Second
	// heldSilence es el silencio que da el tunel por muerto.
	heldSilence = 20 * time.Second
	// heldTry es lo que se le da para contestar a una apertura antes de montar
	// uno nuevo.
	heldTry = 2 * time.Second
	// heldShort es lo que tiene que durar para no contar como fallido.
	heldShort      = time.Minute
	heldBackoffMax = 10 * time.Minute
)

type heldTunnel struct {
	s     *remoteSession
	tun   *rbTunnel
	since time.Time
	// beatAt es el ultimo latido QUII; quii, los paquetes QUII recibidos.
	beatAt   time.Time
	quii     int
	loggedAt time.Time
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

// beat late por el tunel: el latido QUII de la app y el del propio RB-UDP.
func (h *heldTunnel) beat() {
	h.drain()
	if time.Since(h.beatAt) >= 10*time.Second {
		h.beatAt = time.Now()
		_ = h.tun.sendQuiiKeepalive()
	}
	t := h.tun
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sendControl(ctrlFlow, t.laneWord4, t.laneWord8, t.laneLocalID, t.rxStreamNextRemoteID)
}

// drain vacia lo recibido entre latidos: con el canal lleno el receptor se
// bloquea, y una respuesta vieja no vale para una apertura nueva.
func (h *heldTunnel) drain() {
	for {
		select {
		case <-h.tun.incoming():
			h.quii++
		default:
			return
		}
	}
}

func (h *heldTunnel) census() string {
	h.tun.mu.Lock()
	defer h.tun.mu.Unlock()
	return fmt.Sprintf("%x quii=%d", h.tun.rxStatus, h.quii)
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
			if time.Since(h.loggedAt) >= time.Minute {
				h.loggedAt = time.Now()
				log.Printf("tunel montado: vivo %s, recibido %s, %s",
					time.Since(h.since).Round(time.Second), h.census(), h.tun.txState())
			}
			return nil
		}
		lived := time.Since(h.since) - quiet
		log.Printf("tunel montado: perdido tras %s, recibido %s, %s", lived.Round(time.Second), h.census(), h.tun.txState())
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
	log.Printf("tunel montado con %s, sin video", h.s.probe.peer)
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
	tun.lastRx, tun.rxStatus = time.Now(), map[uint32]int{}
	tun.start()
	h := &heldTunnel{s: s, tun: tun, since: time.Now()}
	if err := tun.awaitConnected(4 * time.Second); err != nil {
		h.close()
		return nil, err
	}
	if err := openQuii(tun, 3*time.Second); err != nil {
		h.close()
		return nil, err
	}
	return h, nil
}

// openHeld intenta la apertura por el tunel montado. ok es false si no lo hay o
// no contesta; entonces el cerrojo sigue tomado y se abre por un tunel nuevo.
// Repetir ahi la orden es inocuo: han pasado dos segundos desde la pulsacion y
// el plazo de apertura sigue mandando.
func (l *standbyLink) openHeld(key []byte, deadline time.Time, dry bool) (rc int, ok bool, err error) {
	h := l.held
	if h == nil {
		return -1, false, nil
	}
	l.setHeld(nil)
	h.drain()
	release := func() {
		h.close()
		// Un respiro para que el timbre suelte el hueco antes de montar otro.
		l.retryAt = time.Now().Add(heldBeat)
		l.mu.Unlock()
	}
	if dry {
		// Colgar es una orden de ida y vuelta como la de abrir: mide lo mismo.
		if h.tun.hangUp() {
			go release()
			return 0, true, nil
		}
		err = fmt.Errorf("sin respuesta")
	} else {
		var call *openCall
		call, rc, err = openOnCall(l.cfg, h.tun, key, deadline, heldTry)
		stop := func() {
			if call != nil {
				call.stop()
			}
		}
		if err == nil || rc == -10029 {
			opened := err == nil
			go func() {
				if opened {
					holdCall(l.cfg, call, l.publishLive(""))
				}
				stop()
				h.tun.hangUp()
				release()
			}()
			return rc, true, err
		}
		stop()
	}
	log.Printf("tunel montado: no sirve tras %s (%v), callado %s, recibido %s, %s", time.Since(h.since).Round(time.Second),
		err, h.silence().Round(time.Millisecond), h.census(), h.tun.txState())
	h.close()
	return -1, false, err
}

// releaseHeld cuelga y suelta el tunel dejando libre el timbre.
func (l *standbyLink) releaseHeld() {
	h := l.held
	if h == nil {
		return
	}
	l.setHeld(nil)
	h.tun.hangUp()
	h.close()
}
