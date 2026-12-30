package main

import (
	"fmt"
	"log"
	"sync"
	"time"
)

// El timbre contesta "abierto" en cuanto acepta la orden, antes de que el
// abrepuertas haya actuado. Colgar en ese instante puede cortar el pulso, asi
// que la llamada se mantiene unos segundos. En ese rato se repite la orden una
// vez, por si la primera llego antes de que el timbre tomara la linea, y las
// pulsaciones nuevas entran por la llamada ya abierta.

const (
	// liveRepeat es cuando se repite la orden tras la primera respuesta.
	liveRepeat = 1500 * time.Millisecond
	// liveOrderWait es lo que se espera la respuesta en una llamada abierta.
	liveOrderWait = 3 * time.Second
)

type liveHold struct {
	order func() (int, error)
	hold  time.Duration
	// expired viaja con la llamada: lo devuelve la API en cada apertura.
	expired string

	mu     sync.Mutex
	until  time.Time
	closed bool
}

func newLiveHold(hold time.Duration, order func() (int, error)) *liveHold {
	return &liveHold{order: order, hold: hold, until: time.Now().Add(hold)}
}

// tap abre por la llamada en curso. ok es false si ya se colgo o no contesta.
func (v *liveHold) tap() (rc int, ok bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return -1, false, nil
	}
	rc, err = v.order()
	if err != nil {
		// Sesion muerta: no tiene sentido retener mas el timbre.
		v.closed = true
		return rc, false, err
	}
	v.until = time.Now().Add(v.hold)
	return rc, true, nil
}

// wait retiene la llamada hasta que vence y repite la orden una vez.
func (v *liveHold) wait(repeat time.Duration) {
	repeatAt := time.Now().Add(repeat)
	repeated := repeat >= v.hold
	for {
		time.Sleep(50 * time.Millisecond)
		v.mu.Lock()
		if !v.closed && !repeated && !time.Now().Before(repeatAt) {
			repeated = true
			rc, err := v.order()
			log.Printf("open: orden repetida en la misma llamada rc=%d err=%v", rc, err)
			if err != nil {
				v.closed = true
			}
		}
		if v.closed || !time.Now().Before(v.until) {
			v.closed = true
			v.mu.Unlock()
			return
		}
		v.mu.Unlock()
	}
}

// holdCall retiene una llamada recien usada para abrir. publish la ofrece a las
// pulsaciones que lleguen mientras dura.
func holdCall(cfg config, order func() (int, error), publish func(*liveHold)) {
	if cfg.openHold <= 0 {
		return
	}
	v := newLiveHold(cfg.openHold, order)
	publish(v)
	t0 := time.Now()
	v.wait(liveRepeat)
	publish(nil)
	log.Printf("open: llamada retenida %s", time.Since(t0).Round(100*time.Millisecond))
}

// publishLive ofrece la llamada retenida a las pulsaciones siguientes.
func (l *standbyLink) publishLive(expired string) func(*liveHold) {
	return func(v *liveHold) {
		if v != nil {
			v.expired = expired
		}
		l.liveMu.Lock()
		l.live = v
		l.liveMu.Unlock()
	}
}

// openLive abre por la llamada retenida de una apertura reciente, si la hay.
func (l *standbyLink) openLive() (int, string, bool) {
	l.liveMu.Lock()
	v := l.live
	l.liveMu.Unlock()
	if v == nil {
		return -1, "", false
	}
	rc, ok, err := v.tap()
	if !ok && err != nil {
		log.Printf("open: la llamada retenida no contesta: %v", err)
	}
	return rc, v.expired, ok
}

// sendOrder manda la orden de apertura por una sesion ya abierta.
func sendOrder(cfg config, tun *rbTunnel, key []byte, wait time.Duration) (int, error) {
	pkt, err := encryptPacket(key, 0xFE, unlockBody(cfg.pin, 1, 1), 4, 0, 0, 0, 0)
	if err != nil {
		return -1, notSent(err)
	}
	if err := tun.sendQuii(pkt); err != nil {
		return -1, notSent(err)
	}
	resp, err := waitUnlockReply(tun.incoming(), key, wait)
	if err != nil {
		return -1, fmt.Errorf("%w (%s)", err, tun.txState())
	}
	log.Printf("open: el timbre contesta % x", resp)
	return unlockResult(resp)
}
