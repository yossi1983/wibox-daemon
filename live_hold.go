package main

import (
	"log"
	"sync"
	"time"
)

// Colgar nada mas contestar el timbre puede cortar el pulso del abrepuertas, asi
// que la llamada se mantiene unos segundos. En ese rato se repite la orden con
// la primera imagen y una vez mas despues, y las pulsaciones nuevas entran por
// la llamada ya abierta.

const (
	// liveRepeat es cuando se repite la orden tras la primera respuesta.
	liveRepeat = 1500 * time.Millisecond
	// liveOrderWait es lo que se espera la respuesta en una llamada abierta.
	liveOrderWait = 3 * time.Second
)

type liveHold struct {
	order func() (int, error)
	hold  time.Duration
	// picture avisa de la primera imagen si la orden salio con el sonido.
	picture <-chan struct{}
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

// repeat manda otra vez la orden y alarga la llamada.
func (v *liveHold) repeat(why string) {
	rc, err := v.order()
	log.Printf("open: orden repetida (%s) rc=%d err=%v", why, rc, err)
	if err != nil {
		v.closed = true
		return
	}
	v.until = time.Now().Add(v.hold)
}

// wait retiene la llamada hasta que vence. Repite la orden con la primera
// imagen y una vez mas pasado un rato.
func (v *liveHold) wait(after time.Duration) {
	repeatAt := time.Now().Add(after)
	repeated := after >= v.hold
	for {
		time.Sleep(50 * time.Millisecond)
		v.mu.Lock()
		select {
		case <-v.picture:
			v.picture = nil
			if !v.closed {
				v.repeat("primera imagen")
			}
			repeatAt = time.Now().Add(after)
		default:
		}
		if !v.closed && !repeated && !time.Now().Before(repeatAt) {
			repeated = true
			v.repeat("por si acaso")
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
func holdCall(cfg config, call *openCall, publish func(*liveHold)) {
	if cfg.openHold <= 0 {
		return
	}
	v := newLiveHold(cfg.openHold, func() (int, error) { return call.order(liveOrderWait) })
	v.picture = call.pendingPicture()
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
