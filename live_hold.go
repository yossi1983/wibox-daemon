package main

import (
	"log"
	"sync"
	"time"
)

// Tras la primera orden la llamada se mantiene y la orden se repite cada poco:
// el timbre contesta que si a todas, tambien a las que llegan antes de que el
// portal reaccione, y no hay forma de saber cual abrio. Las pulsaciones nuevas
// entran por la llamada ya abierta.

const (
	// liveRepeat es cada cuanto se repite la orden durante la llamada.
	liveRepeat = 2 * time.Second
	// liveOrderWait es lo que se espera la respuesta en una llamada abierta.
	liveOrderWait = 3 * time.Second
	// liveTapHold es lo minimo que sigue la llamada tras una pulsacion.
	liveTapHold = 5 * time.Second
	// liveKeepalive va como en la camara: sin el, el timbre corta.
	liveKeepalive = 10 * time.Second
	// callRest es lo que el timbre necesita entre colgar y la llamada siguiente.
	// Medido: a los 2 y 4 s se queda mudo, a los 14 s va bien.
	callRest = 12 * time.Second
)

type liveHold struct {
	order func() (int, error)
	// expired viaja con la llamada: lo devuelve la API en cada apertura.
	expired string

	mu     sync.Mutex
	until  time.Time
	fails  int
	closed bool
}

func newLiveHold(hold time.Duration, order func() (int, error)) *liveHold {
	return &liveHold{order: order, until: time.Now().Add(hold)}
}

// send manda la orden. Un fallo suelto se tolera; dos seguidos son una sesion
// muerta y no tiene sentido retener mas el timbre.
func (v *liveHold) send() (int, error) {
	rc, err := v.order()
	if err == nil {
		v.fails = 0
	} else if v.fails++; v.fails >= 2 {
		v.closed = true
	}
	return rc, err
}

// tap abre por la llamada en curso. ok es false si ya se colgo o no contesta.
func (v *liveHold) tap() (rc int, ok bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return -1, false, nil
	}
	rc, err = v.send()
	if err != nil {
		return rc, false, err
	}
	if until := time.Now().Add(liveTapHold); until.After(v.until) {
		v.until = until
	}
	return rc, true, nil
}

// wait retiene la llamada hasta que vence, repitiendo la orden cada every.
func (v *liveHold) wait(every time.Duration) {
	next := time.Now().Add(every)
	for {
		time.Sleep(50 * time.Millisecond)
		v.mu.Lock()
		now := time.Now()
		if v.closed || !now.Before(v.until) {
			v.closed = true
			v.mu.Unlock()
			return
		}
		if !now.Before(next) {
			if _, err := v.send(); err != nil {
				log.Printf("open: repeticion sin respuesta: %v", err)
			}
			next = time.Now().Add(every)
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

// restBell espera lo que falte para que el timbre admita otra llamada. Con el
// cerrojo tomado.
func (l *standbyLink) restBell(deadline time.Time) {
	wait := time.Until(l.restUntil)
	if left := time.Until(deadline); left < wait {
		wait = left
	}
	if wait > 0 {
		log.Printf("open: el timbre descansa %s tras la llamada anterior", wait.Round(100*time.Millisecond))
		time.Sleep(wait)
	}
}
