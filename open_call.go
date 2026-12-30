package main

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// El timbre contesta "abierto" a una orden aunque todavia no haya tomado la
// linea del portal, y entonces no abre nada. Comprobado en la puerta: solo abre
// si la llamada ya da media. Por eso la orden espera al primer sonido o imagen.

// openMediaWait es lo que se espera a que la llamada de media antes de darla
// por perdida y montar otra.
const openMediaWait = 9 * time.Second

// errSilentCall: el timbre acepto la sesion pero no arranco la llamada.
var errSilentCall = errors.New("la llamada no dio sonido ni imagen")

// openCall lee una llamada en curso: avisa del primer sonido y de la primera
// imagen, tira la media y entrega las respuestas a la orden 4.
type openCall struct {
	cfg config
	tun *rbTunnel
	key []byte

	media   chan struct{} // primer sonido o imagen
	picture chan struct{}
	replies chan []byte
	quit    chan struct{}
	done    chan struct{}

	quitOnce sync.Once
	started  time.Time
}

// startOpenCall manda el play y empieza a escuchar.
func startOpenCall(cfg config, tun *rbTunnel, key []byte) (*openCall, error) {
	c := &openCall{
		cfg: cfg, tun: tun, key: key,
		media:   make(chan struct{}),
		picture: make(chan struct{}),
		replies: make(chan []byte, 4),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
		started: time.Now(),
	}
	if err := tun.sendQuiiPlay(); err != nil {
		return nil, notSent(err)
	}
	go c.read()
	return c, nil
}

func (c *openCall) read() {
	defer close(c.done)
	var buf []byte
	var sound, picture bool
	for {
		select {
		case <-c.quit:
			return
		case chunk, ok := <-c.tun.incoming():
			if !ok {
				return
			}
			var frames []mediaFrame
			frames, buf = consumeQuiiPacketsWith(c.key, append(buf, chunk...), func(p *packet) {
				if p.Type == 0xFE && (p.B13 == 4 || p.B14 == 4) {
					select {
					case c.replies <- append([]byte(nil), p.Command...):
					default:
					}
				}
			})
			for _, f := range frames {
				first := !sound && !picture
				if f.Video && !picture {
					picture = true
					log.Printf("open: primera imagen a los %d ms de llamar", time.Since(c.started).Milliseconds())
					close(c.picture)
				} else if !f.Video && !sound {
					sound = true
					log.Printf("open: primer sonido a los %d ms de llamar", time.Since(c.started).Milliseconds())
				} else {
					continue
				}
				if first {
					close(c.media)
				}
			}
		}
	}
}

// stop deja de leer; hay que hacerlo antes de colgar, que lee la confirmacion.
func (c *openCall) stop() {
	c.quitOnce.Do(func() { close(c.quit) })
	<-c.done
}

// awaitMedia espera a que la llamada este viva de verdad.
func (c *openCall) awaitMedia(wait time.Duration) error {
	select {
	case <-c.media:
		return nil
	case <-c.done:
		return notSent(fmt.Errorf("la llamada se corto antes de dar sonido o imagen"))
	case <-time.After(wait):
		return notSent(fmt.Errorf("%w en %s (%s)", errSilentCall, wait.Round(100*time.Millisecond), c.tun.txState()))
	}
}

// order manda la orden de apertura y espera la respuesta.
func (c *openCall) order(wait time.Duration) (int, error) {
	for len(c.replies) > 0 {
		<-c.replies
	}
	pkt, err := encryptPacket(c.key, 0xFE, unlockBody(c.cfg.pin, 1, 1), 4, 0, 0, 0, 0)
	if err != nil {
		return -1, notSent(err)
	}
	if err := c.tun.sendQuii(pkt); err != nil {
		return -1, notSent(err)
	}
	select {
	case resp := <-c.replies:
		log.Printf("open: orden a los %d ms de llamar, el timbre contesta % x", time.Since(c.started).Milliseconds(), resp)
		return unlockResult(resp)
	case <-c.done:
		return -1, fmt.Errorf("el tunel se cerro esperando la respuesta de apertura")
	case <-time.After(wait):
		return -1, fmt.Errorf("timeout esperando la respuesta de apertura (%s)", c.tun.txState())
	}
}

// pendingPicture devuelve el aviso de primera imagen si aun no ha llegado.
func (c *openCall) pendingPicture() <-chan struct{} {
	select {
	case <-c.picture:
		return nil
	default:
		return c.picture
	}
}

// openOnCall hace la llamada entera hasta la primera orden aceptada. La orden no
// sale nunca despues de deadline.
func openOnCall(cfg config, tun *rbTunnel, key []byte, deadline time.Time, wait time.Duration) (*openCall, int, error) {
	if !time.Now().Before(deadline) {
		return nil, -1, notSent(fmt.Errorf("se agoto el plazo para abrir"))
	}
	c, err := startOpenCall(cfg, tun, key)
	if err != nil {
		return nil, -1, err
	}
	if left := time.Until(deadline); left < wait {
		wait = left
	}
	if err := c.awaitMedia(wait); err != nil {
		return c, -1, err
	}
	if cfg.dryOpen {
		// Deja que lleguen las dos para poder comparar sonido e imagen.
		select {
		case <-c.picture:
			time.Sleep(300 * time.Millisecond)
		case <-time.After(3 * time.Second):
		}
		return c, 0, nil
	}
	rc, err := c.order(liveOrderWait)
	return c, rc, err
}
