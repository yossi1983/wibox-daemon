package main

import (
	"errors"
	"fmt"
	"log"
	"time"
)

// waitQuiiSetup espera la respuesta del setup QUII, que son 32 bytes en claro
// con 0xA9 en el primer byte.
func waitQuiiSetup(in <-chan []byte, timeout time.Duration) ([]byte, error) {
	deadline := time.After(timeout)
	var buf []byte
	for {
		select {
		case chunk, ok := <-in:
			if !ok {
				return nil, fmt.Errorf("el tunel se cerro esperando el setup")
			}
			buf = append(buf, chunk...)
			if len(buf) >= 32 {
				return buf[:32], nil
			}
		case <-deadline:
			return nil, fmt.Errorf("timeout esperando la respuesta del setup QUII")
		}
	}
}

// unlockResult traduce la respuesta del canal transparente a un codigo: 0 es
// exito, -10029 contrasena rechazada y -1 cualquier otro rechazo.
func unlockResult(resp []byte) (int, error) {
	if len(resp) < 2 {
		return -1, fmt.Errorf("respuesta de apertura corta: % x", resp)
	}
	if resp[0] == 0 {
		return 0, nil
	}
	if resp[1] == 2 {
		return -10029, fmt.Errorf("contrasena de apertura rechazada")
	}
	return -1, fmt.Errorf("apertura rechazada: % x", resp)
}

// notSentError marca un fallo anterior a mandar la orden: reintentar no puede
// abrir dos veces.
type notSentError struct{ err error }

func (e notSentError) Error() string { return e.err.Error() }
func (e notSentError) Unwrap() error { return e.err }

func notSent(err error) error { return notSentError{err} }

func wasNotSent(err error) bool {
	var e notSentError
	return errors.As(err, &e)
}

// remoteOpen abre la puerta por la cadena remota propia: tunel RB-UDP hasta el
// timbre y la misma orden QUII que por LAN. No depende del movil ni del SDK
// del fabricante.
func remoteOpen(cfg config, session string, key []byte, password string) (int, error) {
	if cfg.pin == "" {
		return -1, fmt.Errorf("falta WIBOX_UNLOCK_PASSWORD: el pin es obligatorio para abrir")
	}
	if len(key) != 32 {
		return -1, fmt.Errorf("data-encode-key de %d bytes, se esperaban 32", len(key))
	}
	budget := cfg.remoteBudget
	if budget <= 0 {
		budget = 240 * time.Second
	}
	deadline := time.Now().Add(budget)
	s, err := establishRemote(cfg, session)
	if err != nil {
		return -1, notSent(err)
	}
	rc, hang, err := openOver(cfg, s, key, password, deadline)
	hang()
	return rc, err
}

// openOver monta el tunel sobre una sesion establecida y manda la orden de
// apertura. La orden no sale nunca despues de deadline: una puerta que se abre
// minutos despues de pulsar es peor que una que no se abre. hang cuelga y suelta
// el timbre; hay que llamarla siempre.
func openOver(cfg config, s *remoteSession, key []byte, password string, deadline time.Time) (rc int, hang func(), err error) {
	if s.probe == nil || s.probe.peer == nil {
		return -1, s.close, notSent(fmt.Errorf("sin peer para el tunel"))
	}
	tun := newRbTunnel(s.conn, s.probe.peer, s.sessionFlag, key, password, cfg.channel, cfg.stream)
	tun.keepUnanswered = true
	tun.start()
	hang = func() {
		tun.hangUp()
		tun.close()
		s.close()
	}

	if err := tun.awaitConnected(4 * time.Second); err != nil {
		return -1, hang, notSent(err)
	}
	log.Printf("tunel RB-UDP conectado con %s", s.probe.peer)

	if err := openQuii(tun, 3*time.Second); err != nil {
		return -1, hang, notSent(err)
	}
	rc, err = sendUnlock(cfg, tun, key, deadline, 8*time.Second)
	return rc, hang, err
}

// openQuii abre la sesion QUII sobre un tunel conectado.
func openQuii(tun *rbTunnel, wait time.Duration) error {
	// El setup lo manda el propio tunel en cuanto el timbre le asigna canal; aqui
	// solo se espera el identificador y la respuesta.
	var setup []byte
	err := tun.whileResending(func() error {
		if _, err := tun.awaitQuiiDestID(wait); err != nil {
			return err
		}
		var err error
		setup, err = waitQuiiSetup(tun.incoming(), wait)
		return err
	})
	if err != nil {
		return err
	}
	if setup[0] != 0xA9 {
		return fmt.Errorf("setup con tipo 0x%02x", setup[0])
	}
	if setup[9] != 0 {
		return fmt.Errorf("setup rechazado status=%d", setup[9])
	}
	if setup[10] != 2 || setup[11] != 1 {
		return fmt.Errorf("setup crypto=%d sha=%d", setup[10], setup[11])
	}
	log.Printf("setup QUII ok crypto=%d sha=%d", setup[10], setup[11])

	return nil
}

// sendUnlock manda la orden por una sesion QUII ya abierta.
func sendUnlock(cfg config, tun *rbTunnel, key []byte, deadline time.Time, wait time.Duration) (int, error) {
	if time.Now().After(deadline) {
		return -1, notSent(fmt.Errorf("se agoto el plazo para abrir"))
	}

	if cfg.dryOpen {
		return 0, nil
	}

	// El play va despues del setup, no antes: sin play el timbre no abre el
	// flujo ni completa el play sync.
	if err := tun.sendQuiiPlay(); err != nil {
		return -1, notSent(err)
	}

	// La apertura va por el mismo canal transparente que en local: orden 4 con
	// el SHA-256 del pin. Lo unico que cambia es el transporte.
	pkt, err := encryptPacket(key, 0xFE, unlockBody(cfg.pin, 1, 1), 4, 0, 0, 0, 0)
	if err != nil {
		return -1, notSent(err)
	}
	if err := tun.sendQuii(pkt); err != nil {
		return -1, notSent(err)
	}

	rc := -1
	err = tun.whileResending(func() error {
		resp, err := waitUnlockReply(tun.incoming(), key, wait)
		if err != nil {
			return err
		}
		rc, err = unlockResult(resp)
		return err
	})
	return rc, err
}

// waitUnlockReply espera la respuesta a la orden 4 entre lo demas que llegue.
func waitUnlockReply(in <-chan []byte, key []byte, timeout time.Duration) ([]byte, error) {
	deadline := time.After(timeout)
	var buf, resp []byte
	for {
		select {
		case chunk, ok := <-in:
			if !ok {
				return nil, fmt.Errorf("el tunel se cerro esperando la respuesta de apertura")
			}
			buf = append(buf, chunk...)
			_, buf = consumeQuiiPacketsWith(key, buf, func(p *packet) {
				if p.Type == 0xFE && (p.B13 == 4 || p.B14 == 4) {
					resp = p.Command
				}
			})
			if resp != nil {
				return resp, nil
			}
		case <-deadline:
			return nil, fmt.Errorf("timeout esperando la respuesta de apertura")
		}
	}
}
