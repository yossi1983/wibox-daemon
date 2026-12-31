package main

import (
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

// Lo lento de una apertura no es abrir: es entrar en el cloud, conectar con el
// broker y despertar al timbre. El enlace en espera tiene hechas las tres cosas
// de antemano. No monta tunel ni pide video, asi que no ocupa la unica sesion
// QUII del timbre y los demas vecinos lo pueden seguir usando.

// standbyTokenTTL es cada cuanto se renueva el token del dispositivo. De paso
// descubre si la sesion del cloud ha muerto antes de que alguien pulse.
const standbyTokenTTL = 5 * time.Minute

type standbyLink struct {
	cfg      config
	creds    func() (*DeviceToken, string, error)
	services func(config) (*ustServices, error)

	// mu lo tiene la ronda de mantenimiento o la apertura en curso, nunca las
	// dos: ambas leen del mismo buzon MQTT.
	mu      sync.Mutex
	mqtt    *ustMqtt
	token   *DeviceToken
	session string
	tokenAt time.Time
	fails   int
	held    *heldTunnel
	retryAt time.Time
	backoff time.Duration
	pingAt  time.Time

	liveMu sync.Mutex
	live   *liveHold

	// restUntil lo protege mu: antes de esa hora una llamada nueva sale muda.
	restUntil time.Time

	stateMu   sync.Mutex
	awake     bool
	awakeAt   time.Time
	heldSince time.Time
}

func newStandbyLink(d *daemon) *standbyLink {
	return &standbyLink{
		cfg:      d.cfg,
		services: cachedUstServices,
		creds: func() (*DeviceToken, string, error) {
			if err := d.login(); err != nil {
				return nil, "", err
			}
			var tok *DeviceToken
			err := d.cloudCall(func() error {
				var e error
				tok, e = d.auth.DeviceToken(d.cfg.deviceID)
				return e
			})
			return tok, d.auth.session, err
		},
	}
}

func (l *standbyLink) run(every time.Duration, stop <-chan struct{}) {
	for {
		wait := every
		err := l.renew()
		if err == nil && l.cfg.keepUDP {
			wait = heldBeat
			err = l.hold(every)
		} else if err == nil {
			err = l.ping()
		}
		if err != nil {
			log.Printf("espera: %v", err)
			// Enlace caido o timbre dormido: cuanto antes se arregle, menos
			// probable es que lo pague una apertura.
			if wait > 5*time.Second {
				wait = 5 * time.Second
			}
		}
		select {
		case <-stop:
			l.mu.Lock()
			l.releaseHeld()
			l.dropLocked()
			l.mu.Unlock()
			return
		case <-time.After(wait):
		}
	}
}

func (l *standbyLink) dropLocked() {
	if l.mqtt != nil {
		l.mqtt.close()
		l.mqtt = nil
	}
}

// renew mantiene frescos discovery y token. El cloud a veces tarda medio minuto
// en admitir que la sesion ha muerto, asi que se le pregunta sin el cerrojo: una
// apertura no puede quedarse esperando a eso.
func (l *standbyLink) renew() error {
	if _, err := l.services(l.cfg); err != nil {
		return err
	}
	l.mu.Lock()
	fresh := l.token != nil && time.Since(l.tokenAt) < standbyTokenTTL
	l.mu.Unlock()
	if fresh {
		return nil
	}
	tok, session, err := l.creds()
	if err != nil {
		return fmt.Errorf("token: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.setCreds(tok, session)
}

// ping pide un p2pconnect y no sigue: es lo que mantiene despierto al timbre.
// device-awaken solo no basta: medido, tras cuatro minutos asi la primera
// apertura tardo 18 s. No monta tunel, luego la sesion queda libre.
func (l *standbyLink) ping() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mqtt == nil {
		if err := l.dial(); err != nil {
			return err
		}
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		return err
	}
	defer conn.Close()
	port := conn.LocalAddr().(*net.UDPAddr).Port
	_, _, err = l.mqtt.p2pConnect(localIPv4s(), port, "", time.Now().Add(8*time.Second))
	l.setAwake(err == nil)
	if err != nil {
		l.dropLocked()
	}
	return err
}

func (l *standbyLink) setAwake(on bool) {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.awake != on || l.awakeAt.IsZero() {
		log.Printf("espera: timbre despierto=%v", on)
		l.awakeAt = time.Now()
	}
	l.awake = on
}

func (l *standbyLink) isAwake() bool {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	return l.awake
}

// setCreds se llama con el cerrojo tomado.
func (l *standbyLink) setCreds(tok *DeviceToken, session string) error {
	if len(tok.DataEncodeKey) != 32 {
		return fmt.Errorf("data-encode-key de %d bytes, se esperaban 32", len(tok.DataEncodeKey))
	}
	if session != l.session {
		// La sesion viaja en la cabecera de cada mensaje MQTT.
		l.dropLocked()
	}
	l.token, l.session, l.tokenAt = tok, session, time.Now()
	return nil
}

func (l *standbyLink) refreshToken() error {
	tok, session, err := l.creds()
	if err != nil {
		return fmt.Errorf("token: %w", err)
	}
	return l.setCreds(tok, session)
}

func (l *standbyLink) dial() error {
	services, err := l.services(l.cfg)
	if err != nil {
		return err
	}
	m := newUstMqtt(ustConfig(l.cfg, services, l.session))
	if err := m.connectAndRegister(); err != nil {
		m.close()
		return err
	}
	l.mqtt = m
	return nil
}

// open abre la puerta por el enlace ya montado. Si algo falla antes de mandar
// la orden devuelve errNotSent y quien llama puede reintentar.
func (l *standbyLink) open(deadline time.Time, dry bool) (int, string, error) {
	t0 := time.Now()
	// Si hay otra apertura en marcha, su llamada sirve en cuanto este viva.
	for {
		if !dry {
			if rc, expired, ok := l.openLive(); ok {
				log.Printf("open: respuesta en %d ms por la llamada abierta", time.Since(t0).Milliseconds())
				return rc, expired, nil
			}
		}
		if l.mu.TryLock() {
			break
		}
		if !time.Now().Before(deadline) {
			return -1, "", notSent(fmt.Errorf("el timbre sigue ocupado con otra apertura"))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if l.token == nil {
		if err := l.refreshToken(); err != nil {
			l.mu.Unlock()
			return -1, "", notSent(err)
		}
	}
	key := []byte(l.token.DataEncodeKey)
	expired := l.token.Expired
	if rc, ok, err := l.openHeld(key, deadline, dry); ok {
		log.Printf("open: respuesta en %d ms por el tunel montado", time.Since(t0).Milliseconds())
		return rc, expired, err
	}
	if l.mqtt == nil {
		if err := l.dial(); err != nil {
			l.mu.Unlock()
			return -1, "", notSent(err)
		}
	}
	l.restBell(deadline)
	// Si en este plazo no contesta nadie, el sospechoso es el enlace: mejor
	// montarlo de nuevo que gastar en el todo el presupuesto.
	linkDeadline := time.Now().Add(8 * time.Second)
	if linkDeadline.After(deadline) {
		linkDeadline = deadline
	}
	s, err := establishWith(l.cfg, l.mqtt, false, linkDeadline)
	if err != nil {
		// Puede ser el enlace: el siguiente intento lo monta de cero.
		l.dropLocked()
		l.mu.Unlock()
		return -1, "", notSent(err)
	}
	cfg := l.cfg
	cfg.dryOpen = dry
	rc, call, hang, err := openOver(cfg, s, key, remotePlayPassword(l.token), deadline)
	log.Printf("open: respuesta en %d ms desde la pulsacion", time.Since(t0).Milliseconds())
	// Se contesta ya y se cuelga por detras; hasta que cuelgue, el cerrojo
	// evita que otra apertura choque con esta sesion.
	go func() {
		if err == nil && !dry {
			holdCall(l.cfg, call, l.publishLive(expired))
		}
		hang()
		if call != nil {
			l.restUntil = time.Now().Add(callRest)
		}
		// Un tropiezo suelto es del rele y el reintento va mas rapido con el
		// enlace montado; si se repite, token o enlace son sospechosos.
		if err == nil {
			l.fails = 0
		} else if errors.Is(err, errSilentCall) {
			// Puede ser la contrasena del play, que caduca sin aviso. Se renueva
			// por detras: pedirla aqui puede costar un minuto con el cloud mal.
			l.tokenAt = time.Time{}
		} else if l.fails++; l.fails >= 2 {
			l.fails = 0
			l.dropLocked()
			l.tokenAt = time.Time{}
			l.token = nil
		}
		l.mu.Unlock()
	}()
	return rc, expired, err
}
