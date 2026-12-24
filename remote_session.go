package main

import (
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

// El gateway publica en query-hlrv2 un re-maxtime de 240 s: dentro de esa
// ventana los servicios devueltos siguen valiendo, asi que se cachean y se
// ahorra un salto HTTP completo en cada apertura.
const servicesTTL = 240 * time.Second

var (
	servicesMu  sync.Mutex
	servicesVal *ustServices
	servicesAt  time.Time
)

func cachedUstServices(cfg config) (*ustServices, error) {
	servicesMu.Lock()
	defer servicesMu.Unlock()
	if servicesVal != nil && time.Since(servicesAt) < servicesTTL {
		return servicesVal, nil
	}
	// El host de login puede responder 502 a query-hlrv2, asi que se pregunta
	// antes al de discovery y el de login queda de reserva.
	base := cfg.discoveryURL
	if base == "" {
		base = cfg.baseURL
	}
	log.Printf("discovery en %s", base)
	s, err := queryUstServices(base, cfg.clientID, ustOEM, ustApp, 15*time.Second)
	if err != nil && base != cfg.baseURL {
		log.Printf("discovery en %s: %v, se prueba %s", base, err, cfg.baseURL)
		s, err = queryUstServices(cfg.baseURL, cfg.clientID, ustOEM, ustApp, 15*time.Second)
	}
	if err != nil {
		return nil, err
	}
	servicesVal, servicesAt = s, time.Now()
	return s, nil
}

// remoteSession es la cadena remota ya establecida hasta tener un peer UDP
// vivo: discovery, broker UST, p2pconnect, natcheck y sonda de handshake.
type remoteSession struct {
	conn        *net.UDPConn
	mqtt        *ustMqtt
	services    *ustServices
	info        *p2pConnectInfo
	sessionFlag string
	probe       *probeResult
	localPort   int
}

func (s *remoteSession) close() {
	if s.mqtt != nil {
		s.mqtt.close()
	}
	if s.conn != nil {
		s.conn.Close()
	}
}

// ustConfig junta lo que necesita el cliente MQTT.
func ustConfig(cfg config, services *ustServices, session string) ustMqttConfig {
	return ustMqttConfig{
		BrokerURL: services.mqttURL(),
		ClientID:  cfg.clientID,
		DeviceID:  cfg.deviceID,
		Session:   session,
		Attempts:  cfg.remoteAttempts,
		AwakePoll: cfg.remotePoll,
		Budget:    cfg.remoteBudget,
	}
}

// establishRemote recorre la cadena remota con un cliente MQTT propio.
func establishRemote(cfg config, session string) (*remoteSession, error) {
	if cfg.deviceID == "" {
		return nil, fmt.Errorf("falta WIBOX_DEVICE_ID")
	}
	services, err := cachedUstServices(cfg)
	if err != nil {
		return nil, err
	}
	m := newUstMqtt(ustConfig(cfg, services, session))
	if err := m.connectAndRegister(); err != nil {
		m.close()
		return nil, err
	}
	budget := cfg.remoteBudget
	if budget <= 0 {
		budget = 240 * time.Second
	}
	s, err := establishWith(cfg, m, true, time.Now().Add(budget))
	if err != nil {
		m.close()
		return nil, err
	}
	return s, nil
}

// establishWith va desde un enlace MQTT registrado hasta un peer listo para el
// tunel. El socket UDP es el mismo para natcheck, sonda y tunel: su puerto
// local se anuncia en update-netinfo antes de sondear, y el timbre responde
// ahi. Con owned la sesion cierra el MQTT al terminar; sin el, es del llamante.
func establishWith(cfg config, m *ustMqtt, owned bool, deadline time.Time) (*remoteSession, error) {
	t0 := time.Now()
	mark := func(etapa string) {
		log.Printf("tiempo: %s %d ms", etapa, time.Since(t0).Milliseconds())
	}
	services, err := cachedUstServices(cfg)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		return nil, fmt.Errorf("socket UDP: %w", err)
	}
	// El tunel mueve video y audio a rafagas y el buffer por defecto se queda
	// corto: se pierden datagramas y el H264 llega con huecos. Se pide un
	// buffer grande (el sistema limita a lo que permita net.core.rmem_max).
	if rerr := conn.SetReadBuffer(8 * 1024 * 1024); rerr != nil && debugOn() {
		log.Printf("socket UDP: buffer de lectura no ampliado: %v", rerr)
	}
	_ = conn.SetWriteBuffer(2 * 1024 * 1024)
	localPort := conn.LocalAddr().(*net.UDPAddr).Port
	localIPs := localIPv4s()

	info, sessionFlag, err := m.p2pConnect(localIPs, localPort, "", deadline)
	if err != nil {
		conn.Close()
		return nil, err
	}
	mark("p2pconnect")

	s := &remoteSession{
		conn:        conn,
		services:    services,
		info:        info,
		sessionFlag: sessionFlag,
		localPort:   localPort,
	}

	// Nuestro mapping externo, que el timbre necesita para responder.
	if mapped := natcheckPublic(conn, services.testAddress()); mapped != nil {
		if err := m.publishNetinfo(localIPs, localPort, mapped.IP.String(), mapped.Port); err != nil {
			log.Printf("update-netinfo tras natcheck: %v", err)
		}
	}
	mark("natcheck")

	probe, err := runProbeWithHandshake(conn, info, sessionFlag, info.ResponseSessionID, localPort, 1500*time.Millisecond, 3)
	if err != nil {
		conn.Close()
		return nil, err
	}
	s.probe = probe
	mark("sonda")

	// Si el peer no es de red local y no nos ha sondeado el, hay que abrir el
	// agujero del NAT esperando su sondeo y contestandolo.
	if probe.rank < 3 && !probe.acked {
		if peer := runActiveHandshake(conn, sessionFlag, 8*time.Second, probe.peer); peer != nil {
			log.Printf("handshake activo peer=%s", peer)
			probe.peer = peer
		}
		mark("handshake")
	}
	if owned {
		s.mqtt = m
	}
	return s, nil
}
