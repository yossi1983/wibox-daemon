package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// El host de discovery se pregunta primero y, si falla, se prueba el de login.
func TestDiscoveryFallsBackToLoginHost(t *testing.T) {
	servicesVal = nil
	defer func() { servicesVal = nil }()
	var order []string
	host := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			order = append(order, name)
			w.WriteHeader(http.StatusBadGateway)
		}))
	}
	disc, login := host("discovery"), host("login")
	defer disc.Close()
	defer login.Close()

	if _, err := cachedUstServices(config{baseURL: login.URL, discoveryURL: disc.URL}); err == nil {
		t.Fatal("dos 502 deberian dar error")
	}
	if len(order) != 2 || order[0] != "discovery" || order[1] != "login" {
		t.Fatalf("orden %v", order)
	}
}
