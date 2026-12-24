package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

// El gateway olvida el primer jsessionid, como hace el del fabricante.
func TestReloginDropsDeadCookie(t *testing.T) {
	n := 0
	dead := map[string]bool{}
	pending := map[string]string{}
	re := regexp.MustCompile(`<command>([^<]+)`)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := strings.TrimPrefix(r.Header.Get("Cookie"), "jsessionid=")
		if c == "" {
			n++
			w.Header().Set("Set-Cookie", fmt.Sprintf("jsessionid=s%d; path=/", n))
			return
		}
		if dead[c] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			m := re.FindStringSubmatch(string(b))
			pending[c] = `<envelope><header><command>` + m[1] + `</command><result>0</result><session>x</session></header><content><account-id>1</account-id><token>T</token></content></envelope>`
			return
		}
		io.WriteString(w, pending[c])
	}))
	defer s.Close()

	d := &daemon{cfg: config{account: "a", password: "p"}, auth: NewUserAuth(s.URL, "003-2021-x")}
	if err := d.login(); err != nil {
		t.Fatal(err)
	}
	dead["s1"] = true
	if err := d.relogin(); err != nil {
		t.Fatalf("relogin: %v", err)
	}
}
