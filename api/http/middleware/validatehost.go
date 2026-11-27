package middleware

import (
	"net"
	"net/http"
	"strings"

	api "github.com/jt0/gomer/api/http"
)

func ValidateHost(addr string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if addr == "" {
			return next
		}

		valid := validHosts(addr)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw, flush := api.AsResponseWriter(&w)
			defer flush()

			if !valid[hostFrom(r.Host)] {
				rw.WriteError(api.UnknownHost(r.Host))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func validHosts(addr string) map[string]bool {
	host := hostFrom(addr)
	valid := map[string]bool{host: true}
	if host == "*" || host == "" || host == "localhost" || net.ParseIP(host).IsLoopback() {
		delete(valid, "") // empty host is wildcard bind: loopback names only
		valid["localhost"], valid["127.0.0.1"], valid["::1"] = true, true, true
	}
	return valid
}

func hostFrom(hostPort string) string {
	host, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		host = strings.TrimSpace(hostPort) // no port
	}

	if len(host) > 1 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}

	return strings.ToLower(host)
}
