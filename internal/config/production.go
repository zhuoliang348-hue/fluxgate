package config

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
	"golang.org/x/net/http/httpguts"
)

var envRef = regexp.MustCompile(`\$\{([a-zA-Z_][a-zA-Z_0-9]*)(:-([^}]*))?\}`)

func expand(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode && n.ShortTag() == "!!str" && strings.Contains(n.Value, "${") {
		var missing string
		n.Value = envRef.ReplaceAllStringFunc(n.Value, func(ref string) string {
			match := envRef.FindStringSubmatch(ref)
			v, set := os.LookupEnv(match[1])
			if v == "" && match[2] != "" {
				return match[3]
			}
			if !set {
				missing = match[1]
			}
			return v
		})
		if missing != "" {
			return fmt.Errorf("configuration requires environment variable %s (line %d)", missing, n.Line)
		}
		n.Style = yaml.DoubleQuotedStyle
	}
	for _, child := range n.Content {
		if err := expand(child); err != nil {
			return err
		}
	}
	return nil
}

func (c Config) Redacted() Config {
	const mask = "[REDACTED]"
	c.Upstreams = slices.Clone(c.Upstreams)
	for i := range c.Upstreams {
		u := &c.Upstreams[i]
		u.APIKey = mask
		u.ExtraHeaders = maps.Clone(u.ExtraHeaders)
		for k := range u.ExtraHeaders {
			lower := strings.ReplaceAll(strings.ToLower(k), "_", "-")
			for _, part := range []string{"authorization", "api-key", "apikey", "token", "secret"} {
				if strings.Contains(lower, part) {
					u.ExtraHeaders[k] = mask
					break
				}
			}
		}
	}
	c.Control.AuthToken, c.Redis.Password, c.Server.MetricsToken, c.Batch.WebhookSecret = mask, mask, mask, mask
	return c
}

func (w WorkerConfig) validateRatios() error {
	if !(w.BatchRPMRatio > 0 && w.BatchRPMRatio <= 1 && w.BatchTPMRatio > 0 && w.BatchTPMRatio <= 1) {
		return errors.New("worker.batch_rpm_ratio and batch_tpm_ratio must be in (0,1]")
	}
	return nil
}

func (c ControlConfig) ValidateSecurity() error {
	if !validToken(c.AuthToken) {
		return errors.New("invalid control.auth_token")
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return errors.New("control.tls_cert_file and tls_key_file must be supplied together")
	}
	if !c.TLSEnabled && (c.TLSCAFile != "" || c.TLSCertFile != "" || c.TLSServerName != "") {
		return errors.New("control TLS settings require tls_enabled")
	}
	for _, v := range []string{c.TLSCAFile, c.TLSCertFile, c.TLSKeyFile, c.TLSServerName} {
		if strings.TrimSpace(v) != v || strings.ContainsAny(v, "\x00\r\n") {
			return errors.New("invalid control TLS settings")
		}
	}
	return nil
}

func validToken(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return r < 33 || r > 126 })
}

func (c Config) validateProduction() error {
	if err := c.Control.ValidateSecurity(); err != nil {
		return err
	}
	if c.Server.MaxHeaderBytes <= 0 || !validToken(c.Server.MetricsToken) {
		return errors.New("invalid server.max_header_bytes or metrics_token")
	}
	if addr := c.Server.MetricsListenAddr; addr != "" {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || !validPort(port) || strings.ContainsAny(host, " \t\n/") || addr == c.Server.ListenAddr {
			return errors.New("invalid or conflicting server.metrics_listen_addr")
		}
	}
	l := c.Ledger
	if l.ReservationTTL <= 0 || l.BatchReservationTTL <= 0 || l.ReaperInterval <= 0 || l.ReaperBatchSize <= 0 {
		return errors.New("ledger reservation_ttl, batch_reservation_ttl, reaper_interval and reaper_batch_size must be positive")
	}
	if c.Batch.MaxActiveItemsPerTenant < 0 {
		return errors.New("batch.max_active_items_per_tenant must be non-negative")
	}
	return c.Worker.validateRatios()
}

func (u UpstreamConfig) validateOptions() error {
	if u.RPMLimit < 0 || u.RPMLimit > 1e10 || u.TPMLimit < 0 || u.TPMLimit > 1e10 {
		return errors.New("rpm_limit and tpm_limit must be in [0,1e10]")
	}
	for k, v := range u.ModelMap {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" || !httpguts.ValidHeaderFieldValue(v) {
			return errors.New("invalid model_map")
		}
	}
	for k, v := range u.ExtraHeaders {
		if !httpguts.ValidHeaderFieldName(k) || !httpguts.ValidHeaderFieldValue(v) || strings.TrimSpace(v) == "" {
			return errors.New("invalid extra_headers")
		}
		switch strings.ToLower(k) {
		case "host", "content-length", "transfer-encoding":
			return errors.New("extra_headers cannot override HTTP framing")
		}
	}
	return nil
}

func (u UpstreamConfig) UpstreamModel(logical string) string {
	if name := u.ModelMap[logical]; name != "" {
		return name
	}
	return logical
}
