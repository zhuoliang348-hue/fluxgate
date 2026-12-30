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

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/upstream"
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
		u.BillingAccessKeyID, u.BillingAccessKeySecret = mask, mask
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
	c.seedRefs = nil
	c.Admin.Token = mask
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
	if err := validateBillingRefs(c.Upstreams); err != nil {
		return err
	}
	if c.Control.SyncInterval < 0 {
		return errors.New("control.sync_interval cannot be negative")
	}
	if c.Admin.Enabled && (len(c.Admin.Token) < 16 || !validToken(c.Admin.Token)) {
		return errors.New("admin.token requires at least 16 printable non-space ASCII characters")
	}
	if addr := c.Admin.ListenAddr; addr != "" {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || !validPort(port) || strings.ContainsAny(host, " \t\r\n/") || conflicts(addr, c.Server.ListenAddr) || conflicts(addr, c.Server.MetricsListenAddr) {
			return errors.New("invalid or conflicting admin.listen_addr")
		}
	}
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

func conflicts(a, b string) bool {
	ha, pa, _ := net.SplitHostPort(a)
	hb, pb, _ := net.SplitHostPort(b)
	wildcard := func(h string) bool { return h == "" || net.ParseIP(h).IsUnspecified() }
	local := func(h string) bool { return strings.EqualFold(h, "localhost") || net.ParseIP(h).IsLoopback() }
	return strings.TrimLeft(pa, "0") == strings.TrimLeft(pb, "0") && (strings.EqualFold(ha, hb) || wildcard(ha) || wildcard(hb) || local(ha) && local(hb))
}

// ResolveUpstreams clones every slice and map before publishing the snapshot.
// Reuse the YAML scalar expander, including defaults and map keys.
func ResolveUpstreams(in []UpstreamConfig) ([]UpstreamConfig, error) {
	var root yaml.Node
	if err := root.Encode(in); err != nil {
		return nil, err
	}
	if err := expand(&root); err != nil {
		return nil, err
	}
	var out []UpstreamConfig
	if err := root.Decode(&out); err != nil {
		return nil, errors.New("invalid upstream expansion")
	}
	for _, u := range out {
		if !httpguts.ValidHeaderFieldValue(u.APIKey) {
			return nil, errors.New("invalid upstream credential")
		}
	}
	if err := validateBillingRefs(out); err != nil {
		return nil, err
	}
	if err := upstream.Validate(out); err != nil {
		return nil, err
	}
	return out, nil
}

// The ledger holds references, but a live configuration must not contain
// unresolved or malformed expressions in the credentials it signs with.
func validateBillingRefs(items []UpstreamConfig) error {
	for _, u := range items {
		if strings.Contains(u.BillingAccessKeyID, "${") || strings.Contains(u.BillingAccessKeySecret, "${") {
			return errors.New("invalid billing credential reference")
		}
	}
	return nil
}

type secretRefs struct {
	BillingID     string            `yaml:"billing_access_key_id"`
	BillingSecret string            `yaml:"billing_access_key_secret"`
	APIKey        string            `yaml:"api_key"`
	Headers       map[string]string `yaml:"extra_headers"`
}

func (c *Config) rememberRefs(source []secretRefs) {
	c.seedRefs = make(map[string]secretRefs)
	for i, u := range source {
		if i >= len(c.Upstreams) {
			break
		}
		for _, ref := range []*string{&u.APIKey, &u.BillingID, &u.BillingSecret} {
			if !envRef.MatchString(*ref) {
				*ref = ""
			}
		}
		for k, v := range u.Headers {
			if !envRef.MatchString(v) {
				delete(u.Headers, k)
			}
		}
		if u.APIKey != "" || u.BillingID != "" || u.BillingSecret != "" || len(u.Headers) > 0 {
			c.seedRefs[c.Upstreams[i].Name] = u
		}
	}
}

// ClearUpstreamAPIKey also drops the saved reference so a reload cannot
// restore a credential after switching the upstream to a local listener.
func (c *Config) ClearUpstreamAPIKey(index int) {
	u := &c.Upstreams[index]
	u.APIKey = ""
	if refs, ok := c.seedRefs[u.Name]; ok {
		refs.APIKey = ""
		c.seedRefs[u.Name] = refs
	}
}

// UpstreamSeeds keeps references in the control store. Each replica resolves
// them locally, including after a restart or a credential rotation.
func (c Config) UpstreamSeeds() []*pb.UpstreamRecord {
	records := make([]*pb.UpstreamRecord, 0, len(c.Upstreams))
	for _, u := range c.Upstreams {
		record := u.Record()
		refs := c.seedRefs[u.Name]
		if refs.APIKey != "" {
			record.ApiKeyRef = refs.APIKey
		}
		if refs.BillingID != "" {
			record.BillingAccessKeyIdRef = refs.BillingID
		}
		if refs.BillingSecret != "" {
			record.BillingAccessKeySecretRef = refs.BillingSecret
		}
		record.ExtraHeaders = maps.Clone(u.ExtraHeaders)
		for k, v := range refs.Headers {
			if _, ok := record.ExtraHeaders[k]; ok {
				record.ExtraHeaders[k] = v
			}
		}
		records = append(records, record)
	}
	return records
}
