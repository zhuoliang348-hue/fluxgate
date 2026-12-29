// Package webhook validates destinations at submission and again at connection time.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/queue"
)

var errURL = errors.New("unsafe webhook URL")

var blocked = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("::/96"),
}

func resolve(ctx context.Context, host string, local bool) (string, error) {
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(addrs) == 0 {
		return "", errURL
	}
	for _, addr := range addrs {
		ip := addr.Unmap()
		if local && ip.IsLoopback() {
			continue
		}
		if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" {
			return "", errURL
		}
		for _, subnet := range blocked {
			if subnet.Contains(ip) {
				return "", errURL
			}
		}
	}
	return addrs[0].String(), nil
}

func Validate(ctx context.Context, raw string, local bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || strings.HasSuffix(u.Host, ":") ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return errURL
	}
	if u.Port() != "" {
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return errURL
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = resolve(ctx, u.Hostname(), local)
	return err
}

// Sign authenticates the exact body bytes sent with the Unix timestamp.
func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func VerifySignature(secret, timestamp, signature string, body []byte, now time.Time, maxSkew time.Duration) bool {
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if secret == "" || err != nil || maxSkew < 0 {
		return false
	}
	delta := now.Sub(time.Unix(ts, 0))
	return delta >= -maxSkew && delta <= maxSkew && hmac.Equal([]byte(signature), []byte(Sign(secret, timestamp, body)))
}

// Deliver is called only by the winning terminal transition. No redirects,
// environment proxies or second DNS lookup after selecting an allowed address.
func Deliver(ctx context.Context, s batch.Store, b batch.Batch, c *config.Config) error {
	if b.WebhookURL == "" {
		return nil
	}
	local := c.Batch.AllowLoopbackWebhook
	if Validate(ctx, b.WebhookURL, local) != nil {
		return s.SetWebhook(ctx, b.ID, "failed")
	}
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		ip, err := resolve(ctx, host, local)
		if err != nil {
			return nil, err
		}
		return new(net.Dialer).DialContext(ctx, network, net.JoinHostPort(ip, port))
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	body, err := json.Marshal(b)
	if err != nil {
		return err
	}
	for attempt := 1; attempt <= 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.WebhookURL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-FluxGate-Batch-ID", b.ID)
		if secret := c.Batch.WebhookSecret; secret != "" {
			ts := strconv.FormatInt(time.Now().Unix(), 10)
			req.Header.Set("X-FluxGate-Timestamp", ts)
			req.Header.Set("X-FluxGate-Signature", Sign(secret, ts, body))
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return s.SetWebhook(ctx, b.ID, "delivered")
			}
			if resp.StatusCode < 500 && resp.StatusCode != 429 {
				break
			}
		}
		if attempt < 3 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(queue.Backoff(attempt, c.Worker.BackoffBase, c.Worker.BackoffMax)):
			}
		}
	}
	return s.SetWebhook(ctx, b.ID, "failed")
}
