package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const webhookNotifierPrefix = "myce:t3-webhook:"

// The observer persists only the binding file path. The bearer URL stays in
// the file and is re-read on delivery, including after observer restarts.
func webhookNotifierURL(binding string) (*url.URL, error) {
	path := strings.TrimPrefix(binding, webhookNotifierPrefix)
	if !filepath.IsAbs(path) {
		return nil, errors.New("webhook notifier requires an absolute binding file path")
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("webhook binding must be a readable private regular file (mode 0600 or 0400)")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open webhook binding file")
	}
	defer file.Close()
	const maxURLBytes = 8192
	data, err := io.ReadAll(io.LimitReader(file, maxURLBytes+1))
	if err != nil || len(data) > maxURLBytes {
		return nil, errors.New("cannot read webhook binding URL")
	}
	u, err := url.Parse(strings.TrimSpace(string(data)))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("webhook binding must contain an HTTPS URL without userinfo or a fragment")
	}
	return u, nil
}

func deliverWebhookNotification(ctx context.Context, binding string, payload []byte, transport http.RoundTripper) error {
	u, err := webhookNotifierURL(binding)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(payload))
	if err != nil {
		return errors.New("cannot prepare webhook notification")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mycelium-Notifier/1.0")
	client := http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		// URL errors include the secret. The endpoint can also echo it in
		// the response body, so report only the HTTP status code.
		return errors.New("webhook notification request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook notification rejected (HTTP %d)", resp.StatusCode)
	}
	return nil
}
