package transactions

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// MetadataEndpoints routes replayable requests to replicas of ONE metadata
// cluster. Configure it before use; the preferred successful endpoint is shared
// safely by concurrent timestamp, journal and leader-reporting requests.
type MetadataEndpoints struct {
	urls   []string
	client *http.Client
	mu     sync.Mutex
	next   int
	// AttemptTimeout bounds a silent endpoint, leaving time for another replica.
	// Zero uses two seconds. The caller's earlier deadline always takes priority.
	AttemptTimeout time.Duration
}

func validMetadataURL(base string) bool {
	u, err := url.Parse(base)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

// NewMetadataEndpoints preserves URL base paths (including /be), removes
// duplicates and validates every endpoint before any request can be sent.
// primary may be empty when replicas supplies the complete endpoint list.
func NewMetadataEndpoints(primary string, replicas []string, client *http.Client) (*MetadataEndpoints, error) {
	p := &MetadataEndpoints{client: client}
	seen := map[string]bool{}
	for _, base := range append([]string{primary}, replicas...) {
		base = strings.TrimRight(strings.TrimSpace(base), "/")
		if base == "" {
			continue
		}
		if !validMetadataURL(base) {
			return nil, fmt.Errorf("metadata base URL must be HTTP(S) without credentials, query or fragment")
		}
		if !seen[base] {
			seen[base] = true
			p.urls = append(p.urls, base)
		}
	}
	if len(p.urls) == 0 {
		return nil, fmt.Errorf("at least one metadata URL is required")
	}
	return p, nil
}

type metadataTransportError struct{ error }

func (e *metadataTransportError) Unwrap() error { return e.error }

func retryMetadata(err error) bool {
	var transport *metadataTransportError
	var status *MetadataHTTPError
	return errors.As(err, &transport) || (errors.As(err, &status) &&
		(status.Status == 502 || status.Status == 503 || status.Status == 504))
}

// Request tries each configured replica at most once, starting at the last
// successful endpoint. Only transport failures and HTTP 502/503/504 fail over.
// Application errors and malformed successful responses fail closed. POSTs must
// be idempotent, or tolerate extra timestamp allocations after lost responses.
// An exhausted request is an unknown outcome, never an inferred abort.
func (p *MetadataEndpoints) Request(ctx context.Context, path string, body, out any) error {
	if p == nil || len(p.urls) == 0 {
		return fmt.Errorf("at least one metadata URL is required")
	}
	p.mu.Lock()
	start := p.next
	p.mu.Unlock()
	timeout := p.AttemptTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	var err error
	for offset := range p.urls {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		i := (start + offset) % len(p.urls)
		// Divide the remaining budget among remaining endpoints. A silent primary
		// must not consume a short caller deadline before fallback can start.
		budget := timeout
		if deadline, ok := ctx.Deadline(); ok {
			if share := time.Until(deadline) / time.Duration(len(p.urls)-offset); share < budget {
				budget = share
			}
		}
		attempt, cancel := context.WithTimeout(ctx, budget)
		err = metadataRequest(attempt, p.client, p.urls[i], path, body, out)
		cancel()
		if err == nil {
			p.mu.Lock()
			p.next = i
			p.mu.Unlock()
			return nil
		}
		if !retryMetadata(err) {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
