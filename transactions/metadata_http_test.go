package transactions

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type metadataTransport func(*http.Request) (*http.Response, error)

func (f metadataTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func metadataResponse(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

func TestMetadataHTTPContractAndReverseProxyBase(t *testing.T) {
	client := &http.Client{Transport: metadataTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "metadata.test" {
			t.Fatal(r.URL)
		}
		switch r.URL.Path {
		case "/be/internal/timestamps/next":
			body, _ := io.ReadAll(r.Body)
			if r.Method != "POST" || string(body) != "{}" {
				t.Fatalf("timestamp request: %s %s", r.Method, body)
			}
			return metadataResponse(200, `{"timestamp":9007199254740993}`), nil
		case "/be/api/metadata/lookup":
			if r.Method != "GET" || r.URL.Query().Get("key") != "a&+?/" {
				t.Fatal(r.URL)
			}
			return metadataResponse(200, `{"version":1,"range":{"id":1,"startKey":null,"endKey":"m","replicaIds":[1,2,3],"leaderId":2}}`), nil
		}
		t.Fatalf("unexpected request: %s", r.URL)
		return nil, nil
	})}
	m := HTTPMetadata{BaseURL: "https://metadata.test/be/", Client: client}
	stamp, err := m.NextTimestamp(context.Background())
	if err != nil || stamp != 9007199254740993 {
		t.Fatalf("timestamp lost precision: %d %v", stamp, err)
	}
	route, err := m.Lookup(context.Background(), "a&+?/")
	if err != nil || route.Range.ID != 1 || route.Range.LeaderID != 2 {
		t.Fatalf("route: %+v %v", route, err)
	}
}

func TestMetadataHTTPRejectsMalformedContracts(t *testing.T) {
	for _, body := range []string{`{}`, `{"timestamp":0}`, `{"timestamp":"1"}`, `{"timestamp":1}{}`, strings.Repeat(" ", 4<<20) + `{}`} {
		m := HTTPMetadata{BaseURL: "https://metadata.test/be", Client: &http.Client{Transport: metadataTransport(func(*http.Request) (*http.Response, error) { return metadataResponse(200, body), nil })}}
		if _, err := m.NextTimestamp(context.Background()); err == nil {
			t.Fatal("invalid timestamp response accepted")
		}
	}
	for _, descriptor := range []string{
		`{"id":1,"endKey":"m","replicaIds":[1],"leaderId":2}`,
		`{"id":1,"startKey":"m","replicaIds":[1],"leaderId":1}`,
		`{"id":1,"replicaIds":[1,1],"leaderId":1}`,
	} {
		m := HTTPMetadata{BaseURL: "https://metadata.test", Client: &http.Client{Transport: metadataTransport(func(*http.Request) (*http.Response, error) {
			return metadataResponse(200, `{"range":`+descriptor+`}`), nil
		})}}
		if _, err := m.Lookup(context.Background(), "apple"); err == nil {
			t.Fatal("invalid route accepted")
		}
	}
}

func TestJournalHTTPUnknownDecisionIsAnError(t *testing.T) {
	for _, code := range []int{404, 503, 504} {
		j := HTTPJournal{BaseURL: "https://metadata.test/be", Client: &http.Client{Transport: metadataTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("txnId") != "id &+?" {
				t.Fatal(r.URL)
			}
			return metadataResponse(code, `{"error":"unknown or unavailable"}`), nil
		})}}
		r, err := j.Get(context.Background(), "id &+?")
		var httpErr *MetadataHTTPError
		if !errors.As(err, &httpErr) || httpErr.Status != code || r.Status != "" {
			t.Fatalf("guessed decision: %+v %v", r, err)
		}
	}
	j := HTTPJournal{BaseURL: "https://metadata.test", Client: &http.Client{Transport: metadataTransport(func(*http.Request) (*http.Response, error) { return metadataResponse(200, `{}`), nil })}}
	if _, err := j.Get(context.Background(), "t"); err == nil {
		t.Fatal("empty success response accepted as a journal record")
	}
}
