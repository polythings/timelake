package main

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func request(method, path, rng string, header ...string) *http.Request {
	r := &http.Request{Method: method, URL: &url.URL{Host: "b", Path: path}, Header: http.Header{}}
	if rng != "" {
		r.Header.Set("Range", rng)
	}
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	return r
}

func TestOnlyFilesThatNeverChangeAreKept(t *testing.T) {
	for _, r := range []*http.Request{
		request("GET", "/t/metadata/timelake-head", ""),
		request("GET", "/t/metadata/v3.metadata.json", ""),
		request("PUT", "/t/data/a.parquet", ""),
		request("HEAD", "/t/data/a.parquet", ""),
		request("GET", "/t/data/a.parquet", "", "If-None-Match", `"x"`),
	} {
		if key := cacheKey(r); key != "" {
			t.Errorf("%s %s is kept as %q", r.Method, r.URL.Path, key)
		}
	}
	a, b := cacheKey(request("GET", "/a.parquet", "bytes=0-9")), cacheKey(request("GET", "/a.parquet", "bytes=0-99"))
	if a == "" || a == b {
		t.Errorf("two ranges of a file have the keys %q and %q", a, b)
	}
}

func TestAnswersComeBackUntilTheCacheIsFull(t *testing.T) {
	c := newAnswerCache(10, 0)
	store := func(key string, status int, body string) {
		resp := &http.Response{
			StatusCode: status, Header: http.Header{"Etag": {key}}, Body: io.NopCloser(strings.NewReader(body)),
		}
		resp, err := c.keep(key, resp)
		if err != nil {
			t.Fatal(err)
		}
		if sent, _ := io.ReadAll(resp.Body); string(sent) != body {
			t.Errorf("%s was sent on as %q", key, sent)
		}
	}
	store("a", 206, "12345")
	store("b", 200, "12345")
	store("missing", 404, "no")
	if got := c.get("a"); got == nil || got.StatusCode != 206 || got.Header.Get("Etag") != "a" {
		t.Fatalf("a: %v", got)
	}
	store("c", 200, "12345") // b is the one that was used least recently
	for key, there := range map[string]bool{"a": true, "b": false, "c": true, "missing": false} {
		if got := c.get(key); (got != nil) != there {
			t.Errorf("%s is there: %v", key, got != nil)
		}
	}
}
