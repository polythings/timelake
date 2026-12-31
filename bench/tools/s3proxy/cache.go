package main

// A read-through cache in front of real S3, for the experiment with a cache that the readers of a region share (#88).
//
// It holds answers to GETs of files that never change once written: Timelake's data files, manifests, manifest lists,
// and indexes (*.parquet, *.avro), whose names carry a UUID. An answer is kept by path and range, so a reader has to ask
// for the same ranges as another one: Timelake asks for whole blocks. Everything else goes to the store, and so does
// what a table's readers have to see at once: its head, its version hint, its metadata files, and listings.

import (
	"bytes"
	"container/list"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var cacheHits, cacheMisses atomic.Int64

type cachedAnswer struct {
	key    string
	status int
	header http.Header
	body   []byte
}

type answerCache struct {
	max   int64
	delay time.Duration // of an answer from the cache: the way to it and back, as it would be on another machine

	mu     sync.Mutex
	size   int64
	recent *list.List // of *cachedAnswer, the most recently used first
	byKey  map[string]*list.Element
}

func newAnswerCache(max int64, delay time.Duration) *answerCache {
	return &answerCache{max: max, delay: delay, recent: list.New(), byKey: map[string]*list.Element{}}
}

// cacheKey says under which key the answer to a request is kept, or "" if it isn't.
func cacheKey(r *http.Request) string {
	if r.Method != http.MethodGet || r.URL.Query().Has("list-type") || r.Header.Get("If-Match") != "" ||
		r.Header.Get("If-None-Match") != "" {
		return ""
	}
	if !strings.HasSuffix(r.URL.Path, ".parquet") && !strings.HasSuffix(r.URL.Path, ".avro") {
		return ""
	}
	return r.URL.Host + r.URL.Path + " " + r.Header.Get("Range")
}

func (c *answerCache) get(key string) *http.Response {
	c.mu.Lock()
	e, ok := c.byKey[key]
	if ok {
		c.recent.MoveToFront(e)
	}
	c.mu.Unlock()
	if !ok {
		cacheMisses.Add(1)
		return nil
	}
	cacheHits.Add(1)
	time.Sleep(c.delay)
	return e.Value.(*cachedAnswer).response()
}

func (a *cachedAnswer) response() *http.Response {
	return &http.Response{
		StatusCode: a.status, Status: http.StatusText(a.status), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: a.header.Clone(), Body: io.NopCloser(bytes.NewReader(a.body)), ContentLength: int64(len(a.body)),
	}
}

// keep reads the store's answer, keeps it if it is a file or a part of one, and returns it to be sent on.
func (c *answerCache) keep(key string, resp *http.Response) (*http.Response, error) {
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return resp, nil
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	a := &cachedAnswer{key: key, status: resp.StatusCode, header: resp.Header.Clone(), body: body}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.byKey[key]; !ok && int64(len(body)) <= c.max {
		c.byKey[key] = c.recent.PushFront(a)
		c.size += int64(len(body))
	}
	for c.size > c.max {
		oldest := c.recent.Remove(c.recent.Back()).(*cachedAnswer)
		delete(c.byKey, oldest.key)
		c.size -= int64(len(oldest.body))
	}
	return a.response(), nil
}
