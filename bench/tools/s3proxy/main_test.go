package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

func TestFinalResponse(t *testing.T) {
	cases := map[string]bool{
		"HTTP/1.1 200 OK\r\n\r\n":                                    true,
		"HTTP/1.1 404 Not Found\r\n":                                 true,
		"HTTP/1.1 100 Continue\r\n\r\n":                              false,
		"HTTP/1.1 100 Continue\r\n":                                  false,
		"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n\r\n":       true,
		"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 204": true,
		"body bytes of a response already under way":                 true,
	}
	for response, want := range cases {
		if got := finalResponse([]byte(response)); got != want {
			t.Errorf("finalResponse(%q) = %v, want %v", response, got, want)
		}
	}
}

// upstream is an HTTP server that answers PUTs with "Expect: 100-continue" the way S3 does: 100 Continue, then the
// final response once the body is in.
func upstream(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					req, err := http.ReadRequest(r)
					if err != nil {
						return
					}
					if req.Header.Get("Expect") == "100-continue" {
						io.WriteString(c, "HTTP/1.1 100 Continue\r\n\r\n")
					}
					io.Copy(io.Discard, req.Body)
					io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// through starts the TCP proxy in front of an upstream and returns its address.
func through(t *testing.T, to string, counted bool) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go proxyTCP(ln, to, counted)
	return ln.Addr().String()
}

// waits counts the times to first byte paid while the test runs.
func waits(t *testing.T) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	wait = func(time.Duration) { n.Add(1) }
	ttfbMs.Store(20)
	t.Cleanup(func() {
		wait = time.Sleep
		ttfbMs.Store(0)
	})
	return &n
}

// put sends n PUTs with "Expect: 100-continue" on one connection, each waiting for 100 Continue before its body.
func put(t *testing.T, addr string, n int) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := bufio.NewReader(c)
	for range n {
		io.WriteString(c, "PUT /bench/key HTTP/1.1\r\nHost: s3\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n")
		line, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, "HTTP/1.1 100") {
			t.Fatalf("expected 100 Continue, got %q (%v)", line, err)
		}
		if _, err := r.ReadString('\n'); err != nil { // the blank line ending the interim response
			t.Fatal(err)
		}
		io.WriteString(c, "data")
		resp, err := http.ReadResponse(r, nil)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
}

func TestAPutWithExpectContinueCountsOnceAndWaitsOnce(t *testing.T) {
	paid := waits(t)
	before := requests.Load()
	put(t, through(t, upstream(t), true), 3)
	if got := requests.Load() - before; got != 3 {
		t.Errorf("counted %d requests, want 3", got)
	}
	if got := paid.Load(); got != 3 {
		t.Errorf("paid the time to first byte %d times, want 3", got)
	}
}

func TestTheUncountedListenerCountsNothing(t *testing.T) {
	paid := waits(t)
	before, sent := requests.Load(), bytesOut.Load()
	put(t, through(t, upstream(t), false), 2)
	if requests.Load() != before || bytesOut.Load() != sent {
		t.Error("the uncounted listener changed the counters")
	}
	if got := paid.Load(); got != 2 {
		t.Errorf("paid the time to first byte %d times, want 2 (the same latency as the counted listener)", got)
	}
}

func TestRequestKinds(t *testing.T) {
	cases := map[string]string{
		"GET /bench/a.parquet HTTP/1.1\r\nHost: s3\r\nRange: bytes=0-9\r\n\r\n":          "GET",
		"GET /bench?list-type=2&prefix=a HTTP/1.1\r\nHost: s3\r\n\r\n":                   "LIST",
		"PUT /bench/a HTTP/1.1\r\nHost: s3\r\nContent-Length: 4\r\n\r\ndata":             "PUT",
		"PUT /bench/a HTTP/1.1\r\nHost: s3\r\nX-Amz-Copy-Source: /bench/b\r\n\r\n":       "COPY",
		"POST /bench?delete HTTP/1.1\r\nHost: s3\r\nContent-Length: 900\r\n\r\n<Delete>": "POST",
		"HEAD /bench/a HTTP/1.1\r\nHost: s3\r\nX-Cut-":                                   "HEAD",
	}
	for request, want := range cases {
		if got := requestKind([]byte(request)); got != want {
			t.Errorf("requestKind(%q) = %q, want %q", request, got, want)
		}
	}
}

func TestUploadedBytesAreCounted(t *testing.T) {
	waits(t)
	before, puts := bytesIn.Load(), kindCounts()["PUT"]
	put(t, through(t, upstream(t), true), 2)
	if got := bytesIn.Load() - before; got < 2*int64(len("data")) {
		t.Errorf("counted %d bytes uploaded", got)
	}
	if got := kindCounts()["PUT"] - puts; got != 2 {
		t.Errorf("counted %d PUTs, want 2", got)
	}
}

// TestMain runs the proxy itself instead of the tests when a test started this binary for that.
func TestMain(m *testing.M) {
	if os.Getenv("S3PROXY_TEST_MAIN") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// free is a port nothing listens on.
func free(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// A script that waits for the admin port must not take a proxy for started whose other port is held by something else.
func TestAdminAnswersOnlyOnceTheOtherPortsAreBound(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	for name, args := range map[string][]string{
		"counted":        {"-listen", taken.Addr().String()},
		"uncounted":      {"-listen", free(t), "-listen-uncounted", taken.Addr().String()},
		"counted, AWS":   {"-listen", taken.Addr().String(), "-aws-bucket", "b"},
		"uncounted, AWS": {"-listen", free(t), "-listen-uncounted", taken.Addr().String(), "-aws-bucket", "b"},
	} {
		t.Run(name, func(t *testing.T) {
			admin := free(t)
			proxy := exec.Command(os.Args[0], append(args, "-admin", admin)...)
			proxy.Env = append(os.Environ(), "S3PROXY_TEST_MAIN=1")
			var logged bytes.Buffer
			proxy.Stderr = &logged
			if err := proxy.Start(); err != nil {
				t.Fatal(err)
			}
			ended := make(chan error, 1)
			go func() { ended <- proxy.Wait() }()
			deadline := time.After(20 * time.Second)
			for {
				select {
				case err := <-ended:
					if err == nil || !strings.Contains(logged.String(), taken.Addr().String()) {
						t.Errorf("ended with %v, and logged %q", err, logged.String())
					}
					return
				case <-deadline:
					proxy.Process.Kill()
					t.Fatalf("still runs without its port; logged %q", logged.String())
				default:
					if c, err := net.Dial("tcp", admin); err == nil {
						c.Close()
						t.Error("the admin port answers, but the proxy has no port to serve on")
						proxy.Process.Kill()
						return
					}
				}
			}
		})
	}
}

func TestAnEmptyObjectIsSentWithItsLength(t *testing.T) {
	var length int64 // -1 if the body comes in chunks
	s3 := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { length = r.ContentLength }))
	defer s3.Close()
	keys := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, nil
	})
	proxy := &awsProxy{service: "s3", region: "us-east-2", signer: v4.NewSigner(), cfg: aws.Config{Credentials: keys}}
	for name, header := range map[string]http.Header{
		"plain":       {},
		"aws-chunked": {"Content-Encoding": {"aws-chunked"}, "X-Amz-Decoded-Content-Length": {"0"}},
	} {
		request := httptest.NewRequest(http.MethodPut, s3.URL+"/folder/", io.NopCloser(strings.NewReader("")))
		request.RequestURI, request.ContentLength, request.Header = "", 0, header
		if _, err := proxy.RoundTrip(request); err != nil {
			t.Fatal(err)
		}
		if length != 0 {
			t.Errorf("%s: the length is %d", name, length)
		}
	}
}

func TestTheSourceOfACopyIsInTheRealBucket(t *testing.T) {
	proxy := &awsProxy{clientBucket: "bench", bucket: "real"}
	for from, want := range map[string]string{
		"bench/a/b":      "real/a/b",
		"/bench/a/b":     "real/a/b",
		"bench%2Fa%2Fb":  "real%2Fa%2Fb",
		"benchmark/a":    "benchmark/a",
		"/other/bench/a": "/other/bench/a",
	} {
		if got := proxy.copySource(from); got != want {
			t.Errorf("copySource(%q) = %q, want %q", from, got, want)
		}
	}
}
