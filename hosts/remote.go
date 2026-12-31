/*
Copyright (c) 2026 Microbus LLC and various contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package hosts

import (
	"bytes"
	"context"
	"crypto/tls"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

// The headers that Remote sets on a request, besides Content-Type and Accept.
const (
	// HeaderIdempotencyKey is the header that holds the key of the step, on a task request. The key is the same on every
	// run of the step, so a task server can use it to make the task's side effects idempotent.
	HeaderIdempotencyKey = "Idempotency-Key"
	// HeaderAttempt is the header that holds how many times the step called flow.Retry, on a task request. It is 0 on
	// the first run, and does not count the times that Remote sends the step again because the task server gave no
	// answer.
	HeaderAttempt = "Dwarf-Attempt"
	// HeaderBudgetMillis is the header that holds the whole milliseconds left for the task to reply, on a task request:
	// what is left of the step's time budget, or of the Timeout of Remote's client if that ends sooner.
	HeaderBudgetMillis = "Dwarf-Budget-Millis"
	// HeaderBaggage is the header that holds the flow's baggage, on graph and task requests alike. It is a JSON object
	// in printable ASCII, in which other characters are \u escapes. A flow without baggage has no such header.
	HeaderBaggage = "Dwarf-Baggage"
)

// DefaultHTTPRetryHorizon is the default limit on cumulative task redelivery delays before jitter. Time spent
// making the requests does not count.
const DefaultHTTPRetryHorizon = 10 * time.Minute

// The backoff of a step waiting for a task server that gave no answer, and the share of each redelivery's delay
// that is random.
const (
	retryDelay      = time.Second
	retryMultiplier = 2
	retryMaxDelay   = 30 * time.Second
	retryJitter     = 0.2
)

// maxErrorBody bounds how much of an error reply's body is read, and maxErrorMessage how much of it becomes the
// error's message. A JSON error whose properties or stack run past the message's bound still decodes whole.
const (
	maxErrorBody    = 1 << 20
	maxErrorMessage = 16 << 10
)

// maxReplyBytes bounds a result's or a graph's body: twice the largest value one state field can hold.
const maxReplyBytes = 512 << 20

// idleConnsPerHost is how many idle connections Remote's default client keeps to each task server. Over HTTP/1.1
// every request in flight holds a connection of its own, and the standard library keeps 2 idle per host, so under
// sustained concurrency it would close and reopen a connection for most requests, each closed one holding a port
// in TIME_WAIT.
const idleConnsPerHost = 512

// defaultClient is Remote's client when it is given none.
var defaultClient = &http.Client{Transport: newDefaultTransport()}

// newDefaultTransport is the standard library's default transport with a large idle pool per host and no bound on
// the total: an idle connection still closes after the transport's idle timeout.
func newDefaultTransport() *http.Transport {
	t, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		t = &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, IdleConnTimeout: 90 * time.Second}
	}
	t = t.Clone()
	t.MaxIdleConns = 0
	t.MaxIdleConnsPerHost = idleConnsPerHost
	return t
}

// Remote implements engine.Host over HTTP. It is meant for tests, development and low-volume use on a trusted network.
// If your servers require authentication, configure it through Client. The zero value is ready to use. Remote is safe
// for concurrent use, as long as you do not change its fields while the engine runs.
//
// LoadGraph sends a GET and reads a [workflow.Graph]. A 404 reply or a URL outside HTTP and HTTPS yields no graph.
// ExecuteTask sends a POST with a [workflow.RequestCarrier] and reads a [workflow.ResultCarrier]. A task server
// using these carriers replies in the version it received.
//
// Graph and task requests carry the flow's baggage in [HeaderBaggage], if it has any. Task requests also carry
// [HeaderIdempotencyKey] and [HeaderAttempt], and [HeaderBudgetMillis] if the request has a deadline. Keep baggage
// small: a proxy in front of a server may refuse large headers, often those over about 8 KB. A task server must stop
// the task when its request is cancelled or when its budget expires.
//
// A non-2xx reply normally supplies the error status. Remote reads up to 1 MiB of the error body. A JSON object with
// an "error" string supplies the message and can carry error properties, including a cancellation. Otherwise the
// message comes from the body text or the status line. Messages are limited to 16 KiB. A 2xx graph or task reply
// that cannot be decoded or exceeds 512 MiB gives a 502, as does a 101, which switches protocols. A task
// result requesting Redeliver gives a 400.
//
// A graph server that cannot be reached, or whose reply does not arrive whole, gives a 503. If this happens with a task
// server, the step is sent again later. The delay starts at 1 second, doubles up to 30 seconds, and is shortened by a
// random part of up to 20%. Remote returns a 503 once the delays would add up to more than [Remote.HTTPRetryHorizon]. A
// task that was sent but gave no reply by the deadline gives a 408.
//
// Any status other than a 2xx is the task's error, even a 429, or the 502 or 503 of a proxy whose task server is
// down: the step is not sent again. A task server that wants the step to run again replies with a result in which the
// task called flow.Retry.
//
// If the JSON object of an error reply does not arrive whole, because the reply is cut off or is over 1 MiB, the error
// keeps the status and loses its properties. The one that marks a cancellation is among them, so a step that should
// have ended as cancelled fails instead.
//
// A handler that panics in a Go net/http server closes the connection without a reply, which Remote takes for a lost
// one, so the task runs again until HTTPRetryHorizon. To fail it at once, recover from the panic in the server and
// reply with an error status.
//
// Make side effects idempotent using the step key. It stays the same across redelivery, Retry and re-entry after an
// interrupt or subgraph. If you cache replies, allow the task to run again when a control signal requires it. The Go
// HTTP transport can also resend a request on a reused connection before receiving a reply, with the same attempt.
//
// Remote follows up to 10 redirects for graph GETs and follows only 307 and 308 for task POSTs. A redirect it follows
// forwards request headers, including baggage, to the new host. An invalid redirect target or excess redirects
// gives a 502. A task redirect that would turn the POST into a GET is returned as an error with the redirect status.
type Remote struct {
	// Client sends the requests. If it is nil, Remote uses a client of its own, with a copy of the standard library's
	// default transport that keeps up to 512 idle connections to each task server rather than 2. Over HTTP/1.1, each
	// request in flight holds a connection, so the ports of the engine's machine limit how many requests can be in
	// flight to one task server. HTTP/2 over TLS carries them on a few connections.
	//
	// The client's Timeout covers the whole exchange, with every redirect and the body of the reply. For a task, it works
	// as a shorter time budget: if the request was sent and the Timeout passes before the reply, the task fails with
	// status 408. A timeout of the transport alone, such as http.Transport.ResponseHeaderTimeout, counts as a lost
	// reply, so the step is sent again. The client's CheckRedirect is not used.
	//
	// The transport must report the progress of a request through net/http/httptrace, as that of the standard library
	// does. Otherwise, Remote cannot tell that a server refused the connection, and the task fails with status 400
	// instead of waiting for the server.
	Client *http.Client
	// HTTPRetryHorizon limits how long a step waits for a task server that gives no answer. It limits the sum of the
	// delays between requests, before they are shortened at random, and does not count the time that the requests take.
	// Zero means [DefaultHTTPRetryHorizon], 10 minutes. If it is negative, or shorter than the first delay of 1 second,
	// the task fails at once with status 503.
	HTTPRetryHorizon time.Duration
}

// LoadGraph loads the graph at workflowURL with a GET that carries the baggage from ctx. It returns (nil, nil)
// for a 404 response or a URL outside HTTP and HTTPS. It returns 503 if the server is unreachable or fails to
// deliver a complete reply, 502 for an invalid or oversized graph, an invalid redirect or a refused certificate,
// and 400 if it cannot send the request. Other error replies retain their HTTP status. If cancellation cuts the
// request short, LoadGraph returns the context error.
func (r *Remote) LoadGraph(ctx context.Context, workflowURL string) (graph *workflow.Graph, err error) {
	if !isHTTP(workflowURL) {
		return nil, nil
	}
	header := http.Header{}
	header.Set("Accept", "application/json")
	if err := setBaggage(ctx, header); err != nil {
		return nil, errors.Trace(err)
	}
	client, ctx, cancel := r.prepare(ctx)
	defer cancel()
	resp, p, err := r.send(ctx, client, http.MethodGet, workflowURL, nil, header)
	if err != nil {
		return nil, graphFailure(ctx, err, p)
	}
	defer drain(resp.Body)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, nil
	case isRedirect(resp):
		return nil, redirectRefused("graph server "+p.host, http.MethodGet, resp)
	case resp.StatusCode/100 != 2:
		return nil, replyError(resp)
	}
	body, err := readReply(resp.Body)
	if err == errReplyTooLarge {
		return nil, errors.New("graph from %s is over %d bytes", p.host, maxReplyBytes, http.StatusBadGateway)
	}
	if err != nil {
		return nil, graphFailure(ctx, err, p)
	}
	graph = &workflow.Graph{}
	if err := json.Unmarshal(body, graph); err != nil {
		return nil, errors.New("graph from %s cannot be decoded: %w", p.host, err, http.StatusBadGateway)
	}
	return graph, nil
}

// ExecuteTask posts flow to taskURL and decodes the task's changes and control signals onto it. An error reply keeps
// its HTTP status. A request that was sent but got no reply by the deadline gives a 408, a URL outside HTTP and HTTPS a
// 404, and a request that cannot be sent a 400. A reply that is not a task result or is too large, an invalid redirect
// and a refused certificate give a 502. If ctx is cancelled, ExecuteTask returns the context error.
//
// If the server is unreachable or the reply is lost, ExecuteTask calls flow.Redeliver and returns nil, so that the
// engine sends the step again later. Once the backoff horizon is reached, it returns a 503. A host that delegates to a
// Remote must not call [workflow.ValidateResult] on the flow, which would take the redelivery for an error of the task.
func (r *Remote) ExecuteTask(ctx context.Context, taskURL string, flow *workflow.Flow) error {
	if !isHTTP(taskURL) {
		return errors.New("task not found: its URL is not http or https", http.StatusNotFound)
	}
	body, err := json.Marshal(workflow.RequestCarrier(flow))
	if err != nil {
		return errors.Trace(err)
	}
	header := http.Header{}
	header.Set("Content-Type", "application/json")
	header.Set("Accept", "application/json")
	header.Set(HeaderIdempotencyKey, flow.StepKey())
	header.Set(HeaderAttempt, strconv.Itoa(flow.Attempt()))
	if err := setBaggage(ctx, header); err != nil {
		return errors.Trace(err)
	}
	client, ctx, cancel := r.prepare(ctx)
	defer cancel()
	resp, p, err := r.send(ctx, client, http.MethodPost, taskURL, body, header)
	if err != nil {
		return r.taskFailure(ctx, flow, err, p)
	}
	defer drain(resp.Body)
	switch {
	case isRedirect(resp):
		return redirectRefused("task server "+p.host, http.MethodPost, resp)
	case resp.StatusCode/100 != 2:
		return replyError(resp)
	}
	reply, err := readReply(resp.Body)
	if err == errReplyTooLarge {
		return errors.New("reply from %s is over %d bytes", p.host, maxReplyBytes, http.StatusBadGateway)
	}
	if err != nil {
		return r.taskFailure(ctx, flow, err, p)
	}
	if err := json.Unmarshal(reply, workflow.ResultCarrier(flow)); err != nil {
		return errors.New("reply from %s cannot be decoded: %w", p.host, err, http.StatusBadGateway)
	}
	err = workflow.ValidateResult(flow)
	return errors.Trace(err)
}

// taskFailure is ExecuteTask's outcome for a request that got no complete reply.
func (r *Remote) taskFailure(ctx context.Context, flow *workflow.Flow, err error, p *progress) error {
	switch p.classify(ctx, err) {
	case failInvalid:
		return errors.New("request to %s cannot be sent: %w", p.host, cause(err), http.StatusBadRequest)
	case failCertificate:
		return errors.New("certificate of %s refused: %w", p.host, cause(err), http.StatusBadGateway)
	case failRedirects:
		return errors.New("task server %s redirects more than %d times", p.host, maxRedirects, http.StatusBadGateway)
	case failUnfollowable:
		return errors.New("task server %s replied with a redirect that cannot be followed", p.host, http.StatusBadGateway)
	case failSwitched:
		return errors.New("task server %s replied with a 101, which was not asked for", p.host, http.StatusBadGateway)
	case failCancelled:
		return errors.Trace(ctx.Err())
	case failTimedOut:
		return errors.New("task on %s did not reply within its time budget", p.host, http.StatusRequestTimeout)
	case failAbsent:
		return r.wait(flow, errors.New("task server %s cannot be reached: %w", p.host, cause(err)))
	default:
		return r.wait(flow, errors.New("reply from %s was lost: %w", p.host, cause(err)))
	}
}

// graphFailure is LoadGraph's outcome for a request that got no complete reply.
func graphFailure(ctx context.Context, err error, p *progress) error {
	switch p.classify(ctx, err) {
	case failInvalid:
		return errors.New("request to %s cannot be sent: %w", p.host, cause(err), http.StatusBadRequest)
	case failCertificate:
		return errors.New("certificate of %s refused: %w", p.host, cause(err), http.StatusBadGateway)
	case failRedirects:
		return errors.New("graph server %s redirects more than %d times", p.host, maxRedirects, http.StatusBadGateway)
	case failUnfollowable:
		return errors.New("graph server %s replied with a redirect that cannot be followed", p.host, http.StatusBadGateway)
	case failSwitched:
		return errors.New("graph server %s replied with a 101, which was not asked for", p.host, http.StatusBadGateway)
	case failCancelled:
		return errors.Trace(ctx.Err())
	default:
		return errors.New("graph server %s cannot be reached: %w", p.host, cause(err), http.StatusServiceUnavailable)
	}
}

// cause returns the error inside the one that the HTTP client wraps around it, whose text holds the request's URL.
//
// An error of a Remote shows no more of a URL than its hostname (hostname), whether of the URL it was given or of the
// Location of a redirect. A URL can carry credentials, in its user part, its path or its query, and a task's error is
// stored with its step and flow, and logged. Do not redact one instead: what does not parse, or is no password by its
// form, gets through.
func cause(err error) error {
	var wrapped *url.Error
	for errors.As(err, &wrapped) {
		err = wrapped.Err
	}
	return err
}

// wait redelivers the step for a task server that gave no answer, and returns nil; past the retry horizon it returns
// cause with status 503, and on a cancelled flow the cancellation.
func (r *Remote) wait(flow *workflow.Flow, cause error) error {
	horizon := r.horizon()
	if horizon < 0 {
		// No wait at all, but a cancelled flow still answers with its cancellation: no backoff fits a bound this
		// short, so the Redeliver arms nothing.
		horizon = time.Nanosecond
	}
	// The jitter is for the steps a server's outage left waiting: they share a schedule, and without it would reach the
	// server together on every round as it comes back.
	yield, err := flow.Redeliver(retryDelay, retryMultiplier, retryMaxDelay, retryJitter, horizon)
	if yield || err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(cause, http.StatusServiceUnavailable)
}

// client is the client Remote sends with. It follows no redirect itself: send does, a hop at a time.
func (r *Remote) client() *http.Client {
	c := *defaultClient
	if r.Client != nil {
		c = *r.Client
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base := c.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	c.Transport = replyRecorder{base: base}
	return &c
}

// replyRecorder marks a request's progress once its round trip brought a reply, so an error the client raises after
// it - on a Location it cannot parse - is told from a request that got no reply. It also ends the connection of a reply
// that switches protocols (errSwitched).
type replyRecorder struct{ base http.RoundTripper }

func (t replyRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if p, ok := req.Context().Value(progressKey{}).(*progress); ok && err == nil {
		p.replied.Store(true)
	}
	if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, errSwitched
	}
	return resp, err
}

// errSwitched is the error for a 101 reply, which no request of a Remote asks for. Do not read such a reply: its body is
// the raw connection, which the request's context no longer bounds, so the read lasts for as long as the server likes.
var errSwitched = errors.New("reply switches protocols")

// errUnfollowable marks a reply whose redirect the client could not follow.
var errUnfollowable = errors.New("redirect cannot be followed")

// prepare returns the client to send with and ctx bounded by that client's Timeout, which the client then no longer
// applies itself. As a deadline on the context, the Timeout covers the whole exchange - every redirect and the reply's
// body, as the standard library defines it - and classify tells it from a connection the network gave up on, whose
// error also reports a timeout and is a reply lost.
func (r *Remote) prepare(ctx context.Context) (*http.Client, context.Context, context.CancelFunc) {
	c := r.client()
	if c.Timeout <= 0 {
		return c, ctx, func() {}
	}
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	c.Timeout = 0
	return c, ctx, cancel
}

// maxRedirects is how many redirects a request follows; one more is an error.
const maxRedirects = 10

// errTooManyRedirects stops a request redirected more than maxRedirects times.
var errTooManyRedirects = errors.New("too many redirects")

// send sends a request with the given body and header, and follows each redirect that keeps it as sent - any of a
// GET, a 307 or 308 of a POST - up to maxRedirects. Each hop is a request of its own with a progress of its own: a
// hop's trace callbacks can arrive after its round trip returned, so one record for the whole chain would count an
// earlier hop's write for a later hop's server. It returns the final reply, a redirect it did not follow included,
// with its hop's progress, or the error and progress of the hop that failed. A task's request is told the time left in
// its budget afresh at each hop.
func (r *Remote) send(ctx context.Context, client *http.Client, method, target string, body []byte, header http.Header) (resp *http.Response, p *progress, err error) {
	for hops := 0; ; hops++ {
		p = &progress{host: hostname(target)}
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(p.trace(ctx), method, target, reader)
		if err != nil {
			return nil, p, err
		}
		req.Header = header.Clone()
		if deadline, ok := ctx.Deadline(); ok && method == http.MethodPost {
			req.Header.Set(HeaderBudgetMillis, strconv.FormatInt(max(0, time.Until(deadline).Milliseconds()), 10))
		}
		resp, err = client.Do(req)
		if errors.Is(err, errSwitched) {
			return nil, p, err
		}
		if err != nil && p.replied.Load() {
			return nil, p, errUnfollowable // the server answered: no lost reply to wait for
		}
		if err != nil || !keepsTheRequest(method, resp) {
			return resp, p, err
		}
		next, err := req.URL.Parse(resp.Header.Get("Location"))
		if err != nil || !isHTTP(next.String()) {
			return resp, p, nil // a Location that cannot be followed: the caller reports the redirect
		}
		drain(resp.Body)
		if hops >= maxRedirects {
			return nil, p, errTooManyRedirects
		}
		target = next.String()
	}
}

// isRedirect reports whether a reply redirects to its Location.
func isRedirect(resp *http.Response) bool {
	switch resp.StatusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return resp.Header.Get("Location") != ""
	}
	return false
}

// keepsTheRequest reports whether following a redirect sends the request as it was: any redirect of a GET, but only a
// 307 or 308 of a POST - the client resends a POST redirected by a 301, 302 or 303 as a GET without its body, and a
// task whose input never arrived cannot reply with a result.
func keepsTheRequest(method string, resp *http.Response) bool {
	if !isRedirect(resp) {
		return false
	}
	return method == http.MethodGet || resp.StatusCode == http.StatusTemporaryRedirect || resp.StatusCode == http.StatusPermanentRedirect
}

// redirectRefused is the error for a redirect send did not follow, from what: a 301, 302 or 303 of a POST, with that
// status, or one whose Location cannot be followed, with status 502. The message and properties of a JSON error in the
// reply stay with it. Any other body is left out: a redirect's is commonly a page that links to its Location (cause).
func redirectRefused(what, method string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	refused := jsonError(resp.StatusCode, body)
	if refused == nil {
		refused = &errors.TracedError{Err: errors.New("no error in the reply"), StatusCode: resp.StatusCode}
	}
	if keepsTheRequest(method, resp) {
		refused.Err = fmt.Errorf("%s redirects with %s to a location that cannot be followed (host %q): %w", what, resp.Status, hostname(resp.Header.Get("Location")), refused.Err)
		refused.StatusCode = http.StatusBadGateway
		return refused
	}
	refused.Err = fmt.Errorf("%s redirects with %s to host %q, which would resend the request as a GET without its body: %w", what, resp.Status, hostname(resp.Header.Get("Location")), refused.Err)
	return refused
}

func (r *Remote) horizon() time.Duration {
	if r.HTTPRetryHorizon == 0 {
		return DefaultHTTPRetryHorizon
	}
	return r.HTTPRetryHorizon
}

// progress records where a request went and how far it got, which tells a server that never received it from a reply that was lost.
type progress struct {
	host       string      // the hostname of the server that the request goes to, for errors
	connecting atomic.Bool // the transport asked for a connection
	wrote      atomic.Bool // the whole request went out
	replied    atomic.Bool // its round trip brought a reply
}

// progressKey carries a request's progress on its context, for replyRecorder.
type progressKey struct{}

// trace returns ctx carrying p and the hooks that record it, for one request: a redirect's is another request, with
// a progress of its own.
func (p *progress) trace(ctx context.Context) context.Context {
	ctx = context.WithValue(ctx, progressKey{}, p)
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) { p.connecting.Store(true) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				p.wrote.Store(true)
			}
		},
	})
}

// failure is what became of a request that got no complete reply.
type failure int

const (
	failInvalid      failure = iota // refused before a connection was asked for: the request itself is at fault
	failCertificate                 // the server's certificate was refused
	failRedirects                   // redirected more than maxRedirects times
	failUnfollowable                // a reply came, with a redirect the client could not follow
	failSwitched                    // a reply came, switching protocols, which was not asked for
	failCancelled                   // the caller's context was cancelled
	failAbsent                      // the request never reached the server
	failTimedOut                    // the request reached the server, and its deadline passed before the reply
	failLost                        // the request reached the server, and its reply was lost
)

// classify tells what became of a request whose round trip or body read failed with err.
func (p *progress) classify(ctx context.Context, err error) failure {
	var certErr *tls.CertificateVerificationError
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return failCancelled
	case errors.As(err, &certErr):
		return failCertificate
	case errors.Is(err, errTooManyRedirects):
		return failRedirects
	case errors.Is(err, errUnfollowable):
		return failUnfollowable
	case errors.Is(err, errSwitched):
		return failSwitched
	case !p.connecting.Load() && !p.replied.Load() && ctx.Err() == nil:
		return failInvalid
	case !p.wrote.Load() && !p.replied.Load():
		return failAbsent
	case ctx.Err() != nil:
		return failTimedOut
	}
	return failLost
}

// hostname returns the part of a URL that an error may show, or "" for one that does not parse. The port is left out: of
// a malformed URL such as http://user:12/34@host, it is the start of the password.
func hostname(u string) string {
	parsed, err := url.Parse(u)
	if err != nil {
		return ""
	}
	return parsed.Hostname()
}

// isHTTP reports whether u is an http or https URL.
func isHTTP(u string) bool {
	parsed, err := url.Parse(u)
	return err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host != ""
}

// setBaggage puts the flow's baggage, if it has any, on header.
func setBaggage(ctx context.Context, header http.Header) error {
	baggage := workflow.BaggageFrom(ctx)
	if baggage.Len() == 0 {
		return nil
	}
	// Sorted, so that the same baggage is the same header to whatever signs, caches or logs it.
	b, err := json.Marshal(baggage, json.Deterministic(true))
	if err != nil {
		return errors.Trace(err)
	}
	header.Set(HeaderBaggage, asciiJSON(b))
	return nil
}

// asciiJSON rewrites JSON so every character outside printable ASCII is a \u escape, for a header: the encoder
// leaves DEL and non-ASCII text as they are, which a header refuses or a proxy may mangle. Such characters can
// only be inside the JSON's strings, where an escape means the same.
func asciiJSON(b []byte) string {
	var sb strings.Builder
	for _, c := range string(b) {
		switch {
		case c >= 0x20 && c < 0x7F:
			sb.WriteRune(c)
		case c > 0xFFFF:
			hi, lo := utf16.EncodeRune(c)
			fmt.Fprintf(&sb, `\u%04x\u%04x`, hi, lo)
		default:
			fmt.Fprintf(&sb, `\u%04x`, c)
		}
	}
	return sb.String()
}

// replyError is the error a reply other than a 2xx carries: its status, and the body as its message - the "error"
// field of a JSON object, an empty string included, else the body's text, else the status line. A JSON object's other
// fields are the error's properties, as the errors package encodes them, so the cancellation flow.Retry returns keeps
// its marker across the wire. Each field is read on its own, so one of an unexpected type costs only itself. The
// errors package's own fields are not properties: the reply's status stands over statusCode, stack and trace are
// dropped, and faultCode is the error's own.
//
// If no whole JSON object arrived because the body is cut off or longer than maxErrorBody, the properties are lost. The
// message then says that the reply is incomplete, and holds what arrived.
func replyError(resp *http.Response) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody+1))
	incomplete := err != nil
	if len(body) > maxErrorBody {
		body, incomplete = body[:maxErrorBody], true // the byte over tells only that there is more
	}
	if traced := jsonError(resp.StatusCode, body); traced != nil {
		return traced
	}
	text := strings.TrimSpace(string(body))
	if text == "" {
		text = resp.Status
	}
	if incomplete {
		text = "incomplete error reply: " + text
	}
	return errors.New("%s", truncated(text), resp.StatusCode)
}

// jsonError is the error in a reply's JSON body, as replyError describes it, or nil if the body holds none.
func jsonError(statusCode int, body []byte) *errors.TracedError {
	var fields map[string]jsontext.Value
	// A bad byte or a repeated name must not cost the error, whose properties can hold the cancellation's marker. The
	// last of a repeated name replaces the others, as the errors package reads it, rather than merge with them.
	lenient := json.JoinOptions(jsontext.AllowInvalidUTF8(true), jsontext.AllowDuplicateNames(true),
		jsonv1.MergeWithLegacySemantics(true))
	var msg *string // nil for an "error" that is absent, null or not a string
	if json.Unmarshal(body, &fields, lenient) == nil && json.Unmarshal(fields["error"], &msg, lenient) == nil && msg != nil {
		traced := &errors.TracedError{Err: fmt.Errorf("%s", truncated(*msg)), StatusCode: statusCode}
		for name, raw := range fields {
			switch name {
			case "error", "statusCode", "stack", "trace":
				continue
			case "faultCode":
				_ = json.Unmarshal(raw, &traced.FaultCode, lenient)
				continue
			}
			var v any
			if json.Unmarshal(raw, &v, lenient) == nil {
				if traced.Properties == nil {
					traced.Properties = map[string]any{}
				}
				traced.Properties[name] = v
			}
		}
		return traced
	}
	return nil
}

// truncated cuts a message to maxErrorMessage bytes, on a character boundary.
func truncated(msg string) string {
	if len(msg) <= maxErrorMessage {
		return msg
	}
	cut := maxErrorMessage
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// errReplyTooLarge is readReply's error for a body over maxReplyBytes.
var errReplyTooLarge = errors.New("reply too large")

// readReply reads a 2xx reply's body, up to maxReplyBytes.
func readReply(body io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(body, maxReplyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxReplyBytes {
		return nil, errReplyTooLarge
	}
	return b, nil
}

// drain reads what is left of a body, up to a bound, and closes it, so its connection can be reused.
func drain(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxErrorMessage))
	_ = body.Close()
}
