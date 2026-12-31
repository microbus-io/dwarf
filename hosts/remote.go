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

// DefaultHTTPRetryHorizon is the limit on how long a step waits for a task server that gives no answer, if
// [Remote.HTTPRetryHorizon] is zero. It limits the sum of the delays between requests, and not the time that the
// requests take.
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

// Remote is an engine.Host that loads graphs and runs tasks over HTTP. It is meant for tests, development and
// low-volume use on a trusted network, and is not hardened for production: it does not authenticate, it has not been
// measured under load, and it finds out that a task server is back only by sending the step to it again.
//
// The zero value is ready to use. Pass it to Engine.SetHost. A Remote is safe for concurrent use, as long as you do
// not change its fields while the engine runs.
//
// # Loading a graph
//
// LoadGraph sends a GET to the workflow URL, and decodes the body of a 2xx reply as a [workflow.Graph] in its JSON
// format. The outcome of anything else is:
//
//   - A 404 reply, or a URL that is not http or https: there is no such graph, so Engine.Create returns an error
//     with status 404.
//   - Any other status: an error with that status, and with the message and properties of the reply, as for a task.
//   - A server that cannot be reached, does not reply in time or closes the connection before the end of its reply:
//     an error with status 503. The caller of Create, or the task that called flow.Subgraph, can try again.
//   - A body that is not a graph, or is over 512 MiB, or a certificate that the client refuses: an error with status
//     502. A request that the client cannot send is an error with status 400.
//
// # Running a task
//
// ExecuteTask sends a POST to the task URL. Its body is the step in the JSON format of [workflow.RequestCarrier], and
// it has these headers, besides Content-Type and Accept, which are both application/json:
//
//	Idempotency-Key       the step key
//	Dwarf-Attempt         how many times the step called flow.Retry, as flow.Attempt returns it
//	Dwarf-Budget-Millis   the whole milliseconds left for the task to reply
//	Dwarf-Baggage         the flow's baggage as JSON in printable ASCII, if it has any
//
// A proxy in front of the task server may refuse large headers, often those over about 8 KB, so keep baggage small.
//
// The task must reply before the step's time budget ends. When the budget ends, or the engine cancels the task as it
// shuts down, Remote drops the request and does not accept a later reply. The task server must therefore stop the task
// when its request is cancelled, or once Dwarf-Budget-Millis have passed. The outcome of a request is:
//
//   - A 2xx reply is the task's result, in the JSON format of [workflow.ResultCarrier]. If the body is empty, as
//     with a 204, is not a result, or is over 512 MiB, the task fails with status 502. If the task called
//     flow.Redeliver, which only a host may do, it fails with status 400.
//   - Any other status is the task's error, with that status. If the body is a JSON object with a string in its
//     "error" field, that string is the message, and the other fields are the error's properties, as the errors
//     package encodes them. So if a task server replies with the cancellation that flow.Retry returned, encoded in
//     this way, the step ends as cancelled. Otherwise, the message is the text of the body, or the status line if it
//     is empty. Remote reads up to 1 MiB of the body, and keeps up to 16 KiB of the message.
//   - If the server cannot be reached, the time budget ends before the request was sent, or the connection closes
//     before the whole reply arrived, Remote waits for the server: the engine sends the step again later, as
//     described below.
//   - If the request was sent and the time budget ends before the reply, the task fails with status 408.
//   - If the client refuses the server's certificate, the task fails with status 502. If the client cannot send the
//     request, the task fails with status 400, and if the task URL is not http or https, with status 404.
//
// Remote takes no status as a request to wait, not even a 429 or a 503, and not the 502 or 503 of a proxy whose task
// server is down. A task server that wants the step to run again later replies with a result in which the task called
// flow.Retry.
//
// # Waiting for a task server
//
// A step waits 1 second before it is sent again, and twice as long each time after that, up to 30 seconds. Each delay
// is shortened by a random part of up to 20%, so that the steps that wait for one server do not all reach it together.
// Once the delays add up to more than HTTPRetryHorizon, the task fails with status 503. The time that the requests
// themselves take does not count.
//
// The wait uses flow.Redeliver, so it does not start the step over: Dwarf-Attempt stays the same, and so does the
// answer to an interrupt or the result of a subgraph that the step already has. The delays start over when the task
// calls flow.Retry, when an interrupt is answered and when a subgraph returns. A step that runs after its flow was
// cancelled does not wait, and ExecuteTask returns the cancellation.
//
// A handler that panics in a Go net/http server closes the connection without a reply. Remote cannot tell this from a
// lost reply, so the task runs again until HTTPRetryHorizon. Recover from the panic in the task server and reply with
// an error, such as a 500, to fail the task at once.
//
// # Running a task more than once
//
// A task can run more than once for the same step, for example after a lost reply. The Idempotency-Key is the same on
// every run of the step, so use it to make the task's side effects idempotent. It also stays the same after
// flow.Retry, after an interrupt is answered and after a subgraph returns. A task server that stores replies under the
// key must therefore not send a stored reply again if it holds a control signal, such as a Retry: the next run of the
// step needs a different one.
//
// Because of the Idempotency-Key header, the client of the Go standard library may itself send a request again, if it
// used an open connection that fails before the reply. Both requests then have the same Dwarf-Attempt.
//
// A task server that decodes the request with workflow.RequestCarrier and encodes its reply with
// workflow.ResultCarrier replies in the version of the request, so it also works with an engine of an older version
// that it can still read.
//
// # Redirects
//
// Remote follows up to 10 redirects, whatever the redirect policy of the client: any 301, 302, 303, 307 or 308 when it
// loads a graph, but only a 307 or 308 when it runs a task. A 301, 302 or 303 would drop the body of a task's request,
// so it is an error with that status. An eleventh redirect is an error with status 502. So is a redirect whose Location
// does not parse, and one that Remote would follow but whose Location is not an http or https URL.
//
// A redirect sends the same headers to its target, even on another host, and that includes the baggage.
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

// LoadGraph loads the graph at workflowURL with a GET request, which also carries the baggage of ctx. The engine calls
// it, as part of engine.Host. It returns nil and no error if there is no such graph: the server replied with a 404, or
// the URL is not http or https. It returns an error with status 503 if the server cannot be reached or does not reply
// in time, and one with status 502 if the reply is not a graph. Any other status of the server is the status of the
// error. If ctx is cancelled, it returns the error of ctx.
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
		return nil, graphFailure(ctx, workflowURL, err, p)
	}
	defer drain(resp.Body)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, nil
	case isRedirect(resp):
		return nil, redirectRefused("graph server for "+workflowURL, http.MethodGet, resp)
	case resp.StatusCode/100 != 2:
		return nil, replyError(resp)
	}
	body, err := readReply(resp.Body)
	if err == errReplyTooLarge {
		return nil, errors.New("graph from %s is over %d bytes", workflowURL, maxReplyBytes, http.StatusBadGateway)
	}
	if err != nil {
		return nil, graphFailure(ctx, workflowURL, err, p)
	}
	graph = &workflow.Graph{}
	if err := json.Unmarshal(body, graph); err != nil {
		return nil, errors.New("graph from %s cannot be decoded: %w", workflowURL, err, http.StatusBadGateway)
	}
	return graph, nil
}

// ExecuteTask runs the task at taskURL with a POST request, and sets the task's changes and control signals on flow.
// The engine calls it, as part of engine.Host. An error is the task's, and has the status of the server's reply, or
// one that Remote chose, such as a 408 for a reply that did not arrive before the deadline of ctx. If ctx is
// cancelled, ExecuteTask returns the error of ctx.
//
// If the server gives no answer, ExecuteTask calls flow.Redeliver and returns nil, so that the engine sends the step
// again later. A host that delegates to a Remote must therefore not call [workflow.ValidateResult] on the flow, which
// would take that for an error of the task.
func (r *Remote) ExecuteTask(ctx context.Context, taskURL string, flow *workflow.Flow) error {
	if !isHTTP(taskURL) {
		return errors.New("task not found: %s", taskURL, http.StatusNotFound)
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
		return r.taskFailure(ctx, taskURL, flow, err, p)
	}
	defer drain(resp.Body)
	switch {
	case isRedirect(resp):
		return redirectRefused("task "+taskURL, http.MethodPost, resp)
	case resp.StatusCode/100 != 2:
		return replyError(resp)
	}
	reply, err := readReply(resp.Body)
	if err == errReplyTooLarge {
		return errors.New("reply from %s is over %d bytes", taskURL, maxReplyBytes, http.StatusBadGateway)
	}
	if err != nil {
		return r.taskFailure(ctx, taskURL, flow, err, p)
	}
	if err := json.Unmarshal(reply, workflow.ResultCarrier(flow)); err != nil {
		return errors.New("reply from %s cannot be decoded: %w", taskURL, err, http.StatusBadGateway)
	}
	err = workflow.ValidateResult(flow)
	return errors.Trace(err)
}

// taskFailure is ExecuteTask's outcome for a request that got no complete reply.
func (r *Remote) taskFailure(ctx context.Context, taskURL string, flow *workflow.Flow, err error, p *progress) error {
	switch p.classify(ctx, err) {
	case failInvalid:
		return errors.New("request to %s cannot be sent: %w", taskURL, err, http.StatusBadRequest)
	case failCertificate:
		return errors.New("certificate of %s refused: %w", taskURL, err, http.StatusBadGateway)
	case failRedirects:
		return errors.New("task %s redirects more than %d times", taskURL, maxRedirects, http.StatusBadGateway)
	case failUnfollowable:
		return errors.New("task %s replied with a redirect that cannot be followed: %w", taskURL, err, http.StatusBadGateway)
	case failCancelled:
		return errors.Trace(ctx.Err())
	case failTimedOut:
		return errors.New("task %s did not reply within its time budget", taskURL, http.StatusRequestTimeout)
	case failAbsent:
		return r.wait(flow, errors.New("task server for %s cannot be reached: %w", taskURL, err))
	default:
		return r.wait(flow, errors.New("reply from %s was lost: %w", taskURL, err))
	}
}

// graphFailure is LoadGraph's outcome for a request that got no complete reply.
func graphFailure(ctx context.Context, workflowURL string, err error, p *progress) error {
	switch p.classify(ctx, err) {
	case failInvalid:
		return errors.New("request to %s cannot be sent: %w", workflowURL, err, http.StatusBadRequest)
	case failCertificate:
		return errors.New("certificate of %s refused: %w", workflowURL, err, http.StatusBadGateway)
	case failRedirects:
		return errors.New("graph %s redirects more than %d times", workflowURL, maxRedirects, http.StatusBadGateway)
	case failUnfollowable:
		return errors.New("graph server for %s replied with a redirect that cannot be followed: %w", workflowURL, err, http.StatusBadGateway)
	case failCancelled:
		return errors.Trace(ctx.Err())
	default:
		return errors.New("graph server for %s cannot be reached: %w", workflowURL, err, http.StatusServiceUnavailable)
	}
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
// it - on a Location it cannot parse - is told from a request that got no reply.
type replyRecorder struct{ base http.RoundTripper }

func (t replyRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if p, ok := req.Context().Value(progressKey{}).(*progress); ok && err == nil {
		p.replied.Store(true)
	}
	return resp, err
}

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
		p = &progress{}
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
		if err != nil && p.replied.Load() {
			return nil, p, fmt.Errorf("%w: %w", errUnfollowable, err) // the server answered: no lost reply to wait for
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
// status, or one whose Location cannot be followed, with status 502. The reply's own message and properties stay
// with it.
func redirectRefused(what, method string, resp *http.Response) error {
	refused := errors.Convert(replyError(resp))
	location := resp.Header.Get("Location")
	if keepsTheRequest(method, resp) {
		refused.Err = fmt.Errorf("%s redirects with %s to %q, which cannot be followed: %w", what, resp.Status, location, refused.Err)
		refused.StatusCode = http.StatusBadGateway
		return refused
	}
	refused.Err = fmt.Errorf("%s redirects with %s to %s, which would resend it as a GET without its body: %w", what, resp.Status, location, refused.Err)
	return refused
}

func (r *Remote) horizon() time.Duration {
	if r.HTTPRetryHorizon == 0 {
		return DefaultHTTPRetryHorizon
	}
	return r.HTTPRetryHorizon
}

// progress records how far a request got, which tells a server that never received it from a reply that was lost.
type progress struct {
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
	case !p.connecting.Load() && !p.replied.Load() && ctx.Err() == nil:
		return failInvalid
	case !p.wrote.Load() && !p.replied.Load():
		return failAbsent
	case ctx.Err() != nil:
		return failTimedOut
	}
	return failLost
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
func replyError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	var fields map[string]jsontext.Value
	// A bad byte or a repeated name must not cost the error, whose properties can hold the cancellation's marker. The
	// last of a repeated name replaces the others, as the errors package reads it, rather than merge with them.
	lenient := json.JoinOptions(jsontext.AllowInvalidUTF8(true), jsontext.AllowDuplicateNames(true),
		jsonv1.MergeWithLegacySemantics(true))
	var msg *string // nil for an "error" that is absent, null or not a string
	if json.Unmarshal(body, &fields, lenient) == nil && json.Unmarshal(fields["error"], &msg, lenient) == nil && msg != nil {
		traced := &errors.TracedError{Err: fmt.Errorf("%s", truncated(*msg)), StatusCode: resp.StatusCode}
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
	text := strings.TrimSpace(string(body))
	if text == "" {
		text = resp.Status
	}
	return errors.New("%s", truncated(text), resp.StatusCode)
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
