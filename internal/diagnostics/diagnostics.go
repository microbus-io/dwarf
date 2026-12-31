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

// Package diagnostics holds what the components of an engine report through: the logger, the meter, the tracer and the
// providers they come from, and the seams, which are the places where a test can inject a fault or wait for the engine.
// The engine owns one [Diags] and hands it to every component that it builds:
//
//	d := diagnostics.New()
//	d.SetLogger(logger)
//	d.SetSeams(seams)
//	// ...
//	j := janitor.New(shard, d)
//
// Every getter works on a nil *Diags, and on a Diags with nothing set. It then returns something that reports nowhere,
// and never nil: a logger that discards, seams that do nothing, or a no-op meter, tracer or provider. A component that
// is given a nil *Diags is therefore silent.
//
// Set everything before you hand the Diags to the components that read it. From then on, the getters are safe for
// concurrent use, and the setters must not be called. The setters panic on a nil *Diags.
//
// The package also holds the names of all seams, as the constants that start with Fault, Checkpoint and Variable.
package diagnostics

import (
	"context"
	"log/slog"
	"strconv"

	"github.com/microbus-io/seamster"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// What a getter returns when nothing was set.
var (
	discard    = slog.New(slog.DiscardHandler)
	inertSeams = seamster.New(false)
	noMeters   = metricnoop.NewMeterProvider()
	noMeter    = noMeters.Meter("")
	noTracers  = tracenoop.NewTracerProvider()
	noTracer   = noTracers.Tracer("")
)

// Diags is what a component reports through. Make one with [New], one for each engine, so that the seams and metrics of
// engines in the same test process stay apart.
type Diags struct {
	logger         *slog.Logger
	seams          *seamster.Seamster
	meterProvider  metric.MeterProvider
	meter          metric.Meter
	tracerProvider trace.TracerProvider
	tracer         trace.Tracer
}

// New returns a Diags with nothing set, which reports nowhere until its setters are called.
func New() *Diags {
	return &Diags{}
}

// SetLogger sets the logger. With nil, nothing is logged.
func (d *Diags) SetLogger(l *slog.Logger) {
	d.logger = l
}

// Logger returns the logger, or one that discards everything if none was set.
func (d *Diags) Logger() *slog.Logger {
	if d == nil || d.logger == nil {
		return discard
	}
	return d.logger
}

// SetSeams sets the seams that the components consult. With nil, no fault can be injected and no checkpoint is passed.
func (d *Diags) SetSeams(s *seamster.Seamster) {
	d.seams = s
}

// Seams returns the seams that the components consult, or disabled ones if none were set.
func (d *Diags) Seams() *seamster.Seamster {
	if d == nil || d.seams == nil {
		return inertSeams
	}
	return d.seams
}

// CheckpointBy passes the checkpoint name twice: first by its bare name, and then joined with ids in decimal, as [Join]
// does. A test waits for any entity by the bare name, and for one entity, such as a step, by the joined name. If a test
// holds both, the caller blocks at the bare name first.
//
// While the seams are disabled, CheckpointBy does nothing and allocates nothing, so production code can call it without
// checking first.
func (d *Diags) CheckpointBy(ctx context.Context, name string, ids ...int) {
	s := d.Seams()
	if !s.Enabled() {
		return
	}
	s.Checkpoint(ctx, name)
	parts := make([]string, 0, len(ids)+1)
	parts = append(parts, name)
	for _, id := range ids {
		parts = append(parts, strconv.Itoa(id))
	}
	s.Checkpoint(ctx, Join(parts...))
}

// SetMeterProvider sets the meter provider, for a component that creates its metrics in a scope of its own, such as the
// database layer. With nil, those metrics are not recorded. It does not change what Meter returns.
func (d *Diags) SetMeterProvider(mp metric.MeterProvider) {
	d.meterProvider = mp
}

// MeterProvider returns the meter provider, or a no-op one if none was set.
func (d *Diags) MeterProvider() metric.MeterProvider {
	if d == nil || d.meterProvider == nil {
		return noMeters
	}
	return d.meterProvider
}

// SetMeter sets the meter on which the components create their instruments, so that they share one scope. With nil,
// their metrics are not recorded. A component creates its instruments when it is built, so set the meter before that.
func (d *Diags) SetMeter(m metric.Meter) {
	d.meter = m
}

// Meter returns the meter on which the components create their instruments, or a no-op one if none was set.
func (d *Diags) Meter() metric.Meter {
	if d == nil || d.meter == nil {
		return noMeter
	}
	return d.meter
}

// SetTracerProvider sets the tracer provider, for a component that traces in a scope of its own, such as the database
// layer. With nil, that component does not trace. It does not change what Tracer returns.
func (d *Diags) SetTracerProvider(tp trace.TracerProvider) {
	d.tracerProvider = tp
}

// TracerProvider returns the tracer provider, or a no-op one if none was set.
func (d *Diags) TracerProvider() trace.TracerProvider {
	if d == nil || d.tracerProvider == nil {
		return noTracers
	}
	return d.tracerProvider
}

// SetTracer sets the tracer with which the components start their spans. With nil, they do not trace.
func (d *Diags) SetTracer(t trace.Tracer) {
	d.tracer = t
}

// Tracer returns the tracer with which the components start their spans, or a no-op one if none was set.
func (d *Diags) Tracer() trace.Tracer {
	if d == nil || d.tracer == nil {
		return noTracer
	}
	return d.tracer
}
