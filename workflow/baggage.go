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

package workflow

import "context"

// baggageKeyType is an unexported context-key type so the baggage value cannot collide with any other
// package's context keys.
type baggageKeyType struct{}

var baggageKey = baggageKeyType{}

// ContextWithBaggage returns a copy of ctx that carries a flow's baggage, for BaggageFrom to read. The engine calls it
// before it calls the host's LoadGraph and ExecuteTask. Call it yourself in a task server, to hand its tasks the
// baggage that arrived with the request, or in a test. It does not set the baggage of a flow: that is
// FlowOptions.Baggage, at Create.
func ContextWithBaggage(ctx context.Context, baggage State) context.Context {
	return context.WithValue(ctx, baggageKey, baggage)
}

// BaggageFrom returns the baggage of the flow that ctx belongs to, or an empty State if the flow has none. It works on
// the ctx that a host's LoadGraph and ExecuteTask receive, and on that of a task if the host passes it on. The baggage
// is what was set in FlowOptions.Baggage when the flow was created, in its JSON form, and is read with the same getters
// as flow state. Treat it as read-only: a change to it is not saved, and can race with another reader of ctx. To check
// whether there is any baggage, use State.Len and not State.IsZero.
func BaggageFrom(ctx context.Context) State {
	baggage, _ := ctx.Value(baggageKey).(State)
	return baggage
}
