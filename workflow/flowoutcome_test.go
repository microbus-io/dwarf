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

import "testing"

func TestFlowOutcome_Stopped(t *testing.T) {
	cases := map[string]bool{
		StatusCreated:     false,
		StatusPending:     false,
		StatusRunning:     false,
		"":                false,
		StatusInterrupted: true,
		StatusCompleted:   true,
		StatusFailed:      true,
		StatusTerminated:  true,
		StatusCancelled:   true,
	}
	for status, want := range cases {
		got := (&FlowOutcome{Status: status}).Stopped()
		if got != want {
			t.Errorf("FlowOutcome{Status: %q}.Stopped() = %v, want %v", status, got, want)
		}
	}
	// An interrupted flow being terminated is on its way to terminated: not stopped.
	if (&FlowOutcome{Status: StatusInterrupted, Terminating: true}).Stopped() {
		t.Errorf("an interrupted, terminating outcome is stopped")
	}
	if !(&FlowOutcome{Status: StatusTerminated, Terminating: true}).Stopped() {
		t.Errorf("a terminated outcome is not stopped")
	}
	// A nil outcome is not stopped.
	var nilOutcome *FlowOutcome
	if nilOutcome.Stopped() {
		t.Errorf("(*FlowOutcome)(nil).Stopped() = true, want false")
	}
}
