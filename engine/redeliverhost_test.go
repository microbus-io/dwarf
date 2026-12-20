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

package engine

import (
	"context"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
)

// redeliveringHost runs every task through its Mux, then redelivers the step when redeliver says so, with the delay
// it returns and no bound, as a host may after a task ran: the run's writes are kept, and the step comes back as it
// stands. Redeliver is the host's, so a test reaches the engine's redelivery through a host, never a task.
type redeliveringHost struct {
	*hosts.Mux
	redeliver func(taskURL string, f *workflow.Flow) (delay time.Duration, ok bool)
}

func (h redeliveringHost) ExecuteTask(ctx context.Context, taskURL string, f *workflow.Flow) error {
	if err := h.Mux.ExecuteTask(ctx, taskURL, f); err != nil {
		return err
	}
	if delay, ok := h.redeliver(taskURL, f); ok {
		_, err := f.Redeliver(delay, 1, 0, 0, 0)
		return err
	}
	return nil
}
