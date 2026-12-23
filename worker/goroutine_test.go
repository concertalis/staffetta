package worker

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/concertalis/staffetta/memory"
)

func TestWorkerRunAndCloseLeaveNoGoroutines(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "clean")
		done := make(chan struct{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			close(done)
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		runDone := startWorker(t, w, ctx)
		<-done
		if runErr := stopWorker(t, runDone, cancel); runErr != nil {
			t.Errorf("Run = %v", runErr)
		}
		if closeErr := transport.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
}
