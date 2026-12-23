package sqltest

import (
	"context"
	"database/sql"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
)

func TestOperatorCountsAndDeadLetters(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		delayedID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(delayedID, "{}"), time.Hour); err != nil {
			t.Fatalf("Publish delayed: %v", err)
		}
		leasedID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(leasedID, "{}"), 0); err != nil {
			t.Fatalf("Publish leased: %v", err)
		}
		leased := mustReceive(t, queue, time.Hour)
		if leased.Envelope.ID != leasedID {
			t.Fatalf("leased delivery = %s, want %s", leased.Envelope.ID, leasedID)
		}
		deadID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(deadID, "{}"), 0); err != nil {
			t.Fatalf("Publish dead: %v", err)
		}
		dead := mustReceive(t, queue, time.Hour)
		if dead.Envelope.ID != deadID {
			t.Fatalf("dead delivery = %s, want %s", dead.Envelope.ID, deadID)
		}
		if err := queue.DeadLetter(context.Background(), dead.Lease, staffetta.ReasonPermanent); err != nil {
			t.Fatalf("DeadLetter: %v", err)
		}
		waitingID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(waitingID, "{}"), 0); err != nil {
			t.Fatalf("Publish waiting: %v", err)
		}
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		want := sqlqueue.Counts{Waiting: 1, Leased: 1, Delayed: 1, Dead: 1}
		if counts != want {
			t.Errorf("Counts = %+v, want %+v", counts, want)
		}
		if _, limitErr := queue.DeadLetters(context.Background(), queueName, 0); limitErr == nil {
			t.Error("DeadLetters with limit 0 returned nil error")
		}
		if _, limitErr := queue.DeadLetters(context.Background(), queueName, -1); limitErr == nil {
			t.Error("DeadLetters with negative limit returned nil error")
		}
		letters, err := queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		if len(letters) != 1 {
			t.Fatalf("len(DeadLetters) = %d, want 1", len(letters))
		}
		letter := letters[0]
		if letter.ID != deadID || letter.Name != "jobs.run" || letter.Version != 1 || letter.Attempt != 1 || letter.Reason != staffetta.ReasonPermanent || letter.Time.IsZero() {
			t.Errorf("DeadLetter = %+v", letter)
		}
		limited, err := queue.DeadLetters(context.Background(), queueName, 1)
		if err != nil {
			t.Fatalf("DeadLetters with limit 1: %v", err)
		}
		if len(limited) != 1 || limited[0].ID != deadID {
			t.Errorf("limited DeadLetters = %+v", limited)
		}
	})
}

func TestReplayDeadLetters(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		resetID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(resetID, "{}"), 0); err != nil {
			t.Fatalf("Publish reset: %v", err)
		}
		first := mustReceive(t, queue, time.Hour)
		if err := queue.Retry(context.Background(), first.Lease, 0); err != nil {
			t.Fatalf("Retry: %v", err)
		}
		second := mustReceive(t, queue, time.Hour)
		if second.Envelope.ID != resetID || second.Envelope.Attempt != 2 {
			t.Fatalf("second delivery = id %s attempt %d, want %s attempt 2", second.Envelope.ID, second.Envelope.Attempt, resetID)
		}
		if err := queue.DeadLetter(context.Background(), second.Lease, staffetta.ReasonAttempts); err != nil {
			t.Fatalf("DeadLetter reset: %v", err)
		}

		keepID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(keepID, "{}"), 0); err != nil {
			t.Fatalf("Publish keep: %v", err)
		}
		kept := mustReceive(t, queue, time.Hour)
		if err := queue.DeadLetter(context.Background(), kept.Lease, staffetta.ReasonPermanent); err != nil {
			t.Fatalf("DeadLetter keep: %v", err)
		}
		letters, err := queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		if len(letters) != 2 {
			t.Fatalf("len(DeadLetters) = %d, want 2", len(letters))
		}
		attempts := map[uuid.UUID]int{}
		for _, letter := range letters {
			attempts[letter.ID] = letter.Attempt
		}
		if attempts[resetID] != 2 || attempts[keepID] != 1 {
			t.Errorf("dead letter attempts = %v, want %s:2 and %s:1", attempts, resetID, keepID)
		}
		limited, err := queue.DeadLetters(context.Background(), queueName, 1)
		if err != nil {
			t.Fatalf("DeadLetters limit 1: %v", err)
		}
		if len(limited) != 1 || limited[0].Time.After(letters[1].Time) {
			t.Errorf("limited DeadLetters = %+v, letters = %+v", limited, letters)
		}

		if replayErr := queue.ReplayDeadLetters(context.Background(), queueName, nil); replayErr == nil {
			t.Error("ReplayDeadLetters with an empty list returned nil error")
		}
		if replayErr := queue.ReplayDeadLetters(context.Background(), queueName, []uuid.UUID{resetID, resetID}); replayErr == nil {
			t.Error("ReplayDeadLetters with duplicate IDs returned nil error")
		}
		if replayErr := queue.ReplayDeadLetters(context.Background(), queueName, []uuid.UUID{resetID, uuid.New()}); replayErr == nil {
			t.Error("ReplayDeadLetters with an unknown ID returned nil error")
		}
		if replayErr := queue.ReplayDeadLetters(context.Background(), "other-queue", []uuid.UUID{resetID}); replayErr == nil {
			t.Error("ReplayDeadLetters on another queue returned nil error")
		}
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts after refused replays: %v", err)
		}
		if counts != (sqlqueue.Counts{Dead: 2}) {
			t.Errorf("Counts after refused replays = %+v, want two dead", counts)
		}

		if replayErr := queue.ReplayDeadLetters(context.Background(), queueName, []uuid.UUID{resetID}); replayErr != nil {
			t.Fatalf("ReplayDeadLetters: %v", replayErr)
		}
		counts, err = queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts after replay: %v", err)
		}
		if counts != (sqlqueue.Counts{Waiting: 1, Dead: 1}) {
			t.Errorf("Counts after replay = %+v, want one waiting and one dead", counts)
		}
		letters, err = queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters after replay: %v", err)
		}
		if len(letters) != 1 || letters[0].ID != keepID {
			t.Errorf("DeadLetters after replay = %+v, want only %s", letters, keepID)
		}
		replayed := mustReceive(t, queue, time.Hour)
		if replayed.Envelope.ID != resetID || replayed.Envelope.Attempt != 1 {
			t.Errorf("replayed delivery = id %s attempt %d, want %s attempt 1", replayed.Envelope.ID, replayed.Envelope.Attempt, resetID)
		}
		mustAck(t, queue, replayed.Lease)
		expectNoMessage(t, queue)
		if replayErr := queue.ReplayDeadLetters(context.Background(), queueName, []uuid.UUID{keepID}); replayErr != nil {
			t.Fatalf("ReplayDeadLetters keep: %v", replayErr)
		}
		keptAgain := mustReceive(t, queue, time.Hour)
		if keptAgain.Envelope.ID != keepID || keptAgain.Envelope.Attempt != 1 {
			t.Errorf("kept replay = id %s attempt %d, want %s attempt 1", keptAgain.Envelope.ID, keptAgain.Envelope.Attempt, keepID)
		}
		mustAck(t, queue, keptAgain.Lease)
		counts, err = queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts at end: %v", err)
		}
		if counts != (sqlqueue.Counts{}) {
			t.Errorf("Counts at end = %+v, want zero", counts)
		}
		if _, err := queue.DeadLetters(context.Background(), queueName, 10); err != nil {
			t.Fatalf("DeadLetters at end: %v", err)
		}
	})
}
