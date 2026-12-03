package policy_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pithecene/quarry/iox"
	"github.com/pithecene/quarry/policy"
	"github.com/pithecene/quarry/types"
)

// helper to create streaming policy or fail test
func mustNewStreamingPolicy(t *testing.T, sink policy.Sink, config policy.StreamingConfig) *policy.StreamingPolicy {
	t.Helper()
	pol, err := policy.NewStreamingPolicy(sink, config)
	if err != nil {
		t.Fatalf("NewStreamingPolicy failed: %v", err)
	}
	t.Cleanup(iox.CloseFunc(pol))
	return pol
}

func TestStreamingPolicy_InvalidConfig_BothZero(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	_, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{
		FlushCount:    0,
		FlushInterval: 0,
	})
	if !errors.Is(err, policy.ErrStreamingInvalidConfig) {
		t.Errorf("expected ErrStreamingInvalidConfig, got %v", err)
	}
}

func TestStreamingPolicy_ValidConfig_OnlyCount(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{FlushCount: 5})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	iox.DiscardClose(pol)
}

func TestStreamingPolicy_ValidConfig_OnlyInterval(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{FlushInterval: time.Second})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	iox.DiscardClose(pol)
}

func TestStreamingPolicy_ValidConfig_Both(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{
		FlushCount:    10,
		FlushInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	iox.DiscardClose(pol)
}

func TestStreamingPolicy_CountTrigger_FlushesAtThreshold(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 3})

	// Ingest 2 events — below threshold, no flush
	for i := 1; i <= 2; i++ {
		if err := pol.IngestEvent(t.Context(), &types.EventEnvelope{
			EventID: "e" + string(rune('0'+i)),
			Type:    types.EventTypeItem,
			Seq:     int64(i),
		}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if sink.Stats().EventsWritten != 0 {
		t.Errorf("expected 0 events written below threshold, got %d", sink.Stats().EventsWritten)
	}

	// 3rd event should trigger flush
	if err := pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e3",
		Type:    types.EventTypeItem,
		Seq:     3,
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink.Stats().EventsWritten != 3 {
		t.Errorf("expected 3 events written at threshold, got %d", sink.Stats().EventsWritten)
	}
}

func TestStreamingPolicy_NoDrops_AllEventTypes(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	eventTypes := []types.EventType{
		types.EventTypeItem,
		types.EventTypeArtifact,
		types.EventTypeCheckpoint,
		types.EventTypeLog,
		types.EventTypeEnqueue,
		types.EventTypeRotateProxy,
		types.EventTypeRunComplete,
	}

	for i, et := range eventTypes {
		if err := pol.IngestEvent(t.Context(), &types.EventEnvelope{
			EventID: "e" + string(rune('0'+i)),
			Type:    et,
			Seq:     int64(i + 1),
		}); err != nil {
			t.Fatalf("unexpected error for %s: %v", et, err)
		}
	}

	// Flush and verify all persisted
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	stats := pol.Stats()
	if stats.EventsDropped != 0 {
		t.Errorf("streaming policy should never drop, got %d drops", stats.EventsDropped)
	}
	if stats.EventsPersisted != int64(len(eventTypes)) {
		t.Errorf("expected %d persisted, got %d", len(eventTypes), stats.EventsPersisted)
	}
}

func TestStreamingPolicy_OrderingPreserved(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	for i := 1; i <= 5; i++ {
		_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
			EventID: "e" + string(rune('0'+i)),
			Type:    types.EventTypeItem,
			Seq:     int64(i),
		})
	}

	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	if len(sink.WrittenEvents) != 5 {
		t.Fatalf("expected 5 events, got %d", len(sink.WrittenEvents))
	}
	for i, ev := range sink.WrittenEvents {
		expectedSeq := int64(i + 1)
		if ev.Seq != expectedSeq {
			t.Errorf("event %d: expected seq %d, got %d", i, expectedSeq, ev.Seq)
		}
	}
}

func TestStreamingPolicy_FlushFailure_PreservesBuffers(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	// Buffer events
	for i := 1; i <= 3; i++ {
		_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
			EventID: "e" + string(rune('0'+i)),
			Type:    types.EventTypeItem,
			Seq:     int64(i),
		})
	}

	// Make sink fail
	sink.ErrorOnWrite = errors.New("write failed")

	err := pol.Flush(t.Context())
	if err == nil {
		t.Fatal("expected flush to fail")
	}
	if !errors.Is(err, policy.ErrSinkWrite) {
		t.Errorf("expected the error to carry ErrSinkWrite, got %v", err)
	}

	// Buffer should still have data
	stats := pol.Stats()
	if stats.BufferSize == 0 {
		t.Error("buffer should not be cleared on flush failure")
	}
	if stats.Errors != 1 {
		t.Errorf("expected Errors=1, got %d", stats.Errors)
	}

	// Fix sink and retry
	sink.ErrorOnWrite = nil
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("retry flush failed: %v", err)
	}

	if sink.Stats().EventsWritten != 3 {
		t.Errorf("expected 3 events written after retry, got %d", sink.Stats().EventsWritten)
	}
}

func TestStreamingPolicy_EmptyFlush_NoWriteCalls(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 10})

	// Flush with no data
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// No writes should occur
	if sink.Stats().EventBatches != 0 {
		t.Errorf("expected 0 event batches, got %d", sink.Stats().EventBatches)
	}
}

func TestStreamingPolicy_BufferSize_TracksCorrectly(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	// Empty buffer
	if pol.Stats().BufferSize != 0 {
		t.Errorf("expected BufferSize=0 initially, got %d", pol.Stats().BufferSize)
	}

	// Add event
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem,
	})
	sizeAfterEvent := pol.Stats().BufferSize
	if sizeAfterEvent == 0 {
		t.Error("BufferSize should be >0 after ingesting event")
	}

	// Flush should reset buffer size
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if pol.Stats().BufferSize != 0 {
		t.Errorf("expected BufferSize=0 after flush, got %d", pol.Stats().BufferSize)
	}
}

func TestStreamingPolicy_Stats_CountersAccurate(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	// Ingest 3 events
	for i := 1; i <= 3; i++ {
		_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
			EventID: "e" + string(rune('0'+i)),
			Type:    types.EventTypeItem,
			Seq:     int64(i),
		})
	}

	// Before flush
	stats := pol.Stats()
	if stats.TotalEvents != 3 {
		t.Errorf("expected TotalEvents=3, got %d", stats.TotalEvents)
	}
	if stats.EventsPersisted != 0 {
		t.Errorf("expected EventsPersisted=0 before flush, got %d", stats.EventsPersisted)
	}

	// Flush
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	stats = pol.Stats()
	if stats.EventsPersisted != 3 {
		t.Errorf("expected EventsPersisted=3, got %d", stats.EventsPersisted)
	}
	if stats.FlushCount != 1 {
		t.Errorf("expected FlushCount=1, got %d", stats.FlushCount)
	}
	if stats.EventsDropped != 0 {
		t.Errorf("expected EventsDropped=0, got %d", stats.EventsDropped)
	}
}

func TestStreamingPolicy_StatsFlushTriggers(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 2})

	// Count trigger (ingest 2 events to reach threshold)
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem, Seq: 1,
	})
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e2", Type: types.EventTypeItem, Seq: 2,
	})

	// Termination trigger
	_ = pol.Flush(t.Context())

	triggerStats := pol.Stats().FlushTriggers
	if triggerStats[string(policy.FlushTriggerCount)] != 1 {
		t.Errorf("expected 1 count trigger, got %d", triggerStats[string(policy.FlushTriggerCount)])
	}
	if triggerStats[string(policy.FlushTriggerTermination)] != 1 {
		t.Errorf("expected 1 termination trigger, got %d", triggerStats[string(policy.FlushTriggerTermination)])
	}
}

func TestStreamingPolicy_IntervalTrigger(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{
		FlushInterval: 50 * time.Millisecond,
	})

	// Ingest an event
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem, Seq: 1,
	})

	// Wait for interval to fire
	time.Sleep(150 * time.Millisecond)

	// Event should have been flushed by interval
	if sink.Stats().EventsWritten != 1 {
		t.Errorf("expected 1 event written by interval flush, got %d", sink.Stats().EventsWritten)
	}

	triggerStats := pol.Stats().FlushTriggers
	if triggerStats[string(policy.FlushTriggerInterval)] < 1 {
		t.Errorf("expected at least 1 interval trigger, got %d", triggerStats[string(policy.FlushTriggerInterval)])
	}
}

func TestStreamingPolicy_IntervalSkipsEmptyBuffer(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	_ = mustNewStreamingPolicy(t, sink, policy.StreamingConfig{
		FlushInterval: 50 * time.Millisecond,
	})

	// Don't ingest anything; wait for interval to pass
	time.Sleep(150 * time.Millisecond)

	// No writes should occur (interval skips when buffer empty)
	if sink.Stats().EventBatches != 0 {
		t.Errorf("expected 0 event batches on empty buffer, got %d", sink.Stats().EventBatches)
	}
}

func TestStreamingPolicy_Close_FlushesAndStops(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{
		FlushCount:    100,
		FlushInterval: time.Hour, // Won't fire during test
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Buffer an event
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem,
	})

	// Close should flush and close sink
	if err := pol.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	if sink.Stats().EventsWritten != 1 {
		t.Errorf("expected 1 event written on close, got %d", sink.Stats().EventsWritten)
	}
	if !sink.Stats().Closed {
		t.Error("sink should be closed after policy Close()")
	}
}

func TestStreamingPolicy_Close_Idempotent(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol, err := policy.NewStreamingPolicy(sink, policy.StreamingConfig{FlushCount: 10})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Close twice should not panic
	if err := pol.Close(); err != nil {
		t.Fatalf("first close failed: %v", err)
	}
	if err := pol.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}
}

func TestStreamingPolicy_CountTrigger_MultipleCycles(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 2})

	// First cycle
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{EventID: "e1", Type: types.EventTypeItem, Seq: 1})
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{EventID: "e2", Type: types.EventTypeItem, Seq: 2})

	if sink.Stats().EventsWritten != 2 {
		t.Errorf("first cycle: expected 2 events, got %d", sink.Stats().EventsWritten)
	}

	// Second cycle
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{EventID: "e3", Type: types.EventTypeItem, Seq: 3})
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{EventID: "e4", Type: types.EventTypeItem, Seq: 4})

	if sink.Stats().EventsWritten != 4 {
		t.Errorf("second cycle: expected 4 events total, got %d", sink.Stats().EventsWritten)
	}
	if sink.Stats().EventBatches != 2 {
		t.Errorf("expected 2 batches, got %d", sink.Stats().EventBatches)
	}
}

func TestStreamingPolicy_FlushFailure_NewEventsPreservedWithOld(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})

	// Buffer initial events
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem, Seq: 1,
	})

	// Fail flush
	sink.ErrorOnWrite = errors.New("write failed")
	_ = pol.Flush(t.Context())

	// Add new event while old data is restored
	sink.ErrorOnWrite = nil
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e2", Type: types.EventTypeItem, Seq: 2,
	})

	// Retry flush — should write both old and new events in order
	if err := pol.Flush(t.Context()); err != nil {
		t.Fatalf("retry failed: %v", err)
	}

	if sink.Stats().EventsWritten != 2 {
		t.Errorf("expected 2 events written, got %d", sink.Stats().EventsWritten)
	}

	// Verify ordering: e1 before e2
	if len(sink.WrittenEvents) != 2 {
		t.Fatalf("expected 2 written events, got %d", len(sink.WrittenEvents))
	}
	if sink.WrittenEvents[0].Seq != 1 || sink.WrittenEvents[1].Seq != 2 {
		t.Errorf("expected seq order [1,2], got [%d,%d]",
			sink.WrittenEvents[0].Seq, sink.WrittenEvents[1].Seq)
	}
}

func TestStreamingPolicy_Backpressure_BlocksWhenFull(t *testing.T) {
	t.Parallel()

	// Use a slow sink so flush takes time, allowing buffer to fill
	baseSink := policy.NewStubSink()
	slowSink := &streamingSlowSink{
		StubSink:   baseSink,
		writeDelay: 50 * time.Millisecond,
	}

	pol, err := policy.NewStreamingPolicy(slowSink, policy.StreamingConfig{
		FlushCount: 10,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(iox.CloseFunc(pol))

	// Fill buffer rapidly — we use a goroutine pool and check that
	// the stats show bounded behavior (no unbounded growth)
	ctx := t.Context()
	done := make(chan struct{})
	const totalEvents = 200

	go func() {
		defer close(done)
		for i := range totalEvents {
			if err := pol.IngestEvent(ctx, &types.EventEnvelope{
				EventID: "e",
				Type:    types.EventTypeItem,
				Seq:     int64(i + 1),
			}); err != nil {
				return
			}
		}
	}()

	select {
	case <-done:
		// All events eventually ingested (flushes drained the buffer)
	case <-time.After(10 * time.Second):
		t.Fatal("ingestion timed out — likely deadlocked on backpressure")
	}

	// Final flush to drain remaining
	if err := pol.Flush(ctx); err != nil {
		t.Fatalf("final flush failed: %v", err)
	}

	// All events should be persisted (no drops)
	stats := pol.Stats()
	if stats.TotalEvents != totalEvents {
		t.Errorf("expected TotalEvents=%d, got %d", totalEvents, stats.TotalEvents)
	}
	if stats.EventsDropped != 0 {
		t.Errorf("expected EventsDropped=0, got %d", stats.EventsDropped)
	}
}

func TestStreamingPolicy_Stats_FlushTriggers_InStats(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 2})

	// Count trigger
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e1", Type: types.EventTypeItem, Seq: 1,
	})
	_ = pol.IngestEvent(t.Context(), &types.EventEnvelope{
		EventID: "e2", Type: types.EventTypeItem, Seq: 2,
	})

	// Termination trigger
	_ = pol.Flush(t.Context())

	stats := pol.Stats()
	if stats.FlushTriggers == nil {
		t.Fatal("expected FlushTriggers to be populated in Stats")
	}
	if stats.FlushTriggers["count"] != 1 {
		t.Errorf("expected FlushTriggers[count]=1, got %d", stats.FlushTriggers["count"])
	}
	if stats.FlushTriggers["termination"] != 1 {
		t.Errorf("expected FlushTriggers[termination]=1, got %d", stats.FlushTriggers["termination"])
	}
}

func TestStreamingPolicy_Stats_FlushTriggers_NilForOtherPolicies(t *testing.T) {
	t.Parallel()

	sink := policy.NewStubSink()
	pol := policy.NewStrictPolicy(sink)

	stats := pol.Stats()
	if stats.FlushTriggers != nil {
		t.Errorf("expected FlushTriggers=nil for strict policy, got %v", stats.FlushTriggers)
	}
}

func TestStreamingPolicy_EventOnlyCapacity_NoDeadlock(t *testing.T) {
	t.Parallel()

	// Regression test: when flush_count is set above streamingMaxBufferEvents
	// and no interval is configured, events fill the buffer and block forever.
	// After the fix, IngestEvent triggers a capacity flush when the buffer is full.
	baseSink := policy.NewStubSink()
	slowSink := &streamingSlowSink{
		StubSink:   baseSink,
		writeDelay: 10 * time.Millisecond,
	}

	pol, err := policy.NewStreamingPolicy(slowSink, policy.StreamingConfig{
		FlushCount: 100_000, // above internal cap of 50,000
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(iox.CloseFunc(pol))

	ctx := t.Context()
	done := make(chan struct{})
	const totalEvents = 60_000 // exceeds 50k internal cap

	go func() {
		defer close(done)
		for i := range totalEvents {
			if err := pol.IngestEvent(ctx, &types.EventEnvelope{
				EventID: "e",
				Type:    types.EventTypeItem,
				Seq:     int64(i + 1),
			}); err != nil {
				return
			}
		}
	}()

	select {
	case <-done:
		// All events eventually ingested (capacity flush drained the buffer)
	case <-time.After(10 * time.Second):
		t.Fatal("event ingestion timed out — likely deadlocked (flush_count > internal cap)")
	}

	if err := pol.Flush(ctx); err != nil {
		t.Fatalf("final flush failed: %v", err)
	}

	stats := pol.Stats()
	if stats.TotalEvents != totalEvents {
		t.Errorf("expected TotalEvents=%d, got %d", totalEvents, stats.TotalEvents)
	}
	if stats.EventsDropped != 0 {
		t.Errorf("expected EventsDropped=0, got %d", stats.EventsDropped)
	}
	// Should have triggered capacity flushes, not count flushes
	if stats.FlushTriggers["capacity"] == 0 {
		t.Error("expected FlushTriggers[capacity] > 0 for event-capacity flush")
	}
}

// streamingSlowSink adds a delay to writes for backpressure testing.
type streamingSlowSink struct {
	*policy.StubSink
	writeDelay time.Duration
}

func (s *streamingSlowSink) WriteEvents(ctx context.Context, events []*types.EventEnvelope) error {
	time.Sleep(s.writeDelay)
	return s.StubSink.WriteEvents(ctx, events)
}

// A call that is blocked on a full buffer returns when its context is
// cancelled, rather than waiting until a flush drains the buffer.
func TestStreamingPolicy_IngestWaitingForRoomHonorsCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const capacity = 50_000 // streamingMaxBufferEvents
		sink := &pausingSink{started: make(chan struct{}), release: make(chan struct{})}
		// A count far above capacity leaves the capacity trigger to flush.
		pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 10 * capacity})
		// Registered after the policy, so it runs before the policy's Close.
		release := sync.OnceFunc(func() { close(sink.release) })
		t.Cleanup(release)
		item := func(seq int) *types.EventEnvelope {
			return &types.EventEnvelope{EventID: fmt.Sprint("e", seq), Type: types.EventTypeItem, Seq: int64(seq)}
		}

		// The first full buffer flushes, and the sink holds that flush.
		go func() {
			for i := range capacity {
				_ = pol.IngestEvent(t.Context(), item(i))
			}
		}()
		<-sink.started
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- pol.IngestEvent(ctx, item(2*capacity+1)) }()
		synctest.Wait() // the call is now blocked
		select {
		case err := <-done:
			t.Fatalf("IngestEvent returned %v before its context was cancelled", err)
		default:
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("IngestEvent = %v, want context.Canceled", err)
		}
		release()
	})
}

// A stream with only a count trigger flushes its partial batch when the next
// frame would cross the byte cap, instead of waiting for a flush that only
// that ingest could start.
func TestStreamingPolicy_FlushesBeforeAFrameCrossesTheByteCap(t *testing.T) {
	t.Parallel()
	sink := policy.NewStubSink()
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for seq := range 13 { // 13 frames of 10 MiB cross the 128 MiB cap
		e := &types.EventEnvelope{EventID: fmt.Sprint("e", seq), Type: types.EventTypeItem, Seq: int64(seq), RawFrameBytes: 10 << 20}
		if err := pol.IngestEvent(ctx, e); err != nil {
			t.Fatalf("ingest %d: %v", seq, err)
		}
	}
	if stats := pol.Stats(); stats.FlushCount < 1 || stats.EventsPersisted != 12 {
		t.Errorf("flushes %d, persisted %d; want a flush of the first 12 frames", stats.FlushCount, stats.EventsPersisted)
	}
}

// bigFrame returns an item envelope that counts as a 10 MiB frame.
func bigFrame(seq int) *types.EventEnvelope {
	return &types.EventEnvelope{EventID: fmt.Sprint("e", seq), Type: types.EventTypeItem, Seq: int64(seq), RawFrameBytes: 10 << 20}
}

// startHeldCapacityFlush fills a count-only stream with 12 frames of 10 MiB,
// then ingests a 13th with ctx in the background; that call starts a capacity
// flush, which the sink holds until release runs and then fails with flushErr
// when it is not nil. It returns once the flush
// is writing, with the policy, release, and the 13th call's result.
func startHeldCapacityFlush(t *testing.T, ctx context.Context, flushErr error) (*policy.StreamingPolicy, func(), <-chan error) {
	t.Helper()
	sink := &pausingSink{started: make(chan struct{}), release: make(chan struct{}), firstErr: flushErr}
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})
	release := sync.OnceFunc(func() { close(sink.release) })
	t.Cleanup(release)
	for seq := range 12 {
		if err := pol.IngestEvent(ctx, bigFrame(seq)); err != nil {
			t.Fatal(err)
		}
	}
	admitted := make(chan error, 1)
	go func() { admitted <- pol.IngestEvent(ctx, bigFrame(12)) }()
	<-sink.started
	return pol, release, admitted
}

// The batch that a flush is writing counts toward the bounds, so no call is
// admitted beside a full one. Each waiting call is admitted once the write
// succeeds. synctest reports a deadlock if one waits for a flush nobody starts.
func TestStreamingPolicy_CountsTheBatchBeingWritten(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pol, release, first := startHeldCapacityFlush(t, t.Context(), nil)
		admitted := make(chan error, 24)
		for seq := 13; seq < 37; seq++ {
			go func() { admitted <- pol.IngestEvent(t.Context(), bigFrame(seq)) }()
		}
		synctest.Wait()
		if stats := pol.Stats(); stats.TotalEvents != 12 || stats.BufferSize != 12*(10<<20) {
			t.Errorf("admitted %d events, %d bytes retained, want the 12 being written", stats.TotalEvents, stats.BufferSize)
		}
		release()
		if err := <-first; err != nil {
			t.Fatalf("the call that flushed: %v", err)
		}
		for range 24 {
			if err := <-admitted; err != nil {
				t.Fatalf("a waiting call: %v", err)
			}
		}
		if err := pol.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if stats := pol.Stats(); stats.EventsPersisted != 37 || stats.TotalEvents != 37 {
			t.Errorf("persisted %d of %d, want 37 of 37", stats.EventsPersisted, stats.TotalEvents)
		}
	})
}

// A failed flush returns its batch within the bounds, whatever arrived while it
// wrote, and the next flush writes both in order.
func TestStreamingPolicy_FailedFlushStaysWithinBounds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		refusal := errors.New("bucket refused the write")
		sink := &pausingSink{started: make(chan struct{}), release: make(chan struct{}), firstErr: refusal}
		pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})
		release := sync.OnceFunc(func() { close(sink.release) })
		t.Cleanup(release)
		ingest := func(from, to int) {
			t.Helper()
			for seq := from; seq < to; seq++ {
				if err := pol.IngestEvent(t.Context(), bigFrame(seq)); err != nil {
					t.Fatal(err)
				}
			}
		}
		ingest(0, 6)
		flushed := make(chan error, 1)
		go func() { flushed <- pol.Flush(t.Context()) }()
		<-sink.started
		ingest(6, 12) // fits beside the 6 being written
		over := make(chan error, 1)
		go func() { over <- pol.IngestEvent(t.Context(), bigFrame(12)) }()
		synctest.Wait()
		if stats := pol.Stats(); stats.TotalEvents != 12 {
			t.Errorf("admitted %d events, want 12", stats.TotalEvents)
		}
		release()
		if err := <-flushed; !errors.Is(err, refusal) {
			t.Errorf("Flush = %v, want the refusal", err)
		}
		// The waiting call writes the returned batch and the rest, and is admitted.
		if err := <-over; err != nil {
			t.Errorf("IngestEvent = %v", err)
		}
		if stats := pol.Stats(); stats.EventsPersisted != 12 || stats.BufferSize != 10<<20 {
			t.Errorf("persisted %d with %d bytes buffered, want 12 and one frame", stats.EventsPersisted, stats.BufferSize)
		}
		want := []string{"e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8", "e9", "e10", "e11"}
		if len(sink.batches) != 1 || !slices.Equal(sink.batches[0], want) {
			t.Errorf("wrote %v, want %v", sink.batches, want)
		}
	})
}

// A call that waited for a write writes nothing itself when that write made room.
func TestStreamingPolicy_AdmitsAfterAWriteWithoutAnother(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pol, release := heldFlushOf(t, 6)
		if err := ingestFrames(t, pol, 6, 12); err != nil {
			t.Fatal(err)
		}
		over := make(chan error, 1)
		go func() { over <- pol.IngestEvent(t.Context(), bigFrame(12)) }()
		synctest.Wait()
		release()
		if err := <-over; err != nil {
			t.Fatal(err)
		}
		if stats := pol.Stats(); stats.EventsPersisted != 6 || stats.BufferSize != 7*(10<<20) {
			t.Errorf("persisted %d with %d bytes retained, want 6 and seven frames", stats.EventsPersisted, stats.BufferSize)
		}
	})
}

// The append that reaches the bounds beside a batch being written flushes.
func TestStreamingPolicy_FlushesAnExactFitBesideAWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pol, release := heldFlushOf(t, 6)
		if err := ingestFrames(t, pol, 6, 12); err != nil {
			t.Fatal(err)
		}
		last := bigFrame(12)
		last.RawFrameBytes = 8 << 20 // 128 MiB in all
		admitted := make(chan error, 1)
		go func() { admitted <- pol.IngestEvent(t.Context(), last) }()
		synctest.Wait()
		release()
		if err := <-admitted; err != nil {
			t.Fatal(err)
		}
		if stats := pol.Stats(); stats.EventsPersisted != 13 || stats.BufferSize != 0 {
			t.Errorf("persisted %d with %d bytes retained, want 13 and none", stats.EventsPersisted, stats.BufferSize)
		}
	})
}

// heldFlushOf starts a flush of n frames that the sink holds until release runs.
func heldFlushOf(t *testing.T, n int) (*policy.StreamingPolicy, func()) {
	t.Helper()
	sink := &pausingSink{started: make(chan struct{}), release: make(chan struct{})}
	pol := mustNewStreamingPolicy(t, sink, policy.StreamingConfig{FlushCount: 100})
	release := sync.OnceFunc(func() { close(sink.release) })
	t.Cleanup(release)
	if err := ingestFrames(t, pol, 0, n); err != nil {
		t.Fatal(err)
	}
	go func() { _ = pol.Flush(t.Context()) }()
	<-sink.started
	return pol, release
}

func ingestFrames(t *testing.T, pol *policy.StreamingPolicy, from, to int) error {
	t.Helper()
	for seq := from; seq < to; seq++ {
		if err := pol.IngestEvent(t.Context(), bigFrame(seq)); err != nil {
			return err
		}
	}
	return nil
}

// A call whose context ends while its pre-append flush finishes is not
// admitted. When the flush succeeds the call returns the context's error; when
// it fails, the call returns the sink's refusal and the batch stays buffered.
func TestStreamingPolicy_RefusesAnEventWhoseContextEndedDuringItsFlush(t *testing.T) {
	t.Parallel()
	refusal := errors.New("bucket refused the write")
	cases := []struct {
		name     string
		flushErr error
		want     []error
		buffered int64
	}{
		{"the flush succeeds", nil, []error{context.Canceled}, 0},
		{"the flush fails", refusal, []error{policy.ErrSinkWrite, refusal}, 12 * (10 << 20)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				pol, release, admitted := startHeldCapacityFlush(t, ctx, tc.flushErr)
				cancel()
				release()
				err := <-admitted
				for _, want := range tc.want {
					if !errors.Is(err, want) {
						t.Errorf("IngestEvent = %v, want it to match %v", err, want)
					}
				}
				if stats := pol.Stats(); stats.TotalEvents != 12 || stats.BufferSize != tc.buffered {
					t.Errorf("received %d, buffered %d bytes; want 12 and %d", stats.TotalEvents, stats.BufferSize, tc.buffered)
				}
			})
		})
	}
}

// A closed policy refuses an ingest before it inspects the envelope, so even a
// nil envelope gets ErrPolicyClosed.
func TestStreamingPolicy_ClosedRefusesBeforeInspecting(t *testing.T) {
	t.Parallel()
	pol, err := policy.NewStreamingPolicy(policy.NewStubSink(), policy.StreamingConfig{FlushCount: 10})
	if err != nil {
		t.Fatal(err)
	}
	if err := pol.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pol.IngestEvent(t.Context(), nil); !errors.Is(err, policy.ErrPolicyClosed) {
		t.Errorf("IngestEvent after Close = %v, want ErrPolicyClosed", err)
	}
}

// An invalid envelope on an open policy fails outside the lock, so the
// policy can still close.
func TestStreamingPolicy_NilEnvelopeLeavesThePolicyUsable(t *testing.T) {
	t.Parallel()
	pol, err := policy.NewStreamingPolicy(policy.NewStubSink(), policy.StreamingConfig{FlushCount: 10})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = pol.IngestEvent(t.Context(), nil)
	}()
	closed := make(chan struct{})
	go func() {
		_ = pol.Close() // only its return matters here, not its error
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked after a nil envelope: the policy lock is still held")
	}
}
