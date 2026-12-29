package network

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const (
	maxMutationBatch       = types.MaxSQLCommandsPerDecidedValue
	targetBatchBytes       = 64 << 10
	minAdaptiveLinger      = 25 * time.Microsecond
	maxAdaptiveLinger      = 250 * time.Microsecond
	maxOldestQueueAge      = 5 * time.Millisecond
	idleRateReset          = 10 * time.Millisecond
	maxQueuedRequests      = 16384
	maxQueuedEncodedBytes  = 64 << 20
	maxInflightBatches     = 32
	maxProposalOperations  = 40
	maxLocalProposals      = 32
	maxInflightEncodedByte = 16 << 20
	maxProposalEncodedByte = 16 << 20
	batchItemOverhead      = 128
)

type batchResult struct {
	slot quepaxa.Slot
	err  error
}

type batchItem struct {
	singleton  bool
	ctx        context.Context
	requestID  string
	encoded    []byte
	reserved   int
	enqueued   time.Time
	result     chan batchResult
	lease      *mutationLease
	durability types.ObjectStoreDurability
}

type batchJob struct {
	lane  batchLane
	items []*batchItem
	value []byte
}

// A publication hint belongs to one batcher, never to an individual ACK.
// The proposal can outlive its submitter, so the barrier owns the counter.
type publicationHint struct {
	waiting atomic.Int32
	wake    chan struct{}
}

type publishingBatchContext struct {
	context.Context
	hint *publicationHint
}

func (h *publicationHint) enter() {
	h.waiting.Add(1)
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

type batchLane uint8

const (
	laneSync batchLane = iota
	laneAsync
)

type mutationBatcher[T any] struct {
	propose        func(context.Context, []byte) (quepaxa.Slot, error)
	apply          func(context.Context, quepaxa.Slot) error
	encodeItem     func(T) ([]byte, error)
	assemble       func([][]byte) ([]byte, error)
	requestID      func(T) string
	singleton      func(T) bool
	baseSize       int
	valueLimit     int
	batchLimit     int
	localMode      bool // Set before publication; read only after receiving the first item.
	asyncPipeline  atomic.Bool
	input          chan *batchItem
	asyncInput     chan *batchItem
	jobs           chan batchJob
	inflight       chan struct{}
	completed      chan struct{}
	ctx            context.Context
	cancel         context.CancelFunc
	once           sync.Once
	wg             sync.WaitGroup
	budgetMu       sync.Mutex
	closed         bool
	queuedN        int
	queuedByte     int
	inflightB      int
	inflightAsync  int
	lastCompletion time.Time    // protected by budgetMu
	participants   atomic.Int64 // SQL callers, including those still checking receipts
	publication    *publicationHint
}

func (b *mutationBatcher[T]) enableAsyncPipeline() {
	if b != nil {
		b.asyncPipeline.Store(true)
	}
}

func (b *mutationBatcher[T]) disableAsyncPipeline() {
	if b != nil {
		b.asyncPipeline.Store(false)
	}
}

func (b *mutationBatcher[T]) enablePublicationHint() {
	if b != nil && b.publication == nil {
		b.publication = &publicationHint{wake: make(chan struct{}, 1)}
	}
}

func (b *mutationBatcher[T]) encodedValueLimit() int {
	if b.valueLimit == 0 {
		return quepaxa.MaxReplicatedValueBytes
	}
	return b.valueLimit
}

func (b *mutationBatcher[T]) commandBatchLimit() int {
	if b.batchLimit == 0 {
		return maxMutationBatch
	}
	return b.batchLimit
}

func newMutationBatcher[T any](propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error, encodeItem func(T) ([]byte, error), assemble func([][]byte) []byte, requestID func(T) string) *mutationBatcher[T] {
	return newMutationBatcherWithAssembly(propose, apply, encodeItem, func(items [][]byte) ([]byte, error) { return assemble(items), nil }, len(assemble(nil)), requestID)
}

func newMutationBatcherWithAssembly[T any](propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error, encodeItem func(T) ([]byte, error), assemble func([][]byte) ([]byte, error), envelopeBytes int, requestID func(T) string) *mutationBatcher[T] {
	return newMutationBatcherWithLimits(propose, apply, encodeItem, assemble, envelopeBytes, requestID, quepaxa.MaxReplicatedValueBytes, maxMutationBatch)
}

func newMutationBatcherWithLimits[T any](propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error, encodeItem func(T) ([]byte, error), assemble func([][]byte) ([]byte, error), envelopeBytes int, requestID func(T) string, valueLimit, batchLimit int) *mutationBatcher[T] {
	ctx, cancel := context.WithCancel(context.Background())
	b := &mutationBatcher[T]{
		propose: propose, apply: apply, encodeItem: encodeItem, assemble: assemble, requestID: requestID,
		baseSize:   envelopeBytes,
		valueLimit: valueLimit, batchLimit: batchLimit,
		input: make(chan *batchItem, maxQueuedRequests), asyncInput: make(chan *batchItem, maxQueuedRequests),
		jobs: make(chan batchJob), inflight: make(chan struct{}, maxInflightBatches),
		completed: make(chan struct{}, 1),
		ctx:       ctx, cancel: cancel,
	}
	b.wg.Add(1 + maxInflightBatches)
	go b.run()
	for range maxInflightBatches {
		go b.worker()
	}
	return b
}

func newSQLBatcher(propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error) *mutationBatcher[types.SQLCommand] {
	return newMutationBatcher(propose, apply, types.EncodeSQLBatchItem, types.AssembleSQLBatch, func(command types.SQLCommand) string { return command.RequestID })
}

func newGraphBatcher(propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error) *mutationBatcher[types.GraphCommand] {
	if localtesthooks.Enabled {
		localtesthooks.Hit("network:graph-batcher:ordinary-constructor")
	}
	return newMutationBatcher(propose, apply, types.EncodeGraphBatchItem, types.AssembleGraphBatch, func(command types.GraphCommand) string { return command.RequestID })
}

func newManagedGraphBatcher(propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error) *mutationBatcher[types.GraphCommand] {
	if localtesthooks.Enabled {
		localtesthooks.Hit("network:graph-batcher:managed-constructor")
	}
	return newMutationBatcherWithLimits(propose, apply, PrepareManagedGraphExecution, func(items [][]byte) ([]byte, error) {
		if len(items) != 1 {
			return nil, ErrInvalidRequest
		}
		return bytes.Clone(items[0]), nil
	}, 0, func(command types.GraphCommand) string { return command.RequestID }, types.MaxManagedGraphExecutionBytes, 1)
}

func newKVBatcher(propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error) *mutationBatcher[types.KVCommand] {
	return newMutationBatcher(propose, apply, types.EncodeKVBatchItem, types.AssembleKVBatch, func(command types.KVCommand) string { return command.RequestID })
}

func newManagedKVBatcher(propose func(context.Context, []byte) (quepaxa.Slot, error), apply func(context.Context, quepaxa.Slot) error) *mutationBatcher[types.KVCommand] {
	return newMutationBatcherWithAssembly(propose, apply, types.EncodeManagedKVBatchItem, types.AssembleManagedKVBatch, 7, func(command types.KVCommand) string { return command.RequestID })
}

func (b *mutationBatcher[T]) submit(ctx context.Context, command T, leases ...*mutationLease) (quepaxa.Slot, error) {
	encoded, err := b.encodeItem(command)
	if err != nil {
		return 0, err
	}
	return b.submitEncoded(ctx, command, encoded, leases...)
}

func (b *mutationBatcher[T]) submitEncoded(ctx context.Context, command T, encoded []byte, leases ...*mutationLease) (quepaxa.Slot, error) {
	durability := RequestDurabilityFromContext(ctx)
	if durability != "" && durability != types.ObjectStoreDurabilityAsync && durability != types.ObjectStoreDurabilityBeforeAck {
		return 0, fmt.Errorf("%w: invalid per-request durability %q", ErrInvalidRequest, durability)
	}
	if b.baseSize+len(encoded) > b.encodedValueLimit() {
		return 0, ErrInvalidRequest
	}
	item := &batchItem{
		ctx: ctx, requestID: b.requestID(command), encoded: encoded,
		reserved: len(encoded) + batchItemOverhead, enqueued: time.Now(), result: make(chan batchResult, 1),
		durability: durability,
	}
	// A schema proposal may reuse a peer's receipt. Never skip unrelated SQL
	// alongside it when its original is already in the certified prefix.
	item.singleton = b.singleton != nil && b.singleton(command)
	if len(leases) != 0 {
		item.lease = leases[0]
		if item.lease != nil && !item.lease.transfer() {
			return 0, ErrInvalidRequest
		}
	}
	if err := b.enqueue(item); err != nil {
		item.releaseLease()
		return 0, err
	}
	if localtesthooks.Enabled {
		localtesthooks.Hit("network:mutation-batcher:enqueued")
	}
	select {
	case result := <-item.result:
		return result.slot, result.err
	case <-ctx.Done():
		return 0, &CommitUnknownError{RequestID: item.requestID, Cause: ctx.Err()}
	case <-b.ctx.Done():
		return 0, &CommitUnknownError{RequestID: item.requestID, Cause: ErrNotReady}
	}
}

func (item *batchItem) finish(result batchResult) {
	item.result <- result
	item.releaseLease()
}

func (item *batchItem) releaseLease() {
	if item.lease != nil {
		item.lease.releaseWorker()
	}
}

func (b *mutationBatcher[T]) enqueue(item *batchItem) error {
	done := item.ctx.Done()
	// Publish and charge atomically with respect to Close and releaseQueue.
	b.budgetMu.Lock()
	if b.queuedN >= maxQueuedRequests || item.reserved > maxQueuedEncodedBytes-b.queuedByte {
		b.budgetMu.Unlock()
		localtesthooks.Hit("network:mutation-queue:reservation-rejected")
		return ErrOverloaded
	}
	if b.closed {
		b.budgetMu.Unlock()
		return ErrNotReady
	}
	target := b.input
	if b.asyncInput != nil && (item.durability == types.ObjectStoreDurabilityAsync || (item.durability == "" && b.asyncPipeline.Load())) {
		target = b.asyncInput
	}
	select {
	case target <- item:
		b.queuedN++
		b.queuedByte += item.reserved
		b.budgetMu.Unlock()
		return nil
	case <-done:
		b.budgetMu.Unlock()
		return item.ctx.Err()
	default:
		b.budgetMu.Unlock()
		localtesthooks.Hit("network:mutation-queue:input-channel-full")
		return ErrOverloaded
	}
}

func (b *mutationBatcher[T]) releaseQueue(size int) {
	b.budgetMu.Lock()
	b.queuedN--
	b.queuedByte -= size
	b.budgetMu.Unlock()
}

func (b *mutationBatcher[T]) run() {
	defer b.wg.Done()
	defer close(b.jobs)
	_, sql := any(b).(*mutationBatcher[types.SQLCommand])
	var carrySync, carryAsync *batchItem
	lastLane := laneAsync
	var ewmaRate float64
	var lastArrival time.Time
	var timer *time.Timer
	var burstArrival time.Time
	for {
		var first *batchItem
		var lane batchLane
		var ok bool
		first, lane, carrySync, carryAsync, ok = b.next(carrySync, carryAsync, lastLane)
		if !ok {
			b.rejectQueued(ErrNotReady)
			return
		}
		lastLane = lane
		laneInput := b.input
		if lane == laneAsync {
			laneInput = b.asyncInput
		}
		if localtesthooks.Enabled {
			localtesthooks.Hit("network:mutation-batcher:first-received")
		}
		items := []*batchItem{first}
		encoded := [][]byte{first.encoded}
		encodedSize := b.baseSize + len(first.encoded)
		// A completed batch can wake many callers just before the queue refills.
		// Measure idle time from completion, not dispatch (which may be slow).
		coalesce, completion := b.collectionDemand(lane, first.enqueued, !burstArrival.IsZero())
		// A stalled worker is not evidence of continuing arrivals.
		recentBurst := first.enqueued.Sub(burstArrival) < idleRateReset
		ewmaRate, lastArrival = observeArrivalRate(ewmaRate, lastArrival, first.enqueued, len(first.encoded))

	collect:
		for !first.singleton && len(items) < b.commandBatchLimit() && encodedSize < targetBatchBytes {
			var next *batchItem
			select {
			case next = <-laneInput:
			default:
				if !coalesce && len(items) == 1 {
					break collect
				}
				// Skip the final linger of a substantial, fully collected wave.
				if len(items) >= 16 && b.publication != nil && !b.localMode && len(b.inflight) == 0 &&
					b.participants.Load() == int64(len(items)) && hasActive(items, len(items)) {
					break collect
				}
				age := time.Since(first.enqueued)
				wait := adaptiveWait(ewmaRate, encodedSize, age)
				// Closely spaced arrivals can make the byte-rate estimate
				// predict a full batch in a few microseconds. When more SQL
				// callers are already checking receipts, give them the ordinary
				// linger window. A receipt hit may never enqueue, so neither
				// wait for a specific count nor extend the oldest-item cap.
				if sql && lane == laneSync && b.publication != nil && !b.localMode &&
					completion == nil && len(b.inflight) == 0 && wait > 0 && wait < maxAdaptiveLinger &&
					b.participants.Load() > int64(len(items)) && hasActive(items, 2) {
					wait = min(maxAdaptiveLinger, maxOldestQueueAge-age)
				}
				// Only sustained demand can wait for a worker. A lone
				// overlapping request keeps its ordinary adaptive window.
				var wake <-chan struct{}
				var publishing <-chan struct{}
				if completion != nil && (recentBurst || hasActive(items, 2)) {
					wake = completion
					wait = maxOldestQueueAge - age
					// Allow substantial follow-up batches to pipeline through
					// consensus and local apply while an earlier batch is
					// publishing to object storage; SyncThrough coalesces all
					// overlapped slots into one archive upload.
					if lane == laneSync {
						if h := b.publication; h != nil && len(b.inflight) >= 1 && len(b.inflight) < maxInflightBatches {
							minItems := 4
							if len(b.inflight) >= 2 {
								minItems = 16
							}
							if hasActive(items, minItems) {
								if h.waiting.Load() > 0 {
									wait = adaptiveWait(ewmaRate, encodedSize, age)
								} else {
									publishing = h.wake
								}
							}
						}
					}
				}
				if wait <= 0 {
					break collect
				}
				if timer == nil {
					timer = time.NewTimer(wait)
				} else {
					timer.Reset(wait)
				}
				select {
				case next = <-laneInput:
					timer.Stop()
				case <-wake:
					timer.Stop()
					completion = nil // Settle adaptively; never wait for a second worker.
					continue collect
				case <-publishing:
					timer.Stop()
					continue collect // Recheck demand; the barrier may already have ended.
				case <-timer.C:
					break collect
				case <-b.ctx.Done():
					timer.Stop()
					b.fail(items, ErrNotReady)
					if carrySync != nil {
						carrySync.finish(batchResult{err: ErrNotReady})
					}
					if carryAsync != nil {
						carryAsync.finish(batchResult{err: ErrNotReady})
					}
					b.rejectQueued(ErrNotReady)
					return
				}
			}
			b.releaseQueue(next.reserved)
			if next.singleton || encodedSize+1+len(next.encoded) > b.encodedValueLimit() {
				// Observe the carry only as the first item of its own batch.
				if lane == laneAsync {
					carryAsync = next
				} else {
					carrySync = next
				}
				break collect
			}
			ewmaRate, lastArrival = observeArrivalRate(ewmaRate, lastArrival, next.enqueued, len(next.encoded))
			items = append(items, next)
			encoded = append(encoded, next.encoded)
			encodedSize += 1 + len(next.encoded)
		}
		burstArrival = b.dispatchLane(lane, items, encoded)
	}
}

func (b *mutationBatcher[T]) collectionDemand(lane batchLane, enqueued time.Time, previousBurst bool) (bool, <-chan struct{}) {
	if b.localMode {
		return true, nil
	}
	b.budgetMu.Lock()
	defer b.budgetMu.Unlock()
	if lane == laneAsync {
		// Async lane never waits on b.completed or stalls behind an in-flight
		// BeforeAck batch; coalesce only over adaptiveWait (25us..250us).
		if b.inflightAsync > 0 {
			return true, nil
		}
		return b.participants.Load() > 1 || (previousBurst && enqueued.Sub(b.lastCompletion) < idleRateReset), nil
	}
	// A completion since enqueue already counts, even if other workers remain.
	if enqueued.Before(b.lastCompletion) {
		return true, nil
	}
	if b.inflightB == 0 {
		// Concurrent callers may still be looking up their receipts. Give
		// them the ordinary adaptive window even on the first wave. A hit
		// or conflict need never enqueue, so never wait for a specific count.
		return b.participants.Load() > 1 || (previousBurst && enqueued.Sub(b.lastCompletion) < idleRateReset), nil
	}
	// The collector is the sole receiver. Discard stale signals under the
	// same lock as worker completion so the next wake cannot be lost.
	select {
	case <-b.completed:
	default:
	}
	return true, b.completed
}

func (b *mutationBatcher[T]) next(carrySync, carryAsync *batchItem, lastLane batchLane) (*batchItem, batchLane, *batchItem, *batchItem, bool) {
	if b.ctx.Err() != nil {
		if carrySync != nil {
			carrySync.finish(batchResult{err: ErrNotReady})
		}
		if carryAsync != nil {
			carryAsync.finish(batchResult{err: ErrNotReady})
		}
		return nil, laneSync, nil, nil, false
	}
	trySync := func() (*batchItem, bool) {
		if carrySync != nil {
			item := carrySync
			carrySync = nil
			return item, true
		}
		select {
		case item := <-b.input:
			b.releaseQueue(item.reserved)
			return item, true
		default:
			return nil, false
		}
	}
	tryAsync := func() (*batchItem, bool) {
		if carryAsync != nil {
			item := carryAsync
			carryAsync = nil
			return item, true
		}
		select {
		case item := <-b.asyncInput:
			b.releaseQueue(item.reserved)
			return item, true
		default:
			return nil, false
		}
	}
	if lastLane == laneAsync {
		if item, ok := trySync(); ok {
			return item, laneSync, carrySync, carryAsync, true
		}
		if item, ok := tryAsync(); ok {
			return item, laneAsync, carrySync, carryAsync, true
		}
	} else {
		if item, ok := tryAsync(); ok {
			return item, laneAsync, carrySync, carryAsync, true
		}
		if item, ok := trySync(); ok {
			return item, laneSync, carrySync, carryAsync, true
		}
	}
	select {
	case <-b.ctx.Done():
		return nil, laneSync, carrySync, carryAsync, false
	case item := <-b.input:
		b.releaseQueue(item.reserved)
		return item, laneSync, carrySync, carryAsync, true
	case item := <-b.asyncInput:
		b.releaseQueue(item.reserved)
		return item, laneAsync, carrySync, carryAsync, true
	}
}

func observeArrivalRate(current float64, previous, now time.Time, bytes int) (float64, time.Time) {
	if previous.IsZero() || now.Sub(previous) >= idleRateReset {
		return 0, now
	}
	seconds := now.Sub(previous).Seconds()
	if seconds <= 0 {
		// Concurrent submitters timestamp items before acquiring budgetMu.
		return current, previous
	}
	rate := float64(bytes) / seconds
	if current == 0 {
		return rate, now
	}
	return current*7/8 + rate/8, now
}

func adaptiveWait(rate float64, currentBytes int, age time.Duration) time.Duration {
	remainingAge := maxOldestQueueAge - age
	if remainingAge <= 0 {
		return 0
	}
	wait := maxAdaptiveLinger
	if rate > 0 && currentBytes < targetBatchBytes {
		wait = time.Duration(float64(targetBatchBytes-currentBytes) / rate * float64(time.Second))
		if wait < minAdaptiveLinger {
			wait = minAdaptiveLinger
		}
		if wait > maxAdaptiveLinger {
			wait = maxAdaptiveLinger
		}
	}
	if wait > remainingAge {
		wait = remainingAge
	}
	return wait
}

func hasActive(items []*batchItem, need int) bool {
	if len(items) < need {
		return false
	}
	for _, item := range items {
		if item.ctx.Err() == nil {
			need--
			if need == 0 {
				return true
			}
		}
	}
	return false
}

func (b *mutationBatcher[T]) dispatch(items []*batchItem, encoded [][]byte) (burstArrival time.Time) {
	return b.dispatchLane(laneSync, items, encoded)
}

func (b *mutationBatcher[T]) dispatchLane(lane batchLane, items []*batchItem, encoded [][]byte) (burstArrival time.Time) {
	active := items[:0]
	activeEncoded := encoded[:0]
	for i, item := range items {
		if item.ctx.Err() != nil {
			item.finish(batchResult{err: item.ctx.Err()})
			continue
		}
		active = append(active, item)
		activeEncoded = append(activeEncoded, encoded[i])
	}
	if len(active) == 0 {
		return
	}
	value, err := b.assemble(activeEncoded)
	if err != nil {
		b.fail(active, err)
		return
	}
	if len(value) == 0 || len(value) > b.encodedValueLimit() {
		b.fail(active, ErrInvalidRequest)
		return
	}
	b.inflight <- struct{}{}
	b.budgetMu.Lock()
	if len(value) > maxInflightEncodedByte-b.inflightB {
		b.budgetMu.Unlock()
		<-b.inflight
		localtesthooks.Hit("network:mutation-queue:worker-inflight-bytes-rejected")
		b.fail(active, ErrOverloaded)
		return
	}
	b.inflightB += len(value)
	if lane == laneAsync {
		b.inflightAsync++
	}
	b.budgetMu.Unlock()
	select {
	case b.jobs <- batchJob{lane: lane, items: active, value: value}:
		if len(active) > 1 {
			return active[len(active)-1].enqueued
		}
	case <-b.ctx.Done():
		b.releaseInflight(lane, len(value))
		b.fail(active, ErrNotReady)
	}
	return
}

func (b *mutationBatcher[T]) worker() {
	defer b.wg.Done()
	for job := range b.jobs {
		b.execute(job.items, job.value)
		b.releaseInflight(job.lane, len(job.value))
	}
}

func (b *mutationBatcher[T]) releaseInflight(lane batchLane, size int) {
	b.budgetMu.Lock()
	b.inflightB -= size
	if lane == laneAsync {
		b.inflightAsync--
	}
	b.lastCompletion = time.Now()
	select {
	case b.completed <- struct{}{}:
	default:
	}
	b.budgetMu.Unlock()
	<-b.inflight
}

func aggregateBatchDurability(items []*batchItem) types.ObjectStoreDurability {
	if len(items) == 0 {
		return ""
	}
	allAsync := true
	for _, item := range items {
		switch item.durability {
		case types.ObjectStoreDurabilityBeforeAck:
			return types.ObjectStoreDurabilityBeforeAck
		case types.ObjectStoreDurabilityAsync:
		default:
			allAsync = false
		}
	}
	if allAsync {
		return types.ObjectStoreDurabilityAsync
	}
	return ""
}

func (b *mutationBatcher[T]) execute(items []*batchItem, value []byte) {
	ctx, cancel := context.WithTimeout(b.ctx, 30*time.Second)
	if d := aggregateBatchDurability(items); d != "" {
		ctx = WithRequestDurability(ctx, d)
	}
	if b.publication != nil {
		ctx = publishingBatchContext{ctx, b.publication}
	}
	slot, err := b.propose(ctx, value)
	if err == nil && b.apply != nil {
		err = b.apply(ctx, slot)
	}
	// A dispatched job can win the submitter's select against b.ctx.Done().
	// Report the same shutdown uncertainty on either path, keeping known slots.
	shutdown := err == context.Canceled && b.ctx.Err() != nil
	cancel()
	for _, item := range items {
		itemErr := err
		if shutdown && slot == 0 {
			itemErr = &CommitUnknownError{RequestID: item.requestID, Cause: ErrNotReady}
		} else if shutdown {
			itemErr = commitUnknown(slot, item.requestID, ErrNotReady)
		} else if err != nil {
			itemErr = commitUnknown(slot, item.requestID, err)
		}
		item.finish(batchResult{slot: slot, err: itemErr})
	}
}

func (b *mutationBatcher[T]) fail(items []*batchItem, err error) {
	for _, item := range items {
		item.finish(batchResult{err: err})
	}
}

func (b *mutationBatcher[T]) rejectQueued(err error) {
	// Seal admission before observing an empty buffer, even on direct cancellation.
	b.budgetMu.Lock()
	b.closed = true
	b.budgetMu.Unlock()
	for {
		select {
		case item := <-b.input:
			b.releaseQueue(item.reserved)
			item.finish(batchResult{err: err})
		case item := <-b.asyncInput:
			b.releaseQueue(item.reserved)
			item.finish(batchResult{err: err})
		default:
			return
		}
	}
}

func (b *mutationBatcher[T]) Close() {
	b.once.Do(func() {
		b.cancel()
		b.wg.Wait()
	})
}
