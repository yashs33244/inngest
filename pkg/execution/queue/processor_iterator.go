package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/inngest/inngest/pkg/enums"
	"github.com/inngest/inngest/pkg/logger"
	"github.com/inngest/inngest/pkg/telemetry/metrics"
	"github.com/oklog/ulid/v2"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

type ProcessorIterator struct {
	Partition *QueuePartition
	Items     []*QueueItem
	// PartitionContinueCtr is the number of times the partition has currently been
	// continued already in the chain.  we must record this such that a partition isn't
	// forced indefinitely.
	PartitionContinueCtr uint

	// Queue is the Queue that owns this processor.
	Queue QueueProcessor

	// error returned when processing
	Err error

	// StaticTime is used as the processing time for all items in the queue.
	// We process queue items sequentially, and time progresses linearly as each
	// queue item is processed.  We want to use a static time to prevent out-of-order
	// processing with regards to things like rate limiting;  if we use time.Now(),
	// queue items later in the array may be processed before queue items earlier in
	// the array depending on eg. a rate limit becoming available half way through
	// iteration.
	StaticTime time.Time

	// Parallel indicates whether the partition's jobs can be processed in Parallel.
	// Parallel processing breaks best effort fifo but increases throughput.
	Parallel bool

	// These flags are used to handle partition requeueing.
	// These counters must be accessed atomically as they may be incremented
	// concurrently when Parallel=true.
	CtrSuccess     atomic.Int32
	CtrConcurrency atomic.Int32
	CtrRateLimit   atomic.Int32

	// IsCustomKeyLimitOnly records whether we ONLY hit custom concurrency key limits.
	// This lets us know whether to peek from a random offset if we have FIFO disabled
	// to attempt to find other possible functions outside of the key(s) with issues.
	// This field must be accessed atomically as it may be modified concurrently when Parallel=true.
	IsCustomKeyLimitOnly atomic.Bool

	// IsSemaphoreLimitOnly records whether all concurrency hits were from semaphore limits only.
	// When true, we use a shorter partition requeue delay since semaphore-blocked items stay in
	// the ready queue and can be picked up quickly once capacity is freed.
	IsSemaphoreLimitOnly atomic.Bool
}

const (
	queueItemEarliestPeekTimeStatusStampedIndividual = "stamped-individual"
	queueItemEarliestPeekTimeStatusStampedBulk       = "stamped-bulk"
	queueItemEarliestPeekTimeStatusStampSkipped      = "stamp-skipped"
)

func (p *ProcessorIterator) Iterate(ctx context.Context) error {
	var err error
	earliestPeekTimeConfig := p.earliestPeekTimeConfig(ctx)
	setEarliestPeekTime := earliestPeekTimeConfig.Enabled
	bulkStampLimit := earliestPeekTimeConfig.BulkStampLimit
	nextUnprocessedItem := 0
	remainingEarliestPeekTimeReason := ""

	// set flags to true to begin with
	p.IsCustomKeyLimitOnly.Store(true)
	p.IsSemaphoreLimitOnly.Store(true)

	eg := errgroup.Group{}
	for idx, i := range p.Items {
		if i == nil {
			// THIS SHOULD NEVER HAPPEN. Skip gracefully and log error
			logger.StdlibLogger(ctx).Error("nil queue item in partition", "partition", p.Partition)
			nextUnprocessedItem = idx + 1
			continue
		}

		if p.Parallel {
			item := *i
			eg.Go(func() error {
				err := p.process(ctx, &item, setEarliestPeekTime)
				if err != nil {
					// NOTE: ignore if the queue item is not found
					if errors.Is(err, ErrQueueItemNotFound) {
						return nil
					}
				}
				return err
			})
			nextUnprocessedItem = idx + 1
			continue
		}

		// non-parallel (sequential fifo) processing.
		if err = p.process(ctx, i, setEarliestPeekTime); err != nil {
			// NOTE: ignore if the queue item is not found
			if errors.Is(err, ErrQueueItemNotFound) {
				nextUnprocessedItem = idx + 1
				continue
			}
			if concurrencyLimitReason, ok := p.earliestPeekTimeRemainingReason(err); ok {
				remainingEarliestPeekTimeReason = concurrencyLimitReason
			}
			nextUnprocessedItem = idx + 1
			// always break on the first error;  if processing returns an error we
			// always assume that we stop iterating.
			//
			// we return errors when:
			// * there's no capacity (so dont continue, because FIFO)
			// * we hit fn concurrency limits (so don't continue, because FIFO too)
			// * some other error, which means something went wrong.
			break
		}
		nextUnprocessedItem = idx + 1
	}

	if p.Parallel {
		// normalize errors from parallel
		err = eg.Wait()
	}

	if setEarliestPeekTime && !p.Parallel && remainingEarliestPeekTimeReason != "" {
		if bulkStampLimit > 0 {
			if stampErr := p.setRemainingEarliestPeekTimes(ctx, nextUnprocessedItem, bulkStampLimit, remainingEarliestPeekTimeReason); stampErr != nil {
				err = stampErr
			}
		}
		p.recordEarliestPeekTimeCutoff(ctx, nextUnprocessedItem, bulkStampLimit)
	}

	if errors.Is(err, ErrProcessStopIterator) {
		// This is safe;  it's stopping safely but isn't an error.
		return nil
	}
	if errors.Is(err, ErrProcessNoCapacity) {
		// This is safe;  it's stopping safely but isn't an error.
		return nil
	}

	// someting went wrong.  report the error.
	return err
}

func (p *ProcessorIterator) earliestPeekTimeConfig(ctx context.Context) QueueItemEarliestPeekTimeConfig {
	for _, item := range p.Items {
		if item == nil {
			continue
		}
		return p.Queue.Options().ItemEarliestPeekTimeConfig(ctx, p.Queue.Shard().Name(), *item)
	}

	return QueueItemEarliestPeekTimeConfig{}
}

func (p *ProcessorIterator) peekTime() time.Time {
	if !p.StaticTime.IsZero() {
		return p.StaticTime
	}

	return p.Queue.Clock().Now()
}

func (p *ProcessorIterator) setEarliestPeekTime(ctx context.Context, item *QueueItem, span oteltrace.Span) error {
	l := logger.StdlibLogger(ctx).With("partition", p.Partition, "item", item)

	earliestPeekTime, err := p.Queue.Shard().SetEarliestPeekTime(ctx, *item, p.peekTime())
	if err != nil {
		span.RecordError(err)
		l.ReportError(err, "could not set earliest peek time")
		return ErrProcessStopIterator
	}
	item.EarliestPeekTime = earliestPeekTime.UnixMilli()

	return nil
}

func (p *ProcessorIterator) recordEarliestPeekTimeCounter(ctx context.Context, count int64, status string, tags map[string]any) {
	if count == 0 {
		return
	}

	if tags == nil {
		tags = map[string]any{}
	}
	tags["queue_shard"] = p.Queue.Shard().Name()
	tags["status"] = status

	metrics.IncrQueueItemEarliestPeekTimeCounter(ctx, count, metrics.CounterOpt{
		PkgName: pkgName,
		Tags:    tags,
	})
}

func (p *ProcessorIterator) setRemainingEarliestPeekTimes(ctx context.Context, start, limit int, reason string) error {
	if limit <= 0 || start >= len(p.Items) {
		return nil
	}

	// The limit is an additional tail budget after items already visited by
	// Iterate. Visited items were stamped individually, including the item that
	// returned the concurrency limit.
	end := min(len(p.Items), start+limit)

	var processed int64
	for idx := start; idx < end; idx++ {
		item := p.Items[idx]
		if item == nil {
			logger.StdlibLogger(ctx).Error("nil queue item in partition", "partition", p.Partition)
			continue
		}

		partitionIdentifier := p.Partition.Identifier()
		traceCtx, span := p.Queue.Options().ConditionalTracer.NewSpan(ctx, "queue.SetRemainingEarliestPeekTime", p.Partition.AccountID, partitionIdentifier.EnvID, partitionIdentifier.FunctionID)
		span.SetAttributes(attribute.String("partition_id", p.Partition.ID))
		span.SetAttributes(attribute.String("item_kind", item.Data.Kind))
		span.SetAttributes(attribute.String("run_id", item.Data.Identifier.RunID.String()))
		span.SetAttributes(attribute.String("item_id", item.ID))
		span.SetAttributes(attribute.String("limiting_constraint", reason))
		if item.Data.JobID != nil {
			span.SetAttributes(attribute.String("job_id", *item.Data.JobID))
		}

		err := p.setEarliestPeekTime(traceCtx, item, span)
		setEarliestPeekTimeSpanAttributes(span, item)
		span.End()
		if err != nil {
			return err
		}

		processed++
	}

	if processed > 0 {
		p.recordEarliestPeekTimeCounter(ctx, processed, queueItemEarliestPeekTimeStatusStampedBulk, map[string]any{
			"limiting_constraint": reason,
		})
	}

	return nil
}

func (p *ProcessorIterator) recordEarliestPeekTimeCutoff(ctx context.Context, start, limit int) {
	cutoffStart := start + limit
	if limit < 0 || cutoffStart >= len(p.Items) {
		return
	}

	cutoff := int64(len(p.Items) - cutoffStart)

	p.recordEarliestPeekTimeCounter(ctx, cutoff, queueItemEarliestPeekTimeStatusStampSkipped, nil)
}

func (p *ProcessorIterator) earliestPeekTimeRemainingReason(err error) (string, bool) {
	switch {
	case errors.Is(err, ErrAccountConcurrencyLimit):
		return "account_concurrency_limit", true
	case errors.Is(err, ErrPartitionConcurrencyLimit):
		return "partition_concurrency_limit", true
	default:
		return "", false
	}
}

func setEarliestPeekTimeSpanAttributes(span oteltrace.Span, item *QueueItem) {
	if item.EarliestPeekTime == 0 {
		return
	}

	span.SetAttributes(attribute.Int64("earliest_peek_time_ms", item.EarliestPeekTime))

	expectedRunTimeMS := item.WallTimeMS
	if expectedRunTimeMS == 0 {
		expectedRunTimeMS = item.AtMS
	}
	if expectedRunTimeMS == 0 {
		return
	}

	discoveryLatency := time.UnixMilli(item.EarliestPeekTime).Sub(time.UnixMilli(expectedRunTimeMS))
	span.SetAttributes(attribute.Int64("expected_run_time_ms", expectedRunTimeMS))
	span.SetAttributes(attribute.Int64("job_discovery_latency_ms", discoveryLatency.Milliseconds()))
}

func (p *ProcessorIterator) Process(ctx context.Context, item *QueueItem) error {
	config := p.Queue.Options().ItemEarliestPeekTimeConfig(ctx, p.Queue.Shard().Name(), *item)
	return p.process(ctx, item, config.Enabled)
}

func (p *ProcessorIterator) process(ctx context.Context, item *QueueItem, shouldSetEarliestPeekTime bool) error {
	l := logger.StdlibLogger(ctx).With("partition", p.Partition, "item", item)

	partitionIdentifier := p.Partition.Identifier()
	ctx, span := p.Queue.Options().ConditionalTracer.NewSpan(ctx, "queue.Process", p.Partition.AccountID, partitionIdentifier.EnvID, partitionIdentifier.FunctionID)
	defer span.End()
	span.SetAttributes(attribute.String("partition_id", p.Partition.ID))
	span.SetAttributes(attribute.String("item_kind", item.Data.Kind))
	span.SetAttributes(attribute.String("run_id", item.Data.Identifier.RunID.String()))
	span.SetAttributes(attribute.String("item_id", item.ID))
	if item.Data.JobID != nil {
		span.SetAttributes(attribute.String("job_id", *item.Data.JobID))
	}

	// Copy queue timestamps into the inner item for easier access during processing.
	// We convert these to time.Time here so that we don't have to convert them multiple times during processing.
	item.Data.At = time.UnixMilli(item.AtMS)
	item.Data.EnqueuedAt = time.UnixMilli(item.EnqueuedAt)

	// Check the sojourn delay for this item in the queue. Tracking system
	// latency vs sojourn latency from concurrency is important.
	if shouldSetEarliestPeekTime {
		// We record the first time an item is observed by this iterator before
		// checking local worker capacity or the Constraint API. This must happen
		// before constraints because constrained items may never reach Lease, and
		// worker capacity should not prevent us from stamping items as the iterator
		// reaches them. The Redis side key is set with NX, so the first observed
		// peek wins and later attempts only read that original timestamp back into
		// the item.
		if err := p.setEarliestPeekTime(ctx, item, span); err != nil {
			return err
		}
		p.recordEarliestPeekTimeCounter(ctx, 1, queueItemEarliestPeekTimeStatusStampedIndividual, nil)
	} else {
		// Firstly, we check:  does the job store the first peek time?  If so, the
		// delta between now and that time is the sojourn latency.  If not, this is either
		// one of two cases:
		//   - This is a new job in the queue, and we're peeking it for the first time.
		//     Sojourn latency is 0.  Easy.
		//   - We've peeked the queue since adding the job.  At this point, the only
		//     conclusion is that the job wasn't peeked because of concurrency/capacity
		//     issues, so the delta between now - job added is sojourn latency.
		//
		// NOTE: You might see that we use tracking semaphores and the worker itself has
		// a maximum capacity.  We must ALWAYS peek the available capacity in our worker
		// via the above Peek() call so that worker capacity doesn't prevent us from accessing
		// all jobs in a peek.  This would break sojourn latency:  it only works if we know
		// we're quitting early because of concurrency issues in a user's function, NOT because
		// of capacity issues in our system.
		//
		// Anyway, here we set the first peek item to the item's start time if there was a
		// peek since the job was added.
		if p.Partition.Last > 0 && p.Partition.Last > item.AtMS {
			// Fudge the earliest peek time because we know this wasn't peeked and so
			// the peek time wasn't set;  but, as we were still processing jobs after
			// the job was added this item was concurrency-limited.
			item.EarliestPeekTime = item.AtMS
		}
	}
	setEarliestPeekTimeSpanAttributes(span, item)

	if item.IsLeased(p.Queue.Clock().Now()) {
		span.SetAttributes(attribute.String("skip_reason", "already_leased"))
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "lease_contention", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "lease"},
		})
		return nil
	}

	// Check if there's capacity from our local workers atomically prior to leasing our items.
	if !p.Queue.Semaphore().TryAcquire(1) {
		span.SetAttributes(attribute.String("skip_reason", "no_queue_worker_capacity"))
		metrics.IncrQueuePartitionProcessNoCapacityCounter(ctx, metrics.CounterOpt{PkgName: pkgName, Tags: map[string]any{"queue_shard": p.Queue.Shard().Name()}})
		// Break the entire loop to prevent out of order work.
		return ErrProcessNoCapacity
	}

	metrics.WorkerQueueCapacityCounter(ctx, 1, metrics.CounterOpt{PkgName: pkgName, Tags: map[string]any{"queue_shard": p.Queue.Shard().Name()}})

	// Release semaphore capacity, will be called when this function
	// exits unless explicitly committed (see below).
	//
	// release() can be called early to make worker capacity available again
	release := sync.OnceFunc(func() {
		p.Queue.Semaphore().Release(1)
		metrics.WorkerQueueCapacityCounter(ctx, -1, metrics.CounterOpt{PkgName: pkgName, Tags: map[string]any{"queue_shard": p.Queue.Shard().Name()}})
	})

	// Default to resetting the semaphore if we don't explicitly keep it
	// This should prevent forgetting the .Release() case
	commitSemaphoreAcquire := false
	defer func() {
		if commitSemaphoreAcquire {
			return
		}

		release()
	}()

	//
	// Before we can do any work on the queue item, we need to check if all the constraints have capacity.
	// This was previously done in Lease and has since been moved to the Constraint API.
	//
	// The Constraint API employs in-memory caching for a subset of constraints, ensuring low-latency
	// responses on hit constraints and avoiding overloading the API.
	//

	backlog := ItemBacklog(ctx, *item)
	partition := ItemShadowPartition(ctx, *item)
	constraints := p.Queue.Options().PartitionConstraintConfigGetter(ctx, partition.Identifier())

	// The following lease options simply specify some objects that are required during lease but were already generated
	leaseOptions := []LeaseOptionFn{
		LeaseBacklog(backlog),
		LeaseShadowPartition(partition),
		LeaseConstraints(constraints),
	}

	// Acquire capacity lease, in case the Constraint API is enabled and the current queue item should use capacity leases.
	// We only ignore capacity leases for system queues and items missing account ID / env ID / function ID combinations.
	// When the Constraint API is enabled, it will handle concurrency and throttle checks on the queue item.
	// This is for an individual lease. If a constraint is at capacity, no leases will be returned and we will handle the missing capacity accordingly.
	constraintRes, err := p.Queue.ItemLeaseConstraintCheck(
		ctx,
		&partition,
		&backlog,
		constraints,
		item,
		p.Queue.Clock().Now(),
	)
	if err != nil {
		span.RecordError(err)
		l.ReportError(err, "could not check constraints to lease item")
		// Stop iterator but don't quit the queue
		return ErrProcessStopIterator
	}

	// If we're limited by constraints, release semaphore early since we won't be leasing or processing
	if constraintRes.LimitingConstraint != enums.QueueConstraintNotLimited {
		release()

		span.SetAttributes(attribute.String("limiting_constraint", constraintRes.LimitingConstraint.String()))
	}

	var leaseID *ulid.ULID
	switch constraintRes.LimitingConstraint {
	// If no constraints were hit (or we didn't invoke the Constraint API)
	case enums.QueueConstraintNotLimited:

		// Attempt to lease this item before passing this to a worker.  We have to do this
		// synchronously as we need to lease prior to requeueing the partition pointer. If
		// we don't do this here, the workers may not lease the items before calling Peek
		// to re-enqeueu the pointer, which then increases contention - as we requeue a
		// pointer too early.
		//
		// This is safe:  only one process runs scan(), and we guard the total number of
		// available workers with the above semaphore.
		leaseID, err = Duration(ctx, p.Queue.Shard().Name(), "lease", p.Queue.Clock().Now(), func(ctx context.Context) (*ulid.ULID, error) {
			return p.Queue.Shard().Lease(
				ctx,
				*item,
				QueueLeaseDuration,
				p.StaticTime,
				leaseOptions...,
			)
		})
		// NOTE: If this loop ends in an error, we must _always_ release an item from the
		// semaphore to free capacity.  This will happen automatically when the worker
		// finishes processing a queue item on success.
		if err != nil {
			// Continue on and handle the error below.
			release()
		}
	// Simulate errors returned by Lease
	case enums.QueueConstraintThrottle:
		err = ErrQueueItemThrottled
	case enums.QueueConstraintAccountConcurrency:
		err = NewKeyError(ErrAccountConcurrencyLimit, partition.AccountID.String())
	case enums.QueueConstraintFunctionConcurrency:
		err = NewKeyError(ErrPartitionConcurrencyLimit, partition.FunctionID.String())
	case enums.QueueConstraintCustomConcurrencyKey1:
		err = NewKeyError(ErrConcurrencyLimitCustomKey, backlog.CustomConcurrencyKeyID(1))
	case enums.QueueConstraintCustomConcurrencyKey2:
		err = NewKeyError(ErrConcurrencyLimitCustomKey, backlog.CustomConcurrencyKeyID(2))
	case enums.QueueConstraintSemaphore:
		err = ErrSemaphoreLimit
	default:
		l.ReportError(errors.New("unhandled queue constraint type"), fmt.Sprintf("constraint type: %s", constraintRes.LimitingConstraint))
		// Limited but the constraint is unknown?
	}

	// We may return a keyError, which masks the actual error underneath.  If so,
	// grab the cause.
	cause := err
	var key KeyError
	if errors.As(err, &key) {
		cause = key.cause
	}

	l = l.With(
		"cause", cause,
		"item_id", item.ID,
		"account_id", item.Data.Identifier.AccountID.String(),
		"env_id", item.WorkspaceID.String(),
		"app_id", item.Data.Identifier.AppID.String(),
		"fn_id", item.FunctionID.String(),
		"queue_shard", p.Queue.Shard().Name(),
	)

	// used for error reporting
	errTags := map[string]string{}
	if cause != nil {
		errTags["cause"] = cause.Error()
	}
	if leaseID != nil {
		errTags["lease"] = leaseID.String()
	}

	switch cause {
	case ErrQueueItemThrottled:
		p.IsCustomKeyLimitOnly.Store(false)
		p.IsSemaphoreLimitOnly.Store(false)

		p.CtrRateLimit.Add(1)
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "throttled", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})

		if p.Queue.Options().ItemEnableKeyQueues(ctx, *item) {
			err := p.Queue.Shard().Requeue(ctx, *item, time.UnixMilli(item.AtMS))
			if err != nil && !errors.Is(err, ErrQueueItemNotFound) {
				l.ReportError(err, "could not requeue item to backlog after hitting throttle limit",
					logger.WithErrorReportTags(errTags),
				)
				return fmt.Errorf("could not requeue to backlog: %w", err)
			}

			metrics.IncrRequeueExistingToBacklogCounter(ctx, metrics.CounterOpt{
				PkgName: pkgName,
				Tags: map[string]any{
					"queue_shard": p.Queue.Shard().Name(),
					// "partition_id": item.FunctionID.String(),
					"status": "throttled",
				},
			})
		}

		return nil
	case ErrPartitionConcurrencyLimit, ErrAccountConcurrencyLimit, ErrSystemConcurrencyLimit:
		p.IsCustomKeyLimitOnly.Store(false)
		p.IsSemaphoreLimitOnly.Store(false)

		p.CtrConcurrency.Add(1)
		// Since the queue is at capacity on a fn or account level, no
		// more jobs in this loop should be worked on - so break.
		//
		// Even if we have capacity for the next job in the loop we do NOT
		// want to claim the job, as this breaks ordering guarantees.  The
		// only safe thing to do when we hit a function or account level
		// concurrency key.
		var status string
		switch cause {
		case ErrSystemConcurrencyLimit:
			status = "system_concurrency_limit"
		case ErrPartitionConcurrencyLimit:
			status = "partition_concurrency_limit"
			if p.Partition.FunctionID != nil {
				p.Queue.Options().lifecycles.OnFnConcurrencyLimitReached(context.WithoutCancel(ctx), *p.Partition.FunctionID)
			}
		case ErrAccountConcurrencyLimit:
			status = "account_concurrency_limit"
			// For backwards compatibility, we report on the function level as well
			if p.Partition.FunctionID != nil {
				p.Queue.Options().lifecycles.OnFnConcurrencyLimitReached(context.WithoutCancel(ctx), *p.Partition.FunctionID)
			}

			p.Queue.Options().lifecycles.OnAccountConcurrencyLimitReached(
				context.WithoutCancel(ctx),
				p.Partition.AccountID,
				p.Partition.EnvID,
			)
		}

		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": status, "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})

		if p.Queue.Options().ItemEnableKeyQueues(ctx, *item) {
			err := p.Queue.Shard().Requeue(ctx, *item, time.UnixMilli(item.AtMS))
			if err != nil && !errors.Is(err, ErrQueueItemNotFound) {
				l.ReportError(err, "could not requeue item to backlog after hitting concurrency limit",
					logger.WithErrorReportTags(errTags),
				)
				return fmt.Errorf("could not requeue to backlog: %w", err)
			}

			metrics.IncrRequeueExistingToBacklogCounter(ctx, metrics.CounterOpt{
				PkgName: pkgName,
				Tags: map[string]any{
					"queue_shard": p.Queue.Shard().Name(),
					// "partition_id": item.FunctionID.String(),
					"status": status,
				},
			})
		}

		return fmt.Errorf("concurrency hit: %w: %w", ErrProcessStopIterator, cause)
	case ErrConcurrencyLimitCustomKey:
		p.IsSemaphoreLimitOnly.Store(false)
		p.CtrConcurrency.Add(1)

		// For backwards compatibility, we report on the function level as well
		if p.Partition.FunctionID != nil {
			p.Queue.Options().lifecycles.OnFnConcurrencyLimitReached(context.WithoutCancel(ctx), *p.Partition.FunctionID)
		}

		// TODO: Report on key that was hit (this must have been empty previously)
		// p.queue.lifecycles.OnCustomKeyConcurrencyLimitReached(context.WithoutCancel(ctx), p.partition.EvaluatedConcurrencyKey)

		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "custom_key_concurrency_limit", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})

		if p.Queue.Options().ItemEnableKeyQueues(ctx, *item) {
			err := p.Queue.Shard().Requeue(ctx, *item, time.UnixMilli(item.AtMS))
			if err != nil && !errors.Is(err, ErrQueueItemNotFound) {
				l.ReportError(err, "could not requeue item to backlog after hitting custom concurrency limit",
					logger.WithErrorReportTags(errTags),
				)
				return fmt.Errorf("could not requeue to backlog: %w", err)
			}

			metrics.IncrRequeueExistingToBacklogCounter(ctx, metrics.CounterOpt{
				PkgName: pkgName,
				Tags: map[string]any{
					"queue_shard": p.Queue.Shard().Name(),
					// "partition_id": item.FunctionID.String(),
					"status": "custom_key_concurrency_limit",
				},
			})
		}
		return nil
	case ErrSemaphoreLimit:
		// Semaphore capacity exhausted for this specific item (e.g., start job with fn concurrency).
		// Skip this item and continue scanning — other items without semaphores (step 2, etc.)
		// can still be processed.
		p.CtrConcurrency.Add(1)
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "semaphore_limit", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})
		return nil
	case ErrQueueItemNotFound:
		// This is an okay error.  Move to the next job item.
		p.CtrSuccess.Add(1) // count as a success for stats purposes.
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "success", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})
		return nil
	case ErrQueueItemAlreadyLeased:
		// This is an okay error.  Move to the next job item.
		p.CtrSuccess.Add(1) // count as a success for stats purposes.
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "success", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})
		return nil
	}

	// Handle other errors.
	if err != nil || leaseID == nil {
		span.RecordError(err)
		p.Err = fmt.Errorf("error leasing in process: %w", err)
		metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
			PkgName: pkgName,
			Tags:    map[string]any{"status": "error", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
		})
		return p.Err
	}

	// Assign the lease ID and pass this to be handled by the available worker.
	// There should always be capacity on this queue as we track capacity via
	// a semaphore. GenerationID was loaded from the queue hash on Peek and is
	// preserved across Lease (the Lua script does not touch it).
	item.LeaseID = leaseID

	// increase success counter.
	p.CtrSuccess.Add(1)
	metrics.IncrQueueItemProcessedCounter(ctx, metrics.CounterOpt{
		PkgName: pkgName,
		Tags:    map[string]any{"status": "success", "queue_shard": p.Queue.Shard().Name(), "constraint_source": "constraintapi"},
	})
	p.Queue.Workers() <- ProcessItem{
		P:    *p.Partition,
		I:    *item,
		PCtr: p.PartitionContinueCtr,

		CapacityLease:       constraintRes.CapacityLease,
		ConditionalTraceCtx: context.WithoutCancel(ctx),
	}
	commitSemaphoreAcquire = true

	return nil
}

func (p *ProcessorIterator) IsRequeuable() bool {
	// if we have concurrency OR we hit rate limiting/throttling.
	ctrConcurrency := p.CtrConcurrency.Load()
	ctrRateLimit := p.CtrRateLimit.Load()
	ctrSuccess := p.CtrSuccess.Load()
	return ctrConcurrency > 0 || (ctrRateLimit > 0 && ctrConcurrency == 0 && ctrSuccess == 0)
}
