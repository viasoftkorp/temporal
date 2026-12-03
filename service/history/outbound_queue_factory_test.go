package history

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/circuitbreaker"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/telemetry"
	"go.temporal.io/server/service/history/circuitbreakerpool"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/queues"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"go.temporal.io/server/service/history/replication/eventhandler"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

func TestOutboundQueueFactory_ChasmTaskGroupWiring(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	chasmRegistry := chasm.NewRegistry(log.NewTestLogger())
	lib := chasm.NewMockLibrary(ctrl)
	lib.EXPECT().Name().Return("TestLib").AnyTimes()
	lib.EXPECT().Components().Return(nil)
	lib.EXPECT().NexusServices().Return(nil)
	lib.EXPECT().NexusServiceProcessors().Return(nil)
	type testTaskType struct{}
	lib.EXPECT().Tasks().Return([]*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask(
			"MyTask",
			chasm.NewMockSideEffectTaskHandler[*chasm.MockComponent, testTaskType](ctrl),
			chasm.WithTaskGroup("my-task-group"),
		),
	})
	require.NoError(t, chasmRegistry.Register(lib))

	config := tests.NewDynamicConfig()
	mockShard := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{
		ShardId: 1,
		RangeId: 1,
		Owner:   "test-owner",
	}, config)
	mockShard.SetChasmRegistry(chasmRegistry)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()

	taskTypeID := chasm.GenerateTypeID("TestLib.MyTask")
	chasmTask := &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(tests.NamespaceID.String(), "wf-id", "run-id"),
		Category:    tasks.CategoryOutbound,
		Destination: "test-destination",
		TaskID:      1,
		Info:        &persistencespb.ChasmTaskInfo{TypeId: taskTypeID},
	}
	require.Empty(t, chasmTask.OutboundTaskGroup(), "task group should not be set before loading through queue")

	mockShard.Resource.ExecutionMgr.EXPECT().GetHistoryTasks(gomock.Any(), gomock.Any()).Return(
		&persistence.GetHistoryTasksResponse{
			Tasks: []tasks.Task{chasmTask},
		}, nil,
	).AnyTimes()

	nsRegistry := namespace.NewMockRegistry(ctrl)
	nsRegistry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("test-ns"), nil).AnyTimes()
	nsRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	rateLimiter, err := queues.NewPrioritySchedulerRateLimiter(
		func(string) float64 { return 100 },
		func() float64 { return 100 },
		func(string) float64 { return 100 },
		func() float64 { return 100 },
	)
	require.NoError(t, err)

	cbPool := &circuitbreakerpool.OutboundQueueCircuitBreakerPool{
		CircuitBreakerPool: circuitbreakerpool.NewCircuitBreakerPool(
			func(tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
				cb := circuitbreaker.NewTwoStepCircuitBreakerWithDynamicSettings(circuitbreaker.Settings{Name: "test"})
				cb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
				return cb
			},
		),
	}

	taskCh := make(chan tasks.Task, 1)
	factory := NewOutboundQueueFactory(outboundQueueFactoryParams{
		QueueFactoryBaseParams: QueueFactoryBaseParams{
			NamespaceRegistry:    nsRegistry,
			ClusterMetadata:      mockShard.Resource.ClusterMetadata,
			WorkflowCache:        cache.NewMockCache(ctrl),
			Config:               configs.NewConfig(dynamicconfig.NewNoopCollection(), 1),
			TimeSource:           clock.NewRealTimeSource(),
			MetricsHandler:       metrics.NoopMetricsHandler,
			TracerProvider:       telemetry.NoopTracerProvider,
			Logger:               log.NewTestLogger(),
			SchedulerRateLimiter: rateLimiter,
			DLQWriter:            nil,
			ExecutorWrapper:      &captureExecutorWrapper{taskCh: taskCh},
			Serializer:           serialization.NewSerializer(),
			RemoteHistoryFetcher: eventhandler.NewMockHistoryPaginatedFetcher(ctrl),
			ChasmEngine:          chasm.NewMockEngine(ctrl),
			ChasmRegistry:        chasmRegistry,
		},
		ClientBean:         client.NewMockBean(ctrl),
		CircuitBreakerPool: cbPool,
		MatchingClient:     nil,
	})

	queue := factory.CreateQueue(mockShard)
	require.NotNil(t, queue)

	factory.Start()
	defer factory.Stop()

	queue.Start()
	defer queue.Stop()

	queue.NotifyNewTasks([]tasks.Task{chasmTask})

	select {
	case executedTask := <-taskCh:
		ct, ok := executedTask.(*tasks.ChasmTask)
		require.True(t, ok, "expected ChasmTask, got %T", executedTask)
		require.Equal(t, "my-task-group", ct.OutboundTaskGroup())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for task to reach executor")
	}
}

// captureExecutorWrapper intercepts tasks at the executor level.
type captureExecutorWrapper struct {
	taskCh chan<- tasks.Task
}

func (w *captureExecutorWrapper) Wrap(delegate queues.Executor) queues.Executor {
	return &captureExecutor{taskCh: w.taskCh}
}

// captureExecutor captures the first task it sees and sends it to the channel.
type captureExecutor struct {
	taskCh chan<- tasks.Task
}

func (e *captureExecutor) Execute(_ context.Context, executable queues.Executable) queues.ExecuteResponse {
	select {
	case e.taskCh <- executable.GetTask():
	default:
	}
	return queues.ExecuteResponse{}
}

func TestNexusOperationDestinationThrottled(t *testing.T) {
	t.Parallel()
	settings := dynamicconfig.DefaultTaskThrottleControllerSettings
	settings.Enabled = true
	state := queues.NewThrottleState(func() dynamicconfig.TaskThrottleControllerSettings { return settings }, clock.NewEventTimeSource(), metrics.NoopMetricsHandler)
	allowed, _ := state.Admit(queues.ThrottleKey{
		Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_CALLER_RPS_LIMIT, NamespaceName: "caller", Destination: "endpoint",
	})
	require.True(t, allowed)
	isThrottled := NexusOperationDestinationThrottledProvider(state)
	require.True(t, isThrottled("caller", "endpoint"))
	require.False(t, isThrottled("other caller", "endpoint"))
	require.False(t, isThrottled("caller", "other endpoint"))
}

// outboundBreakerReproEnv opts in to the tests that reproduce how tasks blocked by an open circuit
// breaker affect the outbound queue. They take several seconds each, so they're skipped by default.
// The benchmarks below measure the same scenarios, at a larger scale.
const outboundBreakerReproEnv = "OUTBOUND_BREAKER_REPRO"

func requireOutboundBreakerRepro(t *testing.T) {
	t.Helper()
	if os.Getenv(outboundBreakerReproEnv) != "1" {
		t.Skipf("set %s=1 to run", outboundBreakerReproEnv)
	}
}

// TestOutboundQueue_BreakerBlockedTasksDelayHealthyDestination runs the real outbound queue wiring
// (reader, host scheduler, rescheduler, circuit breaker) over tasks for a destination whose circuit
// breaker trips and tasks for a healthy destination, and checks how long the healthy ones take.
//
// The healthy tasks overflow their group's concurrency and buffer limits, so some of them go
// through the rescheduler. Breaker-blocked tasks keep going there too, and keep their own group
// full while they're rejected. The rescheduler has one queue per (namespace, priority), and it stops
// draining a queue when the scheduler refuses the task at its head. So a blocked task at the head
// holds back healthy tasks behind it in the same namespace, but not in other namespaces.
func TestOutboundQueue_BreakerBlockedTasksDelayHealthyDestination(t *testing.T) {
	requireOutboundBreakerRepro(t)
	const (
		numHealthy = 300
		numBlocked = 300
		// Without blocked tasks, the healthy tasks complete in about 2s.
		maxHealthyElapsed = 5 * time.Second
	)
	nsA := namespace.ID("ns-a-id")
	nsB := namespace.ID("ns-b-id")

	for _, tc := range []struct {
		name      string
		healthyNS namespace.ID
		blocked   int
	}{
		{name: "NoBlockedTasks", healthyNS: nsA, blocked: 0},
		{name: "BlockedTasksInSameNamespace", healthyNS: nsA, blocked: numBlocked},
		{name: "BlockedTasksInOtherNamespace", healthyNS: nsB, blocked: numBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := runOutboundQueue(t, outboundRunOptions{
				taskList:   newOutboundTestTasks(nsA, tc.blocked, tc.healthyNS, numHealthy, 1),
				numHealthy: numHealthy,
			})
			t.Logf("%d healthy tasks completed in %v; circuit breaker rejected %d attempts",
				numHealthy, result.healthyElapsed, result.rejections)
			require.LessOrEqual(t, result.healthyElapsed, maxHealthyElapsed, "healthy tasks were delayed")
		})
	}
}

// BenchmarkOutboundQueue_BlockedDestination measures how the outbound queue serves healthy
// destinations while another destination's circuit breaker is open and has tasks waiting.
//
// Each iteration loads a backlog of tasks into a fresh outbound queue for one shard: the blocked
// tasks first, then benchmarkHealthyTasks tasks spread evenly over benchmarkHealthyDestinations
// destinations that complete after 5ms. Each healthy destination gets more tasks than its group's
// concurrency + buffer (100 + 100 by default), so bursts overflow into the rescheduler, as in
// production. All other settings are defaults, except that the breaker stays open for the run.
//
// Run it with -benchtime=1x: each iteration is a full run, and takes seconds. Reported metrics:
//   - healthy-tasks/s: healthy tasks completed per second, from load until the last one completed.
//   - p50-ms, p99-ms: per-task latency, from load to completion, of the healthy tasks.
//   - rejections/s: attempts the open breaker rejected per second, over the same window.
//   - alloc-MB: bytes allocated by the process during that window.
//   - parked-heap-MB: live heap growth over the run, measured after the healthy tasks are done, while
//     blocked tasks are still waiting in memory. Includes the queue, its tasks, and the test fakes.
func BenchmarkOutboundQueue_BlockedDestination(b *testing.B) {
	const (
		benchmarkHealthyTasks        = 2000
		benchmarkHealthyDestinations = 4
	)
	for _, numBlocked := range []int{0, 300, 1000, 3000} {
		for _, sameNamespace := range []bool{true, false} {
			if numBlocked == 0 && !sameNamespace {
				continue
			}
			nsName := "same-ns"
			healthyNS := namespace.ID("ns-a-id")
			if !sameNamespace {
				nsName = "other-ns"
				healthyNS = "ns-b-id"
			}
			b.Run(fmt.Sprintf("blocked=%d/%s", numBlocked, nsName), func(b *testing.B) {
				var healthyTasksPerSec, p50, p99, rejectionsPerSec, allocMB, parkedHeapMB float64
				for b.Loop() {
					result := runOutboundQueue(b, outboundRunOptions{
						taskList: newOutboundTestTasks(
							"ns-a-id", numBlocked, healthyNS, benchmarkHealthyTasks, benchmarkHealthyDestinations,
						),
						numHealthy:  benchmarkHealthyTasks,
						logger:      log.NewNoopLogger(),
						measureHeap: true,
					})
					seconds := result.healthyElapsed.Seconds()
					healthyTasksPerSec += float64(benchmarkHealthyTasks) / seconds
					p50 += float64(result.latencyPercentile(0.50).Milliseconds())
					p99 += float64(result.latencyPercentile(0.99).Milliseconds())
					rejectionsPerSec += float64(result.rejections) / seconds
					allocMB += float64(result.allocBytes) / (1 << 20)
					parkedHeapMB += float64(result.parkedHeapBytes) / (1 << 20)
				}
				n := float64(b.N)
				b.ReportMetric(healthyTasksPerSec/n, "healthy-tasks/s")
				b.ReportMetric(p50/n, "p50-ms")
				b.ReportMetric(p99/n, "p99-ms")
				b.ReportMetric(rejectionsPerSec/n, "rejections/s")
				b.ReportMetric(allocMB/n, "alloc-MB")
				b.ReportMetric(parkedHeapMB/n, "parked-heap-MB")
			})
		}
	}
}

// BenchmarkOutboundQueue_BlockedDestinationSteadyState measures the ongoing cost of tasks waiting on
// an open circuit breaker: each iteration loads numBlocked tasks for a destination whose breaker opens
// and stays open, runs the queue for 30s, and measures the last 20s, after the queue has settled.
//
// Run it with -benchtime=1x. Reported metrics, over the measured window:
//   - rejections/s: attempts the open breaker rejected per second.
//   - cpu-ms/s: process CPU time (user + system) per second of wall time.
//   - alloc-MB/s: bytes allocated per second.
func BenchmarkOutboundQueue_BlockedDestinationSteadyState(b *testing.B) {
	for _, numBlocked := range []int{300, 1000, 3000} {
		b.Run(fmt.Sprintf("blocked=%d", numBlocked), func(b *testing.B) {
			var rejectionsPerSec, cpuMsPerSec, allocMBPerSec float64
			for b.Loop() {
				result := runOutboundQueue(b, outboundRunOptions{
					taskList:    newOutboundTestTasks("ns-a-id", numBlocked, "", 0, 0),
					logger:      log.NewNoopLogger(),
					minDuration: 30 * time.Second,
					windowStart: 10 * time.Second,
				})
				seconds := result.window.elapsed.Seconds()
				rejectionsPerSec += float64(result.window.rejections) / seconds
				cpuMsPerSec += float64(result.window.cpu.Milliseconds()) / seconds
				allocMBPerSec += float64(result.window.allocBytes) / (1 << 20) / seconds
			}
			n := float64(b.N)
			b.ReportMetric(rejectionsPerSec/n, "rejections/s")
			b.ReportMetric(cpuMsPerSec/n, "cpu-ms/s")
			b.ReportMetric(allocMBPerSec/n, "alloc-MB/s")
		})
	}
}

// newOutboundTestTasks returns numBlocked tasks for "dead-destination" in blockedNS, followed by
// numHealthy tasks in healthyNS spread round-robin over healthyDestinations destinations named
// "healthy-destination-<i>" (or a single "healthy-destination" when healthyDestinations is 1).
func newOutboundTestTasks(
	blockedNS namespace.ID,
	numBlocked int,
	healthyNS namespace.ID,
	numHealthy int,
	healthyDestinations int,
) []tasks.Task {
	taskList := make([]tasks.Task, 0, numBlocked+numHealthy)
	nextID := int64(1)
	// Blocked tasks first, so they're loaded first and stay ahead of the healthy ones.
	for range numBlocked {
		taskList = append(taskList, newOutboundTestTask(blockedNS, "dead-destination", nextID))
		nextID++
	}
	for i := range numHealthy {
		destination := "healthy-destination"
		if healthyDestinations > 1 {
			destination = fmt.Sprintf("healthy-destination-%d", i%healthyDestinations)
		}
		taskList = append(taskList, newOutboundTestTask(healthyNS, destination, nextID))
		nextID++
	}
	return taskList
}

func newOutboundTestTask(nsID namespace.ID, destination string, taskID int64) *tasks.ChasmTask {
	return &tasks.ChasmTask{
		WorkflowKey: definition.NewWorkflowKey(nsID.String(), "wf-id", "run-id"),
		Category:    tasks.CategoryOutbound,
		Destination: destination,
		TaskID:      taskID,
		Info:        &persistencespb.ChasmTaskInfo{TypeId: chasm.GenerateTypeID("TestLib.MyTask")},
	}
}

type outboundRunOptions struct {
	taskList []tasks.Task
	// numHealthy is how many tasks for destinations other than "dead-destination" to wait for.
	numHealthy int
	// minDuration keeps the queue running at least this long, even after the healthy tasks are done.
	minDuration time.Duration
	// logger for the queue. Defaults to a test logger.
	logger log.Logger
	// measureHeap enables outboundRunResult.parkedHeapBytes, at the cost of two forced GCs.
	measureHeap bool
	// windowStart, if set, enables outboundRunResult.window: measurements from windowStart after
	// loading the tasks until minDuration.
	windowStart time.Duration
}

// outboundRunWindow holds measurements over a window of an outbound queue run.
type outboundRunWindow struct {
	elapsed    time.Duration
	rejections int64
	cpu        time.Duration
	allocBytes uint64
}

type outboundRunResult struct {
	// healthyElapsed is the time from loading the tasks until the last healthy task completed.
	healthyElapsed time.Duration
	// healthyLatencies are the times from loading the tasks until each healthy task completed, sorted.
	healthyLatencies []time.Duration
	// rejections is how many task attempts circuit breakers rejected over the whole run.
	rejections int64
	// allocBytes is how many bytes the process allocated until the last healthy task completed.
	allocBytes uint64
	// parkedHeapBytes is the live heap growth from before the queue started until after the healthy
	// tasks completed, when only blocked tasks remain in memory. Set only with measureHeap.
	parkedHeapBytes int64
	// window is set only with windowStart.
	window outboundRunWindow
}

// processCPUTime returns the user + system CPU time the process has used.
func processCPUTime(tb testing.TB) time.Duration {
	var usage syscall.Rusage
	require.NoError(tb, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// outboundRunSnapshot captures the cumulative counters an outboundRunWindow is computed from.
type outboundRunSnapshot struct {
	at         time.Time
	rejections int64
	cpu        time.Duration
	allocBytes uint64
}

func takeOutboundRunSnapshot(tb testing.TB, rejections *atomic.Int64) outboundRunSnapshot {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return outboundRunSnapshot{
		at:         time.Now(),
		rejections: rejections.Load(),
		cpu:        processCPUTime(tb),
		allocBytes: m.TotalAlloc,
	}
}

func (r outboundRunResult) latencyPercentile(p float64) time.Duration {
	if len(r.healthyLatencies) == 0 {
		return 0
	}
	return r.healthyLatencies[min(len(r.healthyLatencies)-1, int(p*float64(len(r.healthyLatencies))))]
}

func liveHeapBytes() uint64 {
	runtime.GC() //nolint:revive // live heap is only measurable right after a collection
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// runOutboundQueue runs a real outbound queue over a fake task store, with an executor that fails
// every task for "dead-destination" with a DestinationDownError, so its circuit breaker opens and
// stays open, and completes every other task after 5ms. It runs until opts.numHealthy of those other
// tasks have completed, and for at least opts.minDuration.
func runOutboundQueue(tb testing.TB, opts outboundRunOptions) outboundRunResult {
	logger := opts.logger
	if logger == nil {
		logger = log.NewTestLogger()
	}
	ctrl := gomock.NewController(tb)

	chasmRegistry := chasm.NewRegistry(logger)
	lib := chasm.NewMockLibrary(ctrl)
	lib.EXPECT().Name().Return("TestLib").AnyTimes()
	lib.EXPECT().Components().Return(nil)
	lib.EXPECT().NexusServices().Return(nil)
	lib.EXPECT().NexusServiceProcessors().Return(nil)
	type testTaskType struct{}
	lib.EXPECT().Tasks().Return([]*chasm.RegistrableTask{
		chasm.NewRegistrableSideEffectTask(
			"MyTask",
			chasm.NewMockSideEffectTaskHandler[*chasm.MockComponent, testTaskType](ctrl),
			chasm.WithTaskGroup("test-task-group"),
		),
	})
	require.NoError(tb, chasmRegistry.Register(lib))

	dcClient := dynamicconfig.NewMemoryClient()
	dcClient.OverrideSetting(dynamicconfig.OutboundQueueCircuitBreakerSettings, map[string]any{"Timeout": "1h"})
	dcClient.OverrideSetting(dynamicconfig.OutboundProcessorUpdateAckInterval, time.Hour)
	config := configs.NewConfig(dynamicconfig.NewCollection(dcClient, logger), 1)

	mockShard := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{
		ShardId: 1,
		RangeId: 1,
		Owner:   "test-owner",
	}, tests.NewDynamicConfig())
	mockShard.SetChasmRegistry(chasmRegistry)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	mockShard.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	mockShard.Resource.NamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(tests.Namespace, nil).AnyTimes()
	mockShard.Resource.ExecutionMgr.EXPECT().GetHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *persistence.GetHistoryTasksRequest) (*persistence.GetHistoryTasksResponse, error) {
			return pageOutboundTestTasks(opts.taskList, req), nil
		},
	).AnyTimes()

	nsRegistry := namespace.NewMockRegistry(ctrl)
	nsRegistry.EXPECT().GetNamespaceName(gomock.Any()).DoAndReturn(
		func(id namespace.ID) (namespace.Name, error) { return namespace.Name("name-" + id.String()), nil },
	).AnyTimes()
	nsRegistry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()

	rateLimiter, err := queues.NewPrioritySchedulerRateLimiter(
		func(string) float64 { return 100 },
		func() float64 { return 100 },
		func(string) float64 { return 100 },
		func() float64 { return 100 },
	)
	require.NoError(tb, err)

	executor := &destinationExecutor{
		healthyLatency: 5 * time.Millisecond,
		healthyDone:    make(chan time.Time, opts.numHealthy),
	}
	realCBPool := circuitbreakerpool.OutboundQueueCircuitBreakerPoolProvider(nsRegistry, config, logger)
	var rejections atomic.Int64
	cbPool := &circuitbreakerpool.OutboundQueueCircuitBreakerPool{
		CircuitBreakerPool: circuitbreakerpool.NewCircuitBreakerPool(
			func(key tasks.TaskGroupNamespaceIDAndDestination) circuitbreaker.TwoStepCircuitBreaker {
				return &rejectionCountingBreaker{TwoStepCircuitBreaker: realCBPool.Get(key), rejections: &rejections}
			},
		),
	}
	factory := NewOutboundQueueFactory(outboundQueueFactoryParams{
		QueueFactoryBaseParams: QueueFactoryBaseParams{
			NamespaceRegistry:    nsRegistry,
			ClusterMetadata:      mockShard.Resource.ClusterMetadata,
			WorkflowCache:        cache.NewMockCache(ctrl),
			Config:               config,
			TimeSource:           clock.NewRealTimeSource(),
			MetricsHandler:       metrics.NoopMetricsHandler,
			TracerProvider:       telemetry.NoopTracerProvider,
			Logger:               logger,
			SchedulerRateLimiter: rateLimiter,
			ExecutorWrapper:      executor,
			Serializer:           serialization.NewSerializer(),
			RemoteHistoryFetcher: eventhandler.NewMockHistoryPaginatedFetcher(ctrl),
			ChasmEngine:          chasm.NewMockEngine(ctrl),
			ChasmRegistry:        chasmRegistry,
		},
		ClientBean:         client.NewMockBean(ctrl),
		CircuitBreakerPool: cbPool,
	})

	queue := factory.CreateQueue(mockShard)
	factory.Start()
	defer factory.Stop()

	var heapBefore uint64
	if opts.measureHeap {
		heapBefore = liveHeapBytes()
	}
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	start := time.Now()
	queue.Start()
	defer queue.Stop()
	queue.NotifyNewTasks(opts.taskList)

	var result outboundRunResult
	timeout := time.After(5 * time.Minute)
	for range opts.numHealthy {
		select {
		case done := <-executor.healthyDone:
			result.healthyLatencies = append(result.healthyLatencies, done.Sub(start))
		case <-timeout:
			require.FailNow(tb, "timed out waiting for healthy tasks", "%d of %d completed",
				len(result.healthyLatencies), opts.numHealthy)
		}
	}
	result.healthyElapsed = time.Since(start)
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	result.allocBytes = memAfter.TotalAlloc - memBefore.TotalAlloc
	slices.Sort(result.healthyLatencies)

	if opts.measureHeap {
		result.parkedHeapBytes = int64(liveHeapBytes()) - int64(heapBefore)
	}
	if opts.windowStart > 0 {
		<-time.After(opts.windowStart - time.Since(start))
		from := takeOutboundRunSnapshot(tb, &rejections)
		<-time.After(opts.minDuration - time.Since(start))
		to := takeOutboundRunSnapshot(tb, &rejections)
		result.window = outboundRunWindow{
			elapsed:    to.at.Sub(from.at),
			rejections: to.rejections - from.rejections,
			cpu:        to.cpu - from.cpu,
			allocBytes: to.allocBytes - from.allocBytes,
		}
	}
	<-time.After(opts.minDuration - time.Since(start))
	result.rejections = rejections.Load()
	return result
}

// rejectionCountingBreaker counts the attempts its circuit breaker rejects.
type rejectionCountingBreaker struct {
	circuitbreaker.TwoStepCircuitBreaker
	rejections *atomic.Int64
}

func (b *rejectionCountingBreaker) Allow() (func(bool), error) {
	done, err := b.TwoStepCircuitBreaker.Allow()
	if err != nil {
		b.rejections.Add(1)
	}
	return done, err
}

// pageOutboundTestTasks serves GetHistoryTasks from an in-memory, TaskID-ordered task list.
func pageOutboundTestTasks(taskList []tasks.Task, req *persistence.GetHistoryTasksRequest) *persistence.GetHistoryTasksResponse {
	start := 0
	if len(req.NextPageToken) > 0 {
		start = int(binary.BigEndian.Uint64(req.NextPageToken))
	}
	resp := &persistence.GetHistoryTasksResponse{}
	for i := start; i < len(taskList); i++ {
		key := taskList[i].GetKey()
		if key.CompareTo(req.InclusiveMinTaskKey) < 0 || key.CompareTo(req.ExclusiveMaxTaskKey) >= 0 {
			continue
		}
		if len(resp.Tasks) == req.BatchSize {
			resp.NextPageToken = binary.BigEndian.AppendUint64(nil, uint64(i))
			break
		}
		resp.Tasks = append(resp.Tasks, taskList[i])
	}
	return resp
}

// destinationExecutor fails every task for "dead-destination" with a DestinationDownError (so its
// circuit breaker trips), and completes tasks for any other destination after healthyLatency.
type destinationExecutor struct {
	healthyLatency time.Duration
	healthyDone    chan time.Time
}

func (e *destinationExecutor) Wrap(queues.Executor) queues.Executor { return e }

func (e *destinationExecutor) Execute(_ context.Context, executable queues.Executable) queues.ExecuteResponse {
	if executable.GetTask().(tasks.HasDestination).GetDestination() == "dead-destination" {
		return queues.ExecuteResponse{
			ExecutionErr:     queueserrors.NewDestinationDownError("dead", serviceerror.NewUnavailable("dead")),
			ExecutedAsActive: true,
		}
	}
	time.Sleep(e.healthyLatency) //nolint:forbidigo // simulates the destination's response latency, not a wait for a condition
	e.healthyDone <- time.Now()
	return queues.ExecuteResponse{ExecutedAsActive: true}
}
