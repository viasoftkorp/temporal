package queues

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
)

type (
	rescheudulerSuite struct {
		suite.Suite
		*require.Assertions

		controller    *gomock.Controller
		mockScheduler *MockScheduler

		timeSource *clock.EventTimeSource

		rescheduler *reschedulerImpl
	}
)

func TestReschdulerSuite(t *testing.T) {
	s := new(rescheudulerSuite)
	suite.Run(t, s)
}

func (s *rescheudulerSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockScheduler = NewMockScheduler(s.controller)
	s.mockScheduler.EXPECT().TaskChannelKeyFn().Return(
		func(_ Executable) TaskChannelKey { return TaskChannelKey{} },
	).AnyTimes()

	s.timeSource = clock.NewEventTimeSource()

	s.rescheduler = NewRescheduler(
		s.mockScheduler,
		s.timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)
}

func (s *rescheudulerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *rescheudulerSuite) TestStartStop() {
	timeSource := clock.NewRealTimeSource()
	rescheduler := NewRescheduler(
		s.mockScheduler,
		timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)

	rescheduler.Start()

	numTasks := 20
	taskCh := make(chan struct{}, numTasks)
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskCh <- struct{}{}
		return true
	}).Times(numTasks)

	for i := 0; i != numTasks; i++ {
		mockExecutable := NewMockExecutable(s.controller)
		mockExecutable.EXPECT().SetScheduledTime(gomock.Any()).Times(1)
		mockExecutable.EXPECT().State().Return(ctasks.TaskStatePending).Times(1)
		rescheduler.Add(
			mockExecutable,
			timeSource.Now().Add(time.Duration(rand.Int63n(300))*time.Millisecond),
			ThrottleKey{},
		)
	}

	for i := 0; i != numTasks; i++ {
		<-taskCh
	}
	rescheduler.Stop()

	s.Equal(0, rescheduler.Len())
}

func (s *rescheudulerSuite) TestDrain() {
	timeSource := clock.NewRealTimeSource()
	rescheduler := NewRescheduler(
		s.mockScheduler,
		timeSource,
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		nil,
	)

	rescheduler.Start()
	rescheduler.Stop()

	for i := 0; i != 10; i++ {
		rescheduler.Add(
			NewMockExecutable(s.controller),
			timeSource.Now().Add(time.Duration(rand.Int63n(300))*time.Second),
			ThrottleKey{},
		)
	}

	s.Equal(0, rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_NoRescheduleLimit() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	numExecutable := 10
	for i := 0; i != numExecutable/2; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).Times(1)
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).Times(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)

		s.rescheduler.Add(
			NewMockExecutable(s.controller),
			now.Add(rescheduleInterval+time.Duration(rand.Int63n(time.Minute.Nanoseconds()))),
			ThrottleKey{},
		)
	}
	s.Equal(numExecutable, s.rescheduler.Len())

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).Return(true).Times(numExecutable / 2)

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(numExecutable/2, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_TaskChanFull() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	numExecutable := 10
	for i := 0; i != numExecutable; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).MaxTimes(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)
	}
	s.Equal(numExecutable, s.rescheduler.Len())

	numSubmitted := 0
	numAllowed := numExecutable / 2
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		if numSubmitted < numAllowed {
			numSubmitted++
			return true
		}

		return false
	}).Times(numAllowed + 1)

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(numExecutable-numSubmitted, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestReschedule_TaskChanFull_GroupKeyFn() {
	for _, tc := range []struct {
		name            string
		opts            []ReschedulerOption
		expectSubmitted []string
		expectRemaining int
	}{
		{
			// Without a group key, both tasks share one line, and the refused task stops it.
			name:            "WithoutGroupKey",
			expectSubmitted: []string{"full-group"},
			expectRemaining: 2,
		},
		{
			// With a group key, the refused task only stops its own group's line.
			name: "WithGroupKey",
			opts: []ReschedulerOption{WithReschedulerGroupKeyFn(func(e Executable) any {
				return e.GetTask().GetWorkflowID()
			})},
			expectSubmitted: []string{"full-group", "open-group"},
			expectRemaining: 1,
		},
	} {
		s.Run(tc.name, func() {
			rescheduler := NewRescheduler(
				s.mockScheduler,
				s.timeSource,
				log.NewTestLogger(),
				metrics.NoopMetricsHandler,
				nil,
				tc.opts...,
			)
			now := time.Now()
			s.timeSource.Update(now)

			// Both tasks have the same TaskChannelKey. The one in the full group is due first.
			for i, group := range []string{"full-group", "open-group"} {
				mockTask := NewMockExecutable(s.controller)
				mockTask.EXPECT().GetTask().Return(&tasks.ChasmTask{
					WorkflowKey: definition.NewWorkflowKey("namespace-id", group, "run-id"),
				}).AnyTimes()
				mockTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
				mockTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
				rescheduler.Add(mockTask, now.Add(time.Duration(i)*time.Second), ThrottleKey{})
			}

			var submitted []string
			s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
				group := e.GetTask().GetWorkflowID()
				submitted = append(submitted, group)
				return group != "full-group"
			}).Times(len(tc.expectSubmitted))

			s.timeSource.Update(now.Add(time.Minute))
			rescheduler.reschedule()
			s.ElementsMatch(tc.expectSubmitted, submitted)
			s.Equal(tc.expectRemaining, rescheduler.Len())
		})
	}
}

func (s *rescheudulerSuite) TestReschedule_DropCancelled() {
	now := time.Now()
	s.timeSource.Update(now)
	rescheduleInterval := time.Minute

	for i := 0; i != 10; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().State().Return(ctasks.TaskStateCancelled).Times(1)
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Duration(rand.Int63n(rescheduleInterval.Nanoseconds()))),
			ThrottleKey{},
		)
	}

	s.timeSource.Update(now.Add(rescheduleInterval))
	s.rescheduler.reschedule()
	s.Equal(0, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestForceReschedule_ImmediateTask() {
	now := time.Now()
	s.timeSource.Update(now)
	namespaceID := s.mockScheduler.TaskChannelKeyFn()(nil).NamespaceID

	s.rescheduler.Start()
	defer s.rescheduler.Stop()

	numTask := 10
	taskWG := &sync.WaitGroup{}
	taskWG.Add(numTask)
	for i := 0; i != numTask; i++ {
		mockTask := NewMockExecutable(s.controller)
		mockTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
		mockTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
		mockTask.EXPECT().GetKey().Return(tasks.NewImmediateKey(int64(i))).AnyTimes()
		s.rescheduler.Add(
			mockTask,
			now.Add(time.Minute+time.Duration(rand.Int63n(time.Minute.Nanoseconds()))),
			ThrottleKey{},
		)
	}

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskWG.Done()
		return true
	}).Times(numTask)

	s.rescheduler.Reschedule(namespaceID)
	taskWG.Wait()
	s.Equal(0, s.rescheduler.Len())
}

func (s *rescheudulerSuite) TestForceReschedule_ScheduledTask() {
	now := time.Now()
	s.timeSource.Update(now)
	namespaceID := s.mockScheduler.TaskChannelKeyFn()(nil).NamespaceID

	s.rescheduler.Start()
	defer s.rescheduler.Stop()

	taskWG := &sync.WaitGroup{}
	taskWG.Add(1)

	retryingTask := NewMockExecutable(s.controller)
	retryingTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
	retryingTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
	retryingTask.EXPECT().GetKey().Return(tasks.NewKey(now.Add(-time.Minute), int64(1))).AnyTimes()
	s.rescheduler.Add(
		retryingTask,
		now.Add(time.Minute),
		ThrottleKey{},
	)

	// schedule queue pre-fetches tasks
	futureTaskTimestamp := now.Add(time.Second)
	futureTask := NewMockExecutable(s.controller)
	futureTask.EXPECT().State().Return(ctasks.TaskStatePending).AnyTimes()
	futureTask.EXPECT().SetScheduledTime(gomock.Any()).AnyTimes()
	futureTask.EXPECT().GetKey().Return(tasks.NewKey(futureTaskTimestamp, int64(2))).AnyTimes()
	s.rescheduler.Add(
		futureTask,
		futureTaskTimestamp,
		ThrottleKey{},
	)

	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(_ Executable) bool {
		taskWG.Done()
		return true
	}).Times(1)

	s.rescheduler.Reschedule(namespaceID)
	taskWG.Wait()
	s.Equal(1, s.rescheduler.Len())
}

// benchExecutable is a minimal Executable for benchmarks, which avoids mock bookkeeping skewing
// allocation counts. Only the methods the rescheduler calls are implemented.
type benchExecutable struct {
	Executable
	task tasks.Task
}

func (e *benchExecutable) GetTask() tasks.Task          { return e.task }
func (e *benchExecutable) GetNamespaceID() string       { return e.task.GetNamespaceID() }
func (e *benchExecutable) GetPriority() ctasks.Priority { return ctasks.PriorityLow }
func (e *benchExecutable) State() ctasks.State          { return ctasks.TaskStatePending }
func (e *benchExecutable) SetScheduledTime(time.Time)   {}

// benchScheduler accepts every task, and keys rescheduler lines like the outbound queue does.
type benchScheduler struct {
	Scheduler
}

func (benchScheduler) TrySubmit(Executable) bool { return true }
func (benchScheduler) TaskChannelKeyFn() TaskChannelKeyFn {
	return func(e Executable) TaskChannelKey {
		return TaskChannelKey{NamespaceID: e.GetNamespaceID(), Priority: e.GetPriority()}
	}
}

// newBenchExecutables returns n executables in one namespace, spread round-robin over numGroups
// outbound destinations.
func newBenchExecutables(n, numGroups int) []Executable {
	executables := make([]Executable, n)
	for i := range executables {
		executables[i] = &benchExecutable{task: &tasks.ChasmTask{
			WorkflowKey: definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id"),
			Destination: fmt.Sprintf("destination-%d", i%numGroups),
			TaskID:      int64(i),
		}}
	}
	return executables
}

// reschedulerGroupKeyOptions are the rescheduler configurations benchmarked: without a group key,
// as for every queue before group keys, and with the outbound queue's group key.
var reschedulerGroupKeyOptions = []struct {
	name string
	opts []ReschedulerOption
}{
	{name: "NoGroupKey"},
	{name: "OutboundGroupKey", opts: []ReschedulerOption{WithReschedulerGroupKeyFn(func(e Executable) any {
		return GrouperStateMachineNamespaceIDAndDestination{}.KeyTyped(e.GetTask())
	})}},
}

// BenchmarkReschedulerAddAndDrain measures adding a task to the rescheduler, amortized with
// submitting it again: tasks are added in batches of 1024, then all are drained.
func BenchmarkReschedulerAddAndDrain(b *testing.B) {
	const batchSize = 1024
	for _, numGroups := range []int{1, 100} {
		for _, cfg := range reschedulerGroupKeyOptions {
			b.Run(fmt.Sprintf("groups=%d/%s", numGroups, cfg.name), func(b *testing.B) {
				timeSource := clock.NewEventTimeSource()
				timeSource.Update(time.Now())
				rescheduler := NewRescheduler(
					benchScheduler{}, timeSource, log.NewNoopLogger(), metrics.NoopMetricsHandler, nil, cfg.opts...,
				)
				executables := newBenchExecutables(batchSize, numGroups)
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					rescheduler.Add(executables[i], timeSource.Now(), ThrottleKey{})
					i++
					if i == batchSize {
						rescheduler.reschedule()
						i = 0
					}
				}
			})
		}
	}
}

// BenchmarkReschedulerRetainedHeap measures the live heap the rescheduler holds per waiting task,
// with 10k tasks waiting, spread over numGroups destinations. The executables themselves are
// allocated before measuring, so they're not counted.
func BenchmarkReschedulerRetainedHeap(b *testing.B) {
	const numTasks = 10_000
	for _, numGroups := range []int{1, 100, 10_000} {
		for _, cfg := range reschedulerGroupKeyOptions {
			b.Run(fmt.Sprintf("groups=%d/%s", numGroups, cfg.name), func(b *testing.B) {
				var bytesPerTask float64
				for b.Loop() {
					timeSource := clock.NewEventTimeSource()
					timeSource.Update(time.Now())
					executables := newBenchExecutables(numTasks, numGroups)
					var before, after runtime.MemStats
					runtime.GC() //nolint:revive // live heap is only measurable right after a collection
					runtime.ReadMemStats(&before)
					rescheduler := NewRescheduler(
						benchScheduler{}, timeSource, log.NewNoopLogger(), metrics.NoopMetricsHandler, nil, cfg.opts...,
					)
					for _, e := range executables {
						// Not due yet, so nothing is submitted.
						rescheduler.Add(e, timeSource.Now().Add(time.Hour), ThrottleKey{})
					}
					runtime.GC() //nolint:revive // live heap is only measurable right after a collection
					runtime.ReadMemStats(&after)
					bytesPerTask += float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / numTasks
					runtime.KeepAlive(rescheduler)
					runtime.KeepAlive(executables)
				}
				b.ReportMetric(bytesPerTask/float64(b.N), "retained-B/task")
			})
		}
	}
}
