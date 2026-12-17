//go:build test_dep

package ndc

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/testing/testhooks"
	historyi "go.temporal.io/server/service/history/interfaces"
	historytasks "go.temporal.io/server/service/history/tasks"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.temporal.io/testx/failpoint"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

type workflowStateReplicatorPassiveReplicationTestHook struct{}

func (workflowStateReplicatorPassiveReplicationTestHook) InterceptUpdate(
	_ context.Context,
	_ any,
	next func() error,
) error {
	return next()
}

func (workflowStateReplicatorPassiveReplicationTestHook) UseTransientWorkflowContextForReplication(context.Context) bool {
	return true
}

func (workflowStateReplicatorPassiveReplicationTestHook) ShouldExecuteTaskAsPassive(historytasks.Task) bool {
	return false
}

func (s *workflowReplicatorSuite) Test_GetWorkflowContext_PassiveReplicationHookRecordsMetric() {
	namespaceID := namespace.ID("namespace-id")
	failpointRegistry := failpoint.NewRegistry()
	s.T().Cleanup(testonlyfailpoint.Set[testhooks.HistoryPassiveReplicationTestHook](
		failpointRegistry,
		testhooks.HistoryPassiveReplicationTest,
		workflowStateReplicatorPassiveReplicationTestHook{},
		namespaceID,
	))
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	s.T().Cleanup(func() { metricsHandler.StopCapture(capture) })
	s.mockShard.SetMetricsHandler(metricsHandler)

	replicator := NewWorkflowStateReplicator(
		s.mockShard,
		s.mockWorkflowCache,
		NewMockEventsReapplier(s.controller),
		s.serializer,
		quotas.NoopRequestRateLimiter,
		s.logger,
		nil,
		failpointRegistry,
	)

	ctx := s.T().Context()
	execution := &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.runID}
	wfCtx, releaseFn, err := replicator.getWorkflowContext(
		ctx,
		namespaceID,
		execution,
		chasm.WorkflowArchetypeID,
	)
	s.Require().NoError(err)
	s.Require().NotNil(wfCtx)
	releaseFn(nil)
	metricName := metrics.HistoryPassiveReplicationTestHookCounter.Name()
	recordings := capture.SnapshotMetric(metricName)
	s.Require().Len(recordings, 1)
	s.Require().Equal("ReplicateVersionedTransition", recordings[0].Tags[metrics.OperationTagName])

	otherNamespaceID := namespace.ID("other-namespace-id")
	cachedWfCtx := historyi.NewMockWorkflowContext(s.controller)
	s.mockWorkflowCache.EXPECT().GetOrCreateChasmExecution(
		ctx,
		s.mockShard,
		otherNamespaceID,
		execution,
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(cachedWfCtx, wcache.NoopReleaseFn, nil)

	wfCtx, releaseFn, err = replicator.getWorkflowContext(
		ctx,
		otherNamespaceID,
		execution,
		chasm.WorkflowArchetypeID,
	)
	s.Require().NoError(err)
	s.Require().Same(cachedWfCtx, wfCtx)
	releaseFn(nil)
	s.Require().Equal(recordings, capture.SnapshotMetric(metricName))
}
