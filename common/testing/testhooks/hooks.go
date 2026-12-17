package testhooks

import (
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	historytasks "go.temporal.io/server/service/history/tasks"
	matchinghooks "go.temporal.io/server/service/matching/hooks"
	testxhooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

// HistoryPassiveReplicationTestHook defines the test-only seams used to replace an
// active workflow update with a passive replication apply and exercise the resulting
// history tasks through standby execution. InterceptUpdate's payload is owned by
// service/history/workflow and is intentionally opaque here.
type HistoryPassiveReplicationTestHook = historytasks.HistoryPassiveReplicationTestHook

// Test hook keys with their return type and scope.
// Try to avoid global scope as it requires a dedicated test cluster.
var (
	MatchingTaskHookFactory                  = testxhooks.NewKey[matchinghooks.TaskHookFactory, namespace.ID]()
	MatchingLBForceReadPartition             = testxhooks.NewKey[int, namespace.ID]()
	MatchingLBForceWritePartition            = testxhooks.NewKey[int, namespace.ID]()
	TaskQueuesInDeploymentSyncBatchSize      = testxhooks.NewGlobalKey[int]()
	MatchingIgnoreRoutingConfigRevisionCheck = testxhooks.NewKey[bool, namespace.ID]()
	MatchingDeploymentRegisterErrorBackoff   = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingForwardTaskDelay                 = testxhooks.NewKey[time.Duration, namespace.ID]()
	MatchingSingleSessionAssignmentError     = testxhooks.NewKey[func(workflowID string) error, namespace.ID]()
	HistoryReplicationTaskInterceptor        = testxhooks.NewGlobalKey[func(*replicationspb.ReplicationTask, func() error) error]()
	HistoryReplicationDLQWriteInterceptor    = testxhooks.NewGlobalKey[func(*persistencespb.ReplicationTaskInfo, func() error) error]()
	NexusRetainTimedOutOperation             = testxhooks.NewKey[bool, namespace.Name]()
	// HistoryPassiveReplicationTest enables the single-cluster passive replication
	// test stack for one namespace. Production builds always report it as unset.
	HistoryPassiveReplicationTest = testxhooks.NewKey[HistoryPassiveReplicationTestHook, namespace.ID]()
	HistoryDLQErrorRulesPublished = testxhooks.NewGlobalKey[func()]()
)

func init() {
	testxhooks.BindLegacyKey(MatchingTaskHookFactory, "testhooks.MatchingTaskHookFactory", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingLBForceReadPartition, "testhooks.MatchingLBForceReadPartition", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingLBForceWritePartition, "testhooks.MatchingLBForceWritePartition", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingIgnoreRoutingConfigRevisionCheck, "testhooks.MatchingIgnoreRoutingConfigRevisionCheck", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingDeploymentRegisterErrorBackoff, "testhooks.MatchingDeploymentRegisterErrorBackoff", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingForwardTaskDelay, "testhooks.MatchingForwardTaskDelay", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(MatchingSingleSessionAssignmentError, "testhooks.MatchingSingleSessionAssignmentError", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(HistoryPassiveReplicationTest, "testhooks.HistoryPassiveReplicationTest", failpointscope.NamespaceID)
	testxhooks.BindLegacyKey(NexusRetainTimedOutOperation, "testhooks.NexusRetainTimedOutOperation", failpointscope.NamespaceName)
	testxhooks.BindLegacyGlobalKey(TaskQueuesInDeploymentSyncBatchSize, "testhooks.TaskQueuesInDeploymentSyncBatchSize")
	testxhooks.BindLegacyGlobalKey(HistoryReplicationTaskInterceptor, "testhooks.HistoryReplicationTaskInterceptor")
	testxhooks.BindLegacyGlobalKey(HistoryReplicationDLQWriteInterceptor, "testhooks.HistoryReplicationDLQWriteInterceptor")
	testxhooks.BindLegacyGlobalKey(HistoryDLQErrorRulesPublished, "testhooks.HistoryDLQErrorRulesPublished")
}
