//go:build test_dep

package queues

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/testx/failpoint"
)

func TestDLQErrorRuleMatcherLegacyPublicationHook(t *testing.T) {
	t.Parallel()
	logger := log.NewNoopLogger()
	client := dynamicconfig.NewMemoryClient()
	collection := dynamicconfig.NewCollection(client, logger)
	collection.Start()
	t.Cleanup(collection.Stop)

	setting := dynamicconfig.HistoryTaskDLQErrorRules
	t.Cleanup(client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "^busy$"}}))

	matcher := &DLQErrorRuleMatcher{}
	executable := &executableImpl{}
	oldError := errors.New("busy")
	newError := errors.New("unavailable")
	published := make(chan bool, 1)
	failpointRegistry := failpoint.NewRegistry()
	t.Cleanup(testhooks.Set(
		testhooks.NewTestHooksOn(failpointRegistry),
		testhooks.HistoryDLQErrorRulesPublished,
		func() {
			_, oldMatches := matcher.findMatch(executable, oldError)
			_, newMatches := matcher.findMatch(executable, newError)
			select {
			case published <- newMatches && !oldMatches:
			default:
			}
		},
		testhooks.GlobalScope,
	))
	t.Cleanup(matcher.Subscribe(collection, logger, failpointRegistry))
	_, matched := matcher.findMatch(executable, oldError)
	require.True(t, matched)

	t.Cleanup(client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{{ErrorPattern: "^unavailable$"}}))
	require.True(t, await.Rcv(t, published), "callback must observe the updated rules")
}
