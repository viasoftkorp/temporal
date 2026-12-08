package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestWithFailpointOverridesDefaultFaultInjection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		explicit *config.FaultInjection
	}{
		{name: "default"},
		{name: "explicit", explicit: config.DefaultFaultInjection()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			options := testOptions{t: t, clusterOptions: []TestClusterOption{WithFaultInjectionConfig(tc.explicit)}}
			WithFailpoint(matching.SkipSyncMatch, func(fp *failpoint.SwitchFailpoint) { fp.On() })(&options)
			params := ApplyTestClusterOptions(options.clusterOptions)
			if tc.explicit == nil {
				require.Equal(t, &config.FaultInjection{}, params.FaultInjectionConfig)
			} else {
				require.Same(t, tc.explicit, params.FaultInjectionConfig)
			}
		})
	}
}

func TestInjectFailpointIsLimitedToTheNamespace(t *testing.T) {
	env := NewEnv(t)
	registry := env.GetTestCluster().host.failpointRegistry

	fp := env.InjectFailpoint(matching.SkipSyncMatch, failpointtest.MayNotFire())

	require.Same(t, fp, registry.Get(matching.SkipSyncMatch, failpointscope.NamespaceID.Matches(env.NamespaceID())))
	require.Nil(t, registry.Get(matching.SkipSyncMatch, failpoint.AnyScope))
}
