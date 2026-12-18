package failpointclient_test

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointservice"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/testcontext"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteSwitch = failpoint.NewSwitch("remotetest.switch", "A switch of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
)

func TestControlImplementations(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		test func(*testing.T, failpointcontrol.Control, *failpoint.Registry)
	}{
		{"scoped one-shot and list", func(t *testing.T, control failpointcontrol.Control, registry *failpoint.Registry) {
			ctx := testcontext.For(t)
			scope := failpointcontrol.WithScope(map[string]string{"tenant": "acme"})
			require.NoError(t, control.Return(ctx, remoteFault.Name(), errors.New("injected"), scope, failpointcontrol.Once()))
			require.NoError(t, control.EnableSwitch(ctx, remoteSwitch.Name()))
			keys, err := control.List(ctx)
			require.NoError(t, err)
			require.Contains(t, keys, failpointcontrol.KeyState{
				Key: remoteFault.Name(), Kind: failpoint.KeyKindFault, Description: "A fault key of the remote tests.",
				Registrations: []failpointcontrol.RegistrationState{{
					Scope: map[string]string{"tenant": "acme"}, Enabled: true, Action: failpointcontrol.ActionReturn,
					Recurrence: failpointcontrol.RecurrenceOnce, RemainingFires: 1,
				}},
			})
			require.Contains(t, keys, failpointcontrol.KeyState{
				Key: remoteSwitch.Name(), Kind: failpoint.KeyKindSwitch, Description: "A switch of the remote tests.",
				Registrations: []failpointcontrol.RegistrationState{{
					Enabled: true, Action: failpointcontrol.ActionOn, Recurrence: failpointcontrol.RecurrenceAlways,
				}},
			})
			require.NoError(t, remoteFault.Fail(ctx, registry, remoteTenant.Is("other")))
			require.EqualError(t, remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "injected")
			require.NoError(t, remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")))
			require.True(t, remoteSwitch.Trip(ctx, registry))
			require.NoError(t, control.DisableAll(ctx))
			require.False(t, remoteSwitch.Trip(ctx, registry))
		}},
		{"block and release", func(t *testing.T, control failpointcontrol.Control, registry *failpoint.Registry) {
			ctx := testcontext.For(t)
			require.NoError(t, control.Block(ctx, remoteFault.Name()))
			held := make(chan error, 1)
			go func() { held <- remoteFault.Fail(ctx, registry) }()
			require.NoError(t, control.WaitForBlock(ctx, remoteFault.Name()))
			require.Empty(t, held)
			require.NoError(t, control.Disable(ctx, remoteFault.Name()))
			require.NoError(t, await.Rcv(t, held))
		}},
		{"pause and panic", func(t *testing.T, control failpointcontrol.Control, registry *failpoint.Registry) {
			ctx := testcontext.For(t)
			require.NoError(t, control.Pause(ctx, remoteFault.Name(), time.Hour))
			handle := registry.Get(remoteFault, failpoint.AnyScope)
			require.NotNil(t, handle)
			held := make(chan error, 1)
			go func() { held <- remoteFault.Fail(ctx, registry) }()
			await.RequireTrue(t, func() bool { return handle.TotalFires() == 1 })
			require.Empty(t, held)
			require.NoError(t, control.Panic(ctx, remoteFault.Name(), "boom"))
			require.NoError(t, await.Rcv(t, held))
			require.PanicsWithError(t, "boom", func() { _ = remoteFault.Fail(ctx, registry) })
		}},
		{"rules", func(t *testing.T, control failpointcontrol.Control, registry *failpoint.Registry) {
			ctx := testcontext.For(t)
			require.NoError(t, control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key: remoteSwitch.Name(), Scope: map[string]string{"tenant": "acme"},
				ActivationProbability: new(1.0), FireProbability: new(1.0),
			}}}))
			require.True(t, remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
			require.False(t, remoteSwitch.Trip(ctx, registry))
			require.NoError(t, control.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}))
			require.False(t, remoteSwitch.Trip(ctx, registry, remoteTenant.Is("acme")))
		}},
	}

	for _, impl := range []struct {
		name string
		make func(*testing.T, *failpointcontrol.Controller) failpointcontrol.Control
	}{
		{"in process", func(_ *testing.T, controller *failpointcontrol.Controller) failpointcontrol.Control {
			return controller
		}},
		{"gRPC", func(t *testing.T, controller *failpointcontrol.Controller) failpointcontrol.Control {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			failpointservicev1.RegisterFailpointServiceServer(server, failpointservice.NewFromController(controller))
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			client, err := failpointclient.New(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			return client
		}},
	} {
		t.Run(impl.name, func(t *testing.T) {
			t.Parallel()
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					registry := failpoint.NewRegistry()
					controller := failpointcontrol.NewController(registry, failpointcontrol.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
					t.Cleanup(controller.Close)
					tc.test(t, impl.make(t, controller), registry)
				})
			}
		})
	}
}
