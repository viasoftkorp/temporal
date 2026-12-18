package a

import (
	"context"

	hooks "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func selectWrapper() hooks.Wrapper { return packageTestWrap }

func testOnlyWrapperCalls(ctx context.Context, r *hooks.Registry, call func() (int, error), done func() error) {
	packageTestWrap.Wrap(ctx, r, nil, call)
	packageTestWrap.Do(ctx, hooks.FromCtx, nil, func() error { return nil })
	packageTestWrap2.Wrap(ctx, r, 1, "second", func() (int, error) { return 1, nil })
	packageTestWrap2.Do(ctx, r, 1, "second", done)

	selectWrapper().Wrap[int](ctx, r, nil, call)                 // want `receiver of Wrap .* Guard fault setup with Enabled`
	packageTestWrap.Do(ctx, r, build(), done)                    // want `argument of Do .* guard fault setup with Enabled`
	packageTestWrap2.Wrap(ctx, r, build().(int), "second", call) // want `argument of Wrap runs even when test hooks are off`
	packageTestWrap2.Do(ctx, r, 1, build().(string), done)       // want `argument of Do runs even when test hooks are off`
	packageTestWrap2.Wrapper.Do(ctx, r, build(), done)           // want `argument of Do runs even when test hooks are off`
	packageTestWrap.Before().Fail(ctx, r)                        // want `receiver of Fail runs even when test hooks are off`
	if r != nil {
		packageTestWrap.Wrap(ctx, r, build(), call) // want `argument of Wrap runs even when test hooks are off`
	}
	if hooks.Enabled {
		selectWrapper().Wrap(ctx, r, build(), call)
		packageTestWrap.Do(ctx, r, build(), done)
		packageTestWrap2.Wrap(ctx, r, build().(int), "second", call)
		packageTestWrap2.Do(ctx, r, 1, build().(string), done)
		packageTestWrap.Before().Fail(ctx, r)
	}
}

func guardWrapperSetup(ctx context.Context, r *hooks.Registry, call func() error) error {
	var request any
	if hooks.Enabled {
		request = build()
	}
	return packageTestWrap.Do(ctx, r, request, func() error { return call() })
}
