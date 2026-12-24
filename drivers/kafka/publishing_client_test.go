package kafka

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestOnlyAProducerRefusedForGoodIsReplaced(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"kept refusal":                    {kerr.ClusterAuthorizationFailed, true},
		"kept unknown error":              {kerr.UnknownServerError, true},
		"attempt that will be repeated":   {fmt.Errorf("load: %w", kerr.SaslAuthenticationFailed), false},
		"error that the client retries":   {kerr.NotCoordinator, false},
		"no answer before the time limit": {context.DeadlineExceeded, false},
	} {
		t.Run(name, func(t *testing.T) { require.Equal(t, tc.want, refusedForGood(tc.err)) })
	}
}
