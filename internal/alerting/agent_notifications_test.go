package alerting

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProcessAgentActionRequiredMessage_HubDispatch(t *testing.T) {
	var mu sync.Mutex
	var received []hubsdk.NotificationEnvelope

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/internal/notifications/dispatch", r.URL.Path)
		require.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
		var env hubsdk.NotificationEnvelope
		require.NoError(t, json.NewDecoder(r.Body).Decode(&env))
		mu.Lock()
		received = append(received, env)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	w := &worker{
		config: WorkerConfig{ApplicationURL: "https://monitoring.opsway.eu"},
		hubSDK: hubsdk.NewClient(srv.URL, "test-key"),
		logger: logrus.NewEntry(logrus.New()),
	}

	incID := uint(42)
	ev := events.AgentActionRequiredEvent{
		TeamID:            7,
		InvestigationID:   101,
		InvestigationUUID: "inv-uuid-101",
		IncidentID:        &incID,
		ServiceName:       "checkout-api",
		RootCauseSummary:  "Redis timeout causing 503 responses",
		Actions: []events.AgentActionSummary{
			{
				ID:            9,
				Title:         "Restart checkout-api pods",
				ActionType:    "K8S_ROLLOUT_RESTART",
				DiffOrCommand: "kubectl rollout restart deploy/checkout-api",
			},
		},
		Channels: []string{"email", "slack", "discord", "microsoft_teams", "webhook"},
	}

	raw, err := json.Marshal(ev)
	require.NoError(t, err)

	w.processAgentActionRequiredMessage(context.Background(), raw)

	require.Len(t, received, 1)
	assert.Equal(t, uint(7), received[0].TeamID)
	assert.Equal(t, "monitoring", received[0].Product)
	assert.Equal(t, "agent.action_required", received[0].EventType)
	assert.True(t, received[0].UseTeamIntegrations)
	assert.Equal(t, "https://monitoring.opsway.eu/incidents/42", received[0].URL)
	assert.Contains(t, received[0].Body, "Restart checkout-api pods")
}
