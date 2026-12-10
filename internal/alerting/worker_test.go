package alerting

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubAlertService struct {
	Service
	rules []entities.AlertRule
}

func (s *stubAlertService) GetAllByTeamID(ctx context.Context, teamID uint) ([]entities.AlertRule, error) {
	return s.rules, nil
}

func TestProcessIncidentCreatedEmitsAgentEvents(t *testing.T) {
	received := make(chan hubsdk.AgentEventPayload, 4)
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/internal/agent-events" {
			var p hubsdk.AgentEventPayload
			if err := json.NewDecoder(r.Body).Decode(&p); err == nil {
				received <- p
			}
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer hubSrv.Close()

	hubClient := hubsdk.NewClient(hubSrv.URL, "internal-secret")
	w := &worker{
		config:       WorkerConfig{ApplicationURL: "https://monitoring.opsway.eu"},
		alertService: &stubAlertService{},
		hubSDK:       hubClient,
		logger:       logrus.New().WithField("test", true),
	}

	// 1. Target Down incident (even with zero alert rules)
	monID := uint(11)
	desc := "Connection refused"
	evDown, err := json.Marshal(events.IncidentCreatedEvent{
		Incident: &entities.Incident{
			ID:          101,
			TeamID:      7,
			MonitorID:   &monID,
			Title:       "Target Down",
			Description: &desc,
		},
	})
	require.NoError(t, err)
	w.processIncidentCreated(context.Background(), evDown)

	select {
	case got := <-received:
		assert.Equal(t, uint(7), got.TeamID)
		assert.Equal(t, "monitoring", got.Product)
		assert.Equal(t, "monitoring.target_down", got.TriggerType)
		require.NotNil(t, got.IncidentID)
		assert.Equal(t, uint(101), *got.IncidentID)
		require.NotNil(t, got.MonitorID)
		assert.Equal(t, uint(11), *got.MonitorID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for monitoring.target_down agent event")
	}

	// 2. Latency Anomaly incident
	anomDesc := "p95 spiked 4x above baseline"
	evAnom, err := json.Marshal(events.IncidentCreatedEvent{
		Incident: &entities.Incident{
			ID:          102,
			TeamID:      7,
			MonitorID:   &monID,
			Title:       "Anomaly Detected",
			Description: &anomDesc,
		},
	})
	require.NoError(t, err)
	w.processIncidentCreated(context.Background(), evAnom)

	select {
	case got := <-received:
		assert.Equal(t, "monitoring.latency_anomaly", got.TriggerType)
		require.NotNil(t, got.IncidentID)
		assert.Equal(t, uint(102), *got.IncidentID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for monitoring.latency_anomaly agent event")
	}
}
