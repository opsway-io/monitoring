package alerting

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
)

func (w *worker) processAgentActionRequiredMessage(ctx context.Context, payload []byte) {
	var ev events.AgentActionRequiredEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		w.logger.WithError(err).Error("failed to unmarshal agent action required event")
		return
	}

	if len(ev.Channels) == 0 || w.hubSDK == nil {
		return
	}

	title := fmt.Sprintf("Agent Action Required: %s", ev.ServiceName)
	if ev.IsTest {
		title = fmt.Sprintf("[TEST] Agent Action Required: %s", ev.ServiceName)
	}

	body := fmt.Sprintf("Root Cause: %s\n\nPending Actions (%d):\n%s",
		ev.RootCauseSummary,
		len(ev.Actions),
		formatAgentActionsPlain(ev.Actions),
	)

	err := w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
		TeamID:              ev.TeamID,
		Tenant:              fmt.Sprintf("team_%d", ev.TeamID),
		Product:             "monitoring",
		EventType:           "agent.action_required",
		Severity:            "warning",
		Title:               title,
		Body:                body,
		URL:                 w.agentActionDashboardURL(&ev),
		UseTeamIntegrations: true,
		Metadata: map[string]interface{}{
			"investigationId":   ev.InvestigationID,
			"investigationUuid": ev.InvestigationUUID,
			"incidentId":        ev.IncidentID,
			"serviceName":       ev.ServiceName,
			"channels":          ev.Channels,
			"isTest":            ev.IsTest,
		},
	})
	if err != nil {
		w.logger.WithError(err).Error("failed to dispatch agent action required notification via Hub")
	}
}

func (w *worker) agentActionDashboardURL(ev *events.AgentActionRequiredEvent) string {
	base := strings.TrimRight(w.config.ApplicationURL, "/")
	if base == "" {
		base = "https://monitoring.opsway.eu"
	}
	if ev.IncidentID != nil && *ev.IncidentID > 0 {
		return fmt.Sprintf("%s/incidents/%d", base, *ev.IncidentID)
	}
	return "https://agents.opsway.eu"
}

func formatAgentActionsPlain(actions []events.AgentActionSummary) string {
	if len(actions) == 0 {
		return "- Review proposed remediation in dashboard"
	}
	lines := make([]string, 0, len(actions))
	for i, a := range actions {
		line := fmt.Sprintf("%d. [%s] %s", i+1, a.ActionType, a.Title)
		if a.DiffOrCommand != "" {
			cmd := a.DiffOrCommand
			if len(cmd) > 160 {
				cmd = cmd[:160] + "..."
			}
			line += fmt.Sprintf("\n   Command/Diff: %s", cmd)
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}
