package alerting

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/escalation"
	"github.com/opsway-io/monitoring/internal/event"
	"github.com/opsway-io/monitoring/internal/event/events"
	"github.com/opsway-io/monitoring/internal/incident"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/internal/statuspage"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type WorkerConfig struct {
	ApplicationURL    string `mapstructure:"application_url" default:"https://monitoring.opsway.eu"`
	StatusPageBaseURL string `mapstructure:"status_page_base_url" default:"https://status.opsway.eu"`
}

type Worker interface {
	Start(ctx context.Context) error
}

type worker struct {
	config        WorkerConfig
	eventService  event.Service
	alertService  Service
	hubSDK        *hubsdk.Client
	monitorSvc    monitor.Service
	statusPageSvc statuspage.Service
	incidentSvc   incident.Service
	escalationSvc escalation.Service
	logger        *logrus.Entry
}

func NewWorker(
	config WorkerConfig,
	eventService event.Service,
	alertService Service,
	hubSDK *hubsdk.Client,
	monitorSvc monitor.Service,
	statusPageSvc statuspage.Service,
	incidentSvc incident.Service,
	escalationSvc escalation.Service,
	logger *logrus.Entry,
) Worker {
	if config.ApplicationURL == "" {
		config.ApplicationURL = "https://monitoring.opsway.eu"
	}
	if config.StatusPageBaseURL == "" {
		config.StatusPageBaseURL = "https://status.opsway.eu"
	}
	return &worker{
		config:        config,
		eventService:  eventService,
		alertService:  alertService,
		hubSDK:        hubSDK,
		monitorSvc:    monitorSvc,
		statusPageSvc: statusPageSvc,
		incidentSvc:   incidentSvc,
		escalationSvc: escalationSvc,
		logger:        logger.WithField("component", "alerting_worker"),
	}
}

func (w *worker) Start(ctx context.Context) error {
	w.logger.Info("Starting standalone alerting worker (Hub Pillar-4 dispatch)...")

	streams := []struct {
		topic   string
		handler func(context.Context, []byte)
	}{
		{string(events.EventTypeIncidentCreated), w.processIncidentCreated},
		{string(events.EventTypeIncidentResolved), w.processIncidentResolved},
		{string(events.EventTypeIncidentPostMortemPublished), w.processPostMortemPublished},
		{string(events.EventTypeMaintenance), w.processMaintenanceEvent},
		{string(events.EventTypeAgentActionRequired), w.processAgentActionRequiredMessage},
	}

	for _, st := range streams {
		topic := st.topic
		handler := st.handler
		messages, err := w.eventService.Subscribe(ctx, topic)
		if err != nil {
			return fmt.Errorf("failed to subscribe to %s: %w", topic, err)
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case msg, ok := <-messages:
					if !ok {
						return
					}
					handler(ctx, msg.Payload)
					msg.Ack()
				}
			}
		}()
	}

	// Escalation job poller
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("Stopping alerting worker...")
			return nil
		case <-ticker.C:
			w.processPendingEscalations(ctx)
		}
	}
}

func matchesRuleCondition(condition string, inc *entities.Incident, monitorName string) bool {
	c := strings.TrimSpace(condition)
	if c == "" || c == "*" || strings.EqualFold(c, "all") {
		return true
	}
	haystack := strings.ToLower(fmt.Sprintf("%s %s", inc.Title, monitorName))
	if inc.Description != nil {
		haystack += " " + strings.ToLower(*inc.Description)
	}
	return strings.Contains(haystack, strings.ToLower(c))
}

func (w *worker) incidentDashboardURL(incID uint) string {
	base := strings.TrimRight(w.config.ApplicationURL, "/")
	return fmt.Sprintf("%s/incidents/%d", base, incID)
}

func (w *worker) processIncidentCreated(ctx context.Context, payload []byte) {
	var ev events.IncidentCreatedEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		w.logger.WithError(err).Error("failed to unmarshal IncidentCreatedEvent")
		return
	}
	if ev.Incident == nil {
		return
	}
	inc := ev.Incident

	monitorName := ""
	if inc.MonitorID != nil && w.monitorSvc != nil {
		if m, err := w.monitorSvc.GetMonitorAndSettingsByTeamIDAndID(ctx, inc.TeamID, *inc.MonitorID); err == nil && m != nil {
			monitorName = m.Name
		}
	}

	rules, err := w.alertService.GetAllByTeamID(ctx, inc.TeamID)
	if err != nil {
		w.logger.WithError(err).WithField("teamId", inc.TeamID).Error("failed to load alert rules")
		return
	}

	var matchedChannels []string
	var matchedRules []entities.AlertRule
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		if !matchesRuleCondition(rule.Condition, inc, monitorName) {
			continue
		}
		if triggered, _ := w.alertService.HasTriggered(ctx, inc.ID, rule.ID); triggered {
			continue
		}
		matchedRules = append(matchedRules, rule)
		var chs []string
		_ = json.Unmarshal([]byte(rule.Channels), &chs)
		matchedChannels = append(matchedChannels, chs...)
	}

	if len(matchedRules) == 0 {
		w.logger.WithField("incidentId", inc.ID).Debug("no enabled alert rules matched incident")
		return
	}

	var targetUserIDs []uint
	if w.escalationSvc != nil {
		if users, err := w.escalationSvc.GetOnCallUsersByTeamID(ctx, inc.TeamID, 1); err == nil && len(users) > 0 {
			targetUserIDs = users
		}
		// Schedule Tier-2 escalation if escalation policy exists
		if policy, err := w.escalationSvc.GetPolicyByTeamID(ctx, inc.TeamID); err == nil && policy != nil && policy.EscalationTimeoutMinutes > 0 {
			_ = w.escalationSvc.CreateEscalationJob(ctx, &entities.EscalationJob{
				IncidentID:   inc.ID,
				TeamID:       inc.TeamID,
				TargetTier:   2,
				ScheduledFor: time.Now().UTC().Add(time.Duration(policy.EscalationTimeoutMinutes) * time.Minute),
				Status:       entities.JobStatusPending,
			})
		}
	}

	title := fmt.Sprintf("Incident Opened: %s", inc.Title)
	if monitorName != "" {
		title = fmt.Sprintf("[%s] %s", monitorName, inc.Title)
	}
	body := fmt.Sprintf("Incident #%d opened.", inc.ID)
	if inc.Description != nil && *inc.Description != "" {
		body = *inc.Description
	}

	if w.hubSDK != nil {
		err := w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
			TeamID:              inc.TeamID,
			Tenant:              fmt.Sprintf("team_%d", inc.TeamID),
			Product:             "monitoring",
			EventType:           "monitoring.incident_created",
			Severity:            "critical",
			Title:               title,
			Body:                body,
			URL:                 w.incidentDashboardURL(inc.ID),
			UseTeamIntegrations: true,
			TargetUserIDs:       targetUserIDs,
			Metadata: map[string]interface{}{
				"incidentId":  inc.ID,
				"monitorId":   inc.MonitorID,
				"monitorName": monitorName,
				"channels":    matchedChannels,
			},
		})
		if err != nil {
			w.logger.WithError(err).WithField("incidentId", inc.ID).Error("failed to dispatch incident alert via Hub")
		}
	}

	for _, rule := range matchedRules {
		incID := inc.ID
		_ = w.alertService.CreateTrigger(ctx, &entities.AlertTrigger{
			TeamID:      inc.TeamID,
			AlertRuleID: rule.ID,
			IncidentID:  &incID,
			Channels:    rule.Channels,
		})
	}
}

func (w *worker) processIncidentResolved(ctx context.Context, payload []byte) {
	var ev events.IncidentResolvedEvent
	if err := json.Unmarshal(payload, &ev); err != nil || ev.Incident == nil || w.hubSDK == nil {
		return
	}
	inc := ev.Incident
	_ = w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
		TeamID:              inc.TeamID,
		Tenant:              fmt.Sprintf("team_%d", inc.TeamID),
		Product:             "monitoring",
		EventType:           "monitoring.incident_resolved",
		Severity:            "info",
		Title:               fmt.Sprintf("Incident Resolved: %s", inc.Title),
		Body:                fmt.Sprintf("Incident #%d has been marked as resolved.", inc.ID),
		URL:                 w.incidentDashboardURL(inc.ID),
		UseTeamIntegrations: true,
		Metadata: map[string]interface{}{
			"incidentId": inc.ID,
			"monitorId":  inc.MonitorID,
		},
	})
}

func (w *worker) processPostMortemPublished(ctx context.Context, payload []byte) {
	var ev events.IncidentPostMortemPublishedEvent
	if err := json.Unmarshal(payload, &ev); err != nil || ev.Incident == nil || w.hubSDK == nil {
		return
	}
	inc := ev.Incident
	body := "A postmortem / root cause analysis has been published."
	if inc.RootCauseAnalysis != nil && *inc.RootCauseAnalysis != "" {
		body = *inc.RootCauseAnalysis
	}
	_ = w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
		TeamID:              inc.TeamID,
		Tenant:              fmt.Sprintf("team_%d", inc.TeamID),
		Product:             "monitoring",
		EventType:           "monitoring.postmortem_published",
		Severity:            "info",
		Title:               fmt.Sprintf("Postmortem Published: %s", inc.Title),
		Body:                body,
		URL:                 w.incidentDashboardURL(inc.ID),
		UseTeamIntegrations: true,
		Metadata: map[string]interface{}{
			"incidentId": inc.ID,
		},
	})
}

func (w *worker) processMaintenanceEvent(ctx context.Context, payload []byte) {
	var ev events.MaintenanceEvent
	if err := json.Unmarshal(payload, &ev); err != nil || ev.Maintenance == nil || w.hubSDK == nil {
		return
	}
	m := ev.Maintenance
	_ = w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
		TeamID:              m.TeamID,
		Tenant:              fmt.Sprintf("team_%d", m.TeamID),
		Product:             "monitoring",
		EventType:           fmt.Sprintf("monitoring.maintenance_%s", strings.ToLower(string(ev.Action))),
		Severity:            "info",
		Title:               fmt.Sprintf("Maintenance %s: %s", ev.Action, m.Title),
		Body:                fmt.Sprintf("Maintenance window \"%s\" (%s).", m.Title, ev.Action),
		URL:                 fmt.Sprintf("%s/maintenance/%d", strings.TrimRight(w.config.ApplicationURL, "/"), m.ID),
		UseTeamIntegrations: true,
		Metadata: map[string]interface{}{
			"maintenanceId": m.ID,
			"action":        ev.Action,
		},
	})
}

func (w *worker) processPendingEscalations(ctx context.Context) {
	if w.escalationSvc == nil || w.incidentSvc == nil || w.hubSDK == nil {
		return
	}
	jobs, err := w.escalationSvc.GetPendingEscalationJobs(ctx, time.Now().UTC())
	if err != nil {
		w.logger.WithError(err).Error("failed to query pending escalation jobs")
		return
	}
	for _, job := range jobs {
		inc, err := w.incidentSvc.GetByID(ctx, job.IncidentID)
		if err != nil || inc == nil || inc.TeamID != job.TeamID || inc.Resolved || inc.Acknowledged {
			_ = w.escalationSvc.MarkEscalationJobProcessed(ctx, job.ID)
			continue
		}
		targetUsers, _ := w.escalationSvc.GetOnCallUsersByTeamID(ctx, job.TeamID, job.TargetTier)
		_ = w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
			TeamID:              job.TeamID,
			Tenant:              fmt.Sprintf("team_%d", job.TeamID),
			Product:             "monitoring",
			EventType:           "monitoring.incident_escalated",
			Severity:            "critical",
			Title:               fmt.Sprintf("[ESCALATED Tier %d] %s", job.TargetTier, inc.Title),
			Body:                fmt.Sprintf("Incident #%d was not acknowledged in time and has escalated to Tier %d on-call.", inc.ID, job.TargetTier),
			URL:                 w.incidentDashboardURL(inc.ID),
			UseTeamIntegrations: true,
			TargetUserIDs:       targetUsers,
			Metadata: map[string]interface{}{
				"incidentId": inc.ID,
				"tier":       job.TargetTier,
			},
		})
		_ = w.escalationSvc.MarkEscalationJobProcessed(ctx, job.ID)
	}
}
