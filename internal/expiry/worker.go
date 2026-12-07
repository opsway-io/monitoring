package expiry

import (
	"context"
	"fmt"
	"time"

	"github.com/opsway-io/monitoring/internal/check"
	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/internal/monitor"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type Worker interface {
	Start(ctx context.Context) error
}

type worker struct {
	logger         *logrus.Entry
	monitorService monitor.Service
	checkService   check.Service
	hubSDK         *hubsdk.Client
	interval       time.Duration
	applicationURL string
}

func NewWorker(
	logger *logrus.Entry,
	monitorService monitor.Service,
	checkService check.Service,
	hubSDK *hubsdk.Client,
	interval time.Duration,
	applicationURL string,
) Worker {
	return &worker{
		logger:         logger.WithField("component", "expiry_worker"),
		monitorService: monitorService,
		checkService:   checkService,
		hubSDK:         hubSDK,
		interval:       interval,
		applicationURL: applicationURL,
	}
}

func (w *worker) Start(ctx context.Context) error {
	w.logger.Info("starting expiry worker")

	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("stopping expiry worker")
			return nil
		case <-ticker.C:
			w.processExpiries(ctx)
		}
	}
}

func (w *worker) processExpiries(ctx context.Context) {
	w.logger.Info("checking for SSL and Domain expiries")

	monitorsList, err := w.monitorService.GetMonitorsByStates(ctx, []entities.MonitorState{entities.MonitorStateActive, entities.MonitorStateInactive, entities.MonitorStateMaintenance})
	if err != nil {
		w.logger.WithError(err).Error("failed to fetch monitors")
		return
	}

	for _, m := range *monitorsList {
		if m.Settings.TLS.CheckExpiration != nil && *m.Settings.TLS.CheckExpiration {
			w.checkSSLExpiry(ctx, &m)
		}
	}
}

func (w *worker) checkSSLExpiry(ctx context.Context, m *entities.Monitor) {
	thresholdDays := uint(7)
	if m.Settings.TLS.ExpirationThresholdDays != nil {
		thresholdDays = *m.Settings.TLS.ExpirationThresholdDays
	}

	latestCheck, err := w.checkService.GetLatestByMonitorID(ctx, m.TeamID, m.ID)
	if err != nil || latestCheck == nil || latestCheck.TLS == nil {
		return
	}

	daysRemaining := int(latestCheck.TLS.NotAfter.Sub(time.Now()).Hours() / 24)

	if daysRemaining <= int(thresholdDays) && daysRemaining >= 0 {
		if m.Settings.SslExpiryNotifiedAt == nil || time.Since(*m.Settings.SslExpiryNotifiedAt) > 24*time.Hour {
			w.notifySSLExpiry(ctx, m, daysRemaining, latestCheck.TLS.NotAfter)

			now := time.Now()
			m.Settings.SslExpiryNotifiedAt = &now

			if err := w.monitorService.Update(ctx, m.TeamID, m.ID, m); err != nil {
				w.logger.WithError(err).Error("failed to update ssl expiry notified at")
			}
		}
	}
}

func (w *worker) notifySSLExpiry(ctx context.Context, m *entities.Monitor, daysRemaining int, expirationDate time.Time) {
	if w.hubSDK == nil {
		return
	}

	monitorURL := ""
	if len(m.Steps) > 0 {
		monitorURL = m.Steps[0].URL
	}
	dashboardURL := fmt.Sprintf("%s/monitors/%d", w.applicationURL, m.ID)

	err := w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
		TeamID:              m.TeamID,
		Tenant:              fmt.Sprintf("team_%d", m.TeamID),
		Product:             "monitoring",
		EventType:           "monitoring.ssl_expiry",
		Severity:            "warning",
		Title:               fmt.Sprintf("SSL Certificate Expiring in %d days: %s", daysRemaining, m.Name),
		Body:                fmt.Sprintf("The TLS certificate for %s (%s) expires on %s (%d days remaining).", m.Name, monitorURL, expirationDate.Format(time.RFC1123), daysRemaining),
		URL:                 dashboardURL,
		UseTeamIntegrations: true,
		Metadata: map[string]interface{}{
			"monitorId":      m.ID,
			"monitorName":    m.Name,
			"monitorUrl":     monitorURL,
			"daysRemaining":  daysRemaining,
			"expirationDate": expirationDate.Format(time.RFC3339),
		},
	})
	if err != nil {
		w.logger.WithError(err).Error("failed to dispatch ssl expiry notification via Hub")
	}
}
