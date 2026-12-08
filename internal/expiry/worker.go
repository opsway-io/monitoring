package expiry

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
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
			w.checkDomainExpiry(ctx, &m)
		}
	}
}

func extractRootDomain(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" || host == "localhost" || net.ParseIP(host) != nil {
		return ""
	}
	parts := strings.Split(host, ".")
	if len(parts) < 2 {
		return ""
	}
	return strings.Join(parts[len(parts)-2:], ".")
}

func lookupRDAPExpiry(ctx context.Context, domain string) (time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://rdap.org/domain/"+url.PathEscape(domain), nil)
	if err != nil {
		return time.Time{}, err
	}
	req.Header.Set("Accept", "application/rdap+json, application/json")
	resp, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, fmt.Errorf("rdap status %d", resp.StatusCode)
	}
	var body struct {
		Events []struct {
			EventAction string `json:"eventAction"`
			EventDate   string `json:"eventDate"`
		} `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return time.Time{}, err
	}
	for _, ev := range body.Events {
		if strings.EqualFold(ev.EventAction, "expiration") && ev.EventDate != "" {
			if t, err := time.Parse(time.RFC3339, ev.EventDate); err == nil {
				return t, nil
			}
		}
	}
	return time.Time{}, fmt.Errorf("no expiration event in RDAP response")
}

func (w *worker) checkDomainExpiry(ctx context.Context, m *entities.Monitor) {
	if len(m.Steps) == 0 {
		return
	}
	rootDomain := extractRootDomain(m.Steps[0].URL)
	if rootDomain == "" {
		return
	}
	thresholdDays := uint(30)
	if m.Settings.TLS.ExpirationThresholdDays != nil && *m.Settings.TLS.ExpirationThresholdDays > 0 {
		thresholdDays = *m.Settings.TLS.ExpirationThresholdDays
	}
	expDate, err := lookupRDAPExpiry(ctx, rootDomain)
	if err != nil {
		w.logger.WithError(err).WithField("domain", rootDomain).Debug("rdap domain expiry lookup skipped")
		return
	}
	daysRemaining := int(time.Until(expDate).Hours() / 24)
	if daysRemaining <= int(thresholdDays) && daysRemaining >= 0 {
		if m.Settings.DomainExpiryNotifiedAt == nil || time.Since(*m.Settings.DomainExpiryNotifiedAt) > 24*time.Hour {
			if w.hubSDK != nil {
				_ = w.hubSDK.DispatchNotification(ctx, hubsdk.NotificationEnvelope{
					TeamID:              m.TeamID,
					Tenant:              fmt.Sprintf("team_%d", m.TeamID),
					Product:             "monitoring",
					EventType:           "monitoring.domain_expiry",
					Severity:            "warning",
					Title:               fmt.Sprintf("Domain Expiring Soon: %s (%d days)", rootDomain, daysRemaining),
					Body:                fmt.Sprintf("Domain %s for monitor %s expires on %s (%d days remaining).", rootDomain, m.Name, expDate.Format(time.RFC1123), daysRemaining),
					URL:                 fmt.Sprintf("%s/monitors/%d", strings.TrimRight(w.applicationURL, "/"), m.ID),
					UseTeamIntegrations: true,
				})
			}
			now := time.Now()
			m.Settings.DomainExpiryNotifiedAt = &now
			if err := w.monitorService.Update(ctx, m.TeamID, m.ID, m); err != nil {
				w.logger.WithError(err).Error("failed to update domain expiry notified at")
			}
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
