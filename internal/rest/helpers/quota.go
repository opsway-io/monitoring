package helpers

import (
	"context"
	"fmt"

	"github.com/opsway-io/monitoring/internal/entities"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"gorm.io/gorm"
)

type MonitoringLimits struct {
	MaxMonitors        int
	MaxStatusPages     int
	MaxHeartbeats      int
	MinMonitorFreqSecs int
	MaxMonitorSteps    int
	RetentionDays      int
	QuotaState         string
}

func intLimit(limits map[string]interface{}, key string, fallback int) int {
	if limits == nil {
		return fallback
	}
	raw, ok := limits[key]
	if !ok {
		return fallback
	}
	switch v := raw.(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	}
	return fallback
}

// GetMonitoringLimits resolves plan ceilings from Opsway Hub's /v1/internal/quota-state
// and clamps tenant-configured retention against Hub's plan ceiling.
func GetMonitoringLimits(ctx context.Context, hubSDK *hubsdk.Client, db *gorm.DB, teamID uint) MonitoringLimits {
	res := MonitoringLimits{
		MaxMonitors:        5,
		MaxStatusPages:     1,
		MaxHeartbeats:      5,
		MinMonitorFreqSecs: 60,
		MaxMonitorSteps:    10,
		RetentionDays:      7,
		QuotaState:         "NORMAL",
	}

	if hubSDK != nil && teamID > 0 {
		tenant := fmt.Sprintf("team_%d", teamID)
		if qs, err := hubSDK.GetQuotaState(ctx, tenant, "monitoring"); err == nil && qs != nil {
			res.QuotaState = qs.State
			res.MaxMonitors = intLimit(qs.Limits, "maxMonitors", res.MaxMonitors)
			res.MaxStatusPages = intLimit(qs.Limits, "maxStatusPages", res.MaxStatusPages)
			res.MaxHeartbeats = intLimit(qs.Limits, "maxHeartbeats", res.MaxHeartbeats)
			res.MinMonitorFreqSecs = intLimit(qs.Limits, "minMonitorFreqSecs", res.MinMonitorFreqSecs)
			res.MaxMonitorSteps = intLimit(qs.Limits, "maxMonitorSteps", res.MaxMonitorSteps)
			maxRet := intLimit(qs.Limits, "monitoringRetentionDays", 0)
			if maxRet <= 0 {
				maxRet = intLimit(qs.Limits, "maxRetentionDays", res.RetentionDays)
			}
			if maxRet > 0 {
				res.RetentionDays = maxRet
			}
		}
	}

	if db != nil && teamID > 0 {
		var ts entities.MonitoringTenantSettings
		if err := db.WithContext(ctx).Where("team_id = ?", teamID).First(&ts).Error; err == nil {
			if ts.RetentionDays > 0 && ts.RetentionDays < res.RetentionDays {
				res.RetentionDays = ts.RetentionDays
			}
		}
	}

	return res
}
