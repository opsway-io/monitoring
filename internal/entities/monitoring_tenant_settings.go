package entities

import "time"

// MonitoringTenantSettings stores Monitoring-owned per-team configuration inside
// opsway_monitoring (decoupled from Opsway Hub's teams table). Plan ceilings
// (e.g. maxRetentionDays) are enforced dynamically from Hub /v1/internal/quota-state.
type MonitoringTenantSettings struct {
	TeamID              uint      `gorm:"primaryKey;autoIncrement:false" json:"teamId"`
	RetentionDays       int       `gorm:"not null;default:30" json:"retentionDays"`
	WeeklyReportEnabled bool      `gorm:"not null;default:true" json:"weeklyReportEnabled"`
	CreatedAt           time.Time `json:"createdAt"`
	UpdatedAt           time.Time `json:"updatedAt"`
}

func (MonitoringTenantSettings) TableName() string {
	return "monitoring_tenant_settings"
}
