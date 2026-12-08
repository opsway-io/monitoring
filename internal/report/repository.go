package report

import (
	"context"
	"errors"

	"github.com/opsway-io/monitoring/internal/entities"
	"gorm.io/gorm"
)

var ErrNotFound = errors.New("monitor not found")

type Repository interface {
	GetReportsByTeamID(ctx context.Context, teamID uint) (*[]entities.Report, error)
	GetByID(ctx context.Context, id uint) (*entities.Report, error)
	Create(ctx context.Context, rep *entities.Report) error
	Update(ctx context.Context, rep *entities.Report) error
	Delete(ctx context.Context, teamID, reportID uint) error
	GetIncidentStatsByTeamID(ctx context.Context, teamID uint, start, end string) (*[]entities.MonitorIncident, error)
	GetUnresolvedIncidentMonitorIDsByTeamID(ctx context.Context, teamID uint) ([]uint, error)
	IsWeeklyReportEnabled(ctx context.Context, teamID uint) bool
}

type RepositoryImpl struct {
	db *gorm.DB
}

func NewRepository(db *gorm.DB) Repository {
	return &RepositoryImpl{
		db: db,
	}
}

func (r *RepositoryImpl) GetReportsByTeamID(ctx context.Context, teamID uint) (*[]entities.Report, error) {
	var reports []entities.Report
	err := r.db.WithContext(
		ctx,
	).Where(entities.Report{
		TeamID: teamID,
	}).Find(&reports).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}

		return nil, err
	}

	return &reports, err
}

func (r *RepositoryImpl) Create(ctx context.Context, rep *entities.Report) error {
	return r.db.WithContext(ctx).Create(rep).Error
}

func (r *RepositoryImpl) Delete(ctx context.Context, teamID, reportID uint) error {
	res := r.db.WithContext(ctx).
		Where(entities.Report{
			ID:     reportID,
			TeamID: teamID,
		}).Delete(&entities.Report{})
	if res.Error != nil {
		return res.Error
	}

	if res.RowsAffected == 0 {
		return ErrNotFound
	}

	return nil
}

func (r *RepositoryImpl) GetByID(ctx context.Context, id uint) (*entities.Report, error) {
	var rep entities.Report
	err := r.db.WithContext(ctx).First(&rep, id).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &rep, nil
}

func (r *RepositoryImpl) Update(ctx context.Context, rep *entities.Report) error {
	return r.db.WithContext(ctx).Save(rep).Error
}

func (r *RepositoryImpl) IsWeeklyReportEnabled(ctx context.Context, teamID uint) bool {
	if r.db == nil {
		return true
	}
	var setting entities.MonitoringTenantSettings
	if err := r.db.WithContext(ctx).Where("team_id = ?", teamID).First(&setting).Error; err != nil {
		return true // default enabled when unset
	}
	return setting.WeeklyReportEnabled
}

func (r *RepositoryImpl) GetIncidentStatsByTeamID(ctx context.Context, teamID uint, start, end string) (*[]entities.MonitorIncident, error) {
	var incidents []entities.MonitorIncident
	err := r.db.WithContext(ctx).Table("incidents").Select(`
		monitor_id,
		count(id) as count,
		count(CASE WHEN resolved = true THEN 1 END) as resolved_count`).
		Where("team_id = ?", teamID).
		Where("monitor_id IS NOT NULL").
		Where("created_at BETWEEN ? AND ?", start, end).
		Group("monitor_id").
		Find(&incidents).Error
	if err != nil {
		return nil, err
	}
	return &incidents, nil
}

func (r *RepositoryImpl) GetUnresolvedIncidentMonitorIDsByTeamID(ctx context.Context, teamID uint) ([]uint, error) {
	var monitorIDs []uint
	err := r.db.WithContext(ctx).Table("incidents").
		Distinct("monitor_id").
		Where("team_id = ? AND resolved = ? AND monitor_id IS NOT NULL", teamID, false).
		Pluck("monitor_id", &monitorIDs).Error
	if err != nil {
		return nil, err
	}
	return monitorIDs, nil
}
