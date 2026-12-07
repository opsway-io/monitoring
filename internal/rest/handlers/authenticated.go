package handlers

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type AuthenticatedHandlerFunc func(c AuthenticatedContext) error

type AuthenticatedContext struct {
	echo.Context
	Log      *logrus.Entry
	Identity *hubsdk.Identity
	UserID   uint
	TeamID   uint
	Role     string
}

func AuthenticatedHandlerFactory(logger *logrus.Entry) func(handler AuthenticatedHandlerFunc) func(c echo.Context) error {
	return func(handler AuthenticatedHandlerFunc) func(c echo.Context) error {
		return func(c echo.Context) error {
			id, ok := hubsdk.GetIdentity(c)
			if !ok || id == nil {
				logger.Debug("missing hub identity")
				return echo.ErrUnauthorized
			}

			return handler(AuthenticatedContext{
				Context:  c,
				Log:      logger,
				Identity: id,
				UserID:   id.UserID,
				TeamID:   id.TeamID,
				Role:     id.Role,
			})
		}
	}
}
