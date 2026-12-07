package changelogs

import (
	"github.com/labstack/echo/v4"
	"github.com/opsway-io/monitoring/internal/changelog"
	"github.com/opsway-io/monitoring/internal/rest/handlers"
	"github.com/opsway-io/monitoring/pkg/hubsdk"
	"github.com/sirupsen/logrus"
)

type Handlers struct {
	ChangelogsService changelog.Service
	HubSDK            *hubsdk.Client
}

func Register(
	e *echo.Group,
	logger *logrus.Entry,
	changelogsService changelog.Service,
	hubSDK *hubsdk.Client,
) {
	h := &Handlers{
		ChangelogsService: changelogsService,
		HubSDK:            hubSDK,
	}

	AuthHandler := handlers.AuthenticatedHandlerFactory(logger)

	changelogsGroup := e.Group("/teams/:teamId/changelogs")

	changelogsGroup.GET("", AuthHandler(h.GetChangelogs))
	changelogsGroup.POST("", AuthHandler(h.PostChangelogs), hubsdk.RequireRole("ADMIN"))

	changelogsGroup.GET("/:changelogId", AuthHandler(h.GetChangelog))
	changelogsGroup.DELETE("/:changelogId", AuthHandler(h.DeleteChangelog), hubsdk.RequireRole("ADMIN"))
	changelogsGroup.PUT("/:changelogId", AuthHandler(h.PutChangelog), hubsdk.RequireRole("ADMIN"))

	changelogsGroup.GET("/:changelogId/entries", AuthHandler(h.GetChangelogEntries))
	changelogsGroup.POST("/:changelogId/entries", AuthHandler(h.PostChangelogEntries), hubsdk.RequireRole("ADMIN"))

	changelogsGroup.GET("/:changelogId/entries/:entryId", AuthHandler(h.GetChangelogEntry))
	changelogsGroup.DELETE("/:changelogId/entries/:entryId", AuthHandler(h.DeleteChangelogEntry), hubsdk.RequireRole("ADMIN"))
	changelogsGroup.PUT("/:changelogId/entries/:entryId", AuthHandler(h.PutChangelogEntry), hubsdk.RequireRole("ADMIN"))
}
