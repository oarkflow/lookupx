package lookupx

import (
	"io"
	"io/fs"
	"mime"
	"os"
	"path"
	"strings"
	"time"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/mw/apikey"
	"github.com/oarkflow/fh/mw/bodylimit"
	"github.com/oarkflow/fh/mw/compress"
	"github.com/oarkflow/fh/mw/cors"
	"github.com/oarkflow/fh/mw/logger"
	fhmetrics "github.com/oarkflow/fh/mw/metrics"
	"github.com/oarkflow/fh/mw/ratelimiter"
	"github.com/oarkflow/fh/mw/realip"
	"github.com/oarkflow/fh/mw/recover"
	"github.com/oarkflow/fh/mw/requestid"
	"github.com/oarkflow/fh/mw/security"
	"github.com/oarkflow/fh/mw/session"
	fhstatic "github.com/oarkflow/fh/mw/static"
	fhconfig "github.com/oarkflow/fh/pkg/config"
)

// NewFHApp builds LookupX's native fh application. HTTP requests stay in fh
// contexts throughout routing and handler execution; no net/http adaptation is
// performed on the server path.
func NewFHApp(handler any) *fh.App {
	maxBodyBytes := fhMaxBodyBytes(handler)
	baseConfig := fhconfig.Config{Server: fhconfig.Server{
		SecureByDefault:          true,
		MaxRequestBodySize:       maxBodyBytes,
		MaxInFlightRequests:      5000,
		MaxGoroutines:            20_000,
		MaxHeapBytes:             "4GiB",
		MaxConnectionsPerIP:      100,
		MaxBufferedRequestBytes:  64 << 20,
		MaxBufferedResponseBytes: 64 << 20,
	}}
	loadedConfig, err := fhconfig.LoadEnvFile(".env", baseConfig, "FH")
	if err != nil {
		if !os.IsNotExist(err) {
			panic("load fh environment config: " + err.Error())
		}
		loadedConfig, err = fhconfig.ApplyEnv(baseConfig, "FH")
		if err != nil {
			panic("load fh environment variables: " + err.Error())
		}
	}
	appConfig, err := loadedConfig.AppConfig()
	if err != nil {
		panic("invalid fh environment config: " + err.Error())
	}
	appConfig.StreamRequestBody = true
	appConfig.StartupBanner.Disabled = true
	app := fh.NewWithConfig(appConfig)
	app.Use(
		recover.New(recover.Config{EnableStackTrace: false}),
		requestid.New(requestid.Config{}),
		security.New(security.Config{ContentSecurityPolicy: "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"}),
		logger.New(logger.Config{FormatName: "tiny", Writers: []io.Writer{LogBroadcastWriter()}}),
	)
	if h, ok := handler.(*MultiServer); ok {
		h.auth = newAdminAuth(h)
		if h.metrics == nil {
			h.metrics = fhmetrics.New()
		}
		app.Use(h.metrics.Middleware())
		app.Use(func(c fh.Ctx) error {
			c.Locals(adminPeerIPLocalKey, c.IP())
			return c.Next()
		})
		if len(h.auth.trustedProxyNets) > 0 {
			app.Use(realip.New(realip.Config{TrustedProxies: h.auth.trustedProxyNets}))
		}
		if h.auth.manager != nil {
			sessionMiddleware := session.New(h.auth.manager)
			app.Use(func(c fh.Ctx) error {
				if !isProtectedAPIPath(c.Path()) && !strings.HasPrefix(c.Path(), "/auth/") && !strings.HasPrefix(c.Path(), "/admin/") {
					return c.Next()
				}
				return sessionMiddleware(c)
			})
		}
		app.Use(h.auth.middleware)
	} else if auth := fhAuthMiddlewares(handler); len(auth) > 0 {
		app.Use(auth...)
	}
	if h, ok := handler.(*MultiServer); ok && len(h.CORSOrigins) > 0 {
		app.Use(cors.New(cors.Config{
			AllowOrigins: h.CORSOrigins, AllowCredentials: true,
			AllowMethods:  []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
			AllowHeaders:  []string{"Authorization", "Content-Type", "X-API-Key", "X-CSRF-Token", "Idempotency-Key", "X-Request-ID"},
			ExposeHeaders: []string{"X-Request-ID", "Retry-After", "ETag"},
		}))
	}
	if _, ok := handler.(*MultiServer); ok {
		app.Use(
			bodylimit.WithConfig(bodylimit.Config{Limit: 32 << 20, Next: isFileUploadRequest}),
			bodylimit.WithConfig(bodylimit.Config{Limit: int(maxIndexUploadBytes + (64 << 20)), Next: func(c fh.Ctx) bool { return !isFileUploadRequest(c) }}),
		)
	} else {
		app.Use(bodylimit.New(maxBodyBytes))
	}
	app.Use(
		compress.New(compress.Config{Next: func(c fh.Ctx) bool {
			return strings.HasSuffix(c.Path(), "/stream")
		}}),
	)
	switch h := handler.(type) {
	case *Server:
		registerServerRoutes(app, h)
	case *MultiServer:
		app.Post("/auth/login", ratelimiter.New(ratelimiter.Config{
			Max: 10, Window: time.Minute,
			KeyFunc: func(c fh.Ctx) string { return c.IP() },
			LimitReached: func(c fh.Ctx, _ ratelimiter.Result) error {
				return fhError(c, 429, "too many login attempts; try again later")
			},
		}), h.auth.login)
		app.Post("/auth/setup", ratelimiter.New(ratelimiter.Config{
			Max: 5, Window: time.Minute,
			KeyFunc: func(c fh.Ctx) string { return c.IP() },
			LimitReached: func(c fh.Ctx, _ ratelimiter.Result) error {
				return fhError(c, 429, "too many setup attempts; try again later")
			},
		}), h.auth.setup)
		app.Get("/auth/session", h.auth.status)
		app.Post("/auth/logout", h.auth.logout)
		app.Post("/auth/password", h.auth.changePassword)
		registerMultiServerRoutes(app, h)
		registerAdminRoutes(app, h)
		registerPprofRoutes(app, h)
		if h.WebDir != "" {
			app.Get("/*", fhstatic.New(h.WebDir, fhstatic.Config{
				Root: h.WebDir, Index: "index.html", CacheControl: "no-cache",
				ETag: true, LastModified: true,
			}))
		} else if h.WebFS != nil {
			app.Get("/*", embeddedWebHandler(h.WebFS))
		} else {
			root := defaultWebDir()
			app.Get("/*", fhstatic.New(root, fhstatic.Config{
				Root: root, Index: "index.html", CacheControl: "no-cache",
				ETag: true, LastModified: true,
			}))
		}
	default:
		app.Get("/*path", func(c fh.Ctx) error { return c.Status(404).SendString("404 page not found\n") })
	}
	return app
}

func defaultWebDir() string {
	for _, root := range []string{"web", "../web"} {
		if info, err := os.Stat(root); err == nil && info.IsDir() {
			return root
		}
	}
	return "web"
}

func fhMaxBodyBytes(handler any) int {
	if server, ok := handler.(*Server); ok && server.Index != nil && server.Index.cfg.MaxRequestBytes > 0 {
		return int(server.Index.cfg.MaxRequestBytes)
	}
	if _, ok := handler.(*MultiServer); ok {
		return int(maxIndexUploadBytes + (64 << 20))
	}
	return 32 << 20
}

func fhAuthMiddlewares(handler any) []fh.HandlerFunc {
	var keys []string
	switch h := handler.(type) {
	case *MultiServer:
		if h == nil || h.Manager == nil {
			return nil
		}
		keys = h.APIKeys
	case *Server:
		if h == nil || h.Index == nil {
			return nil
		}
		gate := h.requestGateFH
		if len(h.Index.cfg.APIKeys) == 0 {
			// No API keys configured means this single-index server is
			// intentionally open, matching the MultiServer "disabled" state in
			// newAdminAuth; it must not deny every request.
			return []fh.HandlerFunc{gate}
		}
		keys = h.Index.cfg.APIKeys
		return append([]fh.HandlerFunc{gate}, fhAPIKeyMiddlewares(keys)...)
	}
	return fhAPIKeyMiddlewares(keys)
}

func fhAPIKeyMiddlewares(keys []string) []fh.HandlerFunc {
	if len(keys) == 0 {
		return nil
	}
	unauthorized := func(c fh.Ctx) error { return fhError(c, 401, "unauthorized") }
	xAPIKey := apikey.New(apikey.Config{
		Header: "X-API-Key", Keys: keys, Error: unauthorized,
		Next: func(c fh.Ctx) bool {
			return c.Get("X-API-Key") == "" || strings.HasPrefix(c.Get("Authorization"), "Bearer ")
		},
	})
	bearer := apikey.New(apikey.Config{
		Header: "Authorization", Error: unauthorized,
		Lookup: func(_ fh.Ctx, value string) bool {
			if !strings.HasPrefix(value, "Bearer ") {
				return false
			}
			value = strings.TrimPrefix(value, "Bearer ")
			for _, allowed := range keys {
				if constantTimeStringEqual(allowed, value) {
					return true
				}
			}
			return false
		},
		Next: func(c fh.Ctx) bool {
			return !strings.HasPrefix(c.Get("Authorization"), "Bearer ") && c.Get("X-API-Key") != ""
		},
	})
	return []fh.HandlerFunc{xAPIKey, bearer}
}

func isFileUploadRequest(c fh.Ctx) bool {
	return c.Method() == "POST" && strings.HasSuffix(c.Path(), "/reload-file")
}

// embeddedWebHandler serves the embedded console (fs rooted at web/).
func embeddedWebHandler(webFS fs.FS) fh.HandlerFunc {
	return func(c fh.Ctx) error {
		name := path.Clean("/" + strings.TrimPrefix(c.Path(), "/"))
		name = strings.TrimPrefix(name, "/")
		if name == "" || name == "." {
			name = "index.html"
		}
		if strings.HasPrefix(name, "../") || strings.Contains(name, "/../") {
			return fhError(c, 404, "not found")
		}
		data, err := fs.ReadFile(webFS, name)
		if err != nil {
			// SPA fallback for extensionless paths.
			if path.Ext(name) == "" {
				data, err = fs.ReadFile(webFS, "index.html")
				name = "index.html"
			}
			if err != nil {
				return fhError(c, 404, "not found")
			}
		}
		contentType := mime.TypeByExtension(path.Ext(name))
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		c.Set("Cache-Control", "no-cache")
		c.Type(contentType)
		return c.Send(data)
	}
}
