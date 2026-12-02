package server

import (
	"fmt"
	"net/http"
	"strings"

	json "github.com/bytedance/sonic"

	"github.com/sirrobot01/decypharr/internal/config"
)

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check if setup is needed
		cfg := config.Get()
		if !cfg.UseAuth {
			next.ServeHTTP(w, r)
			return
		}

		isAPI := s.isAPIRequest(r)

		if cfg.NeedsAuth() {
			if isAPI {
				s.sendJSONError(w, "Authentication setup required", http.StatusUnauthorized)
			} else {
				http.Redirect(w, r, s.urlPath("/register"), http.StatusSeeOther)
			}
			return
		}

		// Check for API token first
		if s.isValidAPIToken(r) {
			next.ServeHTTP(w, r)
			return
		}

		// Fall back to session authentication
		session, err := s.cookie.Get(r, "auth-session")
		auth, ok := session.Values["authenticated"].(bool)
		version, hasVersion := session.Values["auth_version"].(string)
		currentAuth := cfg.GetAuth()

		if err != nil || !ok || !auth || !hasVersion || currentAuth == nil || version != currentAuth.SessionVersion {
			if isAPI {
				s.sendJSONError(w, "Authentication required. Please provide a valid API token in the Authorization header (Bearer <token>) or authenticate via session cookies.", http.StatusUnauthorized)
			} else {
				http.Redirect(w, r, s.urlPath("/login"), http.StatusSeeOther)
			}
			return
		}

		next.ServeHTTP(w, r)
	})
}

// isAPIRequest reports whether an authentication failure should be returned as
// JSON instead of redirecting the caller to the login page.
func (s *Server) isAPIRequest(r *http.Request) bool {
	path := s.routePath(r.URL.Path)
	return strings.HasPrefix(path, "/api/") || strings.HasPrefix(path, "/webhooks/")
}

func (s *Server) routePath(path string) string {
	base := strings.TrimSuffix(s.urlBase, "/")
	if path == base || strings.HasPrefix(path, base+"/") {
		return strings.TrimPrefix(path, base)
	}
	return path
}

func (s *Server) urlPath(path string) string {
	return strings.TrimSuffix(s.urlBase, "/") + path
}

// sendJSONError sends a JSON error response
func (s *Server) sendJSONError(w http.ResponseWriter, message string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	err := json.ConfigDefault.NewEncoder(w).Encode(map[string]any{
		"error":  message,
		"status": statusCode,
	})
	if err != nil {
		return
	}
}

// setupRedirectMiddleware redirects to /setup if setup is not completed
func (s *Server) setupRedirectMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := config.Get()

		// These are the only routes the wizard needs: it renders at /setup,
		// loads its assets and /version, reads /api/config and posts
		// /api/setup/complete. Anything else (including /login and /register)
		// waits for setup, so a half-configured instance never exposes the app.
		path := s.routePath(r.URL.Path)
		exact := strings.TrimSuffix(path, "/")
		if exact == "/setup" || exact == "/version" || exact == "/api/config" ||
			exact == "/api/setup/complete" ||
			strings.HasPrefix(path, "/assets/") || strings.HasPrefix(path, "/images/") {
			next.ServeHTTP(w, r)
			return
		}

		// Check if setup is completed
		if err := cfg.SetupComplete(); err != nil {
			isAPI := s.isAPIRequest(r)
			if isAPI {
				s.sendJSONError(w, fmt.Sprintf("[error] %s Setup wizard must be completed first. Please visit %s", err, s.urlPath("/setup")), http.StatusServiceUnavailable)
			} else {
				http.Redirect(w, r, s.urlPath("/setup"), http.StatusSeeOther)
			}
			return
		}

		next.ServeHTTP(w, r)
	})
}
