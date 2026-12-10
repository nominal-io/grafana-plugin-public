package plugin

// Per-user Nominal sign-in through Nominal auth's OAuth endpoints.
// Tokens live in plugin memory, so sign-ins are lost on plugin restart and are not shared across
// Grafana replicas.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	sdkconfig "github.com/grafana/grafana-plugin-sdk-go/config"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
)

var (
	errSignInRequired = errors.New("sign in to Nominal to query this data source")
	errNoGrafanaUser  = errors.New("a Grafana login is required to query this data source")
	errRefreshFailed  = errors.New("could not refresh the Nominal sign-in, try again")
	errOAuthAlerting  = errors.New("Alert rules can't use a data source with Nominal sign-in. Use an API key data source for alerting.")
)

// credentialErrorStatus is the HTTP status for a failure of applyOAuthCredential. Only 401 tells the panel that
// signing in to Nominal will help.
func credentialErrorStatus(err error) int {
	switch {
	case errors.Is(err, errSignInRequired):
		return http.StatusUnauthorized
	case errors.Is(err, errNoGrafanaUser):
		return http.StatusForbidden
	case errors.Is(err, errOAuthAlerting):
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

type oauthSession struct {
	mu           sync.Mutex
	accessToken  string
	refreshToken string
	expiry       time.Time
}

func (s *oauthSession) updateAccessToken(tokens *nominalAuthTokenResponse) {
	s.accessToken = tokens.AccessToken
	if tokens.RefreshToken != "" {
		s.refreshToken = tokens.RefreshToken
	}
	s.expiry = time.Now().Add(time.Duration(tokens.ExpiresIn) * time.Second)
}

type oauthPendingLogin struct {
	verifier    string
	redirectURI string
	user        string
	expiry      time.Time
	// returnTo is the browser URL to redirect to after the OAuth handshake.
	returnTo string
}

// sessionStore holds one data source instance's sign-ins. Grafana rebuilds the instance on a settings
// change, which signs every user out.
type sessionStore struct {
	mu       sync.Mutex
	sessions map[string]*oauthSession
	pending  map[string]oauthPendingLogin
}

func newSessionStore() *sessionStore {
	return &sessionStore{sessions: map[string]*oauthSession{}, pending: map[string]oauthPendingLogin{}}
}

func (s *sessionStore) getSession(key string) *oauthSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[key]
}

func (s *sessionStore) putSession(key string, session *oauthSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions[key] = session
}

func (s *sessionStore) deleteSession(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, key)
}

func (s *sessionStore) addPendingLogin(state string, pending oauthPendingLogin) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, p := range s.pending {
		if now.After(p.expiry) {
			delete(s.pending, k)
		}
	}
	s.pending[state] = pending
}

// popPendingLogin returns and removes the login started with state, so each state is single use.
func (s *sessionStore) popPendingLogin(state string) (oauthPendingLogin, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending, ok := s.pending[state]
	delete(s.pending, state)
	if !ok || time.Now().After(pending.expiry) {
		return oauthPendingLogin{}, false
	}
	return pending, true
}

type grafanaUserKey struct{}

// withGrafanaUser identifies the Grafana user by org and login from the plugin context, which Grafana fills
// from its own session, and by the identifier claim of the ID token in X-Grafana-Id, the user's UID. The UID
// keeps a user who later takes over a freed login from inheriting the old session. Requests without a login or
// an identifier, such as anonymous viewers, get no user.
//
// The token's signature is not checked and on resource calls the header can carry the browser's value, so the
// identifier only narrows the caller's own key: the login always comes from the plugin context.
func withGrafanaUser(ctx context.Context, pCtx backend.PluginContext, idToken string) context.Context {
	var claims struct {
		Identifier string `json:"identifier"`
	}
	if pCtx.User == nil || pCtx.User.Login == "" || !jwtClaims(idToken, &claims) || claims.Identifier == "" {
		return ctx
	}
	user := fmt.Sprintf("%d\x00%s\x00%s", pCtx.OrgID, pCtx.User.Login, claims.Identifier)
	return context.WithValue(ctx, grafanaUserKey{}, user)
}

// jwtClaims decodes a JWT's payload into claims without verifying its signature.
func jwtClaims(token string, claims any) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	return err == nil && json.Unmarshal(payload, claims) == nil
}

// oauthUser is the Grafana user that Nominal sign-ins are keyed on, or "" without a login.
func oauthUser(ctx context.Context) string {
	user, _ := ctx.Value(grafanaUserKey{}).(string)
	return user
}

// cacheScope is the part of a cache key that keeps one user's cached Nominal responses from another's.
// Every ttlCache call takes one, so a cache cannot be read or written without choosing its scope.
type cacheScope struct{ prefix string }

func (s cacheScope) key(key string) string { return s.prefix + key }

// newCacheScope scopes cached responses to the request's credential. With an API key every user shares
// it, so the scope is empty. With Nominal sign-in it is the Grafana user and the Nominal user the access
// token was issued to: its sub, the user RID. A token without one gets entries of its own, keyed by its hash.
// config must already carry the request's credential (applyOAuthCredential).
func newCacheScope(ctx context.Context, config *models.PluginSettings) cacheScope {
	if !config.UsesOAuth() {
		return cacheScope{}
	}
	var claims struct {
		Sub string `json:"sub"`
	}
	if !jwtClaims(config.Secrets.AuthToken, &claims) || claims.Sub == "" {
		hash := sha256.Sum256([]byte(config.Secrets.AuthToken))
		claims.Sub = hex.EncodeToString(hash[:])
	}
	return cacheScope{prefix: oauthUser(ctx) + "\x00" + claims.Sub + "\x00"}
}

func (d *Datasource) applyOAuthCredential(ctx context.Context, config *models.PluginSettings) error {
	if !config.UsesOAuth() {
		return nil
	}
	token, err := d.getAccessToken(ctx, config)
	if err != nil {
		return err
	}
	config.Secrets.AuthToken = token
	return nil
}

// dropRejectedSession ends the user's Nominal sign-in after a 401, which means Nominal no longer accepts their
// access token. oauth/status then reports them signed out, and the query editor offers sign-in again.
func (d *Datasource) dropRejectedSession(ctx context.Context, status int) {
	if user := oauthUser(ctx); status == http.StatusUnauthorized && user != "" {
		d.oauthSessions.deleteSession(user)
	}
}

func (d *Datasource) getAccessToken(ctx context.Context, config *models.PluginSettings) (string, error) {
	user := oauthUser(ctx)
	if user == "" {
		return "", errNoGrafanaUser
	}
	session := d.oauthSessions.getSession(user)
	if session == nil {
		return "", errSignInRequired
	}

	session.mu.Lock()
	defer session.mu.Unlock()
	if time.Until(session.expiry) > time.Minute {
		return session.accessToken, nil
	}
	if session.refreshToken == "" {
		return "", errSignInRequired
	}
	// A cancelled panel query must not discard the refresh token Nominal auth rotated.
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	tokens, err := d.nominalAuthToken(refreshCtx, config, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {session.refreshToken},
		"client_id":     {config.OAuthClientID},
	})
	if err != nil {
		log.DefaultLogger.FromContext(ctx).Warn("Nominal token refresh failed", "error", err)
		var authErr *nominalAuthError
		if errors.As(err, &authErr) && authErr.isInvalidGrant() {
			d.oauthSessions.deleteSession(user)
			return "", errSignInRequired
		}
		return "", errRefreshFailed
	}
	session.updateAccessToken(tokens)
	return session.accessToken, nil
}

// nominalAuthError carries the status and OAuth error code of a failed token request.
// The response body stays out of it so it cannot reach logs or users.
type nominalAuthError struct {
	status int
	code   string
}

var oauthErrorCodePattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

// oauthErrorCode returns value when it looks like an OAuth error code, so that arbitrary text
// from a response or a callback URL is never logged or shown.
func oauthErrorCode(value string) string {
	if oauthErrorCodePattern.MatchString(value) {
		return value
	}
	return ""
}

func newNominalAuthError(status int, body []byte) *nominalAuthError {
	var parsed struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &parsed) != nil {
		return &nominalAuthError{status: status}
	}
	return &nominalAuthError{status: status, code: oauthErrorCode(parsed.Error)}
}

func (e *nominalAuthError) isInvalidGrant() bool {
	return e.status == http.StatusBadRequest && e.code == "invalid_grant"
}

func (e *nominalAuthError) Error() string {
	if e.code == "" {
		return fmt.Sprintf("Nominal auth token endpoint returned %d", e.status)
	}
	return fmt.Sprintf("Nominal auth token endpoint returned %d (%s)", e.status, e.code)
}

type nominalAuthTokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int64  `json:"expires_in"`
}

func oauthOrigin(config *models.PluginSettings) (string, error) {
	baseURL := config.GetAPIBaseURL()
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return "", errors.New("OAuth sign-in needs an https Nominal API URL")
	}
	return parsed.Scheme + "://" + parsed.Host, nil
}

// nominalAuthToken calls /oauth/v1/token with either grant.
func (d *Datasource) nominalAuthToken(ctx context.Context, config *models.PluginSettings, form url.Values) (*nominalAuthTokenResponse, error) {
	origin, err := oauthOrigin(config)
	if err != nil {
		return nil, err
	}
	if config.Secrets.OAuthClientSecret != "" {
		form.Set("client_secret", config.Secrets.OAuthClientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/oauth/v1/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := d.resourceHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, newNominalAuthError(resp.StatusCode, body)
	}
	var tokens nominalAuthTokenResponse
	if err := json.Unmarshal(body, &tokens); err != nil {
		return nil, fmt.Errorf("could not parse Nominal auth token response: %w", err)
	}
	if tokens.AccessToken == "" {
		return nil, errors.New("Nominal auth token response has no access_token")
	}
	return &tokens, nil
}

// checkOAuthClient checks the client ID and secret without a signed-in user: Nominal auth
// authenticates the client before rejecting the made-up refresh token.
func (d *Datasource) checkOAuthClient(ctx context.Context, config *models.PluginSettings) *backend.CheckHealthResult {
	if config.OAuthClientID == "" {
		return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: "OAuth Client ID is required"}
	}
	_, err := d.nominalAuthToken(ctx, config, url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {"health-check"},
		"client_id":     {config.OAuthClientID},
	})
	var authErr *nominalAuthError
	switch {
	case errors.As(err, &authErr) && authErr.status == http.StatusUnauthorized:
		return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: "Nominal rejected the OAuth Client ID or Client Secret"}
	case errors.As(err, &authErr) && authErr.isInvalidGrant():
		return &backend.CheckHealthResult{Status: backend.HealthStatusOk, Message: "OAuth client is configured. Each user signs in to Nominal from a panel."}
	default:
		log.DefaultLogger.FromContext(ctx).Warn("OAuth client check failed", "error", err)
		return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: fmt.Sprintf("Could not verify the OAuth client with Nominal: %v", err)}
	}
}

func buildRedirectURI(ctx context.Context, datasourceUID string) (string, error) {
	cfg := sdkconfig.GrafanaConfigFromContext(ctx)
	if cfg == nil {
		return "", errors.New("grafana config is unavailable")
	}
	appURL, err := cfg.AppURL()
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(appURL, "/") + "/api/datasources/uid/" + url.PathEscape(datasourceUID) + "/resources/oauth/callback", nil
}

func randomURLToken() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// The sign-in redirect and callback are browser navigations, which cannot ask Grafana to skip its resource
// cache, and their responses belong to one user. These responses therefore forbid caching themselves.
const noStore = "no-store"

func textResponse(sender backend.CallResourceResponseSender, status int, message string) error {
	return sender.Send(&backend.CallResourceResponse{
		Status:  status,
		Headers: map[string][]string{"Content-Type": {"text/plain; charset=utf-8"}, "Cache-Control": {noStore}},
		Body:    []byte(message),
	})
}

// handleOAuthStart builds the /oauth/v1/authorize URL for the UI to open in a popup.
func (h *NominalResourceHandler) handleOAuthStart(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	authorizeURL, status, err := h.beginOAuthSignIn(ctx, "")
	if err != nil {
		return jsonErrorResponse(sender, status, err.Error())
	}
	return jsonMarshalResponse(sender, http.StatusOK, map[string]string{"authorizeUrl": authorizeURL})
}

// handleOAuthLogin is a GET version of handleOAuthStart for panels: a panel notice can only link to a URL, so
// this redirects the browser to Nominal sign-in instead of returning the URL, and back to returnTo once signed in.
func (h *NominalResourceHandler) handleOAuthLogin(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if req.Method != http.MethodGet {
		return textResponse(sender, http.StatusMethodNotAllowed, "Method not allowed")
	}
	var returnTo string
	if parsed, err := url.Parse(req.URL); err == nil {
		returnTo = parsed.Query().Get("returnTo")
	}
	if !isGrafanaPath(returnTo) {
		return textResponse(sender, http.StatusBadRequest, "returnTo must be a Grafana path")
	}
	authorizeURL, status, err := h.beginOAuthSignIn(ctx, returnTo)
	if err != nil {
		return textResponse(sender, status, err.Error())
	}
	return redirectResponse(sender, authorizeURL)
}

func isGrafanaPath(returnTo string) bool {
	return strings.HasPrefix(returnTo, "/") && !strings.HasPrefix(returnTo, "//") && !strings.HasPrefix(returnTo, "/\\") &&
		!strings.ContainsFunc(returnTo, unicode.IsControl)
}

func callbackErrorResponse(sender backend.CallResourceResponseSender, status int, message, returnTo string) error {
	if returnTo == "" {
		return textResponse(sender, status, message)
	}
	return sender.Send(&backend.CallResourceResponse{
		Status:  status,
		Headers: map[string][]string{"Content-Type": {"text/html; charset=utf-8"}, "Cache-Control": {noStore}},
		Body:    []byte(`<!doctype html><meta charset="utf-8"><p>` + html.EscapeString(message) + `</p><p><a href="` + html.EscapeString(returnTo) + `">Back to where you were</a></p>`),
	})
}

func redirectResponse(sender backend.CallResourceResponseSender, location string) error {
	return sender.Send(&backend.CallResourceResponse{Status: http.StatusFound, Headers: map[string][]string{"Location": {location}, "Cache-Control": {noStore}}})
}

func (h *NominalResourceHandler) beginOAuthSignIn(ctx context.Context, returnTo string) (string, int, error) {
	config, err := models.LoadPluginSettings(h.datasource.settings)
	if err != nil || !config.UsesOAuth() || config.OAuthClientID == "" {
		return "", http.StatusBadRequest, errors.New("OAuth sign-in is not configured for this data source")
	}
	origin, err := oauthOrigin(config)
	if err != nil {
		return "", http.StatusBadRequest, err
	}
	user := oauthUser(ctx)
	if user == "" {
		return "", http.StatusForbidden, errors.New("Sign in to Grafana first: anonymous viewers can't sign in to Nominal")
	}
	redirectURI, err := buildRedirectURI(ctx, h.datasource.settings.UID)
	if err != nil {
		log.DefaultLogger.FromContext(ctx).Error("Could not build OAuth redirect URI", "error", err)
		return "", http.StatusInternalServerError, errors.New("Could not build the sign-in redirect URI")
	}

	state, verifier := randomURLToken(), randomURLToken()
	challenge := sha256.Sum256([]byte(verifier))
	h.datasource.oauthSessions.addPendingLogin(state, oauthPendingLogin{
		verifier:    verifier,
		redirectURI: redirectURI,
		user:        user,
		expiry:      time.Now().Add(10 * time.Minute),
		returnTo:    returnTo,
	})
	return origin + "/oauth/v1/authorize?" + url.Values{
		"client_id":             {config.OAuthClientID},
		"redirect_uri":          {redirectURI},
		"response_type":         {"code"},
		"state":                 {state},
		"code_challenge":        {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}.Encode(), http.StatusOK, nil
}

// handleOAuthCallback handles the redirect back from Nominal after the user signs in to the IdP.
func (h *NominalResourceHandler) handleOAuthCallback(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if req.Method != http.MethodGet {
		return textResponse(sender, http.StatusMethodNotAllowed, "Method not allowed")
	}
	var params url.Values
	if parsed, err := url.Parse(req.URL); err == nil {
		params = parsed.Query()
	}
	user := oauthUser(ctx)
	pending, ok := h.datasource.oauthSessions.popPendingLogin(params.Get("state"))
	if !ok || user == "" || pending.user != user {
		return textResponse(sender, http.StatusBadRequest, "This sign-in expired or was started by a different Grafana user. Close this window and try again.")
	}
	if oauthErr := params.Get("error"); oauthErr != "" {
		message := "Nominal sign-in failed"
		if code := oauthErrorCode(oauthErr); code != "" {
			message += ": " + code
		}
		return callbackErrorResponse(sender, http.StatusBadRequest, message, pending.returnTo)
	}
	if params.Get("code") == "" {
		return callbackErrorResponse(sender, http.StatusBadRequest, "Nominal sign-in returned no authorization code", pending.returnTo)
	}
	config, err := models.LoadPluginSettings(h.datasource.settings)
	if err != nil {
		return textResponse(sender, http.StatusInternalServerError, "Failed to load data source settings")
	}
	tokens, err := h.datasource.nominalAuthToken(ctx, config, url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {params.Get("code")},
		"redirect_uri":  {pending.redirectURI},
		"client_id":     {config.OAuthClientID},
		"code_verifier": {pending.verifier},
	})
	if err != nil {
		log.DefaultLogger.FromContext(ctx).Error("Nominal authorization code exchange failed", "error", err)
		message := "Nominal sign-in failed while exchanging the authorization code."
		if pending.returnTo == "" {
			message += " Close this window and try again."
		}
		return callbackErrorResponse(withErrorSource(sender, backend.ErrorSourceDownstream), http.StatusBadGateway, message, pending.returnTo)
	}
	session := &oauthSession{}
	session.updateAccessToken(tokens)
	h.datasource.oauthSessions.putSession(user, session)
	if pending.returnTo != "" {
		return redirectResponse(sender, pending.returnTo)
	}
	return textResponse(sender, http.StatusOK, "Signed in to Nominal. You can close this window.")
}

func (h *NominalResourceHandler) handleOAuthStatus(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	config, err := models.LoadPluginSettings(h.datasource.settings)
	if err != nil {
		return jsonErrorResponse(sender, http.StatusInternalServerError, "Failed to load settings")
	}
	signedIn := !config.UsesOAuth()
	if !signedIn {
		_, tokenErr := h.datasource.getAccessToken(ctx, config)
		signedIn = tokenErr == nil
	}
	return jsonMarshalResponse(sender, http.StatusOK, map[string]bool{"signedIn": signedIn})
}

func (h *NominalResourceHandler) handleOAuthLogout(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	if ok, err := requirePost(req, sender); !ok {
		return err
	}
	if user := oauthUser(ctx); user != "" {
		h.datasource.oauthSessions.deleteSession(user)
	}
	return jsonMarshalResponse(sender, http.StatusOK, map[string]bool{"signedIn": false})
}
