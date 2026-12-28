package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	sdkhttpclient "github.com/grafana/grafana-plugin-sdk-go/backend/httpclient"
	"github.com/grafana/grafana-plugin-sdk-go/backend/instancemgmt"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
	"github.com/nominal-io/grafana-plugin-public/pkg/models"
	"github.com/nominal-io/nominal-api-go/api/rids"
	authapi "github.com/nominal-io/nominal-api-go/authentication/api"
	"github.com/nominal-io/nominal-api-go/io/nominal/event"
	computeapi "github.com/nominal-io/nominal-api-go/scout/compute/api"
	computeapi1 "github.com/nominal-io/nominal-api-go/scout/compute/api1"
	datasourceservice "github.com/nominal-io/nominal-api-go/scout/datasource"
	"github.com/nominal-io/nominal-api-go/scout/metadata"
	tagapi "github.com/nominal-io/nominal-api-go/scout/tag/api"
	workspaceapi "github.com/nominal-io/nominal-api-go/security/api/workspace"
	"github.com/nominal-io/nominal-api-go/timeseries/channelmetadata"
	computev1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/compute/v1"
	datasetsv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/datasets/v1"
	runv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/run/v1"
	sqlv1 "github.com/nominal-io/nominal-api-protos-go/nominal/protos/sql/v1"
	conjurehttpclient "github.com/palantir/conjure-go-runtime/v2/conjure-go-client/httpclient"
	"github.com/palantir/pkg/bearertoken"
	"github.com/palantir/pkg/rid"
	"github.com/palantir/pkg/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Make sure Datasource implements required interfaces. This is important to do
// since otherwise we will only get a not implemented error response from plugin in
// runtime. In this example datasource instance implements backend.QueryDataHandler,
// backend.CheckHealthHandler interfaces. Plugin should not implement all these
// interfaces - only those which are required for a particular task.
var (
	_ backend.QueryDataHandler      = (*Datasource)(nil)
	_ backend.CheckHealthHandler    = (*Datasource)(nil)
	_ backend.CallResourceHandler   = (*Datasource)(nil)
	_ instancemgmt.InstanceDisposer = (*Datasource)(nil)
)

// maxBatchComputeSubrequests is the most queries one compute call carries. At the 10,000 point cap
// with all 7 aggregations, 50 unsplit queries measured about 41 MB of response.
const maxBatchComputeSubrequests = 50

// maxComputeCallsInFlight is how many compute calls of one request run at once. Measured on a
// 200-query panel, four calls of 50 at once took about as long, and as much plugin memory, as one
// call of 200, so large panels keep the latency and memory they had with 300-query calls.
const maxComputeCallsInFlight = 4

// defaultAPIBaseURL is the fallback Nominal API base URL when none is configured.
const defaultAPIBaseURL = "https://api.gov.nominal.io/api"

// resourceRequestTimeout bounds each Nominal API call a resource route makes.
const resourceRequestTimeout = 30 * time.Second

// NewDatasource creates a new datasource instance.
func NewDatasource(ctx context.Context, settings backend.DataSourceInstanceSettings) (instancemgmt.Instance, error) {
	config, err := models.LoadPluginSettings(settings)
	if err != nil {
		return nil, fmt.Errorf("failed to load plugin settings: %v", err)
	}

	workspaceRid, err := parseWorkspaceRid(config.WorkspaceRid)
	if err != nil {
		return nil, err
	}

	baseURL := config.GetAPIBaseURL()
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	// Use the base URL as-is since it should already include the full path
	baseURL = strings.TrimSuffix(baseURL, "/")

	// Use Grafana's SDK-managed HTTP client for direct HTTP requests from the plugin.
	httpClientOpts, err := settings.HTTPClientOptions(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to build HTTP client options: %v", err)
	}

	resourceHTTPClient, err := sdkhttpclient.New(httpClientOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource HTTP client: %v", err)
	}
	resourceHTTPClient.Timeout = resourceRequestTimeout
	resourceHTTPClient.Transport = newUserAgentTransport(resourceHTTPClient.Transport)

	// Generated Conjure clients still require their own client type, so keep this
	// wrapper for those service integrations.
	conjureClient, err := newConjureClient(baseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to create conjure HTTP client: %v", err)
	}
	// Log queries, and compute on a local server without gRPC compute, still use this client.
	// Compute enforces its own deadline through the request context, which the retrier
	// does not retry past. The client timeout stays above it so it never fires first.
	computeClient, err := newConjureClient(baseURL, conjurehttpclient.WithHTTPTimeout(2*computeQueryTimeout))
	if err != nil {
		return nil, fmt.Errorf("failed to create conjure compute HTTP client: %v", err)
	}

	// A base URL gRPC cannot use (for example plain http) must not break the Conjure-backed
	// features, so the features that need gRPC each report it when they are used.
	userAgent := formatUserAgent(userAgentComponentsFromPluginContext(backend.PluginConfigFromContext(ctx)))
	grpcConn, err := dialNominalGRPC(baseURL, userAgent)
	if err != nil {
		log.DefaultLogger.FromContext(ctx).Warn("Compute and SQL queries, datasets, runs and samples are unavailable for this data source", "error", err)
	}

	ds := &Datasource{
		settings:            settings,
		resourceHTTPClient:  resourceHTTPClient,
		authService:         authapi.NewAuthenticationServiceV2Client(conjureClient),
		computeService:      computeapi1.NewComputeServiceClient(computeClient),
		datasourceService:   datasourceservice.NewDataSourceServiceClient(conjureClient),
		channelMetadata:     channelmetadata.NewChannelMetadataServiceClient(conjureClient),
		workspaceService:    workspaceapi.NewWorkspaceServiceClient(conjureClient),
		eventService:        event.NewEventServiceClient(conjureClient),
		metadataService:     metadata.NewResourceMetadataServiceClient(conjureClient),
		tagSearchService:    tagapi.NewTagSearchServiceClient(conjureClient),
		workspaceRid:        workspaceRid,
		usesOAuth:           config.UsesOAuth(),
		oauthSessions:       newSessionStore(),
		defaultSQLWorkspace: newTTLCache[string](catalogCacheTTL),
		runCache:            newTTLCache[*runItem](runCacheTTL),
		arrayLengths:        newTTLCache[*int](arrayLengthTTL),
		splitGroupCounts:    newTTLCache[int](catalogCacheTTL),
		grpcConn:            grpcConn,
		grpcErr:             err,
		loopbackHTTP:        isLoopbackHTTP(baseURL),
	}
	if grpcConn != nil {
		ds.sqlService = sqlv1.NewSqlServiceClient(grpcConn)
		ds.datasetService = datasetsv1.NewDatasetServiceClient(grpcConn)
		ds.runService = runv1.NewRunServiceClient(grpcConn)
		ds.computeGRPC = computev1.NewComputeServiceClient(grpcConn)
	}
	ds.nominalCatalog = newNominalCatalog(ds.resourceHTTPClient, ds.datasourceService, ds.channelMetadata)
	ds.templateVariableCatalog = newTemplateVariableCatalog(ds.nominalCatalog)

	return ds, nil
}

// computeQueryTimeout bounds one batch compute call. Zero Datasource.computeTimeout means this value.
const computeQueryTimeout = 60 * time.Second

func newConjureClient(baseURL string, params ...conjurehttpclient.ClientParam) (conjurehttpclient.Client, error) {
	return conjurehttpclient.NewClient(append([]conjurehttpclient.ClientParam{
		conjurehttpclient.WithBaseURLs([]string{baseURL}),
		conjurehttpclient.WithMiddleware(userAgentMiddleware()),
	}, params...)...)
}

// Datasource is the Nominal datasource implementation
type Datasource struct {
	settings          backend.DataSourceInstanceSettings
	authService       authapi.AuthenticationServiceV2Client
	computeService    computeapi1.ComputeServiceClient
	datasourceService datasourceservice.DataSourceServiceClient
	channelMetadata   channelmetadata.ChannelMetadataServiceClient
	workspaceService  workspaceapi.WorkspaceServiceClient
	eventService      event.EventServiceClient
	metadataService   metadata.ResourceMetadataServiceClient
	tagSearchService  tagapi.TagSearchServiceClient

	workspaceRid   *rids.WorkspaceRid
	usesOAuth      bool
	sqlService     sqlv1.SqlServiceClient
	datasetService datasetsv1.DatasetServiceClient
	runService     runv1.RunServiceClient
	// computeGRPC serves every compute query but log queries, and samples.
	computeGRPC computev1.ComputeServiceClient
	// loopbackHTTP is set for an http base URL on a loopback IP address, such as Nominal Desktop.
	loopbackHTTP bool
	// conjureComputeUntil is when, in Unix nanoseconds, compute calls go back to gRPC after a local
	// server answered gRPC compute as Unimplemented.
	conjureComputeUntil atomic.Int64
	// runCache holds runs by RID, or by user and RID in OAuth mode. A run that does not exist is cached as nil.
	runCache *ttlCache[*runItem]
	// arrayLengths holds the latest length of array channels that whole-array queries read.
	arrayLengths *ttlCache[*int]
	// splitGroupCounts holds how many groups split queries return, for their size check.
	splitGroupCounts *ttlCache[int]
	grpcConn         *grpc.ClientConn
	// grpcErr says why grpcConn is nil.
	grpcErr error
	// defaultSQLWorkspace caches the default workspace of the API key, or of each user in OAuth mode,
	// when no Workspace RID is set.
	defaultSQLWorkspace *ttlCache[string]

	resourceHTTPClient *http.Client
	oauthSessions      *sessionStore

	// Built once during construction. Every query shares these instances, so
	// their caches are shared too.
	nominalCatalog          *NominalCatalog
	templateVariableCatalog *TemplateVariableCatalog

	kill killCoalescer

	// computeTimeout overrides computeQueryTimeout when set.
	computeTimeout time.Duration
}

func (d *Datasource) computeDeadline() time.Duration {
	if d.computeTimeout > 0 {
		return d.computeTimeout
	}
	return computeQueryTimeout
}

// sendBatchKill sends one best-effort batch without logging sensitive values.
func (d *Datasource) sendBatchKill(ctx context.Context, target killTarget, ids []uuid.UUID) {
	ctx = contextWithUserAgentComponents(ctx, target.ua)
	err := d.computeService.BatchKillRequests(ctx, target.token, computeapi.BatchKillRequestsRequest{RequestIds: ids})
	if err != nil {
		logErrorWithConjureFields("BatchKillRequests failed", err, "count", len(ids))
		return
	}
	log.DefaultLogger.Debug("BatchKillRequests flushed", "count", len(ids))
}

// enqueueKill queues a kill for this datasource's own sender. The coalescer
// takes the sender per call, so binding it here is what keeps a bare
// Datasource literal safe: there is no wiring to forget.
func (d *Datasource) enqueueKill(id uuid.UUID, target killTarget) {
	d.kill.enqueue(d.sendBatchKill, id, target)
}

// Dispose here tells plugin SDK that plugin wants to clean up resources when a new instance
// created. As soon as datasource settings change detected by SDK old datasource instance will
// be disposed and a new one will be created using the NewDatasource factory function.
func (d *Datasource) Dispose() {
	if d.resourceHTTPClient != nil {
		d.resourceHTTPClient.CloseIdleConnections()
	}
	if d.grpcConn != nil {
		// Let SQL queries still running on this replaced instance finish.
		time.AfterFunc(sqlServiceTimeLimit, func() { _ = d.grpcConn.Close() })
	}
}

// QueryData handles multiple queries and returns multiple responses.
// req contains the queries []DataQuery (where each query contains RefID as a unique identifier).
// The QueryDataResponse contains a map of RefID to the response for each query, and each response
// contains Frames ([]*Frame).
//
// Query execution itself lives behind NominalQueryExecution so Datasource stays
// focused on Grafana setup, settings loading, and plugin lifecycle concerns.
func (d *Datasource) QueryData(ctx context.Context, req *backend.QueryDataRequest) (*backend.QueryDataResponse, error) {
	// UA components live in ctx so any downstream HTTP picks them up; safe to set
	// before validation because the error short-circuit below performs no I/O.
	ctx = contextWithPluginRequestIdentity(ctx, req.PluginContext)
	fromAlert := req.Headers[backend.FromAlertHeaderName] == "true"
	if !fromAlert {
		ctx = withGrafanaUser(ctx, req.PluginContext, req.GetHTTPHeader(backend.GrafanaUserSignInTokenHeaderName))
	}
	response := backend.NewQueryDataResponse()

	// Check if DataSourceInstanceSettings is available
	if req.PluginContext.DataSourceInstanceSettings == nil {
		for _, q := range req.Queries {
			response.Responses[q.RefID] = backend.ErrDataResponse(
				backend.StatusBadRequest,
				"DataSource not configured",
			)
		}
		return response, nil
	}

	// Load config once for all queries
	config, err := models.LoadPluginSettings(*req.PluginContext.DataSourceInstanceSettings)
	if err != nil {
		log.DefaultLogger.Error("Failed to load plugin settings", "error", err)
		for _, q := range req.Queries {
			response.Responses[q.RefID] = backend.ErrDataResponse(
				backend.StatusInternal,
				fmt.Sprintf("Failed to load settings: %v", err),
			)
		}
		return response, nil
	}
	if fromAlert && config.UsesOAuth() {
		err = errOAuthAlerting
	} else {
		err = d.applyOAuthCredential(ctx, config)
	}
	if err != nil {
		for _, q := range req.Queries {
			response.Responses[q.RefID] = backend.ErrDataResponseWithSource(backend.Status(credentialErrorStatus(err)), backend.ErrorSourceDownstream, err.Error())
		}
		return response, nil
	}

	execution := newNominalQueryExecution(d, config)
	execution.fromAlert = fromAlert
	var version string
	if ua := req.PluginContext.UserAgent; ua != nil {
		version = ua.GrafanaVersion()
	}
	execution.nulls = nullabilityFor(version, execution.fromAlert || req.GetHTTPHeader(fromExpressionHeader) == "true")
	response = execution.Execute(ctx, req.Queries)
	// Grafana discards the reply to a query it cancelled, such as one a dashboard refresh
	// replaced. Returning the cancellation lets the SDK log the request as cancelled
	// instead of logging each query's error response as a failure.
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}
	return response, nil
}

// CheckHealth handles health checks sent from Grafana to the plugin.
func (d *Datasource) CheckHealth(ctx context.Context, req *backend.CheckHealthRequest) (*backend.CheckHealthResult, error) {
	ctx = contextWithPluginRequestIdentity(ctx, req.PluginContext)
	ctx = withGrafanaUser(ctx, req.PluginContext, req.GetHTTPHeader(backend.GrafanaUserSignInTokenHeaderName))
	log.DefaultLogger.Debug("CheckHealth called")

	if req.PluginContext.DataSourceInstanceSettings == nil {
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Data source is not configured",
		}, nil
	}

	// Add timeout to prevent hanging
	ctxWithTimeout, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	config, err := models.LoadPluginSettings(*req.PluginContext.DataSourceInstanceSettings)
	if err != nil {
		log.DefaultLogger.Error("Failed to load plugin settings", "error", err)
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Unable to load settings",
		}, nil
	}

	// Validate required configuration - fail fast for missing config
	if config.BaseUrl == "" && config.Path == "" {
		log.DefaultLogger.Debug("Health check failed: missing base URL")
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "Base URL is required",
		}, nil
	}

	if err := d.applyOAuthCredential(ctxWithTimeout, config); err != nil {
		return d.checkOAuthClient(ctxWithTimeout, config), nil
	}

	if config.Secrets.AuthToken == "" {
		log.DefaultLogger.Debug("Health check failed: missing API key")
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: "API key is required",
		}, nil
	}

	// Test connection using generated client with timeout
	log.DefaultLogger.Debug("Testing connection using nominal-api-go client")

	bearerToken := bearertoken.Token(config.Secrets.AuthToken)
	profile, err := d.authService.GetMyProfile(ctxWithTimeout, bearerToken)
	if err != nil {
		logErrorWithConjureFields("Health check failed", err)
		message, _ := classifyConnectionError(err)
		return &backend.CheckHealthResult{
			Status:  backend.HealthStatusError,
			Message: message,
		}, nil
	}

	log.DefaultLogger.Debug("Health check successful", "user", profile.DisplayName)

	message := "Successfully connected to Nominal API"
	if d.workspaceRid != nil {
		name, err := d.workspaceName(ctxWithTimeout, bearerToken, *d.workspaceRid)
		if err != nil {
			return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: err.Error()}, nil
		}
		message += ". Workspace: " + name
	}
	if d.computeGRPC == nil {
		return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: message + ". Compute queries are unavailable: " + d.grpcErr.Error()}, nil
	}
	if err := d.checkSQL(ctxWithTimeout, bearerToken); err != nil {
		// A SQL problem is reported without failing the check. Compute queries share the connection,
		// so they are named too when it failed.
		affected := "SQL queries"
		if errors.Is(err, errNoAnswer) {
			affected = "SQL and compute queries"
		}
		return &backend.CheckHealthResult{Status: backend.HealthStatusOk, Message: message + ". " + affected + " will fail: " + err.Error()}, nil
	}
	if d.workspaceRid == nil {
		message += ". SQL queries use the API key's default workspace"
	}
	return &backend.CheckHealthResult{Status: backend.HealthStatusOk, Message: message}, nil
}

// checkSQL confirms that the SQL service accepts the API key and that SQL queries have a workspace.
func (d *Datasource) checkSQL(ctx context.Context, token bearertoken.Token) error {
	if d.sqlService == nil {
		return errNoSQLService
	}
	var trailer grpcmetadata.MD
	if _, err := d.sqlService.GetSqlCatalog(withBearerToken(ctx, token), &sqlv1.GetSqlCatalogRequest{}, grpc.Trailer(&trailer)); err != nil {
		st := status.Convert(err)
		if st.Code() == codes.Unavailable && len(trailer) == 0 {
			return &noAnswerError{sqlErrorMessage(st)}
		}
		return errors.New(sqlErrorMessage(st))
	}
	_, err := d.resolveSQLWorkspace(ctx, token)
	return err
}

// noAnswerError is a failed call that got no answer: the gRPC connection failed.
type noAnswerError struct{ message string }

func (e *noAnswerError) Error() string { return e.message }

func (e *noAnswerError) Is(target error) bool { return target == errNoAnswer }

// workspaceName resolves a workspace RID to its display name, or the RID when unnamed.
func (d *Datasource) workspaceName(ctx context.Context, token bearertoken.Token, workspaceRid rids.WorkspaceRid) (string, error) {
	workspace, err := d.workspaceService.GetWorkspace(ctx, token, workspaceRid)
	if err != nil {
		logErrorWithConjureFields("Workspace lookup failed", err, "workspaceRid", workspaceRid.String())
		if status := extractErrorDetails(err).Status; status == http.StatusForbidden || status == http.StatusNotFound {
			return "", errors.New(appendInstanceID("Workspace not found or not accessible with this API key", err))
		}
		message, _ := classifyConnectionError(err)
		return "", errors.New(message)
	}
	if workspace.DisplayName != nil && *workspace.DisplayName != "" {
		return *workspace.DisplayName, nil
	}
	return workspaceRid.String(), nil
}

// parseWorkspaceRid returns nil for an empty setting.
func parseWorkspaceRid(s string) (*rids.WorkspaceRid, error) {
	if s == "" {
		return nil, nil
	}
	parsed, err := rid.ParseRID(s)
	if err != nil {
		return nil, fmt.Errorf("Workspace RID %q is not a valid RID", s)
	}
	if parsed.Type != "workspace" {
		return nil, fmt.Errorf("Workspace RID %q has type %q, not workspace", s, parsed.Type)
	}
	return (*rids.WorkspaceRid)(&parsed), nil
}

// CallResource handles HTTP requests sent to the plugin.
func (d *Datasource) CallResource(ctx context.Context, req *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	ctx = contextWithPluginRequestIdentity(ctx, req.PluginContext)
	ctx = withGrafanaUser(ctx, req.PluginContext, req.GetHTTPHeader(backend.GrafanaUserSignInTokenHeaderName))
	log.DefaultLogger.Debug("=== CallResource called ===")
	log.DefaultLogger.Debug("CallResource called", "path", req.Path, "method", req.Method)
	return newNominalResourceHandler(d).Handle(ctx, req, sender)
}
