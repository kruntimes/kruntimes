package runextensionapi

// Aggregated Run extension API path patterns. The {namespace}, {name}, and
// {path...} placeholders are server routing patterns, not literal client
// paths; the client builds concrete URLs through client-go.
const (
	APIGroupPath = "/apis/"

	// RunLogPath is the Run log collection endpoint.
	RunLogPath = APIGroupPath + GroupLogs + "/" + Version +
		"/namespaces/{namespace}/runs/{name}/log"

	// SessionGroupPath and SessionVersionPath are the Session API discovery
	// endpoints.
	SessionGroupPath   = APIGroupPath + GroupSessions
	SessionVersionPath = SessionGroupPath + "/" + Version

	// SessionPath is the persistent Session WebSocket endpoint.
	SessionPath = SessionVersionPath + "/namespaces/{namespace}/runs/{name}/session"

	// SessionFilesPath lists a Session workspace directory.
	SessionFilesPath = SessionPath + "/files"

	// SessionFilePath reads one Session workspace file.
	SessionFilePath = SessionPath + "/files/{path...}"

	// SessionOperationsPath lists the retained operations of a Session Run.
	SessionOperationsPath = SessionPath + "/operations"

	// SessionOperationEventsPath reads retained events for one operation.
	SessionOperationEventsPath = SessionOperationsPath + "/events"

	// FunctionGroupPath and FunctionVersionPath are the Function API discovery
	// endpoints.
	FunctionGroupPath   = APIGroupPath + GroupFunctions
	FunctionVersionPath = FunctionGroupPath + "/" + Version

	// FunctionPath invokes one Function Run.
	FunctionPath = FunctionVersionPath + "/namespaces/{namespace}/runs/{name}/function"
)
