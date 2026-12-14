package cmds

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestMigrationTestConnectionSetup(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	global := recoveryTestGlobal(server)
	global.autonomous = true
	remote := global.GetDefaultRemote()
	remote.ServerCert = api.Certificate{}
	err := global.CheckRemoteConnectivity("default", &remote)
	require.ErrorContains(t, err, "Preconfigure trusted server certificates")

	remote.ServerCert = api.Certificate{Certificate: server.Certificate()}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	global.requestContext = ctx
	err = global.CheckRemoteConnectivity("default", &remote)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
