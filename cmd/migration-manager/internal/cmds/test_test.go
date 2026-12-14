package cmds

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager/internal/config"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestMigrationTestPrepare(t *testing.T) {
	for _, scenario := range []string{"prepared", "missing batch", "empty batch", "timeout", "ambiguous", "duplicate"} {
		t.Run(scenario, func(t *testing.T) {
			instanceID := uuid.New()
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				var metadata any
				switch r.URL.Path {
				case "/1.0":
					metadata = api.ServerUntrusted{ServerVersion: "test-release"}
				case "/1.0/batches":
					switch scenario {
					case "missing batch":
						metadata = []string{}
					case "ambiguous":
						metadata = []string{"/1.0/batches/TEST BATCH", "/1.0/batches/Test Batch"}
					case "prepared":
						metadata = []string{"/1.0/batches/TEST BATCH", "/1.0/batches/test batch"}
					default:
						metadata = []string{"/1.0/batches/test batch"}
					}
				case "/1.0/batches/test batch":
					assert.NotContains(t, []string{"ambiguous", "duplicate", "missing batch"}, scenario)
					if scenario == "timeout" {
						<-r.Context().Done()
						return
					}

					metadata = api.Batch{BatchPut: api.BatchPut{Name: "test batch"}}
				case "/1.0/batches/test batch/instances":
					assert.Equal(t, "1", r.URL.Query().Get("recursion"))
					instances := []api.Instance{}
					if scenario != "empty batch" {
						instances = append(instances, api.Instance{
							InstanceProperties: api.InstanceProperties{UUID: instanceID},
							Source:             "test-source",
						})
					}

					metadata = instances
				default:
					t.Errorf("Unexpected request: %s", r.URL)
				}

				err := json.NewEncoder(w).Encode(map[string]any{"metadata": metadata, "status_code": 200})
				assert.NoError(t, err)
			}))
			defer server.Close()

			global := &CmdGlobal{config: &config.Config{
				DefaultRemote: "default",
				Remotes: map[string]config.Remote{"default": {
					Addr: server.URL, AuthType: config.AuthTypeTLS,
					ServerCert: api.Certificate{Certificate: server.Certificate()},
				}},
			}}
			testCmd := CmdTest{Global: global}
			cmd := testCmd.Command()
			require.True(t, cmd.Hidden)
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			dir := t.TempDir()
			timeout := "5s"
			if scenario == "timeout" {
				timeout = "250ms"
			}

			args := []string{"prepare", "--batch", "test batch", "--results-dir", dir, "--timeout", timeout}
			if scenario == "duplicate" {
				args = append(args, "--batch", "Test Batch")
			}

			cmd.SetArgs(args)
			err := cmd.Execute()
			if scenario == "prepared" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			files, err := filepath.Glob(filepath.Join(dir, "*", "record.json"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			content, err := os.ReadFile(files[0])
			require.NoError(t, err)
			var record migrationTestRecord
			require.NoError(t, json.Unmarshal(content, &record))
			report, err := os.ReadFile(filepath.Join(filepath.Dir(files[0]), "result.html"))
			require.NoError(t, err)
			require.Contains(t, string(report), "<title>Migration batch test suite · "+record.Status)
			require.Contains(t, string(report), server.URL+"/ui/batches/test%20batch")
			require.Equal(t, "test-release", record.ServerVersion)
			if scenario == "duplicate" {
				require.Contains(t, record.Error, "selected more than once")
			} else {
				require.Equal(t, []string{"test batch"}, record.BatchNames)
			}

			if scenario == "ambiguous" {
				require.Contains(t, record.Error, "ambiguous")
				require.Contains(t, record.Error, "TEST BATCH")
				require.Contains(t, record.Error, "Test Batch")
			}
			require.False(t, record.CompletedAt.Before(record.StartedAt))
			if scenario == "prepared" {
				require.Equal(t, "prepared", record.Status)
				require.Len(t, record.Batches, 1)
				require.Equal(t, instanceID, record.Batches[0].Instances[0].UUID)
			} else {
				status := "failed"
				if scenario == "timeout" {
					status = "timed_out"
				}

				require.Equal(t, status, record.Status)
				require.NotEmpty(t, record.Error)
			}
		})
	}
}

func TestMigrationTestPrepareValidation(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"--batch", ""},
		{"--batch", "a", "--batch", "a"},
		{"--batch", "a", "--timeout", "0s"},
		{"--batch", "a", "--timeout", "-1s"},
		{"--batch", "a", "--results-dir", ""},
		{"--batch", "a", "--ui-url", "javascript:alert(1)"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			prepare := cmdTestPrepare{}
			cmd := prepare.Command()
			cmd.SetArgs(args)
			require.Error(t, cmd.Execute())
		})
	}
}
