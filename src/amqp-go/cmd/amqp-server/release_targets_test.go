package main

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestReleaseTargetsBuild cross-compiles the server for every platform the
// release workflow and `make build-all` ship, so a 32-bit or OS-specific
// compile error shows up here and not at release time.
func TestReleaseTargetsBuild(t *testing.T) {
	if testing.Short() {
		t.Skip("cross-compiles the server for every release target")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	for _, target := range [][2]string{
		{"darwin", "amd64"}, {"darwin", "arm64"}, {"linux", "amd64"}, {"linux", "arm64"}, {"linux", "386"},
	} {
		t.Run(target[0]+"-"+target[1], func(t *testing.T) {
			cmd := exec.Command(goTool, "build", "-o", os.DevNull, ".")
			cmd.Env = append(os.Environ(), "GOOS="+target[0], "GOARCH="+target[1], "CGO_ENABLED=0")
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "build failed:\n%s", out)
		})
	}
}
