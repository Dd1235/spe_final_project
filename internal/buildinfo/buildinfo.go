// Package buildinfo carries the version stamped into every binary at build time.
package buildinfo

import "os"

// Version is set with -ldflags "-X github.com/Dd1235/spe_final_project/internal/buildinfo.Version=<sha>".
var Version = "dev"

// AppVersion returns APP_VERSION from the environment if set, otherwise the build-time version.
// Every log line and every payment row carries this value, which is how invariant violations
// are attributed to a specific release.
func AppVersion() string {
	if v := os.Getenv("APP_VERSION"); v != "" {
		return v
	}
	return Version
}
