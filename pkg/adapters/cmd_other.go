//go:build !windows

package adapters

func resolvePlatformCommand(bin string, args []string) (string, []string) {
	return bin, args
}
