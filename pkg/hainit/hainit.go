// Package hainit exposes the rhiza-ha-init multi-call command entrypoint so
// the independent operator Go submodule (operator/go.mod) can embed the init
// subcommands without importing internal/hainit directly.
package hainit

import internalhainit "github.com/mrchypark/rhiza/internal/hainit"

// IsInitCommand reports whether arg selects a rhiza-ha-init subcommand in the
// multi-call rhiza-operator binary.
func IsInitCommand(arg string) bool {
	return internalhainit.IsInitCommand(arg)
}

// Run executes a rhiza-ha-init subcommand.
func Run(args []string) error {
	return internalhainit.Run(args)
}
