// Command p18-node is one node of the service as an operating-system process (component A7), with the command line, the ready line,
// the exit statuses and the control channel of docs/architecture/node-process.md. Port of src/p18/adapters/server.py.
//
// Work package G0: the command line is read and checked; the node itself is not built yet, so the process says so and exits with
// status 2, as for a bad argument. It never prints the ready line, so the harness reports that the node did not start.
package main

import (
	"errors"
	"fmt"
	"os"

	"p18/internal/config"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if _, err := config.Parse(args, os.Stderr); err != nil {
		if errors.Is(err, config.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return 2
	}
	fmt.Fprintln(os.Stderr, "error: the Go node is not built yet (work package G0 checks the command line only)")
	return 2
}
