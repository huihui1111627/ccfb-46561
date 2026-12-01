// Command selftest runs the fixed-seed verification suite and prints a
// transcript. It exits non-zero if any check fails.
package main

import (
	"fmt"
	"os"

	"blkstore/internal/selftest"
)

func main() {
	rep := selftest.Run()
	fmt.Print(selftest.RenderText(rep))
	if !rep.OK {
		os.Exit(1)
	}
}
