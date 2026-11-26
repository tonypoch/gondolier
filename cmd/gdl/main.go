package main

import (
	"fmt"
	"os"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/gdlcli"
)

const version = "1.0.0"

func main() {
	args := os.Args[1:]
	if len(args) > 0 && (args[0] == "version" || args[0] == "-v" || args[0] == "--version") {
		fmt.Printf("gdl %s (Gondolier CLI)\n", version)
		return
	}
	cfg := config.Default()
	if err := gdlcli.Run(cfg, args, gdlcli.Options{ProgramName: "gdl"}); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
