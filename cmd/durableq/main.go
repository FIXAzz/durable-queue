package main

import (
	"flag"
	"fmt"
	"os"

	queue "durable-queue"
)

func main() {
	if len(os.Args) < 2 || os.Args[1] != "demo" {
		fmt.Fprintln(os.Stderr, "Usage: durableq demo [-dir existing-empty-directory]")
		os.Exit(2)
	}
	flags := flag.NewFlagSet("demo", flag.ExitOnError)
	dir := flags.String("dir", "", "retain the Raft files in an existing empty directory")
	flags.Parse(os.Args[2:])
	if flags.NArg() > 0 {
		flags.Usage()
		os.Exit(2)
	}
	if err := demo(*dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func demo(dir string) error {
	if dir != "" {
		return queue.RunDemo(dir, os.Stdout)
	}
	temp, err := os.MkdirTemp("", "durable-queue-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temp)
	return queue.RunDemo(temp, os.Stdout)
}
