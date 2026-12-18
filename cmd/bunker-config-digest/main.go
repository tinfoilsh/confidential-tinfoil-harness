// Command bunker-config-digest prints the template digest of a chat
// Bunker's attested configuration, the value BUNKER_CONFIG_DIGESTS lists:
//
//	go run ./cmd/bunker-config-digest attested-config.json
//
// The configuration is the JSON a Bunker attests (the control plane saves
// it as the container's config), or one rendered the same way; with no
// file it is read from standard input. The harness logs the digest of
// every configuration it refuses, which this prints too.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
)

func main() {
	var config []byte
	var err error
	switch len(os.Args) {
	case 1:
		config, err = io.ReadAll(os.Stdin)
	case 2:
		config, err = os.ReadFile(os.Args[1])
	default:
		fmt.Fprintln(os.Stderr, "usage: bunker-config-digest [attested-config.json]")
		os.Exit(2)
	}
	if err == nil {
		var digest string
		if digest, _, err = bunker.TemplateDigest(config); err == nil {
			fmt.Println(digest)
			return
		}
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
