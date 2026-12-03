package remoteimage

import (
	"os"
	"testing"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert/converttest"
)

func TestMain(m *testing.M) { os.Exit(converttest.Main(m)) }
