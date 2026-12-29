//go:build localdev

package confine

import "crypto/x509"

// Landlock allows only /etc/ssl/certs, so roots symlinked out of it are read before confinement.
func init() { _, _ = x509.SystemCertPool() }
