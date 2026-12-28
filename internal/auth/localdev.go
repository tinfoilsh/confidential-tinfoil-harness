//go:build localdev

package auth

// cmd/localstack's build: no usage is signed, the issuer may be plain HTTP, and only loopback is served.
const LocalDev = true
