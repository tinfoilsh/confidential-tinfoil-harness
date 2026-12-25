// Package confine takes from a worker or helper process what its work does
// not need, so a process compromised through untrusted caller input reaches
// nothing of another caller: no other process, no shared file, and no network
// beyond the services its role uses.
package confine

const (
	// FirstWorkerUID is the first user and group id the spawner assigns to an
	// isolated worker process. A process running at or above it owns no other
	// process's identity, so RLIMIT_NPROC bounds its threads alone.
	FirstWorkerUID = 0x60000000

	// ConverterMaxFiles and ConverterMaxThreads bound an image converter's
	// descriptors and OS threads.
	ConverterMaxFiles   = 32
	ConverterMaxThreads = 32

	// ArchiveMaxFiles, ArchiveMaxThreads and ArchiveDataBytes bound a
	// single-use archive worker's descriptors, threads and heap mappings.
	ArchiveMaxFiles   = 256
	ArchiveMaxThreads = 128
	ArchiveDataBytes  = 3 << 30

	// WorkerMaxFiles, WorkerMaxThreads and WorkerDataBytes bound a per-caller
	// harness worker's descriptors, threads and heap mappings.
	WorkerMaxFiles   = 512
	WorkerMaxThreads = 128
	WorkerDataBytes  = 3 << 30

	// HTTPSPort is the standard TLS port workers reach external services on.
	HTTPSPort = 443
)
