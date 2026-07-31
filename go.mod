module github.com/harsha-moparthy/tailpipe

go 1.26

// No dependencies, deliberately. OTLP/JSON decoding, the Prometheus exposition
// format, gzip segments, and the HTTP surface are all stdlib. A telemetry
// collector sits downstream of every AI request a company makes; its dependency
// tree is attack surface and its allocation behavior is its throughput.
