module drillload

go 1.23.0

require (
	github.com/TheWor1d877/KVFerry/decision v0.0.0
	github.com/TheWor1d877/KVFerry/storage v0.0.0
	google.golang.org/grpc v1.66.3
)

require (
	golang.org/x/net v0.43.0 // indirect
	golang.org/x/sys v0.35.0 // indirect
	golang.org/x/text v0.28.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20240604185151-ef581f913117 // indirect
	google.golang.org/protobuf v1.36.8 // indirect
)

replace github.com/TheWor1d877/KVFerry/decision => ../../decision

replace github.com/TheWor1d877/KVFerry/storage => ../../storage
