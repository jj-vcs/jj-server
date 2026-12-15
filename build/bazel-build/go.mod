module jjserver.io/jjserver/build/bazel-build

go 1.27.0

require (
	jjserver.io/jjserver/build/buildd v0.0.0
	jjserver.io/jjserver/proto v0.0.0
	go.ate.dev/substrate v1.0.1
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
	sigs.k8s.io/yaml v1.6.0
)

require (
	go.yaml.in/yaml/v2 v2.4.4 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
)

replace jjserver.io/jjserver/build/buildd => ../buildd

replace jjserver.io/jjserver/proto => ../../proto
