module kafkastress

go 1.27.0

toolchain go1.27.5

require (
	github.com/bktrung/brokerkit v0.0.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261221233615-69d417b2f03a
	github.com/twmb/franz-go/pkg/kmsg v1.15.3
)

require (
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/pierrec/lz4/v4 v4.2.0 // indirect
	github.com/twmb/franz-go/pkg/kadm v1.20.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
)

replace github.com/bktrung/brokerkit => ../..
