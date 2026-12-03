module github.com/1337kid/MajorProject

go 1.26

toolchain go1.26.0

require (
	github.com/linxGnu/grocksdb v1.9.8
	github.com/stretchr/testify v1.11.1
	go.etcd.io/raft/v3 v3.7.0
)

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	google.golang.org/protobuf v1.36.11
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace go.etcd.io/raft/v3 => ./raft
