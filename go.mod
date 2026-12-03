module github.com/1337kid/MajorProject

go 1.26

toolchain go1.26.0

require (
	github.com/linxGnu/grocksdb v1.9.8
	go.etcd.io/raft/v3 v3.7.0
)

require google.golang.org/protobuf v1.36.11 // indirect

replace go.etcd.io/raft/v3 => ./raft
