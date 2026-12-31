module upgrade-paths

go 1.26.0

require github.com/dsx-ai-factory/nvcf/src/libraries/go/lib v0.0.0

require (
	github.com/Masterminds/semver/v3 v3.4.0 // indirect
	go.yaml.in/yaml/v3 v3.0.4 // indirect
)

replace github.com/dsx-ai-factory/nvcf/src/libraries/go/lib => ../../src/libraries/go/lib
