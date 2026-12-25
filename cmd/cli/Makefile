.PHONY: build install clean

# Build the binary in this directory
build:
	go build -o gomqtt-cli .

# Install it as gomqtt-cli in GOBIN, or in the bin directory of GOPATH
install:
	@dir="$$(go env GOBIN)"; test -n "$$dir" || dir="$$(go env GOPATH)/bin"; \
		go build -o "$$dir/gomqtt-cli" . && echo "installed $$dir/gomqtt-cli"

clean:
	rm -f gomqtt-cli
