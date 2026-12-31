APP := mirrortap
VERSION ?= 0.2.0
LDFLAGS := -s -w -X main.version=$(VERSION)
GO_ENV := CGO_ENABLED=0

ANDROID_HOME ?= $(or $(ANDROID_SDK_ROOT),$(HOME)/Library/Android/sdk)
DEFAULT_MAC_JAVA := $(shell if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then echo "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"; elif [ -x /usr/libexec/java_home ]; then /usr/libexec/java_home -v 17 2>/dev/null || true; fi)
ifneq ($(strip $(DEFAULT_MAC_JAVA)),)
JAVA_HOME ?= $(DEFAULT_MAC_JAVA)
endif

.PHONY: all build test build-all build-lean macos-app android-libs android-native android-test android-apk clean

all: test build

test:
	$(GO_ENV) go test -v ./...

build:
	@mkdir -p bin
	$(GO_ENV) go build -trimpath -ldflags="$(LDFLAGS)" -o bin/$(APP) ./cmd/mirrortap

build-all:
	@mkdir -p dist
	$(GO_ENV) GOOS=linux   GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(APP)-linux-amd64 ./cmd/mirrortap
	$(GO_ENV) GOOS=linux   GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(APP)-linux-arm64 ./cmd/mirrortap
	$(GO_ENV) GOOS=darwin  GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(APP)-darwin-amd64 ./cmd/mirrortap
	$(GO_ENV) GOOS=darwin  GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(APP)-darwin-arm64 ./cmd/mirrortap
	$(GO_ENV) GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o dist/$(APP)-windows-amd64.exe ./cmd/mirrortap
	@ls -lh dist/

# Example lean build excluding optional connectors (validates opt-out build tags)
build-lean:
	@mkdir -p bin
	$(GO_ENV) go build -trimpath -tags "no_telegram no_discord no_slack no_imap" -ldflags="$(LDFLAGS)" -o bin/$(APP)-lean ./cmd/mirrortap

macos-app:
	VERSION="$(VERSION)" bash scripts/build-macos-app.sh

android-libs:
	@mkdir -p android/app/src/main/jniLibs/arm64-v8a android/app/src/main/jniLibs/x86_64
	$(GO_ENV) GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o android/app/src/main/jniLibs/arm64-v8a/libmirrortap.so ./cmd/mirrortap
	$(GO_ENV) GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o android/app/src/main/jniLibs/x86_64/libmirrortap.so ./cmd/mirrortap

android-native:
	ANDROID_HOME="$(ANDROID_HOME)" bash scripts/build-android-native.sh

android-test:
	cd android && JAVA_HOME="$(JAVA_HOME)" ANDROID_HOME="$(ANDROID_HOME)" ./gradlew testDebugUnitTest --no-daemon

android-apk: android-libs android-native
	cd android && JAVA_HOME="$(JAVA_HOME)" ANDROID_HOME="$(ANDROID_HOME)" ./gradlew assembleDebug --no-daemon
	@mkdir -p dist
	@cp android/app/build/outputs/apk/debug/app-debug.apk dist/$(APP)-android.apk
	@cp android/app/build/outputs/apk/debug/app-debug.apk dist/$(APP)-android-debug.apk
	@ls -lh dist/$(APP)-android.apk

clean:
	rm -rf bin dist android/app/src/main/jniLibs
