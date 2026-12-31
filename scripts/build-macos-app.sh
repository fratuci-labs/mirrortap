#!/usr/bin/env bash
set -euo pipefail

# Builds a native universal (arm64 + x86_64) macOS MirrorTap.app bundle,
# plus MirrorTap-macos-universal.dmg and MirrorTap-macos-universal.zip in dist/.

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
VERSION="${VERSION:-0.2.0}"
DIST_DIR="$ROOT_DIR/dist"
BUILD_TMP="$ROOT_DIR/.cache/macos-app-build"
APP_NAME="MirrorTap.app"
APP_DIR="$DIST_DIR/$APP_NAME"
LDFLAGS="-s -w -X main.version=${VERSION}"

mkdir -p "$DIST_DIR" "$BUILD_TMP"
rm -rf "$APP_DIR" "$BUILD_TMP"/*

echo "==> [1/4] Preparing pure-Go mirrortap daemon (darwin/arm64 + darwin/amd64, CGO_ENABLED=0)..."
if [ -f "$DIST_DIR/mirrortap-darwin-arm64" ] && [ -f "$DIST_DIR/mirrortap-darwin-amd64" ]; then
  echo "    Reusing pre-built darwin binaries from $DIST_DIR"
  cp "$DIST_DIR/mirrortap-darwin-arm64" "$BUILD_TMP/mirrortap-arm64"
  cp "$DIST_DIR/mirrortap-darwin-amd64" "$BUILD_TMP/mirrortap-amd64"
else
  CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags="$LDFLAGS" -o "$BUILD_TMP/mirrortap-arm64" "$ROOT_DIR/cmd/mirrortap"
  CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build -trimpath -ldflags="$LDFLAGS" -o "$BUILD_TMP/mirrortap-amd64" "$ROOT_DIR/cmd/mirrortap"
fi
lipo -create -output "$BUILD_TMP/mirrortap-universal" "$BUILD_TMP/mirrortap-arm64" "$BUILD_TMP/mirrortap-amd64"
chmod +x "$BUILD_TMP/mirrortap-universal"

echo "==> [2/4] Compiling native macOS Swift launcher (arm64 + x86_64)..."
BUILT_ARM64=0
BUILT_AMD64=0
if swiftc -O -target arm64-apple-macos13.0 "$ROOT_DIR/macos/MirrorTapApp.swift" -framework Cocoa -framework WebKit -o "$BUILD_TMP/MirrorTapLauncher-arm64" 2>/dev/null; then
  BUILT_ARM64=1
fi
if swiftc -O -target x86_64-apple-macos13.0 "$ROOT_DIR/macos/MirrorTapApp.swift" -framework Cocoa -framework WebKit -o "$BUILD_TMP/MirrorTapLauncher-amd64" 2>/dev/null; then
  BUILT_AMD64=1
fi
if [ "$BUILT_ARM64" = "1" ] && [ "$BUILT_AMD64" = "1" ]; then
  lipo -create -output "$BUILD_TMP/MirrorTapLauncher" "$BUILD_TMP/MirrorTapLauncher-arm64" "$BUILD_TMP/MirrorTapLauncher-amd64"
elif [ "$BUILT_ARM64" = "1" ]; then
  cp "$BUILD_TMP/MirrorTapLauncher-arm64" "$BUILD_TMP/MirrorTapLauncher"
elif [ "$BUILT_AMD64" = "1" ]; then
  cp "$BUILD_TMP/MirrorTapLauncher-amd64" "$BUILD_TMP/MirrorTapLauncher"
else
  swiftc -O "$ROOT_DIR/macos/MirrorTapApp.swift" -framework Cocoa -framework WebKit -o "$BUILD_TMP/MirrorTapLauncher"
fi
chmod +x "$BUILD_TMP/MirrorTapLauncher"

echo "==> [3/4] Assembling $APP_NAME bundle..."
mkdir -p "$APP_DIR/Contents/MacOS" "$APP_DIR/Contents/Resources/bin"
cp "$BUILD_TMP/MirrorTapLauncher" "$APP_DIR/Contents/MacOS/MirrorTap"
cp "$BUILD_TMP/mirrortap-universal" "$APP_DIR/Contents/Resources/bin/mirrortap"

cat > "$APP_DIR/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>pt-BR</string>
  <key>CFBundleDisplayName</key>
  <string>MirrorTap</string>
  <key>CFBundleExecutable</key>
  <string>MirrorTap</string>
  <key>CFBundleIdentifier</key>
  <string>org.mirrortap.macos</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>MirrorTap</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>${VERSION}</string>
  <key>CFBundleVersion</key>
  <string>${VERSION}</string>
  <key>LSMinimumSystemVersion</key>
  <string>13.0</string>
  <key>NSHighResolutionCapable</key>
  <true/>
  <key>NSAppTransportSecurity</key>
  <dict>
    <key>NSAllowsLocalNetworking</key>
    <true/>
  </dict>
</dict>
</plist>
EOF

codesign --force --deep --sign - "$APP_DIR"

echo "==> [4/4] Creating MirrorTap-macos-universal.zip and MirrorTap-macos-universal.dmg..."
rm -f "$DIST_DIR/MirrorTap-macos-universal.zip" "$DIST_DIR/MirrorTap-macos-universal.dmg"
ditto -c -k --sequesterRsrc --keepParent "$APP_DIR" "$DIST_DIR/MirrorTap-macos-universal.zip"

DMG_STAGE="$BUILD_TMP/dmg-stage"
mkdir -p "$DMG_STAGE"
cp -R "$APP_DIR" "$DMG_STAGE/"
ln -s /Applications "$DMG_STAGE/Applications"
hdiutil create -volname "MirrorTap ${VERSION}" -srcfolder "$DMG_STAGE" -ov -format UDZO "$DIST_DIR/MirrorTap-macos-universal.dmg" >/dev/null

ls -lh "$DIST_DIR/MirrorTap-macos-universal.dmg" "$DIST_DIR/MirrorTap-macos-universal.zip"
