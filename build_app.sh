#!/bin/bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_NAME="Lotus Chat.app"
APP_DIR="${DIR}/${APP_NAME}"

echo "=================================================="
echo "  Building Lotus Chat (Spatial VisionOS Edition)  "
echo "=================================================="

cd "${DIR}/lotus-chat"
echo "==> Compiling native Rust binary in release mode..."
cargo build --release

echo "==> Packaging ${APP_NAME}..."
rm -rf "${APP_DIR}"
mkdir -p "${APP_DIR}/Contents/MacOS"
mkdir -p "${APP_DIR}/Contents/Resources"

# 1. Copy binary
cp "${DIR}/lotus-chat/target/release/lotus-chat" "${APP_DIR}/Contents/MacOS/LotusChat"
chmod +x "${APP_DIR}/Contents/MacOS/LotusChat"

# 2. Copy Resources
cp "${DIR}/index.html" "${APP_DIR}/Contents/Resources/"
if [ -f "${DIR}/panel.html" ]; then
    cp "${DIR}/panel.html" "${APP_DIR}/Contents/Resources/"
fi
if [ -d "${DIR}/assets" ]; then
    cp -R "${DIR}/assets" "${APP_DIR}/Contents/Resources/"
fi

if [ -f "${DIR}/assets/icon.icns" ]; then
    cp "${DIR}/assets/icon.icns" "${APP_DIR}/Contents/Resources/"
fi

# 3. Create Info.plist
cat << 'EOF' > "${APP_DIR}/Contents/Info.plist"
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>CFBundleDisplayName</key>
	<string>Lotus Chat</string>
	<key>CFBundleExecutable</key>
	<string>LotusChat</string>
	<key>CFBundleIconFile</key>
	<string>icon.icns</string>
	<key>CFBundleIdentifier</key>
	<string>com.lotus.chat</string>
	<key>CFBundleInfoDictionaryVersion</key>
	<string>6.0</string>
	<key>CFBundleName</key>
	<string>Lotus Chat</string>
	<key>CFBundlePackageType</key>
	<string>APPL</string>
	<key>CFBundleShortVersionString</key>
	<string>1.0.0</string>
	<key>CFBundleVersion</key>
	<string>1</string>
	<key>LSMinimumSystemVersion</key>
	<string>12.0</string>
	<key>NSHighResolutionCapable</key>
	<true/>
	<key>NSSupportsAutomaticGraphicsSwitching</key>
	<true/>
	<key>NSRequiresAquaSystemAppearance</key>
	<false/>
	<key>NSMicrophoneUsageDescription</key>
	<string>Lotus Chat requires microphone access to record and send voice notes.</string>
	<key>NSCameraUsageDescription</key>
	<string>Lotus Chat requires camera access for video calling.</string>
</dict>
</plist>
EOF

echo "==> Stripping quarantine attributes..."
xattr -cr "${APP_DIR}" || true

echo "==> Ad-hoc signing macOS application bundle..."
codesign --force --deep --sign - "${APP_DIR}"

echo "==> Verifying signature..."
codesign -v "${APP_DIR}"

echo "=================================================="
echo "✅ Build Successful! Application created at:      "
echo "   ${APP_DIR}"
echo "=================================================="
