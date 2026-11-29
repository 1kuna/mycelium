# Builds Mycelium.app from the Swift package. `make` builds, `make install`
# copies it to ~/Applications and opens it. The bundle gets a local ad-hoc
# signature only, which macOS needs to run it; it is not Developer ID signed
# or notarised.

APP := build/Mycelium.app
DEST ?= $(HOME)/Applications

.PHONY: app install test clean

app:
	swift build -c release --product MyceliumMenuBar
	rm -rf $(APP)
	mkdir -p $(APP)/Contents/MacOS
	cp "$$(swift build -c release --show-bin-path)/MyceliumMenuBar" $(APP)/Contents/MacOS/Mycelium
	cp Resources/Info.plist $(APP)/Contents/Info.plist
	codesign --force --sign - $(APP)
	@echo "Built $(APP)"

install: app
	mkdir -p "$(DEST)"
	-pkill -x Mycelium
	rm -rf "$(DEST)/Mycelium.app"
	ditto $(APP) "$(DEST)/Mycelium.app"
	open "$(DEST)/Mycelium.app"

test:
	swift test

clean:
	rm -rf build .build
